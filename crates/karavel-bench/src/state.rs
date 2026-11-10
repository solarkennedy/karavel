//! Phase 0 measurement 2: the state machine (ARCHITECTURE.md §11).
//! Preloads N pods of ~10 KB protobuf, then applies CAS updates in batches
//! at a target rate while reader threads do lookups, node queries and full
//! scans. Reports apply cost per op, flip time per batch, and RSS over the
//! run. Pass criteria: Put under 5 µs p50 with index maintenance, flip of
//! a 1000-op batch under 100 µs, RSS flat at 100k updates/s.

use bytes::Bytes;
use karavel_core::state::{ArenaOpts, Key, Machine, MachineOpts, Op, Reader, KIND_POD};
use karavel_k8s_proto::k8s::io::api::core::v1 as core;
use karavel_k8s_proto::k8s::io::apimachinery::pkg::apis::meta::v1 as meta;
use prost::Message;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(clap::Args, Debug)]
pub struct StateArgs {
    #[arg(long, default_value_t = 1_000_000)]
    pub pods: usize,
    /// Target object size in bytes (annotations pad the pod to it).
    #[arg(long, default_value_t = 10_000)]
    pub object_bytes: usize,
    #[arg(long, default_value_t = 60)]
    pub secs: u64,
    /// Target updates per second; 0 = as fast as possible.
    #[arg(long, default_value_t = 100_000)]
    pub rate: u64,
    #[arg(long, default_value_t = 1000)]
    pub batch: usize,
    #[arg(long, default_value_t = 2)]
    pub readers: usize,
    #[arg(long, default_value_t = 5000)]
    pub nodes: usize,
    #[arg(long, default_value_t = 1024)]
    pub chunk_mib: usize,
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub hugepages: bool,
    /// Fraction of updates that move the pod to a random node (and so
    /// touch the secondary indexes); the rest keep nodeName and labels,
    /// like status updates do.
    #[arg(long, default_value_t = 0.01)]
    pub move_frac: f64,
    /// Target gets per second per reader (0 = unpaced, which on a laptop
    /// mostly measures SMT interference with the applier).
    #[arg(long, default_value_t = 0)]
    pub read_rate: u64,
    /// Seconds between full scans by each reader (0 = never).
    #[arg(long, default_value_t = 5)]
    pub scan_every: u64,
}

pub(crate) const NAME_W: usize = 11; // "pod-0000000"
pub(crate) const NODE_W: usize = 10; // "node-00000"
pub(crate) const TIER_W: usize = 7; // "tier-00"

/// A pod of about `object_bytes` protobuf with the name, node and one
/// label value at fixed offsets, so a variant costs a memcpy.
pub(crate) struct Template {
    pub bytes: Vec<u8>,
    name_at: usize,
    node_at: usize,
    tier_at: usize,
}

pub(crate) fn template(object_bytes: usize, node: &str) -> Template {
    let mut annotations = std::collections::HashMap::new();
    let mut size = 600usize;
    let mut i = 0;
    while size < object_bytes {
        let v: String = (0..900)
            .map(|j| (b'a' + ((i + j) % 26) as u8) as char)
            .collect();
        annotations.insert(format!("karavel.dev/padding-{i:02}"), v);
        size += 930;
        i += 1;
    }
    let pod = core::Pod {
        metadata: Some(meta::ObjectMeta {
            name: Some("pod-0000000".into()),
            namespace: Some("default".into()),
            uid: Some("00000000-0000-4000-8000-000000000001".into()),
            labels: [
                ("app".to_string(), "busybox".to_string()),
                ("tier".to_string(), "tier-00".to_string()),
            ]
            .into_iter()
            .collect(),
            annotations,
            ..Default::default()
        }),
        spec: Some(core::PodSpec {
            node_name: Some(node.into()),
            scheduler_name: Some("default-scheduler".into()),
            containers: vec![core::Container {
                name: Some("busybox".into()),
                image: Some("gcr.io/google-containers/busybox".into()),
                command: vec!["sleep".into(), "99999".into()],
                ..Default::default()
            }],
            ..Default::default()
        }),
        status: Some(core::PodStatus {
            phase: Some("Running".into()),
            pod_ip: Some("10.0.0.1".into()),
            ..Default::default()
        }),
    };
    let bytes = pod.encode_to_vec();
    let find = |needle: &[u8]| {
        bytes
            .windows(needle.len())
            .position(|w| w == needle)
            .expect("template field")
    };
    Template {
        name_at: find(b"pod-0000000"),
        node_at: find(node.as_bytes()),
        tier_at: find(b"tier-00"),
        bytes,
    }
}

impl Template {
    pub(crate) fn pod(&self, i: usize, node: usize) -> Bytes {
        self.pod_with_tier(i, node, 0)
    }

    pub(crate) fn pod_with_tier(&self, i: usize, node: usize, tier: usize) -> Bytes {
        let mut b = self.bytes.clone();
        b[self.name_at..self.name_at + NAME_W].copy_from_slice(format!("pod-{i:07}").as_bytes());
        b[self.node_at..self.node_at + NODE_W]
            .copy_from_slice(format!("node-{node:05}").as_bytes());
        b[self.tier_at..self.tier_at + TIER_W]
            .copy_from_slice(format!("tier-{:02}", tier % 100).as_bytes());
        Bytes::from(b)
    }
}

fn rss_mib() -> f64 {
    let s = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    let pages: f64 = s
        .split_whitespace()
        .nth(1)
        .and_then(|x| x.parse().ok())
        .unwrap_or(0.0);
    pages * 4096.0 / (1 << 20) as f64
}

fn pct(v: &mut [u64], q: f64) -> u64 {
    if v.is_empty() {
        return 0;
    }
    v.sort_unstable();
    let rank = ((q * v.len() as f64).ceil() as usize).clamp(1, v.len());
    v[rank - 1]
}

pub fn run(a: StateArgs) {
    let (mut m, reader) = Machine::new(MachineOpts {
        arena: ArenaOpts {
            chunk_size: a.chunk_mib << 20,
            max_chunks: 1024,
            hugepages: a.hugepages,
            shared: false,
        },
        ring_capacity: 1 << 24,
        capacity: a.pods,
        first_index: 1,
    });
    let tpl = template(a.object_bytes, "node-00000");
    eprintln!("template pod: {} bytes", tpl.bytes.len());
    let ns: Arc<str> = Arc::from("default");
    let keys: Vec<Key> = (0..a.pods)
        .map(|i| Key {
            kind: KIND_POD,
            ns: ns.clone(),
            name: Arc::from(format!("pod-{i:07}")),
        })
        .collect();

    // Preload.
    let rss0 = rss_mib();
    let t = Instant::now();
    let mut ops = Vec::with_capacity(a.batch);
    let mut node_of: Vec<u32> = (0..a.pods).map(|i| (i % a.nodes) as u32).collect();
    for i in 0..a.pods {
        ops.push(Op::Put {
            key: keys[i].clone(),
            expected_rv: Some(0),
            bytes: tpl.pod(i, node_of[i] as usize),
        });
        if ops.len() == a.batch || i + 1 == a.pods {
            let r = m.apply(&ops);
            assert!(r.iter().all(Result::is_ok));
            ops.clear();
        }
    }
    let preload = t.elapsed();
    let rss1 = rss_mib();
    eprintln!(
        "preloaded {} pods in {:.2}s ({:.0}/s); rss {:.0} → {:.0} MiB; arena committed {} MiB",
        a.pods,
        preload.as_secs_f64(),
        a.pods as f64 / preload.as_secs_f64(),
        rss0,
        rss1,
        reader.arena.committed_bytes() >> 20
    );

    // Readers.
    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicU64::new(0));
    let scans = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();
    for r in 0..a.readers {
        let reader: Reader = reader.clone();
        let keys = keys.clone();
        let stop = stop.clone();
        let reads = reads.clone();
        let scans = scans.clone();
        let scan_every = a.scan_every;
        let nodes = a.nodes;
        let read_rate = a.read_rate;
        handles.push(std::thread::spawn(move || {
            let mut rng = fastrand::Rng::with_seed(r as u64 + 1);
            let mut last_scan = Instant::now();
            let mut last_node = Instant::now();
            let mut n = 0u64;
            // Pace in chunks of 256 gets so the sleep granularity is coarse.
            let chunk = Duration::from_secs_f64(if read_rate > 0 {
                256.0 / read_rate as f64
            } else {
                0.0
            });
            let mut next = Instant::now();
            while !stop.load(Relaxed) {
                if read_rate > 0 && n.is_multiple_of(256) {
                    let now = Instant::now();
                    if now < next {
                        std::thread::sleep(next - now);
                    }
                    next += chunk;
                }
                let k = &keys[rng.usize(..keys.len())];
                let ok = reader
                    .get(k, |b, rv| rv > 0 && !b.is_empty())
                    .unwrap_or(false);
                assert!(ok, "reader saw a missing or empty object");
                n += 1;
                if n.is_multiple_of(1024) {
                    reads.fetch_add(1024, Relaxed);
                }
                if last_node.elapsed() > Duration::from_millis(200) {
                    let _ = reader.pods_on_node(&format!("node-{:05}", rng.usize(..nodes)));
                    last_node = Instant::now();
                }
                if scan_every > 0 && last_scan.elapsed() > Duration::from_secs(scan_every) {
                    let mut total = 0usize;
                    reader.scan(|_, b, _| total += b.len());
                    scans.fetch_add(1, Relaxed);
                    last_scan = Instant::now();
                }
            }
        }));
    }
    // RSS sampler.
    let rss_samples = Arc::new(std::sync::Mutex::new(Vec::<(f64, f64)>::new()));
    {
        let stop = stop.clone();
        let samples = rss_samples.clone();
        let reader = reader.clone();
        let start = Instant::now();
        handles.push(std::thread::spawn(move || {
            while !stop.load(Relaxed) {
                samples
                    .lock()
                    .unwrap()
                    .push((start.elapsed().as_secs_f64(), rss_mib()));
                let s = &reader.stats;
                let st = &reader.arena.stats;
                if start.elapsed().as_secs().is_multiple_of(10) {
                    eprintln!(
                        "  {:>5.0}s rss {:.0} MiB applied={} conflicts={} allocs={} retired={} frees={} arena={} MiB",
                        start.elapsed().as_secs_f64(),
                        rss_mib(),
                        s.applied.load(Relaxed),
                        s.conflicts.load(Relaxed),
                        st.allocs.load(Relaxed),
                        st.retired.load(Relaxed),
                        st.frees.load(Relaxed),
                        reader.arena.committed_bytes() >> 20
                    );
                }
                std::thread::sleep(Duration::from_secs(1));
            }
        }));
    }

    // Updates.
    let mut rng = fastrand::Rng::with_seed(7);
    let mut apply_ns: Vec<u64> = Vec::new();
    let mut flip_ns: Vec<u64> = Vec::new();
    let mut per_op_ns: Vec<u64> = Vec::new();
    let applied0 = reader.stats.applied.load(Relaxed);
    let interval = if a.rate > 0 {
        Some(Duration::from_secs_f64(a.batch as f64 / a.rate as f64))
    } else {
        None
    };
    let start = Instant::now();
    let mut next = start;
    let mut conflicts = 0u64;
    while start.elapsed() < Duration::from_secs(a.secs) {
        if let Some(iv) = interval {
            let now = Instant::now();
            if now < next {
                std::thread::sleep(next - now);
            }
            next += iv;
        }
        ops.clear();
        for _ in 0..a.batch {
            let i = rng.usize(..a.pods);
            let rv = reader.rv(&keys[i]).unwrap_or(0);
            if rng.f64() < a.move_frac {
                node_of[i] = rng.usize(..a.nodes) as u32;
            }
            ops.push(Op::Put {
                key: keys[i].clone(),
                expected_rv: Some(rv),
                bytes: tpl.pod(i, node_of[i] as usize),
            });
        }
        let t = Instant::now();
        let r = m.apply(&ops);
        let ns = t.elapsed().as_nanos() as u64;
        conflicts += r.iter().filter(|x| x.is_err()).count() as u64;
        apply_ns.push(ns);
        per_op_ns.push(ns / a.batch as u64);
        flip_ns.push(reader.stats.last_flip_ns.load(Relaxed));
    }
    let elapsed = start.elapsed().as_secs_f64();
    stop.store(true, Relaxed);
    for h in handles {
        let _ = h.join();
    }
    let applied = reader.stats.applied.load(Relaxed) - applied0;
    let samples = rss_samples.lock().unwrap();
    let rss_start = samples.first().map(|s| s.1).unwrap_or(0.0);
    let rss_end = samples.last().map(|s| s.1).unwrap_or(0.0);
    let rss_max = samples.iter().map(|s| s.1).fold(0.0, f64::max);
    let st = &reader.arena.stats;

    println!();
    println!(
        "state machine: {} pods × {} B, batch {}, target {}/s, {} readers, {:.0}s",
        a.pods,
        tpl.bytes.len(),
        a.batch,
        a.rate,
        a.readers,
        elapsed
    );
    println!(
        "{:<40} {:>12}",
        "preload pods/s",
        format!("{:.0}", a.pods as f64 / preload.as_secs_f64())
    );
    println!(
        "{:<40} {:>12}",
        "updates applied/s",
        format!("{:.0}", applied as f64 / elapsed)
    );
    println!(
        "{:<40} {:>12}",
        "CAS conflicts (same key twice in a batch)", conflicts
    );
    println!(
        "{:<40} {:>12}",
        "apply µs per op p50/p99/max",
        format!(
            "{:.2}/{:.2}/{:.2}",
            pct(&mut per_op_ns, 0.5) as f64 / 1e3,
            pct(&mut per_op_ns, 0.99) as f64 / 1e3,
            pct(&mut per_op_ns, 1.0) as f64 / 1e3
        )
    );
    println!(
        "{:<40} {:>12}",
        "batch apply µs p50/p99",
        format!(
            "{:.0}/{:.0}",
            pct(&mut apply_ns, 0.5) as f64 / 1e3,
            pct(&mut apply_ns, 0.99) as f64 / 1e3
        )
    );
    println!(
        "{:<40} {:>12}",
        "flip µs p50/p99/max",
        format!(
            "{:.1}/{:.1}/{:.1}",
            pct(&mut flip_ns, 0.5) as f64 / 1e3,
            pct(&mut flip_ns, 0.99) as f64 / 1e3,
            pct(&mut flip_ns, 1.0) as f64 / 1e3
        )
    );
    let total = reader.stats.applied.load(Relaxed).max(1) as f64;
    let per = |v: &AtomicU64| format!("{:.2}", v.load(Relaxed) as f64 / total / 1e3);
    println!(
        "{:<40} {:>12}",
        "per-op µs: lookup",
        per(&reader.stats.lookup_ns)
    );
    println!(
        "{:<40} {:>12}",
        "per-op µs: partial decode",
        per(&reader.stats.decode_ns)
    );
    println!(
        "{:<40} {:>12}",
        "per-op µs: arena alloc+copy",
        per(&reader.stats.arena_ns)
    );
    println!(
        "{:<40} {:>12}",
        "per-op µs: id lookup",
        per(&reader.stats.derive_old_ns)
    );
    println!(
        "{:<40} {:>12}",
        "per-op µs: index append",
        per(&reader.stats.index_ns)
    );
    println!(
        "{:<40} {:>12}",
        "per-op µs:   of which primary map",
        per(&reader.stats.index_primary_ns)
    );
    println!(
        "{:<40} {:>12}",
        "per-op µs:   of which bitmaps",
        per(&reader.stats.index_secondary_ns)
    );
    println!(
        "{:<40} {:>12}",
        "per-op µs: ring+intern+retire",
        per(&reader.stats.ring_ns)
    );
    println!(
        "{:<40} {:>12}",
        "per-op µs: publish (flip) share",
        format!(
            "{:.2}",
            reader.stats.flip_ns_total.load(Relaxed) as f64 / total / 1e3
        )
    );
    println!(
        "{:<40} {:>12}",
        "reads/s (all readers)",
        format!("{:.0}", reads.load(Relaxed) as f64 / elapsed)
    );
    println!("{:<40} {:>12}", "full scans", scans.load(Relaxed));
    println!(
        "{:<40} {:>12}",
        "rss MiB after preload / start / end / max",
        format!("{rss1:.0} / {rss_start:.0} / {rss_end:.0} / {rss_max:.0}")
    );
    println!(
        "{:<40} {:>12}",
        "arena committed MiB",
        reader.arena.committed_bytes() >> 20
    );
    println!(
        "{:<40} {:>12}",
        "allocs / retired / freed",
        format!(
            "{} / {} / {}",
            st.allocs.load(Relaxed),
            st.retired.load(Relaxed),
            st.frees.load(Relaxed)
        )
    );
    println!(
        "{:<40} {:>12}",
        "free-list slots at end",
        m.arena().free_list_len()
    );
    println!(
        "{:<40} {:>12}",
        "pass: apply p50 < 5 µs",
        if pct(&mut per_op_ns, 0.5) < 5000 {
            "yes"
        } else {
            "NO"
        }
    );
    println!(
        "{:<40} {:>12}",
        "pass: flip p50 < 100 µs",
        if pct(&mut flip_ns, 0.5) < 100_000 {
            "yes"
        } else {
            "NO"
        }
    );
    println!(
        "{:<40} {:>12}",
        "pass: rss end within 5% of start",
        if rss_end <= rss_start * 1.05 {
            "yes"
        } else {
            "NO"
        }
    );
}
