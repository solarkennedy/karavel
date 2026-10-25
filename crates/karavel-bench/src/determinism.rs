//! Phase 0 measurement 5: determinism across replicas (ARCHITECTURE.md
//! §11). Two state machines are fed the same log of operations with
//! different batch boundaries and different reader timing (so arena
//! offsets, free-list order and epoch retirement all differ), and their
//! published state is diffed after every window: every object's key,
//! version and bytes, the node and label sets, the interner tables, and
//! the per-operation results. Any divergence is something that leaked
//! into `apply()` that is not the log.
//!
//! A third replica, C, is durable: it writes every batch to a log on
//! disk before applying it, and at every comparison it is dropped and
//! rebuilt from disk, from the log alone or from a snapshot taken just
//! before the crash plus the log above it. Its state must equal A's too.

use crate::state::{template, Template};
use bytes::Bytes;
use karavel_core::state::{
    recover, snapshot, ApplyError, ArenaOpts, Entry, IKey, Key, Log, LogOpts, Machine, MachineOpts,
    Op, Reader, KIND_POD,
};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(clap::Args, Debug)]
pub struct DeterminismArgs {
    #[arg(long, default_value_t = 100_000)]
    pub pods: usize,
    #[arg(long, default_value_t = 2000)]
    pub nodes: usize,
    #[arg(long, default_value_t = 2000)]
    pub object_bytes: usize,
    /// Operations after the preload.
    #[arg(long, default_value_t = 2_000_000)]
    pub ops: usize,
    /// Operations between full comparisons of the two replicas.
    #[arg(long, default_value_t = 250_000)]
    pub check_every: usize,
    /// Largest batch replica A takes; each batch is a random size up to it.
    #[arg(long, default_value_t = 64)]
    pub batch_a: usize,
    #[arg(long, default_value_t = 1500)]
    pub batch_b: usize,
    #[arg(long, default_value_t = 0.05)]
    pub move_frac: f64,
    /// Fraction of operations that delete (and later re-create) a pod.
    #[arg(long, default_value_t = 0.02)]
    pub delete_frac: f64,
    /// Fraction of operations proposed with a stale version, so both
    /// replicas must reject them identically.
    #[arg(long, default_value_t = 0.02)]
    pub conflict_frac: f64,
    #[arg(long, default_value_t = 11)]
    pub seed: u64,
    #[arg(long, default_value_t = 64)]
    pub chunk_mib: usize,
    /// Largest batch the durable replica C takes.
    #[arg(long, default_value_t = 400)]
    pub batch_c: usize,
    /// Where replica C keeps its log and snapshots (wiped at start).
    #[arg(long, default_value = "target/determinism-c")]
    pub data_dir: PathBuf,
    /// fsync C's log per batch. Durability costs time and changes no
    /// result, so the default is off here.
    #[arg(long, default_value_t = false)]
    pub fsync: bool,
}

fn machine_opts(a: &DeterminismArgs) -> MachineOpts {
    MachineOpts {
        arena: ArenaOpts {
            chunk_size: a.chunk_mib << 20,
            max_chunks: 1024,
            hugepages: false,
        },
        ring_capacity: 1 << 20,
        capacity: a.pods + 1024,
        first_index: 1,
    }
}

fn machine(a: &DeterminismArgs) -> (Machine, Reader) {
    Machine::new(machine_opts(a))
}

fn log_opts(a: &DeterminismArgs) -> LogOpts {
    LogOpts {
        dir: a.data_dir.clone(),
        segment_bytes: 64 << 20,
        fsync: a.fsync,
    }
}

/// Replica C: a machine behind a log on disk.
struct Durable {
    m: Machine,
    r: Reader,
    log: Log,
}

impl Durable {
    fn open(a: &DeterminismArgs) -> (Durable, karavel_core::state::RecoveryReport) {
        let (m, r, log, rep) = recover(log_opts(a), machine_opts(a)).expect("recover C");
        (Durable { m, r, log }, rep)
    }

    fn feed(
        &mut self,
        ops: &[Op],
        max: usize,
        rng: &mut fastrand::Rng,
    ) -> Vec<Result<u64, ApplyError>> {
        let mut out = Vec::with_capacity(ops.len());
        let mut i = 0;
        while i < ops.len() {
            let n = rng.usize(1..=max).min(ops.len() - i);
            self.log
                .append(self.m.applied_index() + 1, &ops[i..i + n])
                .expect("append C");
            out.extend(self.m.apply(&ops[i..i + n]));
            i += n;
        }
        out
    }
}

/// Everything a replica publishes, in a comparable form: strings instead
/// of interned ids, bytes instead of offsets.
#[derive(PartialEq, Eq)]
struct State {
    index: u64,
    objects: BTreeMap<(u8, String, String), (u64, Bytes)>,
    by_node: BTreeMap<String, Vec<String>>,
    by_label: BTreeMap<String, Vec<String>>,
    interner: Vec<String>,
}

fn capture(r: &Reader, nodes: usize, tiers: usize) -> State {
    let _g = r.pin();
    let resolve = |id: u32| {
        r.interner
            .resolve(id)
            .map(|s| s.to_string())
            .unwrap_or_default()
    };
    let mut objects = BTreeMap::new();
    let mut by_id: BTreeMap<u32, String> = BTreeMap::new();
    let index = r.scan_entries(|ik: IKey, e: Entry| {
        let name = resolve(ik.name);
        let bytes = r.copy(&e).expect("pinned entry readable");
        by_id.insert(e.id, name.clone());
        objects.insert((ik.kind, resolve(ik.ns), name), (e.rv, bytes));
    });
    let names = |ids: Vec<u32>| -> Vec<String> {
        let mut v: Vec<String> = ids
            .into_iter()
            .map(|id| {
                let e = r.by_id(id).expect("set member has an entry");
                let _ = e;
                by_id.get(&id).cloned().unwrap_or_default()
            })
            .collect();
        v.sort();
        v
    };
    let mut by_node = BTreeMap::new();
    for n in 0..nodes {
        let node = format!("node-{n:05}");
        let members = names(r.pods_on_node(&node));
        if !members.is_empty() {
            by_node.insert(node, members);
        }
    }
    let mut by_label = BTreeMap::new();
    for t in 0..tiers {
        let kv = format!("tier=tier-{t:02}");
        let members = names(r.ids_with_label(&kv));
        if !members.is_empty() {
            by_label.insert(kv, members);
        }
    }
    let mut interner = Vec::new();
    let mut id = 0u32;
    while let Some(s) = r.interner.resolve(id) {
        interner.push(s.to_string());
        id += 1;
    }
    State {
        index,
        objects,
        by_node,
        by_label,
        interner,
    }
}

/// `interner`: whether the interner tables must match id for id. They do
/// between replicas fed the same log from empty; a replica rebuilt from a
/// snapshot interns in scan order and never saw deleted objects' names,
/// and nothing published depends on the ids.
fn diff(a: &State, b: &State, interner: bool) -> Vec<String> {
    let mut out = Vec::new();
    if a.index != b.index {
        out.push(format!("index {} vs {}", a.index, b.index));
    }
    if interner && a.interner != b.interner {
        let first = a
            .interner
            .iter()
            .zip(&b.interner)
            .position(|(x, y)| x != y)
            .unwrap_or(a.interner.len().min(b.interner.len()));
        out.push(format!(
            "interner differs at id {first}: {:?} vs {:?} (len {} vs {})",
            a.interner.get(first),
            b.interner.get(first),
            a.interner.len(),
            b.interner.len()
        ));
    }
    for (k, va) in &a.objects {
        match b.objects.get(k) {
            None => out.push(format!("object {k:?} missing in B")),
            Some(vb) if va != vb => out.push(format!(
                "object {k:?}: rv {} vs {}, bytes equal {}",
                va.0,
                vb.0,
                va.1 == vb.1
            )),
            _ => {}
        }
    }
    for k in b.objects.keys() {
        if !a.objects.contains_key(k) {
            out.push(format!("object {k:?} missing in A"));
        }
    }
    if a.by_node != b.by_node {
        out.push("node sets differ".into());
    }
    if a.by_label != b.by_label {
        out.push("label sets differ".into());
    }
    out
}

/// A reader with its own timing per replica: random gets, scans that hold
/// a pin for a while, so the two arenas retire and reuse slots on
/// different schedules.
fn spawn_reader(
    r: Reader,
    keys: Arc<Vec<Key>>,
    seed: u64,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<u64> {
    std::thread::spawn(move || {
        let mut rng = fastrand::Rng::with_seed(seed);
        let mut n = 0u64;
        while !stop.load(Relaxed) {
            for _ in 0..rng.usize(1..64) {
                let k = &keys[rng.usize(..keys.len())];
                n += r.get(k, |b, _| b.len() as u64).unwrap_or(0);
            }
            if rng.f64() < 0.05 {
                let g = r.pin();
                let mut total = 0usize;
                r.scan(|_, b, _| total += b.len());
                std::thread::sleep(Duration::from_micros(rng.u64(0..2000)));
                drop(g);
                n += total as u64;
            }
            std::thread::sleep(Duration::from_micros(rng.u64(0..200)));
        }
        n
    })
}

pub fn run(a: DeterminismArgs) {
    let tiers = 4usize;
    let (mut ma, ra) = machine(&a);
    let (mut mb, rb) = machine(&a);
    let _ = std::fs::remove_dir_all(&a.data_dir);
    let (mut c, _) = Durable::open(&a);
    let tpl: Template = template(a.object_bytes, "node-00000");
    let ns: Arc<str> = Arc::from("default");
    let keys: Arc<Vec<Key>> = Arc::new(
        (0..a.pods)
            .map(|i| Key {
                kind: KIND_POD,
                ns: ns.clone(),
                name: Arc::from(format!("pod-{i:07}")),
            })
            .collect(),
    );
    let mut rng = fastrand::Rng::with_seed(a.seed);
    let mut node_of: Vec<u32> = (0..a.pods).map(|_| rng.u32(0..a.nodes as u32)).collect();
    let mut tier_of: Vec<u8> = (0..a.pods).map(|_| rng.u8(0..tiers as u8)).collect();
    let mut alive: Vec<bool> = vec![true; a.pods];

    // Preload both from one op list, in different batch sizes.
    let t0 = Instant::now();
    let preload: Vec<Op> = (0..a.pods)
        .map(|i| Op::Put {
            key: keys[i].clone(),
            expected_rv: Some(0),
            bytes: tpl.pod_with_tier(i, node_of[i] as usize, tier_of[i] as usize),
        })
        .collect();
    let feed = |m: &mut Machine,
                ops: &[Op],
                max: usize,
                rng: &mut fastrand::Rng|
     -> Vec<Result<u64, ApplyError>> {
        let mut out = Vec::with_capacity(ops.len());
        let mut i = 0;
        while i < ops.len() {
            let n = rng.usize(1..=max).min(ops.len() - i);
            out.extend(m.apply(&ops[i..i + n]));
            i += n;
        }
        out
    };
    let mut rng_a = fastrand::Rng::with_seed(a.seed ^ 0xa);
    let mut rng_b = fastrand::Rng::with_seed(a.seed ^ 0xb);
    let mut rng_c = fastrand::Rng::with_seed(a.seed ^ 0xc);
    let res_a = feed(&mut ma, &preload, a.batch_a, &mut rng_a);
    let res_b = feed(&mut mb, &preload, a.batch_b, &mut rng_b);
    assert_eq!(res_a, res_b, "preload results differ");
    let res_c = c.feed(&preload, a.batch_c, &mut rng_c);
    assert_eq!(res_a, res_c, "preload results differ on C");
    drop(preload);
    eprintln!(
        "preloaded {} pods into three replicas in {:.1}s (A: {} batches, B: {} batches, C: {} batches logged)",
        a.pods,
        t0.elapsed().as_secs_f64(),
        ra.stats.batches.load(Relaxed),
        rb.stats.batches.load(Relaxed),
        c.r.stats.batches.load(Relaxed)
    );

    let stop = Arc::new(AtomicBool::new(false));
    let reader_a = spawn_reader(ra.clone(), keys.clone(), 101, stop.clone());
    let reader_b = spawn_reader(rb.clone(), keys.clone(), 202, stop.clone());

    let mut done = 0usize;
    let mut checks = 0usize;
    let mut divergences = 0usize;
    let mut recoveries_from_snapshot = 0usize;
    let mut ops_replayed = 0u64;
    let mut recovery_secs = 0f64;
    let mut snapshot_secs = 0f64;
    let mut log_bytes = 0u64;
    let mut conflicts_expected = 0usize;
    let mut window: Vec<Op> = Vec::with_capacity(a.check_every);
    let run_start = Instant::now();
    while done < a.ops {
        window.clear();
        let n = a.check_every.min(a.ops - done);
        // Propose against replica A's view, as a leader would; the op list
        // (including its deliberate conflicts) is the log both replicas get.
        for _ in 0..n {
            let i = rng.usize(..a.pods);
            let r = rng.f64();
            if !alive[i] {
                alive[i] = true;
                window.push(Op::Put {
                    key: keys[i].clone(),
                    expected_rv: Some(0),
                    bytes: tpl.pod_with_tier(i, node_of[i] as usize, tier_of[i] as usize),
                });
                continue;
            }
            let cur = ra.rv(&keys[i]);
            // Earlier ops in this window may have changed the version the
            // reader sees; use the last version we proposed instead.
            let expected = cur.unwrap_or(0);
            if r < a.delete_frac {
                alive[i] = false;
                window.push(Op::Delete {
                    key: keys[i].clone(),
                    expected_rv: None,
                });
            } else if r < a.delete_frac + a.conflict_frac {
                conflicts_expected += 1;
                // A version that can never be current, so the applier
                // must reject it on both replicas.
                window.push(Op::Put {
                    key: keys[i].clone(),
                    expected_rv: Some(expected + 1_000_000_000),
                    bytes: tpl.pod_with_tier(i, node_of[i] as usize, tier_of[i] as usize),
                });
            } else {
                if rng.f64() < a.move_frac {
                    node_of[i] = rng.u32(0..a.nodes as u32);
                    tier_of[i] = rng.u8(0..tiers as u8);
                }
                window.push(Op::Put {
                    key: keys[i].clone(),
                    expected_rv: None,
                    bytes: tpl.pod_with_tier(i, node_of[i] as usize, tier_of[i] as usize),
                });
            }
        }
        let res_a = feed(&mut ma, &window, a.batch_a, &mut rng_a);
        let res_b = feed(&mut mb, &window, a.batch_b, &mut rng_b);
        let res_c = c.feed(&window, a.batch_c, &mut rng_c);
        done += n;
        checks += 1;
        let mut problems = Vec::new();
        for (name, res) in [("B", &res_b), ("C", &res_c)] {
            if &res_a != res {
                let first = res_a
                    .iter()
                    .zip(res.iter())
                    .position(|(x, y)| x != y)
                    .unwrap_or(0);
                problems.push(format!(
                    "results differ at op {first}: A {:?} vs {name} {:?}",
                    res_a[first], res[first]
                ));
            }
        }
        // Crash C: every other time, snapshot first so recovery is a
        // snapshot plus the log above it rather than the log alone.
        let snapped = if checks % 2 == 1 {
            let t = Instant::now();
            let sr = snapshot(&a.data_dir, &c.r).expect("snapshot C");
            snapshot_secs += t.elapsed().as_secs_f64();
            assert_eq!(sr.index, c.m.applied_index());
            true
        } else {
            false
        };
        log_bytes += c.log.stats.bytes.load(Relaxed);
        drop(c);
        let (c2, rep) = Durable::open(&a);
        c = c2;
        recovery_secs += rep.elapsed.as_secs_f64();
        ops_replayed += rep.ops_replayed;
        if rep.snapshot_index > 0 {
            recoveries_from_snapshot += 1;
        }
        let sa = capture(&ra, a.nodes, tiers);
        let sb = capture(&rb, a.nodes, tiers);
        let sc = capture(&c.r, a.nodes, tiers);
        problems.extend(diff(&sa, &sb, true));
        problems.extend(diff(&sa, &sc, false).into_iter().map(|p| format!("C: {p}")));
        let rejected = res_a.iter().filter(|r| r.is_err()).count();
        eprintln!(
            "  {:>9} ops  index {}  objects {}  rejected {}  batches A/B {}/{}  C rebuilt from {} + {} ops in {:.2}s  check {}",
            done,
            sa.index,
            sa.objects.len(),
            rejected,
            ra.stats.batches.load(Relaxed),
            rb.stats.batches.load(Relaxed),
            if snapped {
                format!("a new snapshot at {}", rep.snapshot_index)
            } else if rep.snapshot_index > 0 {
                format!("the snapshot at {}", rep.snapshot_index)
            } else {
                "nothing".to_string()
            },
            rep.ops_replayed,
            rep.elapsed.as_secs_f64(),
            if problems.is_empty() {
                "equal"
            } else {
                "DIVERGED"
            }
        );
        if !problems.is_empty() {
            divergences += 1;
            for p in problems.iter().take(10) {
                eprintln!("    {p}");
            }
        }
    }
    stop.store(true, Relaxed);
    let reads_a = reader_a.join().unwrap();
    let reads_b = reader_b.join().unwrap();
    let secs = run_start.elapsed().as_secs_f64();
    println!();
    println!("determinism: three replicas, one log (C durable, rebuilt from disk at every check)");
    println!(
        "{:<40} {:>12}",
        "pods / nodes",
        format!("{} / {}", a.pods, a.nodes)
    );
    println!("{:<40} {:>12}", "operations after preload", a.ops);
    println!(
        "{:<40} {:>12}",
        "batch size A / B (max)",
        format!("{} / {}", a.batch_a, a.batch_b)
    );
    println!(
        "{:<40} {:>12}",
        "batches A / B",
        format!(
            "{} / {}",
            ra.stats.batches.load(Relaxed),
            rb.stats.batches.load(Relaxed)
        )
    );
    println!(
        "{:<40} {:>12}",
        "rejected (deliberate stale versions)",
        format!(
            "{} / {}",
            ra.stats.conflicts.load(Relaxed),
            conflicts_expected
        )
    );
    println!(
        "{:<40} {:>12}",
        "arena bytes A / B (MiB)",
        format!(
            "{} / {}",
            ra.arena.committed_bytes() >> 20,
            rb.arena.committed_bytes() >> 20
        )
    );
    println!(
        "{:<40} {:>12}",
        "reader bytes A / B (GiB)",
        format!("{:.1} / {:.1}", reads_a as f64 / 1e9, reads_b as f64 / 1e9)
    );
    println!("{:<40} {:>12}", "full comparisons", checks);
    println!(
        "{:<40} {:>12}",
        "C rebuilds (with a snapshot / log only)",
        format!(
            "{} / {}",
            recoveries_from_snapshot,
            checks - recoveries_from_snapshot
        )
    );
    println!("{:<40} {:>12}", "C ops replayed in total", ops_replayed);
    println!(
        "{:<40} {:>12}",
        "C log bytes (MiB) / fsync",
        format!(
            "{} / {}",
            (log_bytes + c.log.stats.bytes.load(Relaxed)) >> 20,
            a.fsync
        )
    );
    println!(
        "{:<40} {:>12}",
        "C recovery / snapshot time (s)",
        format!("{recovery_secs:.1} / {snapshot_secs:.1}")
    );
    println!("{:<40} {:>12}", "divergences", divergences);
    println!("{:<40} {:>12.1}", "wall seconds", secs);
    if divergences > 0 {
        std::process::exit(1);
    }
}
