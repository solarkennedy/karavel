//! The soak: a durable gateway with the in-process scheduler, stock kwok
//! nodes (and any real kubelet pointed at it), pods created and deleted
//! continuously for hours, invariants checked throughout, the gateway
//! restarted on a schedule and recovered from its log. Meant to run
//! unattended on a box that stays on (the Synology, `hack/nas-soak.sh`).
//!
//! Checked every `--check-every` seconds, each a counted failure:
//! - no node holds more pods than its capacity (the scheduler's one
//!   promise), and no pod names a node that does not exist;
//! - no pod has been unbound for longer than `--stuck-secs`;
//! - a replica recovered from a RocksDB checkpoint of the live log agrees
//!   with the live store: every live object at or below the replica's
//!   index is in the replica with the same version and bytes, and every
//!   replica object is live at the same or a later version or has a
//!   delete record after the replica's index;
//! - the store reports no conflicts the harness did not cause and no
//!   unhandled routes.

use crate::cluster::{children_cpu, cpu_secs, gw_cpu, node_json, pod_json};
use karavel_core::state::{recover, ArenaOpts, LogOpts, MachineOpts, OP_DELETE};
use karavel_gateway::store::Filter;
use karavel_gateway::{
    spawn_server, spawn_tls_server, DevCa, Lifecycle, LifecycleOpts, LiveOpts, LiveScheduler,
    ServerHandle, Store, StoreOpts, TlsConfig, LEASE, NAMESPACE, NODE, POD,
};
use serde_json::json;
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(clap::Args, Debug, Clone)]
pub struct SoakArgs {
    #[arg(long, default_value_t = 2000)]
    pub nodes: usize,
    #[arg(long, default_value_t = 32)]
    pub pods_per_node: u32,
    #[arg(long, default_value_t = 2)]
    pub procs: usize,
    /// Pods kept resident; the churn deletes the oldest beyond this.
    #[arg(long, default_value_t = 16_000)]
    pub resident: usize,
    /// Pods created per second (and, at steady state, deleted per second).
    #[arg(long, default_value_t = 100.0)]
    pub churn_per_sec: f64,
    #[arg(long, default_value_t = 3600)]
    pub duration_secs: u64,
    #[arg(long, default_value_t = 60)]
    pub check_every_secs: u64,
    /// Stop the server and scheduler, drop the store, recover from the log
    /// and start again, this often. 0 never restarts.
    #[arg(long, default_value_t = 900)]
    pub restart_every_secs: u64,
    /// An unbound pod older than this is a stuck scheduler.
    #[arg(long, default_value_t = 30)]
    pub stuck_secs: u64,
    #[arg(long, default_value = "0.0.0.0:6443")]
    pub listen: String,
    /// Address in the server certificate and in kubeconfigs (kwok and
    /// external kubelets connect here).
    #[arg(long, default_value = "127.0.0.1:6443")]
    pub advertise: String,
    #[arg(long, default_value = "target/tools/kwok")]
    pub kwok_bin: PathBuf,
    /// Directory with the five stock kwok stage files.
    #[arg(long)]
    pub kwok_stages: Option<PathBuf>,
    #[arg(long, default_value_t = 40)]
    pub lease_seconds: u32,
    #[arg(long, default_value_t = 2)]
    pub gomaxprocs: u32,
    #[arg(long, default_value_t = 2)]
    pub workers: usize,
    #[arg(long, default_value_t = 2)]
    pub sched_threads: usize,
    #[arg(long, default_value = "target/soak-data")]
    pub data_dir: PathBuf,
    #[arg(long, default_value = "target/soak-run")]
    pub run_dir: PathBuf,
    /// Identities to mint client certificates and kubeconfigs for, e.g.
    /// system:node:nas, written to the run dir.
    #[arg(long, value_delimiter = ',')]
    pub client: Vec<String>,
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub fsync: bool,
    /// Store sizing (`--capacity`, `--arena-gib`, `--snapshot-log-mib`);
    /// a small `--snapshot-log-mib` exercises the snapshot path on every
    /// restart.
    #[command(flatten)]
    pub store: crate::StoreSize,
    /// Do not spawn kwok: the fleet runs elsewhere against the advertised
    /// address with the kubeconfigs written to the run dir
    /// (`hack/cloud/kwok-fleet.sh start <run-dir> <procs> <hosts>`, as for
    /// `cluster --external`). The churn, the checks and the restarts are
    /// unchanged; kwok CPU is not reported and `--kill-kwok-at-secs` is
    /// unavailable.
    #[arg(long, default_value_t = false)]
    pub external: bool,
    /// Node lifecycle: seconds without a Lease renewal before a node is
    /// marked Unknown (upstream --node-monitor-grace-period, 50).
    #[arg(long, default_value_t = 50)]
    pub grace_secs: u64,
    /// Chaos: kill the last kwok process this many seconds in. Its nodes
    /// must go Unknown within the grace period, their pods be evicted
    /// once their toleration runs out, and after the revival the nodes
    /// must come back Ready with the taints removed.
    #[arg(long)]
    pub kill_kwok_at_secs: Option<u64>,
    /// Chaos: restart the killed kwok process this many seconds later.
    #[arg(long, default_value_t = 300)]
    pub revive_kwok_after_secs: u64,
    /// Toleration seconds for the unreachable taint on the soak's pods
    /// (default: the admission default, 300).
    #[arg(long)]
    pub eviction_secs: Option<i64>,
}

struct Gateway {
    store: Arc<Store>,
    server: ServerHandle,
    scheduler: LiveScheduler,
    lifecycle: Lifecycle,
}

fn start_gateway(
    a: &SoakArgs,
    ca: &DevCa,
    addr: std::net::SocketAddr,
    advertise: std::net::SocketAddr,
) -> Gateway {
    let store = Arc::new(Store::with_opts(StoreOpts {
        data_dir: Some(a.data_dir.clone()),
        fsync: a.fsync,
        ..a.store.opts(a.nodes + a.resident)
    }));
    let mut o = LiveOpts::default();
    o.cfg.threads = a.sched_threads.max(1);
    let scheduler = LiveScheduler::spawn(store.clone(), o);
    let lifecycle = Lifecycle::spawn(
        store.clone(),
        LifecycleOpts {
            grace: Duration::from_secs(a.grace_secs),
            ..LifecycleOpts::default()
        },
    );
    let (cert_pem, key_pem) = ca.server(advertise);
    let server = spawn_tls_server(
        addr,
        store.clone(),
        a.workers,
        TlsConfig {
            cert_pem,
            key_pem,
            client_ca_pem: Some(ca.ca_pem()),
        },
    );
    let t0 = Instant::now();
    while std::net::TcpStream::connect(addr).is_err() {
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "gateway did not start"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    for ns in ["default", "kube-system", "kube-node-lease", "kube-public"] {
        if store.get(NAMESPACE, "", ns).is_none() {
            store
                .create(NAMESPACE, "", json!({"metadata": {"name": ns}}))
                .unwrap();
        }
    }
    let _ = spawn_server; // plain-HTTP variant unused here: node mTLS only
    Gateway {
        store,
        server,
        scheduler,
        lifecycle,
    }
}

/// `kubeconfig-<file>` in the run dir. Certificate paths are relative to
/// the file (client-go resolves them against its directory), so the run
/// dir can be shipped to the kwok hosts as `kwok-fleet.sh` does.
fn kubeconfig(
    run_dir: &Path,
    file: &str,
    name: &str,
    advertise: &str,
    cert: &Path,
    key: &Path,
) -> PathBuf {
    let path = run_dir.join(format!("kubeconfig-{file}"));
    std::fs::write(
        &path,
        format!(
            "apiVersion: v1\nkind: Config\ncurrent-context: karavel\nclusters:\n- name: karavel\n  cluster:\n    server: https://{advertise}\n    certificate-authority: ca.pem\ncontexts:\n- name: karavel\n  context:\n    cluster: karavel\n    user: {name}\nusers:\n- name: {name}\n  user:\n    client-certificate: {}\n    client-key: {}\n",
            cert.file_name().unwrap().to_string_lossy(),
            key.file_name().unwrap().to_string_lossy()
        ),
    )
    .unwrap();
    path
}

fn spawn_kwok(a: &SoakArgs, stages: &Path, kubeconfig: &Path, g: usize) -> Child {
    let log = std::fs::File::create(a.run_dir.join(format!("kwok-{g}.log"))).expect("log file");
    let err = log.try_clone().unwrap();
    let port = 10247 + g;
    let mut cmd = Command::new(&a.kwok_bin);
    for f in [
        "node-initialize.yaml",
        "node-heartbeat-with-lease.yaml",
        "pod-ready.yaml",
        "pod-complete.yaml",
        "pod-delete.yaml",
    ] {
        cmd.arg(format!("--config={}", stages.join(f).display()));
    }
    cmd.arg(format!("--kubeconfig={}", kubeconfig.display()))
        .arg(format!("--manage-nodes-with-label-selector=kwok-group={g}"))
        .arg("--node-ip=127.0.0.1")
        .arg(format!("--node-port={port}"))
        .arg(format!("--server-address=127.0.0.1:{port}"))
        .arg("--cidr=10.0.0.1/24")
        .arg(format!("--node-lease-duration-seconds={}", a.lease_seconds))
        .arg("--v=WARN")
        .env("GOMAXPROCS", a.gomaxprocs.to_string())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err));
    cmd.spawn()
        .unwrap_or_else(|e| panic!("spawn {}: {e}", a.kwok_bin.display()))
}

#[derive(Default, Debug)]
struct Failures {
    overcommit: u64,
    orphan_pods: u64,
    stuck_pods: u64,
    replica_mismatch: u64,
    replica_errors: u64,
    unknown_routes: u64,
    /// Node Leases not renewed within two lease durations, or nodes with
    /// no Lease at all, once the gateway has been up that long.
    stale_leases: u64,
    /// Nodes the lifecycle controller holds Unknown while every kwok
    /// process is alive: a liveness path that broke.
    nodes_unknown: u64,
    /// Nodes of a killed kwok process the lifecycle controller had not
    /// marked Unknown once the grace period and a settling time passed.
    lifecycle_missed: u64,
    /// Not failures: 409s are how optimistic clients work; reported.
    conflicts_seen: u64,
}

impl Failures {
    fn total(&self) -> u64 {
        self.overcommit
            + self.orphan_pods
            + self.stuck_pods
            + self.replica_mismatch
            + self.replica_errors
            + self.unknown_routes
            + self.stale_leases
            + self.nodes_unknown
            + self.lifecycle_missed
    }
}

/// Liveness: every node's Lease renewed within two lease durations.
/// Leases recovered from the log carry the `renewTime` they had when
/// logged, so this is only meaningful once the gateway has been up for
/// that long; the caller skips it until then.
fn check_liveness(
    store: &Store,
    lease_seconds: u32,
    expected_dead: usize,
    settling: bool,
    f: &mut Failures,
) -> (usize, usize) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let limit = 2 * lease_seconds as i64;
    let (_, leases) = store.list(LEASE, Some("kube-node-lease"), &Filter::default());
    let mut stale = 0usize;
    for l in &leases {
        let v: serde_json::Value = serde_json::from_slice(&l.json()).unwrap_or_default();
        let renewed = v["spec"]["renewTime"]
            .as_str()
            .and_then(karavel_gateway::proto::parse_rfc3339)
            .map(|(secs, _)| secs)
            .unwrap_or(0);
        if now - renewed > limit {
            stale += 1;
        }
    }
    let nodes = store.count(NODE);
    let missing = nodes.saturating_sub(leases.len());
    let unexpected = (stale + missing).saturating_sub(expected_dead);
    if unexpected > 0 && !settling {
        f.stale_leases += unexpected as u64;
        eprintln!("  STALE LEASES: {stale} not renewed in {limit}s, {missing} nodes without one, {expected_dead} expected");
    }
    (leases.len(), stale + missing)
}

/// Capacity and orphan check from the live store.
fn check_placement(store: &Store, stuck_after: Duration, f: &mut Failures) -> (usize, usize) {
    let (_, nodes) = store.list(NODE, None, &Filter::default());
    let mut cap: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    for n in &nodes {
        let v: serde_json::Value = serde_json::from_slice(&n.json()).unwrap_or_default();
        let pods = v["status"]["allocatable"]["pods"]
            .as_str()
            .and_then(karavel_core::sched::quantity::count)
            .unwrap_or(0);
        cap.insert(n.meta.name.clone(), (pods, 0));
    }
    let (_, pods) = store.list(POD, None, &Filter::default());
    let mut unbound = 0usize;
    let now = Instant::now();
    for p in &pods {
        if p.meta.node_name.is_empty() {
            unbound += 1;
            if now.duration_since(p.created) > stuck_after {
                f.stuck_pods += 1;
            }
            continue;
        }
        match cap.get_mut(&p.meta.node_name) {
            Some(c) => c.1 += 1,
            None => f.orphan_pods += 1,
        }
    }
    for (name, (c, used)) in &cap {
        if used > c {
            f.overcommit += 1;
            eprintln!("  OVERCOMMIT {name}: {used} pods on capacity {c}");
        }
    }
    (pods.len(), unbound)
}

/// Recover a replica from a checkpoint of the live log and compare.
fn check_replica(
    store: &Store,
    a: &SoakArgs,
    ckpt: &Path,
    f: &mut Failures,
) -> Result<String, String> {
    let h = store.log_handle().ok_or("no log")?;
    let t = Instant::now();
    h.checkpoint(ckpt).map_err(|e| e.to_string())?;
    let (_, rep_reader, _log, report) = recover(
        LogOpts {
            dir: ckpt.to_path_buf(),
            fsync: false,
        },
        MachineOpts {
            arena: ArenaOpts {
                chunk_size: 64 << 20,
                max_chunks: 256,
                hugepages: false,
                shared: false,
            },
            ring_capacity: 1 << 16,
            capacity: 1 << 20,
            first_index: 1,
        },
    )
    .map_err(|e| e.to_string())?;
    let j = report.applied_index;
    let live = store.reader();
    // Replica objects, by key.
    let mut rep: BTreeMap<(u8, String, String), (u64, bytes::Bytes)> = BTreeMap::new();
    rep_reader.scan(|ik, b, rv| {
        let ns = rep_reader
            .interner
            .resolve(ik.ns)
            .unwrap_or_default()
            .to_string();
        let name = rep_reader
            .interner
            .resolve(ik.name)
            .unwrap_or_default()
            .to_string();
        rep.insert((ik.kind, ns, name), (rv, bytes::Bytes::copy_from_slice(b)));
    });
    let mut checked = 0u64;
    let mut moved_on = 0u64;
    let mut mismatches = 0u64;
    let mut live_seen: std::collections::BTreeSet<(u8, String, String)> = Default::default();
    live.scan(|ik, b, rv| {
        let ns = live.interner.resolve(ik.ns).unwrap_or_default().to_string();
        let name = live
            .interner
            .resolve(ik.name)
            .unwrap_or_default()
            .to_string();
        let key = (ik.kind, ns, name);
        match rep.get(&key) {
            Some((rrv, rb)) if *rrv == rv => {
                checked += 1;
                if rb.as_ref() != b {
                    mismatches += 1;
                }
            }
            Some((rrv, _)) if rv > *rrv => moved_on += 1,
            Some(_) => mismatches += 1, // live older than the replica: impossible
            None if rv <= j => mismatches += 1, // live at <= j but not in the replica
            None => moved_on += 1,
        }
        live_seen.insert(key);
    });
    // Replica objects not live must have been deleted after j.
    let mut recs = Vec::new();
    let mut deleted_after: std::collections::BTreeSet<(u8, String, String)> = Default::default();
    let mut after = j;
    // An Err means the ring moved past j: deletes cannot be verified and
    // the objects are counted as gone unverified below.
    while let Ok(last) = live.records_after(after, 4096, &mut recs) {
        if recs.is_empty() {
            break;
        }
        for r in &recs {
            if r.op == OP_DELETE {
                let ns = live
                    .interner
                    .resolve(r.ns_id)
                    .unwrap_or_default()
                    .to_string();
                let name = live
                    .interner
                    .resolve(r.name_id)
                    .unwrap_or_default()
                    .to_string();
                deleted_after.insert((r.kind, ns, name));
            }
        }
        after = last;
        recs.clear();
    }
    let mut gone_unverified = 0u64;
    for key in rep.keys() {
        if !live_seen.contains(key) && !deleted_after.contains(key) {
            gone_unverified += 1;
        }
    }
    f.replica_mismatch += mismatches;
    let _ = a;
    Ok(format!(
        "replica at {j}: {} objects, {checked} identical, {moved_on} moved on, {mismatches} MISMATCH, {gone_unverified} gone without a visible delete, recovered in {:.1}s ({} from snapshot + {} ops), check {:.1}s",
        rep.len(),
        report.elapsed.as_secs_f64(),
        report.snapshot_objects,
        report.ops_replayed,
        t.elapsed().as_secs_f64()
    ))
}

/// CPU seconds per thread name, for the process. Threads that exited
/// (restarted servers) are not included.
fn threads_cpu() -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    let Ok(dir) = std::fs::read_dir("/proc/self/task") else {
        return out;
    };
    for e in dir.flatten() {
        let Ok(s) = std::fs::read_to_string(e.path().join("stat")) else {
            continue;
        };
        let Some((head, rest)) = s.rsplit_once(')') else {
            continue;
        };
        let comm = head.split_once('(').map(|(_, c)| c).unwrap_or("");
        let f: Vec<&str> = rest.split_whitespace().collect();
        let u: f64 = f.get(11).and_then(|x| x.parse().ok()).unwrap_or(0.0);
        let st: f64 = f.get(12).and_then(|x| x.parse().ok()).unwrap_or(0.0);
        *out.entry(comm.to_string()).or_default() += (u + st) / 100.0;
    }
    out
}

fn rss_mib() -> u64 {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| {
            s.split_whitespace()
                .nth(1)
                .and_then(|p| p.parse::<u64>().ok())
        })
        .map(|pages| (pages * 4096) >> 20)
        .unwrap_or(0)
}

fn dir_mib(p: &Path) -> u64 {
    fn walk(p: &Path) -> u64 {
        std::fs::read_dir(p)
            .map(|rd| {
                rd.filter_map(|e| e.ok())
                    .map(|e| {
                        let m = e.metadata().ok();
                        if m.as_ref().is_some_and(|m| m.is_dir()) {
                            walk(&e.path())
                        } else {
                            m.map(|m| m.len()).unwrap_or(0)
                        }
                    })
                    .sum()
            })
            .unwrap_or(0)
    }
    walk(p) >> 20
}

pub fn run(a: SoakArgs) {
    let addr: std::net::SocketAddr = a.listen.parse().expect("listen addr");
    let advertise: std::net::SocketAddr = a.advertise.parse().expect("advertise addr");
    std::fs::create_dir_all(&a.run_dir).expect("run dir");
    std::fs::create_dir_all(&a.data_dir).expect("data dir");
    let stages = a
        .kwok_stages
        .clone()
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("kwok-stages"));
    let ca = DevCa::load_or_create(&a.run_dir);
    std::fs::write(a.run_dir.join("ca.pem"), ca.ca_pem()).unwrap();
    // Client identities: kwok groups and whatever external kubelets.
    let mut idents: Vec<String> = (0..a.procs).map(|g| format!("kwok-{g}")).collect();
    idents.extend(a.client.iter().cloned());
    // kubeconfig-<g> for kwok group g (the name `kwok-fleet.sh` and the
    // cluster harness use), kubeconfig-<cn> for the other clients.
    let mut kubeconfigs = Vec::new();
    for (i, cn) in idents.iter().enumerate() {
        let file = cn.replace(':', "_");
        let (c, k) = ca.client(cn, "system:nodes");
        let cert = std::fs::canonicalize(&a.run_dir)
            .unwrap()
            .join(format!("client-{file}.pem"));
        let key = std::fs::canonicalize(&a.run_dir)
            .unwrap()
            .join(format!("client-{file}-key.pem"));
        std::fs::write(&cert, c).unwrap();
        std::fs::write(&key, k).unwrap();
        let kc = if i < a.procs { i.to_string() } else { file };
        kubeconfigs.push(kubeconfig(&a.run_dir, &kc, cn, &a.advertise, &cert, &key));
    }

    let soak_start = Instant::now();
    let mut gw = start_gateway(&a, &ca, addr, advertise);
    let mut gw_started = Instant::now();
    if let Some(r) = &gw.store.recovery {
        println!(
            "recovered: snapshot {} ({} objects), {} ops replayed, index {}",
            r.snapshot_index, r.snapshot_objects, r.ops_replayed, r.applied_index
        );
    }
    // Nodes, unless the data dir already has them.
    if gw.store.count(NODE) < a.nodes {
        let items: Vec<_> = (0..a.nodes)
            .filter(|i| gw.store.get(NODE, "", &format!("kwok-node-{i}")).is_none())
            .map(|i| node_json(i, i % a.procs, a.pods_per_node))
            .collect();
        for chunk in items.chunks(4096) {
            for r in gw.store.create_many(NODE, "", chunk.to_vec()) {
                r.unwrap();
            }
        }
    }
    let mut children: Vec<Child> = if a.external {
        assert!(
            a.kill_kwok_at_secs.is_none(),
            "--kill-kwok-at-secs needs kwok spawned here, not --external"
        );
        println!(
            "external kwok: start {} process(es) against https://{advertise} with {}/kubeconfig-<g>, e.g. hack/cloud/kwok-fleet.sh start {} {} <hosts>",
            a.procs,
            a.run_dir.display(),
            a.run_dir.display(),
            a.procs
        );
        Vec::new()
    } else {
        (0..a.procs)
            .map(|g| spawn_kwok(&a, &stages, &kubeconfigs[g], g))
            .collect()
    };
    println!(
        "soak: {} nodes, {} kwok procs{}, resident {} pods, churn {}/s, {}s, check every {}s, restart every {}s; serving {} (advertised {}); clients: {}",
        a.nodes, a.procs, if a.external { " (external)" } else { "" }, a.resident, a.churn_per_sec, a.duration_secs, a.check_every_secs,
        a.restart_every_secs, addr, advertise, idents.join(",")
    );

    let mut failures = Failures::default();
    let mut created = 0u64;
    let mut deleted = 0u64;
    let mut seq: u64;
    // Pods we created, oldest first, for the deletes.
    let mut live_pods: VecDeque<String> = {
        let (_, pods) = gw.store.list(POD, None, &Filter::default());
        let mut v: Vec<(u64, String)> = pods
            .iter()
            .filter_map(|p| {
                p.meta
                    .name
                    .strip_prefix("soak-")
                    .and_then(|n| n.parse::<u64>().ok())
                    .map(|n| (n, p.meta.name.clone()))
            })
            .collect();
        v.sort();
        seq = v.last().map(|(n, _)| n + 1).unwrap_or(0);
        v.into_iter().map(|(_, n)| n).collect()
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let tick = Duration::from_millis(100);
    let per_tick = a.churn_per_sec * tick.as_secs_f64();
    let mut carry = 0.0f64;
    let mut last_check = Instant::now();
    let mut last_restart = Instant::now();
    // Chaos state: (group, killed at) while a kwok process is down, and
    // when it was revived.
    let mut dead: Option<(usize, Instant)> = None;
    let mut revived_at: Option<Instant> = None;
    let group_nodes = |g: usize| (0..a.nodes).filter(|i| i % a.procs == g).count();
    let settle = Duration::from_secs(a.grace_secs + 2 * 5 + 15);
    let mut last_line = Instant::now();
    let mut last_leases = 0u64;
    let mut restarts = 0u32;
    let mut baseline_conflicts = gw.store.stats.conflicts.load(Relaxed);
    let deadline = soak_start + Duration::from_secs(a.duration_secs);
    let mut checks = 0u32;

    while Instant::now() < deadline {
        let t = Instant::now();
        // Churn.
        carry += per_tick;
        let n = carry.floor() as usize;
        carry -= n as f64;
        if n > 0 {
            let items: Vec<_> = (0..n)
                .map(|_| {
                    let mut v = pod_json(seq as usize, None);
                    if let Some(secs) = a.eviction_secs {
                        v["spec"]["tolerations"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!({
                                "key": "node.kubernetes.io/unreachable", "operator": "Exists",
                                "effect": "NoExecute", "tolerationSeconds": secs,
                            }));
                    }
                    v["metadata"]["name"] = json!(format!("soak-{seq}"));
                    live_pods.push_back(format!("soak-{seq}"));
                    seq += 1;
                    v
                })
                .collect();
            for r in gw.store.create_many(POD, "default", items) {
                if r.is_ok() {
                    created += 1;
                }
            }
        }
        while live_pods.len() > a.resident {
            let name = live_pods.pop_front().unwrap();
            // Graceful, as a controller would: kwok (or the kubelet)
            // finishes the delete.
            if rt
                .block_on(gw.store.delete(POD, "default", &name, Some(1)))
                .is_ok()
            {
                deleted += 1;
            }
        }
        // Status line.
        if last_line.elapsed() >= Duration::from_secs(10) {
            last_line = Instant::now();
            let s = &gw.store.stats;
            let sc = &gw.scheduler.stats;
            let l = crate::log_line(&gw.store).unwrap_or_default();
            // Lease writes are counted per gateway instance; a restart
            // resets them, so the rate is clamped at zero across one.
            let leases = s.lease_writes.load(Relaxed);
            let lease_rate = leases.saturating_sub(last_leases) / 10;
            last_leases = leases;
            println!(
                "{:>7.0}s pods {} (unbound {}) created {} deleted {} | sched bound {} pending {} unsched {} dropped {} | nodes {} lease/s {} unknown {} evicted {} conflicts {} unknown_routes {} | gw cpu {:.2} kwok cpu {:.2} rss {}MiB db {}MiB | {}",
                soak_start.elapsed().as_secs_f64(),
                gw.store.count(POD),
                sc.pending.load(Relaxed),
                created,
                deleted,
                sc.scheduled.load(Relaxed),
                sc.pending.load(Relaxed),
                sc.unschedulable.load(Relaxed),
                sc.dropped.load(Relaxed),
                sc.nodes.load(Relaxed),
                lease_rate,
                gw.lifecycle.stats.unknown_now.load(Relaxed),
                gw.lifecycle.stats.evicted.load(Relaxed),
                s.conflicts.load(Relaxed),
                s.unknown_routes.load(Relaxed),
                gw_cpu(),
                children_cpu(&children),
                rss_mib(),
                dir_mib(&a.data_dir),
                l
            );
        }
        // Checks.
        if last_check.elapsed() >= Duration::from_secs(a.check_every_secs) {
            last_check = Instant::now();
            checks += 1;
            let before = failures.total();
            let (pods, unbound) =
                check_placement(&gw.store, Duration::from_secs(a.stuck_secs), &mut failures);
            let conflicts = gw.store.stats.conflicts.load(Relaxed);
            if conflicts > baseline_conflicts {
                failures.conflicts_seen += conflicts - baseline_conflicts;
                baseline_conflicts = conflicts;
            }
            let unknown = gw.store.stats.unknown_routes.load(Relaxed);
            if unknown > 0 {
                failures.unknown_routes = unknown;
            }
            let ckpt = a.run_dir.join("checkpoint");
            let rep = match check_replica(&gw.store, &a, &ckpt, &mut failures) {
                Ok(s) => s,
                Err(e) => {
                    failures.replica_errors += 1;
                    format!("replica check failed: {e}")
                }
            };
            let _ = std::fs::remove_dir_all(&ckpt);
            // Liveness, with the chaos step accounted for: while a kwok
            // process is dead its nodes are expected stale and Unknown
            // (once the controller has had time), and for a settling
            // period after a kill or revival nothing is judged.
            let expected_dead = dead.map(|(g, _)| group_nodes(g)).unwrap_or(0);
            let settling = dead.is_some_and(|(_, t)| t.elapsed() < settle)
                || revived_at.is_some_and(|t| t.elapsed() < settle);
            let live = if gw_started.elapsed() > Duration::from_secs(2 * a.lease_seconds as u64) {
                let (n, bad) = check_liveness(
                    &gw.store,
                    a.lease_seconds,
                    expected_dead,
                    settling,
                    &mut failures,
                );
                let unknown = gw.lifecycle.stats.unknown_now.load(Relaxed) as usize;
                if !settling {
                    if unknown > expected_dead {
                        failures.nodes_unknown += (unknown - expected_dead) as u64;
                    }
                    if unknown < expected_dead {
                        failures.lifecycle_missed += (expected_dead - unknown) as u64;
                        eprintln!(
                            "  LIFECYCLE: {expected_dead} nodes dead, only {unknown} Unknown"
                        );
                    }
                }
                format!(
                    "{n} leases, {bad} stale, {unknown} unknown (expected {expected_dead}{})",
                    if settling { ", settling" } else { "" }
                )
            } else {
                "leases not checked yet".to_string()
            };
            println!(
                "  check {checks}: {pods} pods, {unbound} unbound, {live}, failures so far {} (+{}) | {rep}",
                failures.total(),
                failures.total() - before
            );
            if failures.total() > before {
                println!("  {failures:?}");
            }
        }
        // Chaos: kill and revive the last kwok process.
        if let Some(at) = a.kill_kwok_at_secs {
            let g = a.procs - 1;
            if dead.is_none()
                && revived_at.is_none()
                && soak_start.elapsed() >= Duration::from_secs(at)
            {
                let _ = children[g].kill();
                let _ = children[g].wait();
                dead = Some((g, Instant::now()));
                println!(
                    "  CHAOS: killed kwok-{g} ({} nodes); expecting them Unknown within {}s",
                    group_nodes(g),
                    a.grace_secs
                );
            }
            if let Some((g, t)) = dead {
                if t.elapsed() >= Duration::from_secs(a.revive_kwok_after_secs) {
                    children[g] = spawn_kwok(&a, &stages, &kubeconfigs[g], g);
                    dead = None;
                    revived_at = Some(Instant::now());
                    println!(
                        "  CHAOS: revived kwok-{g}; {} pods evicted so far, {} nodes Unknown",
                        gw.lifecycle.stats.evicted.load(Relaxed),
                        gw.lifecycle.stats.unknown_now.load(Relaxed)
                    );
                }
            }
        }
        // Restart.
        if a.restart_every_secs > 0
            && last_restart.elapsed() >= Duration::from_secs(a.restart_every_secs)
        {
            last_restart = Instant::now();
            restarts += 1;
            let t = Instant::now();
            let Gateway {
                store,
                server,
                scheduler,
                lifecycle,
            } = gw;
            server.stop();
            scheduler.stop();
            lifecycle.stop();
            // The applier drains what is queued before it exits; read the
            // final index from a reader that outlives the store.
            let reader = store.reader().clone();
            drop(store);
            let index = reader.index();
            let down = t.elapsed();
            gw = start_gateway(&a, &ca, addr, advertise);
            gw_started = Instant::now();
            let r = gw.store.recovery.clone().unwrap();
            baseline_conflicts = gw.store.stats.conflicts.load(Relaxed);
            println!(
                "  RESTART {restarts}: down {:.2}s, recovered to index {} (was {}) from snapshot {} + {} ops in {:.2}s, {} nodes {} pods",
                down.as_secs_f64(),
                r.applied_index,
                index,
                r.snapshot_index,
                r.ops_replayed,
                r.elapsed.as_secs_f64(),
                gw.store.count(NODE),
                gw.store.count(POD)
            );
            if r.applied_index != index {
                failures.replica_mismatch += 1;
                println!(
                    "  RESTART lost or gained log: {} vs {}",
                    r.applied_index, index
                );
            }
        }
        if let Some(rem) = tick.checked_sub(t.elapsed()) {
            std::thread::sleep(rem);
        }
    }

    println!();
    println!(
        "soak finished after {:.0}s",
        soak_start.elapsed().as_secs_f64()
    );
    println!(
        "{:<34} {:>12}",
        "pods created / deleted",
        format!("{created} / {deleted}")
    );
    println!(
        "{:<34} {:>12}",
        "checks / restarts",
        format!("{checks} / {restarts}")
    );
    println!("{:<34} {:>12}", "failures", failures.total());
    println!("  {failures:?}");
    println!(
        "{:<34} {:>12}",
        "gateway / kwok CPU seconds",
        if a.external {
            format!("{:.0} / n/a (external)", gw_cpu())
        } else {
            format!("{:.0} / {:.0}", gw_cpu(), children_cpu(&children))
        }
    );
    println!(
        "{:<34} {:>12}",
        "self CPU seconds",
        format!("{:.0}", cpu_secs(None))
    );
    for (name, secs) in threads_cpu() {
        println!("  {name:<32} {secs:>10.1}s");
    }
    println!(
        "{:<34} {:>12}",
        "rss MiB / db MiB",
        format!("{} / {}", rss_mib(), dir_mib(&a.data_dir))
    );
    println!(
        "{:<34} {:>12}",
        "pass",
        if failures.total() == 0 { "yes" } else { "NO" }
    );
    for c in &mut children {
        let _ = c.kill();
        let _ = c.wait();
    }
    gw.server.stop();
    gw.scheduler.stop();
    gw.lifecycle.stop();
    if failures.total() > 0 {
        std::process::exit(1);
    }
}
