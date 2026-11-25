//! The cluster harness (Phase 0 measurement 3): the Karavel gateway with a
//! fleet of nodes simulated by stock `kwok`.
//!
//! Nothing here stands in for kwok or for a kubelet; the only thing that
//! simulates a node is the unmodified kwok binary, started by this harness
//! or (`--external`) by `hack/cloud/kwok-fleet.sh` on other hosts. The
//! harness is the control plane plus the measurement.
//!
//! Runs the gateway in-process, creates nodes from the k8s-1M template
//! directly in its store (standing in for the north door), spawns stock
//! `kwok` controllers against it exactly as k8s-1M did (one process per
//! `kwok-group` label), waits for every node to report Ready, measures the
//! Lease renewal rate, then binds pods to nodes and measures how fast kwok
//! reports them Running. See the k8s-1M write-up (https://bchess.github.io/k8s-1m/).
//!
//! Each kwok process gets the stock stages vendored in `kwok-stages/`
//! (`hack/vendor-kwok-stages.sh`): kwok <= v0.6.0 embedded them as its
//! defaults, kwok >= v0.7.0 exits without stages on the command line.

use crate::sampler::{Sampler, Summary};
use karavel_gateway::{
    spawn_server, spawn_tls_server, DevCa, Lifecycle, LifecycleOpts, LiveOpts, LiveScheduler,
    Store, StoreOpts, TlsConfig, NAMESPACE, NODE, POD,
};
use serde_json::json;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(clap::Args, Debug)]
pub struct ClusterArgs {
    #[arg(long, default_value_t = 1000)]
    pub nodes: usize,
    /// Pods to bind after all nodes are Ready. Default: one per node.
    #[arg(long)]
    pub pods: Option<usize>,
    /// Node `status.capacity.pods` (k8s-1M used 32).
    #[arg(long, default_value_t = 32)]
    pub pods_per_node: u32,
    /// kwok controller processes; node i goes to group i % procs.
    #[arg(long, default_value_t = 1)]
    pub procs: usize,
    #[arg(long, default_value = "kwok")]
    pub kwok_bin: PathBuf,
    #[arg(long, default_value = "127.0.0.1:6443")]
    pub listen: String,
    /// kwok --node-lease-duration-seconds; renew interval is a quarter of it.
    #[arg(long, default_value_t = 40)]
    pub lease_seconds: u32,
    /// Seconds to measure the heartbeat rate once all nodes are Ready.
    #[arg(long, default_value_t = 30)]
    pub heartbeat_secs: u64,
    /// Gateway tokio worker threads.
    #[arg(long, default_value_t = 4)]
    pub workers: usize,
    /// Logs and kubeconfig go here (default target/cluster-run).
    #[arg(long)]
    pub run_dir: Option<PathBuf>,
    /// Durable mode: log and snapshots here (recovered on start).
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    /// fsync every batch before acknowledging it (durable mode).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub fsync: bool,
    /// Create pods unbound and let the in-process scheduler place them,
    /// instead of the harness writing `spec.nodeName` itself.
    #[arg(long, default_value_t = false)]
    pub scheduler: bool,
    /// Scheduler proposer threads (with --scheduler).
    #[arg(long, default_value_t = 2)]
    pub sched_threads: usize,
    /// Threads the harness creates nodes and pods on. One thread encodes
    /// about 18k pods/s, which is below what the gateway absorbs, so the
    /// pod rate would otherwise measure the harness.
    #[arg(long, default_value_t = 4)]
    pub create_threads: usize,
    #[arg(long, default_value_t = 600)]
    pub timeout_secs: u64,
    /// GOMAXPROCS for each kwok process (k8s-1M used 4).
    #[arg(long)]
    pub gomaxprocs: Option<u32>,
    /// kwok -v level: DEBUG, INFO, WARN, ERROR.
    #[arg(long, default_value = "WARN")]
    pub kwok_v: String,
    /// Give every kwok process the same credential, so the gateway cannot
    /// route Lease renewals to their holder and fans them out to all.
    #[arg(long, default_value_t = false)]
    pub shared_identity: bool,
    /// Serve HTTPS with a dev CA and give each kwok process a client
    /// certificate (CN kwok-N), the way kubelet authenticates.
    #[arg(long, default_value_t = false)]
    pub tls: bool,
    /// Leave the gateway and kwok running at the end for inspection.
    #[arg(long, default_value_t = false)]
    pub keep: bool,
    /// Do not spawn kwok: the kwok fleet runs elsewhere against the
    /// advertised address with the kubeconfigs written to the run dir
    /// (`hack/cloud/kwok-fleet.sh`). The harness still creates the nodes,
    /// waits for them, and measures; kwok CPU is then not reported.
    #[arg(long, default_value_t = false)]
    pub external: bool,
    /// Address in the server certificate and the kubeconfigs when kwok
    /// connects from other hosts (default: the listen address).
    #[arg(long)]
    pub advertise: Option<String>,
    #[command(flatten)]
    pub store: crate::StoreSize,
}

/// Create `n` objects of kind `k` in 4096-object batches spread over
/// `threads` threads (chunk c goes to thread c % threads), so the JSON
/// building and the proto encoding run in parallel and the applier sees
/// several batches in flight; its own ordering is unchanged. Panics on the
/// first failed create, as the sequential loop did.
fn create_parallel(
    store: &Store,
    k: usize,
    ns: &str,
    n: usize,
    threads: usize,
    make: impl Fn(usize) -> serde_json::Value + Sync,
) {
    let threads = threads.max(1);
    let chunks: Vec<(usize, usize)> = (0..n)
        .step_by(4096)
        .map(|lo| (lo, (lo + 4096).min(n)))
        .collect();
    std::thread::scope(|sc| {
        for t in 0..threads {
            let chunks = &chunks;
            let make = &make;
            sc.spawn(move || {
                for &(lo, hi) in chunks.iter().skip(t).step_by(threads) {
                    let items = (lo..hi).map(make).collect();
                    for r in store.create_many(k, ns, items) {
                        r.unwrap();
                    }
                }
            });
        }
    });
}

pub(crate) fn node_json(i: usize, group: usize, pods_per_node: u32) -> serde_json::Value {
    let name = format!("kwok-node-{i}");
    json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {
            "name": name,
            "annotations": {"node.alpha.kubernetes.io/ttl": "300", "kwok.x-k8s.io/node": "fake"},
            "labels": {
                "kubernetes.io/arch": "amd64", "kubernetes.io/os": "linux",
                "kubernetes.io/hostname": name, "kubernetes.io/role": "agent",
                "beta.kubernetes.io/arch": "amd64", "beta.kubernetes.io/os": "linux",
                "node-role.kubernetes.io/agent": "", "type": "kwok",
                "kwok-group": group.to_string(),
            },
        },
        "spec": {"taints": [{"key": "kwok.x-k8s.io/node", "value": "fake", "effect": "NoSchedule"}]},
        "status": {
            "capacity": {"cpu": "32", "memory": "256Gi", "pods": pods_per_node.to_string()},
            "allocatable": {"cpu": "32", "memory": "256Gi", "pods": pods_per_node.to_string()},
            "nodeInfo": {"architecture": "amd64", "operatingSystem": "linux",
                         "kubeletVersion": "fake", "kubeProxyVersion": "fake"},
            "phase": "Running",
        },
    })
}

pub(crate) fn pod_json(i: usize, node: Option<&str>) -> serde_json::Value {
    let mut v = json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": format!("res-{i}"), "namespace": "default", "labels": {"app": "busybox"}},
        "spec": {
            "schedulerName": "default-scheduler",
            "terminationGracePeriodSeconds": 1,
            "tolerations": [
                {"key": "kwok.x-k8s.io/node", "operator": "Exists", "effect": "NoSchedule"},
                {"key": "node.kubernetes.io/not-ready", "operator": "Exists", "effect": "NoSchedule"},
                {"key": "node.kubernetes.io/not-ready", "operator": "Exists", "effect": "NoExecute"},
            ],
            "containers": [{"name": "busybox", "image": "gcr.io/google-containers/busybox",
                            "command": ["sleep", "99999"]}],
        },
    });
    if let Some(n) = node {
        v["spec"]["nodeName"] = json!(n);
    }
    v
}

/// User+system CPU seconds of a process from /proc/<pid>/stat.
pub(crate) fn cpu_secs(pid: Option<u32>) -> f64 {
    let path = match pid {
        Some(p) => format!("/proc/{p}/stat"),
        None => "/proc/self/stat".to_string(),
    };
    let Ok(s) = std::fs::read_to_string(path) else {
        return 0.0;
    };
    // Fields after the parenthesised comm: utime is field 14, stime 15 (1-based).
    let Some(rest) = s.rsplit_once(')').map(|(_, r)| r) else {
        return 0.0;
    };
    let f: Vec<&str> = rest.split_whitespace().collect();
    let utime: f64 = f.get(11).and_then(|x| x.parse().ok()).unwrap_or(0.0);
    let stime: f64 = f.get(12).and_then(|x| x.parse().ok()).unwrap_or(0.0);
    (utime + stime) / 100.0
}

pub(crate) fn gw_cpu() -> f64 {
    crate::leaseflood::threads_cpu_secs("gw-worker")
}

pub(crate) fn children_cpu(children: &[Child]) -> f64 {
    children.iter().map(|c| cpu_secs(Some(c.id()))).sum()
}

fn percentiles(samples: &mut [u32]) -> Option<(u32, u32, u32, u32)> {
    if samples.is_empty() {
        return None;
    }
    samples.sort_unstable();
    let pct = |q: f64| {
        let rank = ((q * samples.len() as f64).ceil() as usize).clamp(1, samples.len());
        samples[rank - 1]
    };
    Some((pct(0.5), pct(0.9), pct(0.99), *samples.last().unwrap()))
}

fn wait_for(
    store: &Store,
    what: &str,
    target: u64,
    get: impl Fn(&Store) -> u64,
    timeout: Duration,
) -> Result<Duration, String> {
    let start = Instant::now();
    let mut last_print = Instant::now();
    loop {
        let n = get(store);
        if n >= target {
            return Ok(start.elapsed());
        }
        if start.elapsed() > timeout {
            return Err(format!(
                "timeout: {n}/{target} {what} after {:?}",
                start.elapsed()
            ));
        }
        if last_print.elapsed() >= Duration::from_secs(2) {
            eprintln!(
                "  {:>7.1}s {what}: {n}/{target}  requests={} lists={} watches={} watch_events={} lease_writes={} conflicts={}",
                start.elapsed().as_secs_f64(),
                store.stats.requests.load(Relaxed),
                store.stats.lists.load(Relaxed),
                store.stats.watches.load(Relaxed),
                store.stats.watch_events.load(Relaxed),
                store.stats.lease_writes.load(Relaxed),
                store.stats.conflicts.load(Relaxed),
            );
            last_print = Instant::now();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn spawn_kwok(
    a: &ClusterArgs,
    run_dir: &std::path::Path,
    kubeconfig: &std::path::Path,
    g: usize,
) -> Child {
    let log = std::fs::File::create(run_dir.join(format!("kwok-{g}.log"))).expect("log file");
    let err = log.try_clone().unwrap();
    let port = 10247 + g;
    let stages = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("kwok-stages");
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
        .arg(format!("--v={}", a.kwok_v))
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err));
    if let Some(p) = a.gomaxprocs {
        cmd.env("GOMAXPROCS", p.to_string());
    }
    cmd.spawn()
        .unwrap_or_else(|e| panic!("spawn {}: {e}", a.kwok_bin.display()))
}

pub fn run(a: ClusterArgs) {
    let addr: std::net::SocketAddr = a.listen.parse().expect("listen addr");
    let objects = a.nodes + a.pods.unwrap_or(a.nodes) + 1024;
    let store = Arc::new(Store::with_opts(StoreOpts {
        data_dir: a.data_dir.clone(),
        fsync: a.fsync,
        ..a.store.opts(objects)
    }));
    let run_dir = a
        .run_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("target/cluster-run"));
    std::fs::create_dir_all(&run_dir).expect("run dir");
    let scheduler = a.scheduler.then(|| {
        let mut o = LiveOpts::default();
        o.cfg.threads = a.sched_threads.max(1);
        LiveScheduler::spawn(store.clone(), o)
    });
    let _lifecycle = a
        .scheduler
        .then(|| Lifecycle::spawn(store.clone(), LifecycleOpts::default()));
    let ca = DevCa::new();
    let scheme = if a.tls { "https" } else { "http" };
    let advertise: std::net::SocketAddr = a
        .advertise
        .as_deref()
        .unwrap_or(&a.listen)
        .parse()
        .expect("advertise addr");
    let _server = if a.tls {
        let (cert_pem, key_pem) = ca.server(advertise);
        std::fs::write(run_dir.join("ca.pem"), ca.ca_pem()).unwrap();
        spawn_tls_server(
            addr,
            store.clone(),
            a.workers,
            TlsConfig {
                cert_pem,
                key_pem,
                client_ca_pem: Some(ca.ca_pem()),
            },
        )
    } else {
        spawn_server(addr, store.clone(), a.workers)
    };
    let t0 = Instant::now();
    while std::net::TcpStream::connect(addr).is_err() {
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "gateway did not start"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    for ns in ["default", "kube-system", "kube-node-lease"] {
        store
            .create(NAMESPACE, "", json!({"metadata": {"name": ns}}))
            .unwrap();
    }

    let run_dir = a
        .run_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("target/cluster-run"));
    std::fs::create_dir_all(&run_dir).expect("run dir");
    let kubeconfig = |g: usize| run_dir.join(format!("kubeconfig-{g}"));
    for g in 0..a.procs {
        let ident = if a.shared_identity {
            "kwok".to_string()
        } else {
            format!("kwok-{g}")
        };
        // Paths are relative to the kubeconfig, so the run dir can be
        // shipped to kwok hosts as it is.
        let user = if a.tls {
            let (c, k) = ca.client(&ident, "system:nodes");
            std::fs::write(run_dir.join(format!("client-{g}.pem")), c).unwrap();
            std::fs::write(run_dir.join(format!("client-{g}-key.pem")), k).unwrap();
            format!("    client-certificate: client-{g}.pem\n    client-key: client-{g}-key.pem\n")
        } else {
            format!("    as: {ident}\n")
        };
        let cluster = if a.tls {
            format!("    server: https://{advertise}\n    certificate-authority: ca.pem\n")
        } else {
            format!("    server: http://{advertise}\n")
        };
        std::fs::write(
            kubeconfig(g),
            format!(
                "apiVersion: v1\nkind: Config\ncurrent-context: karavel\nclusters:\n- name: karavel\n  cluster:\n{cluster}contexts:\n- name: karavel\n  context:\n    cluster: karavel\n    user: karavel\nusers:\n- name: karavel\n  user:\n{user}"
            ),
        )
        .expect("kubeconfig");
    }

    let t = Instant::now();
    create_parallel(&store, NODE, "", a.nodes, a.create_threads, |i| {
        node_json(i, i % a.procs, a.pods_per_node)
    });
    let node_create = t.elapsed();
    eprintln!(
        "created {} nodes in {:.2}s ({:.0}/s); gateway on {scheme}://{addr}; kubeconfig {}",
        a.nodes,
        node_create.as_secs_f64(),
        a.nodes as f64 / node_create.as_secs_f64(),
        kubeconfig(0).display()
    );

    let mut children: Vec<Child> = if a.external {
        eprintln!(
            "external kwok: start {} process(es) against https://{advertise} with {}/kubeconfig-<g>, e.g. hack/cloud/kwok-fleet.sh start {} {} <hosts>",
            a.procs,
            run_dir.display(),
            run_dir.display(),
            a.procs
        );
        Vec::new()
    } else {
        (0..a.procs)
            .map(|g| spawn_kwok(&a, &run_dir, &kubeconfig(g), g))
            .collect()
    };
    if !a.external {
        eprintln!(
            "spawned {} kwok process(es): {} --node-lease-duration-seconds={}",
            a.procs,
            a.kwok_bin.display(),
            a.lease_seconds
        );
    }

    let timeout = Duration::from_secs(a.timeout_secs);
    let ready = wait_for(
        &store,
        "nodes Ready",
        a.nodes as u64,
        |s| s.stats.nodes_ready.load(Relaxed),
        timeout,
    );
    let ready_time = match ready {
        Ok(d) => d,
        Err(e) => {
            eprintln!("{e}");
            dump(&store);
            kill(&mut children);
            std::process::exit(1);
        }
    };
    let node_lat = percentiles(&mut store.stats.node_ready_latency_us.lock().unwrap().clone());

    // Heartbeats: kwok renews every lease_seconds/4 (+4% jitter), so the
    // expected rate is nodes / (lease_seconds/4 * 1.02).
    let l0 = store.stats.lease_writes.load(Relaxed);
    let r0 = store.stats.requests.load(Relaxed);
    let w0 = store.stats.watch_events.load(Relaxed);
    let g0 = gw_cpu();
    let k0 = children_cpu(&children);
    let hb_start = Instant::now();
    eprintln!(
        "all {} nodes Ready after {:.2}s; measuring heartbeats for {}s",
        a.nodes,
        ready_time.as_secs_f64(),
        a.heartbeat_secs
    );
    std::thread::sleep(Duration::from_secs(a.heartbeat_secs));
    let hb_secs = hb_start.elapsed().as_secs_f64();
    let lease_rate = (store.stats.lease_writes.load(Relaxed) - l0) as f64 / hb_secs;
    let req_rate = (store.stats.requests.load(Relaxed) - r0) as f64 / hb_secs;
    let wev_rate = (store.stats.watch_events.load(Relaxed) - w0) as f64 / hb_secs;
    let expected = a.nodes as f64 / (a.lease_seconds as f64 / 4.0 * 1.02);
    let hb_reqs = (store.stats.requests.load(Relaxed) - r0).max(1) as f64;
    let gw_us_per_req = (gw_cpu() - g0) * 1e6 / hb_reqs;
    let kwok_us_per_req = (children_cpu(&children) - k0) * 1e6 / hb_reqs;
    let gw_cores_hb = (gw_cpu() - g0) / hb_secs;
    let kwok_cores_hb = (children_cpu(&children) - k0) / hb_secs;

    // Pods.
    let pods = a.pods.unwrap_or(a.nodes);
    let cap = a.nodes * a.pods_per_node as usize;
    assert!(pods <= cap, "{pods} pods exceed capacity {cap}");
    let p0 = store.stats.pods_running.load(Relaxed);
    let g1 = gw_cpu();
    let k1 = children_cpu(&children);
    let counter = store.clone();
    let sampler = Sampler::start(move || counter.stats.pods_running.load(Relaxed));
    let t = Instant::now();
    create_parallel(&store, POD, "default", pods, a.create_threads, |i| {
        let node = format!("kwok-node-{}", i % a.nodes);
        pod_json(i, (!a.scheduler).then_some(node.as_str()))
    });
    let pod_create = t.elapsed();
    let running = wait_for(
        &store,
        "pods Running",
        p0 + pods as u64,
        |s| s.stats.pods_running.load(Relaxed),
        timeout,
    );
    let pod_wall = t.elapsed();
    let samples = sampler.stop();
    let summary = Summary::from_samples(&samples);
    let gw_us_per_pod = (gw_cpu() - g1) * 1e6 / pods.max(1) as f64;
    let kwok_us_per_pod = (children_cpu(&children) - k1) * 1e6 / pods.max(1) as f64;
    let pod_lat = percentiles(&mut store.stats.pod_running_latency_us.lock().unwrap().clone());
    if running.is_err() {
        let (_, items) = store.list(POD, None, &Default::default());
        for o in items.iter().filter(|o| !o.meta.ready).take(10) {
            eprintln!(
                "  not Running: {}/{} rv {} node {:?}",
                o.meta.namespace, o.meta.name, o.rv, o.meta.node_name
            );
        }
    }

    println!();
    println!(
        "kwok against karavel-gateway: {} nodes, {} kwok proc(s), lease {}s{}",
        a.nodes,
        a.procs,
        a.lease_seconds,
        if a.data_dir.is_some() {
            if a.fsync {
                ", durable (fsync per batch)"
            } else {
                ", logged without fsync"
            }
        } else {
            ", in memory"
        }
    );
    if let Some(l) = crate::log_line(&store) {
        println!("{l}");
    }
    println!(
        "{:<34} {:>12}",
        "node create (store, /s)",
        format!("{:.0}", a.nodes as f64 / node_create.as_secs_f64())
    );
    println!(
        "{:<34} {:>12}",
        "nodes Ready after (s)",
        format!("{:.2}", ready_time.as_secs_f64())
    );
    if let Some((p50, p90, p99, max)) = node_lat {
        println!(
            "{:<34} {:>12}",
            "node create→Ready p50/p90/p99/max (ms)",
            format!(
                "{:.0}/{:.0}/{:.0}/{:.0}",
                p50 as f64 / 1e3,
                p90 as f64 / 1e3,
                p99 as f64 / 1e3,
                max as f64 / 1e3
            )
        );
    }
    println!(
        "{:<34} {:>12}",
        "lease writes/s measured",
        format!("{lease_rate:.1}")
    );
    println!(
        "{:<34} {:>12}",
        "lease writes/s expected",
        format!("{expected:.1}")
    );
    println!(
        "{:<34} {:>12}",
        "requests/s during heartbeat window",
        format!("{req_rate:.1}")
    );
    println!(
        "{:<34} {:>12}",
        "watch events/s during window",
        format!("{wev_rate:.1}")
    );
    println!(
        "{:<34} {:>12}",
        "gateway CPU µs per request (window)",
        format!("{gw_us_per_req:.0}")
    );
    println!(
        "{:<34} {:>12}",
        "kwok CPU µs per request (window)",
        if a.external {
            "n/a (external)".to_string()
        } else {
            format!("{kwok_us_per_req:.0}")
        }
    );
    println!(
        "{:<34} {:>12}",
        "gateway / kwok cores (window)",
        if a.external {
            format!("{gw_cores_hb:.2} / n/a")
        } else {
            format!("{gw_cores_hb:.2} / {kwok_cores_hb:.2}")
        }
    );
    println!(
        "{:<34} {:>12}",
        "409 conflicts total",
        store.stats.conflicts.load(Relaxed)
    );
    println!(
        "{:<34} {:>12}",
        if a.scheduler {
            "pods scheduled (in-process)"
        } else {
            "pods bound by the harness"
        },
        pods
    );
    if let Some(sc) = &scheduler {
        let s = &sc.stats;
        let attempts = s.attempts.load(Relaxed).max(1);
        let binds = s.binds.load(Relaxed).max(1);
        println!(
            "{:<34} {:>12}",
            "scheduler bound (stats)",
            s.scheduled.load(Relaxed)
        );
        println!(
            "{:<34} {:>12}",
            "scheduler cycles / bind batches",
            format!("{} / {}", s.cycles.load(Relaxed), s.binds.load(Relaxed))
        );
        println!(
            "{:<34} {:>12}",
            "scheduler rejected / dropped",
            format!("{} / {}", s.rejected.load(Relaxed), s.dropped.load(Relaxed))
        );
        println!(
            "{:<34} {:>12}",
            "filter+score µs per attempt",
            format!(
                "{:.1}",
                s.attempt_ns_total.load(Relaxed) as f64 / attempts as f64 / 1e3
            )
        );
        println!(
            "{:<34} {:>12}",
            "bind batch round trip (ms)",
            format!(
                "{:.2}",
                s.bind_ns_total.load(Relaxed) as f64 / binds as f64 / 1e6
            )
        );
        println!(
            "{:<34} {:>12}",
            "still pending / unschedulable",
            format!(
                "{} / {}",
                s.pending.load(Relaxed),
                s.unschedulable.load(Relaxed)
            )
        );
    }
    println!(
        "{:<34} {:>12}",
        "pod create (store, /s)",
        format!("{:.0}", pods as f64 / pod_create.as_secs_f64())
    );
    match running {
        Ok(d) => println!(
            "{:<34} {:>12}",
            "all pods Running after (s)",
            format!("{:.2}", d.as_secs_f64())
        ),
        Err(e) => println!("{:<34} {:>12}", "pods Running", e),
    }
    println!(
        "{:<34} {:>12}",
        "pods Running/s over run",
        format!(
            "{:.0}",
            store.stats.pods_running.load(Relaxed).saturating_sub(p0) as f64
                / pod_wall.as_secs_f64()
        )
    );
    if let Some(s) = summary {
        println!(
            "{:<34} {:>12}",
            "pods Running/s (perf sampler avg)",
            format!("{:.0}", s.average)
        );
        println!(
            "{:<34} {:>12}",
            "pods Running/s p50/p90/p99",
            format!("{:.0}/{:.0}/{:.0}", s.p50, s.p90, s.p99)
        );
    }
    println!(
        "{:<34} {:>12}",
        "gateway CPU µs per pod",
        format!("{gw_us_per_pod:.0}")
    );
    println!(
        "{:<34} {:>12}",
        "kwok CPU µs per pod",
        if a.external {
            "n/a (external)".to_string()
        } else {
            format!("{kwok_us_per_pod:.0}")
        }
    );
    if let Some((p50, p90, p99, max)) = pod_lat {
        println!(
            "{:<34} {:>12}",
            if a.scheduler {
                "pod create→Running p50/p90/p99/max (ms)"
            } else {
                "pod bind→Running p50/p90/p99/max (ms)"
            },
            format!(
                "{:.0}/{:.0}/{:.0}/{:.0}",
                p50 as f64 / 1e3,
                p90 as f64 / 1e3,
                p99 as f64 / 1e3,
                max as f64 / 1e3
            )
        );
    }
    dump(&store);

    if a.keep {
        eprintln!(
            "--keep: gateway at {scheme}://{addr}, kubeconfig {}; Ctrl-C to exit",
            kubeconfig(0).display()
        );
        loop {
            std::thread::sleep(Duration::from_secs(3600));
        }
    }
    kill(&mut children);
}

fn dump(store: &Store) {
    let s = &store.stats;
    println!(
        "gateway totals: requests={} lists={} watches={} watch_events={} lease_writes={} node_status_patches={} pod_status_patches={} events={} conflicts={} unknown_routes={}",
        s.requests.load(Relaxed),
        s.lists.load(Relaxed),
        s.watches.load(Relaxed),
        s.watch_events.load(Relaxed),
        s.lease_writes.load(Relaxed),
        s.node_status_patches.load(Relaxed),
        s.pod_status_patches.load(Relaxed),
        s.events_created.load(Relaxed),
        s.conflicts.load(Relaxed),
        s.unknown_routes.load(Relaxed),
    );
    println!(
        "  requests with an identity: {}",
        karavel_gateway::api::AUTHED.load(Relaxed)
    );
    let unknown = s.unknown.lock().unwrap();
    for u in unknown.iter() {
        println!("  unhandled: {u}");
    }
}

fn kill(children: &mut [Child]) {
    for c in children.iter_mut() {
        let _ = c.kill();
        let _ = c.wait();
    }
}
