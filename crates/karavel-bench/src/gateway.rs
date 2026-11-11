//! Serve the gateway on its own, for external clients: stock kubelet, the
//! kubelet-shaped Go client in `hack/kubeletsim`, kubectl. Writes a dev CA,
//! a kubeconfig, and a client certificate per requested identity, then
//! prints request statistics until interrupted.

use karavel_gateway::{
    spawn_etcd, spawn_server, spawn_tls_server_with, Controllers, DevCa, LifecycleOpts, LiveOpts,
    Proxy, ProxyConfig, Replica, Store, StoreOpts, TlsConfig, NAMESPACE,
};
use serde_json::json;
use std::path::PathBuf;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;

#[derive(clap::Args, Debug)]
pub struct GatewayArgs {
    #[arg(long, default_value = "127.0.0.1:6443")]
    pub listen: String,
    /// Address clients use to reach the gateway (goes into the server
    /// certificate and the kubeconfigs); defaults to --listen.
    #[arg(long)]
    pub advertise: Option<String>,
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub tls: bool,
    #[arg(long, default_value_t = 4)]
    pub workers: usize,
    /// Identities to mint client certificates for, e.g. system:node:n1.
    #[arg(long, value_delimiter = ',')]
    pub client: Vec<String>,
    /// Where ca.pem, kubeconfig-<n> and client certs are written.
    #[arg(long, default_value = "target/gateway-run")]
    pub run_dir: PathBuf,
    /// Print statistics every this many seconds.
    #[arg(long, default_value_t = 5)]
    pub stats_secs: u64,
    /// Log and snapshots; recovered on start. Without it the store is in
    /// memory and nothing survives the process.
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    /// fsync every batch before acknowledging it (durable mode).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub fsync: bool,
    /// Run the in-process scheduler and the node lifecycle controller.
    #[arg(long, default_value_t = false)]
    pub scheduler: bool,
    #[arg(long, default_value_t = 2)]
    pub sched_threads: usize,
    /// The scheduler's Scheduled and FailedScheduling Events (one per
    /// bind); off for a measurement that does not want them.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub sched_events: bool,
    /// Serve the etcd v3 API on this unix socket from the same store, for
    /// a stock kube-apiserver (`--etcd-servers=unix://<path>`): the north
    /// door (hack/north/control-plane.sh).
    #[arg(long)]
    pub etcd_socket: Option<PathBuf>,
    /// Front a kube-apiserver at this URL: what the gateway does not serve
    /// is forwarded there as the caller, with the gateway's front-proxy
    /// client certificate (--apiserver-cert/--apiserver-key, trusted by
    /// the apiserver's --requestheader-client-ca-file) and the apiserver's
    /// CA (--apiserver-ca) to verify it.
    #[arg(long)]
    pub apiserver: Option<String>,
    /// Replicate (ARCHITECTURE.md §7): this gateway is replica <id> of a
    /// Raft cluster. Needs --data-dir, --raft-listen and --raft-peers.
    /// A write is acknowledged once a quorum has it on disk; every
    /// replica takes writes and serves reads; nodes (Leases) and the
    /// scheduler follow the leader.
    #[arg(long)]
    pub raft_id: Option<u64>,
    /// Where this replica listens for its peers.
    #[arg(long)]
    pub raft_listen: Option<String>,
    /// Every replica, this one included: 1=host:port,2=host:port,...
    /// The same list on every replica.
    #[arg(long, value_delimiter = ',')]
    pub raft_peers: Vec<String>,
    /// Serve reads from this replica's own copy without asking the
    /// leader for a read index. NOT linearizable; for the checker's
    /// negative control and for measuring the barrier.
    #[arg(long, default_value_t = false)]
    pub unsafe_local_reads: bool,
    /// TLS between replicas: the cluster's CA certificate (PEM). With
    /// --raft-tls-cert and --raft-tls-key, this replica's certificate
    /// (carrying the name replica-<id>.karavel, for server and client
    /// use) and key. Every replica has them or none does: a peer
    /// without a certificate from this CA is not spoken to.
    /// `karavel-bench certs --replica 1,2,3` mints a set.
    #[arg(long)]
    pub raft_tls_ca: Option<PathBuf>,
    #[arg(long)]
    pub raft_tls_cert: Option<PathBuf>,
    #[arg(long)]
    pub raft_tls_key: Option<PathBuf>,
    /// Join a cluster that exists instead of forming one from
    /// --raft-peers (which is then not needed): start on an empty data
    /// directory, then ask the leader to add this replica,
    /// `POST /karavel/replicas {"id": <id>, "addr": "<raft-listen>"}`.
    #[arg(long, default_value_t = false)]
    pub raft_join: bool,
    /// How often the leader logs its state checksum for every replica
    /// to compare with its own, in milliseconds (0: never). A replica
    /// that differs stops and leaves DIVERGED in its data directory.
    #[arg(long)]
    pub raft_check_ms: Option<u64>,
    /// Log entries a replica keeps behind its snapshot (default 2000).
    #[arg(long)]
    pub raft_keep_entries: Option<u64>,
    /// Snapshot after this many KiB of log instead of --snapshot-log-mib
    /// (for tests that want snapshots often).
    #[arg(long)]
    pub snapshot_log_kib: Option<u64>,
    /// Prefer to lead: stand for election whenever this replica is up
    /// and is not the leader (for a replica that has the north door and
    /// the nodes beside it).
    #[arg(long, default_value_t = false)]
    pub raft_campaign: bool,
    /// Serve the SDK door on this unix socket (ARCHITECTURE.md §8): the
    /// arena and the watch ring live in memfds a co-located controller
    /// maps read-only, and it writes in batches through a staging region.
    #[arg(long)]
    pub sdk_socket: Option<PathBuf>,
    #[arg(long)]
    pub apiserver_ca: Option<PathBuf>,
    #[arg(long)]
    pub apiserver_cert: Option<PathBuf>,
    #[arg(long)]
    pub apiserver_key: Option<PathBuf>,
    #[command(flatten)]
    pub store: crate::StoreSize,
}

pub fn run(a: GatewayArgs) {
    let addr: std::net::SocketAddr = a.listen.parse().expect("listen addr");
    let advertise: std::net::SocketAddr = a
        .advertise
        .as_deref()
        .unwrap_or(&a.listen)
        .parse()
        .expect("advertise addr");
    std::fs::create_dir_all(&a.run_dir).expect("run dir");
    let dir = std::fs::canonicalize(&a.run_dir).unwrap();
    let sized = StoreOpts {
        data_dir: a.data_dir.clone(),
        fsync: a.fsync,
        shared: a.sdk_socket.is_some(),
        unsafe_local_reads: a.unsafe_local_reads,
        repl: a.raft_id.map(|id| Replica {
            id,
            listen: a
                .raft_listen
                .clone()
                .expect("--raft-id needs --raft-listen"),
            peers: a
                .raft_peers
                .iter()
                .map(|p| {
                    let (id, addr) = p.split_once('=').expect("--raft-peers: id=host:port");
                    (id.parse().expect("--raft-peers: id"), addr.to_string())
                })
                .collect(),
            keep_entries: a.raft_keep_entries,
            check_ms: a.raft_check_ms,
            join: a.raft_join,
            tls: a.raft_tls_ca.as_ref().map(|ca| {
                let read = |p: &Option<PathBuf>, what: &str| {
                    let p = p
                        .as_ref()
                        .unwrap_or_else(|| panic!("--raft-tls-ca needs --raft-tls-{what}"));
                    std::fs::read(p).unwrap_or_else(|e| panic!("{}: {e}", p.display()))
                };
                karavel_gateway::ReplicaTls {
                    ca_pem: std::fs::read(ca).unwrap_or_else(|e| panic!("{}: {e}", ca.display())),
                    cert_pem: read(&a.raft_tls_cert, "cert"),
                    key_pem: read(&a.raft_tls_key, "key"),
                }
            }),
        }),
        ..a.store.opts(0)
    };
    let store = Arc::new(Store::with_opts(StoreOpts {
        snapshot_log_bytes: a
            .snapshot_log_kib
            .map(|k| k << 10)
            .unwrap_or(sized.snapshot_log_bytes),
        ..sized
    }));
    karavel_gateway::serve_replica_calls(&store);
    // For hack/repl/diverge-test.sh only: after this many seconds, put
    // an object in this replica's machine that no log entry created.
    if let (Some(node), Some(secs)) = (
        store.replica_node().cloned(),
        std::env::var("KARAVEL_TEST_DIVERGE_AFTER_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok()),
    ) {
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(secs));
            eprintln!("TEST: replica {}: corrupting the machine", node.id());
            node.with_machine_for_test(|m| {
                let key = karavel_core::state::Key {
                    kind: karavel_core::state::KIND_OPAQUE,
                    ns: Arc::from(""),
                    name: Arc::from("/karavel-test/ghost"),
                };
                let _ = m.load(&key, 1, b"nobody proposed this");
                m.publish_loaded();
            });
        });
    }
    if a.raft_campaign {
        if let Some(node) = store.replica_node().cloned() {
            std::thread::spawn(move || loop {
                std::thread::sleep(Duration::from_secs(2));
                // Only once a leader exists that is not this replica:
                // an election in progress is left to finish.
                let st = node.status();
                if st.leader.is_some_and(|l| l != st.id) {
                    node.campaign();
                }
            });
        }
    }
    // The namespaces every cluster has. On a replica, whoever leads
    // first creates them and the rest receive them.
    {
        let store = store.clone();
        std::thread::spawn(move || {
            while !store.leading() {
                std::thread::sleep(Duration::from_millis(50));
            }
            for ns in ["default", "kube-system", "kube-node-lease", "kube-public"] {
                if store.get(NAMESPACE, "", ns).is_none() {
                    let _ = store.create(NAMESPACE, "", json!({"metadata": {"name": ns}}));
                }
            }
        });
    }
    let _controllers = a.scheduler.then(|| {
        let (threads, events) = (a.sched_threads.max(1), a.sched_events);
        Controllers::spawn(
            store.clone(),
            move || {
                let mut o = LiveOpts::default();
                o.cfg.threads = threads;
                o.events = events;
                o
            },
            LifecycleOpts::default,
        )
    });
    let ca = DevCa::load_or_create(&dir);
    let scheme = if a.tls { "https" } else { "http" };
    let proxy = a.apiserver.as_ref().map(|url| {
        let read = |p: &Option<PathBuf>, what: &str| {
            std::fs::read(
                p.as_ref()
                    .unwrap_or_else(|| panic!("--apiserver needs --{what}")),
            )
            .unwrap_or_else(|e| panic!("--{what}: {e}"))
        };
        Arc::new(Proxy::new(&ProxyConfig {
            url: url.clone(),
            ca_pem: read(&a.apiserver_ca, "apiserver-ca"),
            cert_pem: read(&a.apiserver_cert, "apiserver-cert"),
            key_pem: read(&a.apiserver_key, "apiserver-key"),
        }))
    });
    let _server = if a.tls {
        let (cert_pem, key_pem) = ca.server(advertise);
        spawn_tls_server_with(
            addr,
            store.clone(),
            a.workers,
            TlsConfig {
                cert_pem,
                key_pem,
                client_ca_pem: Some(ca.ca_pem()),
            },
            proxy.clone(),
        )
    } else {
        spawn_server(addr, store.clone(), a.workers)
    };
    let _etcd = a.etcd_socket.as_ref().map(|p| {
        let h = spawn_etcd(p, store.clone(), 2);
        println!("etcd API on unix://{}", p.display());
        h
    });
    let _sdk = a.sdk_socket.as_ref().map(|p| {
        let h = karavel_gateway::spawn_sdk(p, store.clone());
        println!("SDK door on {}", p.display());
        h
    });
    if let Some(url) = &a.apiserver {
        println!("north door at {url}: unserved routes forwarded as the caller");
    }
    for (i, cn) in a.client.iter().enumerate() {
        // Node identities (kwok processes, kubelets) get the node
        // organization, which scopes their Lease watches; anything else
        // (admin, the driver) is a cluster client with the full view.
        let org = if cn.starts_with("kwok-") || cn.starts_with("system:node:") {
            "system:nodes"
        } else {
            "system:masters"
        };
        let (c, k) = ca.client(cn, org);
        let cert = dir.join(format!("client-{i}.pem"));
        let key = dir.join(format!("client-{i}-key.pem"));
        std::fs::write(&cert, c).unwrap();
        std::fs::write(&key, k).unwrap();
        let kc = dir.join(format!("kubeconfig-{i}"));
        std::fs::write(
            &kc,
            format!(
                "apiVersion: v1\nkind: Config\ncurrent-context: karavel\nclusters:\n- name: karavel\n  cluster:\n    server: {scheme}://{advertise}\n    certificate-authority: ca.pem\ncontexts:\n- name: karavel\n  context:\n    cluster: karavel\n    user: {cn}\nusers:\n- name: {cn}\n  user:\n    client-certificate: client-{i}.pem\n    client-key: client-{i}-key.pem\n"
            ),
        )
        .unwrap();
        println!("{cn}: kubeconfig {}", kc.display());
    }
    println!(
        "gateway serving {scheme}://{addr}; ca {}",
        dir.join("ca.pem").display()
    );
    loop {
        std::thread::sleep(Duration::from_secs(a.stats_secs));
        let s = &store.stats;
        println!(
            "requests={} lists={} watches={} watch_events={} lease_writes={} node_status_patches={} pod_status_patches={} events={} conflicts={} protobuf_bodies={} protobuf_responses={} identities={} unknown_routes={} forbidden={} proxied={} proxy_errors={}",
            s.requests.load(Relaxed),
            s.lists.load(Relaxed),
            s.watches.load(Relaxed),
            s.watch_events.load(Relaxed),
            s.lease_writes.load(Relaxed),
            s.node_status_patches.load(Relaxed),
            s.pod_status_patches.load(Relaxed),
            s.events_created.load(Relaxed),
            s.conflicts.load(Relaxed),
            karavel_gateway::api::PROTOBUF_BODIES.load(Relaxed),
            karavel_gateway::api::PROTOBUF_RESPONSES.load(Relaxed),
            karavel_gateway::api::AUTHED.load(Relaxed),
            s.unknown_routes.load(Relaxed),
            s.forbidden.load(Relaxed),
            karavel_gateway::proxy::PROXIED.load(Relaxed),
            karavel_gateway::proxy::PROXY_ERRORS.load(Relaxed),
        );
        for u in s.unknown.lock().unwrap().iter() {
            println!("  unhandled: {u}");
        }
        if let Some(n) = store.replica_node() {
            let st = n.status();
            let l = &n.log_stats;
            let syncs = l.syncs.load(Relaxed).max(1);
            println!(
                "  replica {}: leader={:?} leading={} term={} log={:?} committed={:?} applied_log={:?} snapshot={:?} purged={:?} rv={} | entries={} bytes={}MiB syncs={} sync_avg={}us sync_max={}us forwarded={} snapshots_built={} installed={} checks={} compared={}",
                st.id, st.leader, store.leading(), st.term, st.last_log_index, st.committed_index,
                st.applied_log_index, st.snapshot_log_index, st.purged_log_index, st.applied,
                l.entries.load(Relaxed), l.bytes.load(Relaxed) >> 20, l.syncs.load(Relaxed),
                l.sync_ns_total.load(Relaxed) / syncs / 1000, l.sync_ns_max.load(Relaxed) / 1000,
                n.forwarded.load(Relaxed),
                n.sm_stats.snapshots_built.load(Relaxed), n.sm_stats.snapshots_installed.load(Relaxed),
                st.checks, st.checks_compared,
            );
        }
        _controllers.as_ref().and_then(|c| c.with(|sc, lc| {
            let (s, l) = (&sc.stats, &lc.stats);
            println!(
                "  scheduler: nodes={} pending={} scheduled={} unschedulable={} rejected={} dropped={} cycles={} | lifecycle: unknown={} evicted={} restored={} not_ready_removed={} not_ready_added={}",
                s.nodes.load(Relaxed),
                s.pending.load(Relaxed),
                s.scheduled.load(Relaxed),
                s.unschedulable.load(Relaxed),
                s.rejected.load(Relaxed),
                s.dropped.load(Relaxed),
                s.cycles.load(Relaxed),
                l.unknown_now.load(Relaxed),
                l.evicted.load(Relaxed),
                l.restored.load(Relaxed),
                l.not_ready_removed.load(Relaxed),
                l.not_ready_added.load(Relaxed),
            );
        }));
        if a.sdk_socket.is_some() {
            use karavel_gateway::sdk;
            println!(
                "  sdk: batches={} ops={} rejected={} lists={} fetches={}",
                sdk::BATCHES.load(Relaxed),
                sdk::OPS.load(Relaxed),
                sdk::REJECTED.load(Relaxed),
                sdk::LISTS.load(Relaxed),
                sdk::FETCHES.load(Relaxed),
            );
        }
        if let Some(l) = crate::log_line(&store) {
            println!("  {l}");
        }
    }
}
