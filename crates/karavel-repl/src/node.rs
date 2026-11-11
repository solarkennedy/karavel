//! One replica: the machine, its Raft, the transport, on a runtime of
//! their own, behind the two things a store does with them: propose a
//! batch and read the machine.

use crate::logstore::{open_db, LogStats, LogStore};
use crate::net::{serve, ForwardError, Net, NetFactory};
use crate::sm::{SmStats, StateMachine};
use crate::types::{Applied, Batch, Raft, TypeConfig};
use karavel_core::state::{ApplyError, Machine, MachineOpts, Op, Reader};
use openraft::async_runtime::watch::WatchReceiver;
use openraft::errors::{ClientWriteError, RaftError};
use openraft::{BasicNode, Config, SnapshotPolicy};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

#[derive(Clone, Debug)]
pub struct ReplOpts {
    /// This node's id: one node, one log, for the life of the cluster.
    pub id: u64,
    /// Where this node listens for its peers.
    pub listen: String,
    /// Every voter's id and address, this node's included. The same on
    /// every node: the cluster is formed from it on first start.
    pub peers: BTreeMap<u64, String>,
    pub dir: PathBuf,
    /// fsync before acknowledging. Off only to measure what it costs.
    pub fsync: bool,
    pub heartbeat_ms: u64,
    /// A follower that hears nothing for between this and twice this
    /// stands for election.
    pub election_ms: u64,
    /// Snapshot (and then purge the log) after this much has been
    /// appended since the last one.
    pub snapshot_log_bytes: u64,
    /// Log entries kept behind a snapshot, so a follower slightly behind
    /// catches up from the log rather than from a snapshot.
    pub keep_entries: u64,
    /// How long a proposal waits for a leader before giving up.
    pub propose_timeout: Duration,
}

impl ReplOpts {
    pub fn new(
        id: u64,
        listen: impl Into<String>,
        peers: BTreeMap<u64, String>,
        dir: impl Into<PathBuf>,
    ) -> Self {
        ReplOpts {
            id,
            listen: listen.into(),
            peers,
            dir: dir.into(),
            fsync: true,
            heartbeat_ms: 100,
            election_ms: 500,
            snapshot_log_bytes: 1 << 30,
            keep_entries: 2000,
            propose_timeout: Duration::from_secs(10),
        }
    }
}

#[derive(Debug)]
pub enum ProposeError {
    /// No leader took the batch within the timeout. It was not appended
    /// anywhere: nothing happened.
    NoLeader,
    /// The batch reached a leader and its fate is not known (the leader
    /// changed or the connection dropped before the answer). It may yet
    /// be applied; the caller must read before retrying anything that is
    /// not conditional on a version.
    Unknown(String),
    /// This node's Raft has stopped.
    Fatal(String),
}

impl std::fmt::Display for ProposeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProposeError::NoLeader => write!(f, "no leader"),
            ProposeError::Unknown(e) => write!(f, "outcome unknown: {e}"),
            ProposeError::Fatal(e) => write!(f, "replication stopped: {e}"),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Status {
    pub id: u64,
    pub leader: Option<u64>,
    pub term: u64,
    pub last_log_index: Option<u64>,
    pub committed_index: Option<u64>,
    pub applied_log_index: Option<u64>,
    pub snapshot_log_index: Option<u64>,
    pub purged_log_index: Option<u64>,
    /// The machine's applied operation index (resourceVersion).
    pub applied: u64,
}

pub struct Node {
    id: u64,
    raft: Raft,
    rt: tokio::runtime::Runtime,
    applied: watch::Receiver<u64>,
    peers: BTreeMap<u64, String>,
    forwarders: tokio::sync::Mutex<HashMap<u64, Net>>,
    propose_timeout: Duration,
    pub log_stats: Arc<LogStats>,
    pub sm_stats: Arc<SmStats>,
    pub forwarded: AtomicU64,
}

impl Node {
    /// Start this replica: open its database, rebuild the machine from
    /// its snapshot and log, listen for peers, and form the cluster if
    /// it has never been formed. Returns the node and the machine's
    /// reader.
    pub fn start(opts: ReplOpts, mut machine: MachineOpts) -> io::Result<(Node, Reader)> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("raft")
            .enable_all()
            .build()?;
        let db = open_db(&opts.dir)?;
        machine.first_index = 1;
        let (m, reader) = Machine::new(machine);
        let (sm, applied) = StateMachine::new(m, reader.clone(), db.clone());
        let log = LogStore::new(db, opts.fsync);
        let config = Config {
            cluster_name: "karavel".into(),
            heartbeat_interval: opts.heartbeat_ms,
            election_timeout_min: opts.election_ms,
            election_timeout_max: opts.election_ms * 2,
            // Snapshots are taken by size (below), not by entry count.
            snapshot_policy: SnapshotPolicy::Never,
            max_in_snapshot_log_to_keep: opts.keep_entries,
            ..Default::default()
        }
        .validate()
        .map_err(io::Error::other)?;
        let listener = std::net::TcpListener::bind(&opts.listen)?;
        listener.set_nonblocking(true)?;
        let id = opts.id;
        let raft = rt
            .block_on(Raft::new(
                id,
                Arc::new(config),
                NetFactory { me: id },
                log.clone(),
                sm.clone(),
            ))
            .map_err(io::Error::other)?;
        {
            let (raft, sm) = (raft.clone(), sm.clone());
            rt.spawn(async move {
                let listener = tokio::net::TcpListener::from_std(listener).expect("listener");
                serve(listener, id, raft, sm).await
            });
        }
        // Form the cluster. Every node offers the same membership; Raft
        // accepts it once and refuses it afterwards.
        {
            let raft = raft.clone();
            let members: BTreeMap<u64, BasicNode> = opts
                .peers
                .iter()
                .map(|(id, addr)| (*id, BasicNode::new(addr.clone())))
                .collect();
            rt.spawn(async move {
                if let Ok(false) = raft.is_initialized().await {
                    let _ = raft.initialize(members).await;
                }
            });
        }
        // Snapshot by log volume, on every node: each purges its own log
        // behind its own snapshot.
        {
            let (raft, log, every) = (raft.clone(), log.clone(), opts.snapshot_log_bytes.max(1));
            rt.spawn(async move {
                let mut last = 0u64;
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let now = log.appended_bytes();
                    if now - last >= every {
                        last = now;
                        if raft.trigger().snapshot().await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
        Ok((
            Node {
                id,
                raft,
                rt,
                applied,
                peers: opts.peers,
                forwarders: Default::default(),
                propose_timeout: opts.propose_timeout,
                log_stats: log.stats.clone(),
                sm_stats: sm.stats(),
                forwarded: AtomicU64::new(0),
            },
            reader,
        ))
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn is_leader(&self) -> bool {
        self.raft.is_leader()
    }

    /// The machine's applied operation index.
    pub fn applied(&self) -> watch::Receiver<u64> {
        self.applied.clone()
    }

    pub fn status(&self) -> Status {
        let m = self.raft.metrics().borrow_watched().clone();
        Status {
            id: self.id,
            leader: m.current_leader,
            term: m.current_term,
            last_log_index: m.last_log_index,
            committed_index: m.local_committed.map(|l| l.index),
            applied_log_index: m.last_applied.map(|l| l.index),
            snapshot_log_index: m.snapshot.map(|l| l.index),
            purged_log_index: m.purged.map(|l| l.index),
            applied: *self.applied.borrow(),
        }
    }

    /// Stand for election now. For a deployment that wants the leader on
    /// a particular machine (beside the north door, say): Raft elects
    /// whoever asks first with an up-to-date log, and this asks.
    pub fn campaign(&self) {
        let _ = self.rt.block_on(self.raft.trigger().elect(false));
    }

    /// Take a snapshot now (and purge the log behind it).
    pub fn snapshot(&self) -> io::Result<()> {
        self.rt
            .block_on(self.raft.trigger().snapshot())
            .map_err(io::Error::other)
    }

    /// Propose one batch and wait for it: committed on a quorum, applied
    /// here, results in hand. On the leader that is a Raft write; on any
    /// other node the batch is forwarded to the leader, and this returns
    /// once the local machine has applied it too, so a caller reads its
    /// own write on whichever node it wrote through.
    ///
    /// Blocking; call from a thread that is not one of the node's.
    pub fn propose(&self, ops: &[Op]) -> Result<Vec<Result<u64, ApplyError>>, ProposeError> {
        let batch = Batch::encode(ops);
        self.rt
            .block_on(self.propose_async(batch))
            .map(Applied::into_results)
    }

    async fn propose_async(&self, batch: Batch) -> Result<Applied, ProposeError> {
        let deadline = Instant::now() + self.propose_timeout;
        loop {
            // Try here first: a leader takes it, anyone else says who is.
            let leader = match self.raft.client_write(batch.clone()).await {
                Ok(r) => return Ok(r.data),
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(f))) => f.leader_id,
                Err(RaftError::Fatal(e)) => return Err(ProposeError::Fatal(e.to_string())),
                Err(e) => return Err(ProposeError::Unknown(e.to_string())),
            };
            if let Some(leader) = leader.filter(|l| *l != self.id) {
                match self.forward(leader, &batch, deadline).await {
                    Ok(applied) => {
                        self.forwarded.fetch_add(1, Relaxed);
                        self.wait_applied(applied.last_version(), deadline).await;
                        return Ok(applied);
                    }
                    Err(ForwardError::NotLeader(_)) => {}
                    Err(ForwardError::Unknown(e)) => return Err(ProposeError::Unknown(e)),
                }
            }
            if Instant::now() >= deadline {
                return Err(ProposeError::NoLeader);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn forward(
        &self,
        leader: u64,
        batch: &Batch,
        deadline: Instant,
    ) -> Result<Applied, ForwardError> {
        let Some(addr) = self.peers.get(&leader) else {
            return Err(ForwardError::NotLeader(None));
        };
        let ttl = deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(100));
        // One forwarding connection per peer; the store proposes one
        // batch at a time, so the lock is never contended.
        let mut pool = self.forwarders.lock().await;
        let net = pool
            .entry(leader)
            .or_insert_with(|| Net::new(self.id, leader, addr.clone()));
        net.forward(batch, ttl).await
    }

    /// Wait until the local machine has applied up to `version`. A batch
    /// the leader answered for is committed; if this replica is slow to
    /// apply it the write still stands, so the wait is bounded and its
    /// expiry is not an error.
    async fn wait_applied(&self, version: u64, deadline: Instant) {
        let mut rx = self.applied.clone();
        let _ = tokio::time::timeout_at(deadline.into(), rx.wait_for(|a| *a >= version)).await;
    }

    /// Stop Raft and the transport.
    pub fn shutdown(self) {
        let _ = self.rt.block_on(self.raft.shutdown());
        self.rt.shutdown_timeout(Duration::from_secs(2));
    }
}

#[allow(dead_code)]
fn _assert_send_sync<T: Send + Sync>() {}
#[allow(dead_code)]
fn _node_is_shareable() {
    _assert_send_sync::<Node>();
    let _ = std::marker::PhantomData::<TypeConfig>;
}
