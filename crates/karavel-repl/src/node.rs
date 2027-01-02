//! One replica: the machine, its Raft, the transport, on a runtime of
//! their own, behind the two things a store does with them: propose a
//! batch and read the machine.

use crate::logstore::{open_db, LogStats, LogStore, CF_META, IMPORTED};
use crate::net::{
    read_index, read_stream_frame, serve, AppCall, AppHandlers, AppStream, ForwardError, Net,
    NetFactory,
};
use crate::sm::{diverged_marker, Divergence, SmStats, StateMachine};
use crate::types::{Applied, Batch, Check, Cmd, Load, Raft, TypeConfig};
use karavel_core::state::log::{
    db_err, drop_single_node_store, export_for_import, is_single_node_store, Db,
};
use karavel_core::state::{ApplyError, Machine, MachineOpts, Op, Reader};
use openraft::async_runtime::watch::WatchReceiver;
use openraft::errors::{ClientWriteError, RaftError};
use openraft::{BasicNode, ChangeMembers, Config, SnapshotPolicy};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch};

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
    /// How long a linearizable read waits for a leader with a quorum.
    pub read_timeout: Duration,
    /// TLS between replicas: every replica of a cluster has it, or none.
    pub tls: Option<crate::tls::TlsOpts>,
    /// For the import's test: fail the start after this many chunks of a
    /// single-node store have been taken over, as a crash there would.
    #[doc(hidden)]
    pub import_fail_after: Option<usize>,
    /// Join a cluster that exists instead of forming one: start with no
    /// membership and wait for the leader to add this node
    /// ([`Node::add_replica`], called there). `peers` may then be empty.
    pub join: bool,
    /// How often the leader puts its state checksum in the log for the
    /// others to compare (only when the state changed since the last).
    /// `None`: never.
    pub check_every: Option<Duration>,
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
            read_timeout: Duration::from_secs(5),
            check_every: Some(Duration::from_secs(5)),
            tls: None,
            import_fail_after: None,
            join: false,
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
    /// This node does not lead ([`Node::propose_here`]).
    NotLeading,
}

impl std::fmt::Display for ProposeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProposeError::NoLeader => write!(f, "no leader"),
            ProposeError::NotLeading => write!(f, "not leading"),
            ProposeError::Unknown(e) => write!(f, "outcome unknown: {e}"),
            ProposeError::Fatal(e) => write!(f, "replication stopped: {e}"),
        }
    }
}

/// Why a linearizable read could not be served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadError {
    /// No leader confirmed by a quorum within the timeout: this replica
    /// cannot tell whether what it holds is current.
    NoQuorum,
    /// This node's Raft has stopped.
    Fatal(String),
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadError::NoQuorum => write!(f, "no leader with a quorum"),
            ReadError::Fatal(e) => write!(f, "replication stopped: {e}"),
        }
    }
}

type ReadWaiter = oneshot::Sender<Result<(), ReadError>>;

/// Where each replica is reached: by the cluster's own membership once
/// this node has one (it changes: `Node::add_replica`), and until then by
/// the list the node was started with.
#[derive(Clone)]
struct Peers {
    me: u64,
    raft: Raft,
    seed: Arc<BTreeMap<u64, String>>,
    tls: Option<tokio_rustls::TlsConnector>,
}

impl Peers {
    /// A connection to replica `id`, not yet opened.
    fn net(&self, id: u64) -> Option<Net> {
        Some(Net::new(self.me, id, self.addr(id)?, self.tls.clone()))
    }

    fn addr(&self, id: u64) -> Option<String> {
        let m = self
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        m.membership()
            .get_node(&id)
            .map(|n| n.addr.clone())
            .or_else(|| self.seed.get(&id).cloned())
    }
}

/// The replicas of the cluster as this one knows them: those that vote,
/// and those being brought up to date before they do.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Members {
    pub voters: BTreeMap<u64, String>,
    pub learners: BTreeMap<u64, String>,
}

#[derive(Debug)]
pub enum MemberError {
    /// Membership is changed through the leader; this is who it is, if
    /// this replica knows.
    NotLeader(Option<u64>),
    Refused(String),
}

impl std::fmt::Display for MemberError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MemberError::NotLeader(Some(l)) => write!(f, "not the leader; replica {l} is"),
            MemberError::NotLeader(None) => write!(f, "not the leader, and no leader is known"),
            MemberError::Refused(e) => write!(f, "{e}"),
        }
    }
}

fn member_err(e: RaftError<TypeConfig, ClientWriteError<TypeConfig>>) -> MemberError {
    match e {
        RaftError::APIError(ClientWriteError::ForwardToLeader(f)) => {
            MemberError::NotLeader(f.leader_id)
        }
        e => MemberError::Refused(e.to_string()),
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
    /// `Check` entries applied, and how many had something to compare.
    pub checks: u64,
    pub checks_compared: u64,
    /// The last one: its log index, the resourceVersion and checksum
    /// this replica recorded there.
    pub last_check: Option<Check>,
    pub diverged: Option<Divergence>,
}

pub struct Node {
    id: u64,
    raft: Raft,
    rt: tokio::runtime::Runtime,
    applied: watch::Receiver<u64>,
    peers: Peers,
    forwarders: tokio::sync::Mutex<HashMap<u64, Net>>,
    propose_timeout: Duration,
    read_timeout: Duration,
    /// Readers waiting for the next read-index round.
    readers: mpsc::UnboundedSender<ReadWaiter>,
    pub read_rounds: Arc<AtomicU64>,
    pub reads: Arc<AtomicU64>,
    pub log_stats: Arc<LogStats>,
    pub sm_stats: Arc<SmStats>,
    pub forwarded: AtomicU64,
    sm: StateMachine,
    app: AppHandlers,
    /// Idle connections for the application's calls, per peer: a call
    /// takes one (or opens one) and puts it back, so calls in flight do
    /// not wait for each other.
    app_conns: Arc<std::sync::Mutex<HashMap<u64, Vec<Net>>>>,
    db: Arc<karavel_core::state::log::Db>,
    diverged: watch::Receiver<Option<Divergence>>,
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
        if let Some(why) = diverged_marker(&opts.dir) {
            return Err(io::Error::other(format!(
                "replica {} stopped itself earlier and will not start: {}",
                opts.id,
                why.lines().next().unwrap_or_default()
            )));
        }
        // A directory that holds a single-node store (`karavel_core::
        // state::log`) is taken over: its objects are exported here, and
        // put through this replica's own log below, at the versions
        // they have. Until that is finished and recorded the old store
        // is left as it was, so a start that dies on the way begins
        // again from it.
        let import = {
            let db = open_db(&opts.dir)?;
            let meta = db.cf_handle(CF_META).expect("raft meta family");
            let done = db.get_cf(&meta, IMPORTED).map_err(db_err)?.is_some();
            drop(meta);
            let old = is_single_node_store(&opts.dir);
            if done && old {
                drop_single_node_store(&db)?;
            }
            drop(db);
            if old && !done {
                if opts.join || opts.peers.len() != 1 || !opts.peers.contains_key(&opts.id) {
                    return Err(io::Error::other(format!(
                        "{} holds a single-node store: it can only be started as the one replica \
                         of a new cluster (peers naming replica {} alone); add the others once it runs",
                        opts.dir.display(),
                        opts.id
                    )));
                }
                export_for_import(&opts.dir, machine.clone())?
            } else {
                None
            }
        };
        let db = open_db(&opts.dir)?;
        machine.first_index = 1;
        let (m, reader) = Machine::new(machine);
        let (sm, applied) = StateMachine::new(m, reader.clone(), db.clone(), opts.dir.clone());
        let log = LogStore::for_replica(db.clone(), opts.fsync, opts.id);
        let config = Config {
            cluster_name: "karavel".into(),
            heartbeat_interval: opts.heartbeat_ms,
            election_timeout_min: opts.election_ms,
            election_timeout_max: opts.election_ms * 2,
            // Snapshots are taken by size (below), not by entry count.
            snapshot_policy: SnapshotPolicy::Never,
            max_in_snapshot_log_to_keep: opts.keep_entries,
            // A replica that returns must not unseat the one that leads:
            // an election stalls writes and resets everything the leader
            // keeps in memory (Lease renew times, the scheduler). Two of
            // openraft's defaults do exactly that. A restarted former
            // leader campaigns at once in a higher term; here it comes
            // back as a follower instead (it never resumes its old term
            // either way, which is what the campaign is for). And a
            // follower whose timer fires raises its term before asking;
            // with Pre-Vote it asks first, and peers that hear a leader
            // say no.
            enable_leader_restore: Some(false),
            enable_pre_vote: Some(true),
            ..Default::default()
        }
        .validate()
        .map_err(io::Error::other)?;
        let tls = opts.tls.as_ref().map(crate::tls::build).transpose()?;
        let listener = std::net::TcpListener::bind(&opts.listen)?;
        listener.set_nonblocking(true)?;
        let id = opts.id;
        let raft = rt
            .block_on(Raft::new(
                id,
                Arc::new(config),
                NetFactory {
                    me: id,
                    tls: tls.as_ref().map(|t| t.connector.clone()),
                },
                log.clone(),
                sm.clone(),
            ))
            .map_err(io::Error::other)?;
        let app = AppHandlers::default();
        {
            let (raft, sm, app) = (raft.clone(), sm.clone(), app.clone());
            let acceptor = tls.as_ref().map(|t| t.acceptor.clone());
            rt.spawn(async move {
                let listener = tokio::net::TcpListener::from_std(listener).expect("listener");
                serve(listener, id, raft, sm, app, acceptor).await
            });
        }
        let peers = Peers {
            me: id,
            raft: raft.clone(),
            seed: Arc::new(opts.peers.clone()),
            tls: tls.as_ref().map(|t| t.connector.clone()),
        };
        // Form the cluster. Every node offers the same membership; Raft
        // accepts it once and refuses it afterwards. A node that joins
        // offers none: the leader of the cluster it joins tells it.
        if !opts.join {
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
        // A cluster of one has nobody to wait for: stand at once instead
        // of sitting out an election timeout on every start.
        {
            let (raft, me) = (raft.clone(), id);
            rt.spawn(async move {
                for _ in 0..200 {
                    if let Ok(true) = raft.is_initialized().await {
                        let m = raft.metrics().borrow_watched().membership_config.clone();
                        if m.voter_ids().eq([me]) && !raft.is_leader() {
                            let _ = raft.trigger().elect(false).await;
                        }
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            });
        }
        if let Some((index, family)) = import {
            let taken = rt.block_on(import_store(
                &raft,
                &db,
                index,
                &family,
                opts.import_fail_after,
            ));
            if let Err(e) = taken {
                let _ = rt.block_on(raft.shutdown());
                return Err(io::Error::other(format!(
                    "taking over the single-node store in {}: {e}",
                    opts.dir.display()
                )));
            }
            // The one write that says it is done; what is left of the
            // old store goes after it (and at the next start if not now).
            let meta = db.cf_handle(CF_META).expect("raft meta family");
            let mut synced = rocksdb::WriteOptions::default();
            synced.set_sync(true);
            db.put_cf_opt(&meta, IMPORTED, index.to_le_bytes(), &synced)
                .map_err(db_err)?;
            drop(meta);
            drop_single_node_store(&db)?;
            eprintln!(
                "replica {id}: took over the single-node store in {} at resourceVersion {index}",
                opts.dir.display()
            );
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
        // The divergence check: the leader's checksum goes into the log
        // and every replica compares it with its own at the same entry
        // (`types::Check`). Only when the state moved since the last, so
        // an idle cluster writes nothing.
        if let Some(every) = opts.check_every {
            let (raft, sm) = (raft.clone(), sm.clone());
            rt.spawn(async move {
                // The resourceVersion of the last checksum sent out to
                // be compared.
                let mut sent = None;
                loop {
                    tokio::time::sleep(every).await;
                    if !raft.is_leader() {
                        sent = None;
                        continue;
                    }
                    // An entry is due when the state has moved since the
                    // last one recorded it, and once more after it stops
                    // moving: an entry compares what the one before
                    // recorded, so the final state takes a second.
                    let (last, now) = sm.last_check();
                    let moved = last.is_none_or(|c| c.index != now);
                    let unsent = last.is_some_and(|c| sent != Some(c.index));
                    if !moved && !unsent {
                        continue;
                    }
                    let check = last.unwrap_or(Check {
                        at: 0,
                        index: 0,
                        digest: 0,
                    });
                    match raft.client_write(Cmd::Check(check)).await {
                        Ok(_) => sent = last.map(|c| c.index),
                        Err(RaftError::Fatal(_)) => return,
                        Err(_) => {}
                    }
                }
            });
        }
        // Linearizable reads. Every reader waiting when a round starts
        // shares it; one that arrives during a round waits for the next,
        // because a read index is only good for reads that began before
        // it was taken.
        let (readers, mut waiting) = mpsc::unbounded_channel::<ReadWaiter>();
        let (read_rounds, reads) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        {
            let round = ReadRound {
                id,
                raft: raft.clone(),
                peers: peers.clone(),
                applied_log: sm.applied_log(),
                timeout: opts.read_timeout,
                net: HashMap::new(),
            };
            let (rounds, served) = (read_rounds.clone(), reads.clone());
            rt.spawn(async move {
                let mut round = round;
                while let Some(first) = waiting.recv().await {
                    let mut batch = vec![first];
                    while let Ok(more) = waiting.try_recv() {
                        batch.push(more);
                    }
                    let r = round.run().await;
                    rounds.fetch_add(1, Relaxed);
                    served.fetch_add(batch.len() as u64, Relaxed);
                    for w in batch {
                        let _ = w.send(r.clone());
                    }
                }
            });
        }
        Ok((
            Node {
                id,
                raft,
                rt,
                read_timeout: opts.read_timeout,
                readers,
                read_rounds,
                reads,
                applied,
                peers,
                forwarders: Default::default(),
                propose_timeout: opts.propose_timeout,
                log_stats: log.stats.clone(),
                sm_stats: sm.stats(),
                forwarded: AtomicU64::new(0),
                diverged: sm.diverged(),
                sm,
                app,
                app_conns: Default::default(),
                db,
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
            checks: self.sm_stats.checks.load(Relaxed),
            checks_compared: self.sm_stats.checks_compared.load(Relaxed),
            last_check: self.sm.last_check().0,
            diverged: self.diverged.borrow().clone(),
        }
    }

    /// The cluster's replicas, as this one knows them.
    pub fn members(&self) -> Members {
        let m = self
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        let m = m.membership();
        let voters: std::collections::BTreeSet<u64> = m.voter_ids().collect();
        let mut out = Members::default();
        for (id, node) in m.nodes() {
            if voters.contains(id) {
                out.voters.insert(*id, node.addr.clone());
            } else {
                out.learners.insert(*id, node.addr.clone());
            }
        }
        out
    }

    /// Add a replica to the cluster, on the leader: `id` is a number no
    /// replica of this cluster has had, `addr` is where it listens, and
    /// it was started to join ([`ReplOpts::join`]) on an empty
    /// directory. It is first sent the state (a snapshot, then the log)
    /// without a vote, and made a voter once it has caught up, so the
    /// cluster never depends on a replica that holds nothing. Returns
    /// when it votes. Blocking.
    ///
    /// A replica is never added under the id of one that was lost: what
    /// that one promised (its vote, the entries it acknowledged) went
    /// with its disk, and a blank node answering to its name could
    /// promise the opposite. Add the replacement under a new id, then
    /// remove the old one.
    pub fn add_replica(&self, id: u64, addr: &str) -> Result<(), MemberError> {
        let now = self.members();
        if now.voters.contains_key(&id) {
            return Ok(());
        }
        self.rt.block_on(async {
            if !now.learners.contains_key(&id) {
                self.raft
                    .add_learner(id, BasicNode::new(addr), true)
                    .await
                    .map_err(member_err)?;
            }
            self.raft
                .change_membership(ChangeMembers::AddVoterIds([id].into()), false)
                .await
                .map_err(member_err)?;
            Ok(())
        })
    }

    /// Remove a replica from the cluster, on the leader; the leader
    /// itself included, which then hands over (the others elect one of
    /// themselves). The removed replica's process is the caller's to
    /// stop: nothing more is sent to it, and it may never learn it was
    /// removed. Refused if it would leave no voter. Blocking.
    pub fn remove_replica(&self, id: u64) -> Result<(), MemberError> {
        let now = self.members();
        let change = if now.voters.contains_key(&id) {
            if now.voters.len() == 1 {
                return Err(MemberError::Refused(format!(
                    "replica {id} is the only voter"
                )));
            }
            ChangeMembers::RemoveVoters([id].into())
        } else if now.learners.contains_key(&id) {
            ChangeMembers::RemoveNodes([id].into())
        } else {
            return Ok(());
        };
        self.rt.block_on(async {
            self.raft
                .change_membership(change, false)
                .await
                .map_err(member_err)?;
            Ok(())
        })
    }

    /// The replica this one believes leads, itself included.
    pub fn leader(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().current_leader
    }

    /// Answer the application's calls from other replicas
    /// ([`app_call`](Self::app_call), [`app_stream`](Self::app_stream))
    /// with these. Both run on a blocking thread of this node's runtime.
    pub fn serve_app(&self, call: AppCall, stream: AppStream) {
        self.app.set(call, stream);
    }

    fn app_net(&self, target: u64) -> io::Result<Net> {
        if let Some(n) = self
            .app_conns
            .lock()
            .unwrap()
            .get_mut(&target)
            .and_then(Vec::pop)
        {
            return Ok(n);
        }
        self.peers
            .net(target)
            .ok_or_else(|| io::Error::other(format!("no replica {target}")))
    }

    /// Call replica `target`'s application handler: bytes in, bytes out.
    /// The answer arrives on the receiver, which can be awaited on any
    /// runtime. An error says nothing about whether the handler ran.
    pub fn app_call_start(
        &self,
        target: u64,
        req: Vec<u8>,
        ttl: Duration,
    ) -> oneshot::Receiver<io::Result<Vec<u8>>> {
        let (tx, rx) = oneshot::channel();
        let mut net = match self.app_net(target) {
            Ok(n) => n,
            Err(e) => {
                let _ = tx.send(Err(e));
                return rx;
            }
        };
        let pool = self.app_conns.clone();
        self.rt.spawn(async move {
            let r = net.app(req, ttl).await;
            if r.is_ok() {
                let mut pool = pool.lock().unwrap();
                let idle = pool.entry(target).or_default();
                if idle.len() < 64 {
                    idle.push(net);
                }
            }
            let _ = tx.send(r);
        });
        rx
    }

    /// [`app_call_start`](Self::app_call_start), waited for. Blocking;
    /// for a thread outside any runtime.
    pub fn app_call(&self, target: u64, req: Vec<u8>, ttl: Duration) -> io::Result<Vec<u8>> {
        self.app_call_start(target, req, ttl)
            .blocking_recv()
            .unwrap_or_else(|_| Err(io::Error::other("node is shut down")))
    }

    /// Open a stream on replica `target`'s application handler and
    /// return its frames as they come. The stream ends (the receiver
    /// yields `None`) when the handler ends it, the connection is lost,
    /// or it could not be opened within `ttl`; dropping the receiver
    /// hangs up, which the handler's sender sees as closed.
    pub fn app_stream(&self, target: u64, req: Vec<u8>, ttl: Duration) -> mpsc::Receiver<Vec<u8>> {
        let (tx, rx) = mpsc::channel(1024);
        let Some(net) = self.peers.net(target) else {
            return rx;
        };
        self.rt.spawn(async move {
            let Ok(Ok(mut s)) = tokio::time::timeout(ttl, net.app_stream(req)).await else {
                return;
            };
            loop {
                tokio::select! {
                    _ = tx.closed() => return,
                    f = read_stream_frame(&mut s) => match f {
                        Ok(f) => {
                            if tx.send(f).await.is_err() {
                                return;
                            }
                        }
                        Err(_) => return,
                    },
                }
            }
        });
        rx
    }

    /// Why this replica stopped itself, if it did: its state was found
    /// different from the leader's, or from its own checksum. It no
    /// longer applies, answers or votes, and should not be read from.
    pub fn diverged(&self) -> Option<Divergence> {
        self.diverged.borrow().clone()
    }

    /// Put the leader's checksum in the log now (a no-op anywhere else),
    /// without waiting for the interval.
    pub fn check_now(&self) {
        if !self.raft.is_leader() {
            return;
        }
        let check = self.sm.last_check().0.unwrap_or(Check {
            at: 0,
            index: 0,
            digest: 0,
        });
        let _ = self.rt.block_on(self.raft.client_write(Cmd::Check(check)));
    }

    /// Run `f` on this replica's machine, outside the log: for tests
    /// that need a replica to be wrong.
    #[doc(hidden)]
    pub fn with_machine_for_test<R>(&self, f: impl FnOnce(&mut Machine) -> R) -> R {
        self.sm.with_machine(f)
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

    /// As [`propose`](Self::propose), but on this node or nowhere: for
    /// what was checked against state that only the leader keeps, which
    /// another leader would log without knowing of it.
    pub fn propose_here(&self, ops: &[Op]) -> Result<Vec<Result<u64, ApplyError>>, ProposeError> {
        let batch = Cmd::Batch(Batch::encode(ops));
        match self.rt.block_on(self.raft.client_write(batch)) {
            Ok(r) => Ok(r.data.into_results()),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(_))) => {
                Err(ProposeError::NotLeading)
            }
            Err(RaftError::Fatal(e)) => Err(ProposeError::Fatal(e.to_string())),
            Err(e) => Err(ProposeError::Unknown(e.to_string())),
        }
    }

    async fn propose_async(&self, batch: Batch) -> Result<Applied, ProposeError> {
        let deadline = Instant::now() + self.propose_timeout;
        loop {
            // Try here first: a leader takes it, anyone else says who is.
            let leader = match self.raft.client_write(Cmd::Batch(batch.clone())).await {
                Ok(r) => return Ok(r.data),
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(f))) => f.leader_id,
                Err(RaftError::Fatal(e)) => return Err(ProposeError::Fatal(e.to_string())),
                Err(e) => return Err(ProposeError::Unknown(e.to_string())),
            };
            if let Some(leader) = leader.filter(|l| *l != self.id) {
                match self.forward(leader, &batch, deadline).await {
                    Ok(applied) => {
                        self.forwarded.fetch_add(1, Relaxed);
                        self.wait_applied(applied.index, deadline).await;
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
        let Some(fresh) = self.peers.net(leader) else {
            return Err(ForwardError::NotLeader(None));
        };
        let ttl = deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(100));
        // One forwarding connection per peer; the store proposes one
        // batch at a time, so the lock is never contended.
        let mut pool = self.forwarders.lock().await;
        let net = pool.entry(leader).or_insert(fresh);
        net.forward(batch, ttl).await
    }

    /// The barrier of a linearizable read: returns once this replica's
    /// machine holds every write that was acknowledged, on any replica,
    /// before the call. The caller then reads the local machine.
    ///
    /// The leader confirms with a quorum that it still leads and names
    /// its commit position (Raft's ReadIndex); a follower asks the
    /// leader for that and waits to have applied it. A replica that
    /// cannot find a leader with a quorum within the timeout answers
    /// `NoQuorum` rather than serve what it has: that is the replica
    /// that was partitioned away, or paused, and does not know it.
    ///
    /// Safe from any runtime or thread; it only waits on a channel.
    pub async fn read_barrier(&self) -> Result<(), ReadError> {
        let (tx, rx) = oneshot::channel();
        if self.readers.send(tx).is_err() {
            return Err(ReadError::Fatal("node is shut down".into()));
        }
        match tokio::time::timeout(self.read_timeout + Duration::from_secs(1), rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err(ReadError::Fatal("node is shut down".into())),
            Err(_) => Err(ReadError::NoQuorum),
        }
    }

    /// [`read_barrier`](Self::read_barrier) for a thread outside any
    /// runtime, giving up after `timeout` (or the node's read timeout).
    pub fn read_barrier_blocking(&self, timeout: Option<Duration>) -> Result<(), ReadError> {
        let (tx, rx) = oneshot::channel();
        if self.readers.send(tx).is_err() {
            return Err(ReadError::Fatal("node is shut down".into()));
        }
        let wait = timeout.unwrap_or(self.read_timeout + Duration::from_secs(1));
        self.rt.block_on(async {
            match tokio::time::timeout(wait, rx).await {
                Ok(Ok(r)) => r,
                Ok(Err(_)) => Err(ReadError::Fatal("node is shut down".into())),
                Err(_) => Err(ReadError::NoQuorum),
            }
        })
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
    /// Returns once the database is closed: the sync and snapshot
    /// threads end when Raft lets go of the stores, and the last of them
    /// to hold the database would otherwise close it whenever it got to
    /// it, under a restart of the same directory or the process's exit.
    pub fn shutdown(self) {
        let Node {
            rt, raft, sm, db, ..
        } = self;
        let _ = rt.block_on(raft.shutdown());
        drop((raft, sm));
        rt.shutdown_timeout(Duration::from_secs(2));
        let t = Instant::now();
        while Arc::strong_count(&db) > 1 && t.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

/// Put a single-node store's objects (the family `family`, exported at
/// operation index `index`) through this replica's log, as the leader of
/// a cluster of one: `Load` entries of a few megabytes each.
async fn import_store(
    raft: &Raft,
    db: &Arc<Db>,
    index: u64,
    family: &str,
    fail_after: Option<usize>,
) -> io::Result<()> {
    let t = Instant::now();
    while !raft.is_leader() {
        if t.elapsed() > Duration::from_secs(30) {
            return Err(io::Error::other("this replica did not come to lead"));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let cf = db
        .cf_handle(family)
        .ok_or_else(|| io::Error::other("the exported object set is gone"))?;
    let mut reset = Some(index);
    let mut chunk: Vec<(serde_bytes::ByteBuf, serde_bytes::ByteBuf)> = Vec::new();
    let mut bytes = 0usize;
    let mut sent = 0usize;
    let mut send = async |chunk: &mut Vec<_>, reset: &mut Option<u64>| -> io::Result<()> {
        if fail_after.is_some_and(|n| sent >= n) {
            return Err(io::Error::other("stopped by the test"));
        }
        let load = Load {
            reset: reset.take(),
            objects: std::mem::take(chunk),
        };
        raft.client_write(Cmd::Load(load))
            .await
            .map_err(io::Error::other)?;
        sent += 1;
        Ok(())
    };
    for item in db.iterator_cf(&cf, rocksdb::IteratorMode::Start) {
        let (k, v) = item.map_err(db_err)?;
        bytes += k.len() + v.len();
        chunk.push((
            serde_bytes::ByteBuf::from(k.into_vec()),
            serde_bytes::ByteBuf::from(v.into_vec()),
        ));
        if bytes >= 4 << 20 {
            bytes = 0;
            send(&mut chunk, &mut reset).await?;
        }
    }
    // The last chunk, or the only one: an empty store still has an
    // index to move to.
    if !chunk.is_empty() || reset.is_some() {
        send(&mut chunk, &mut reset).await?;
    }
    Ok(())
}

/// One read-index round at a time, for everyone waiting.
struct ReadRound {
    id: u64,
    raft: Raft,
    peers: Peers,
    applied_log: watch::Receiver<u64>,
    timeout: Duration,
    /// Connections for read-index calls, apart from the ones batches are
    /// forwarded on: a read must not queue behind a write in flight.
    net: HashMap<u64, Net>,
}

impl ReadRound {
    async fn run(&mut self) -> Result<(), ReadError> {
        let deadline = Instant::now() + self.timeout;
        loop {
            // Here first: the leader answers, anyone else says who is.
            let leader = match read_index(&self.raft).await {
                Ok(index) => return self.wait_applied(index, deadline).await,
                Err(ForwardError::NotLeader(l)) => l,
                Err(ForwardError::Unknown(e)) => return Err(ReadError::Fatal(e)),
            };
            if let Some(leader) = leader.filter(|l| *l != self.id) {
                if let Some(fresh) = self.peers.net(leader) {
                    let ttl = deadline
                        .saturating_duration_since(Instant::now())
                        .clamp(Duration::from_millis(50), Duration::from_secs(1));
                    let net = self.net.entry(leader).or_insert(fresh);
                    // Whatever goes wrong with the one we asked, the
                    // answer is the same: ask again, whoever leads then.
                    if let Ok(index) = net.read_index(ttl).await {
                        return self.wait_applied(index, deadline).await;
                    }
                }
            }
            if Instant::now() >= deadline {
                return Err(ReadError::NoQuorum);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Wait for this machine to have applied the entry at `index`. A
    /// read index is a promise about the committed log, so the wait
    /// always ends on a replica that is receiving it; one that is not
    /// (cut off after the leader answered) gives up at the deadline.
    async fn wait_applied(&mut self, index: u64, deadline: Instant) -> Result<(), ReadError> {
        match tokio::time::timeout_at(
            deadline.into(),
            self.applied_log.wait_for(|next| *next > index),
        )
        .await
        {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(_)) => Err(ReadError::Fatal("state machine is gone".into())),
            Err(_) => Err(ReadError::NoQuorum),
        }
    }
}

#[allow(dead_code)]
fn _assert_send_sync<T: Send + Sync>() {}
#[allow(dead_code)]
fn _node_is_shareable() {
    _assert_send_sync::<Node>();
    let _ = std::marker::PhantomData::<TypeConfig>;
}
