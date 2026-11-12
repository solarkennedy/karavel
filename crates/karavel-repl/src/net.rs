//! The transport (ARCHITECTURE.md §7): TCP.
//!
//! A connection opens with a handshake naming the node it means to reach
//! (an address can come to belong to another node; a replica must not
//! take another's entries), then carries requests and responses in turn
//! as length-prefixed frames. Raft's own calls (append, vote, pre-vote,
//! snapshot) and one of Karavel's (a follower forwarding a proposer's
//! batch to the leader) share the framing.
//!
//! A snapshot is streamed: a header frame with the vote, the snapshot's
//! meta and its operation index, then the object set in chunks read
//! straight from the sender's snapshot family and written straight into
//! a fresh family in the receiver's database, then an empty frame. The
//! receiver hands the family to Raft, which installs it.
//!
//! Two more calls carry whatever the application above gives them, to
//! a handler the callee's application registered ([`AppHandlers`]): one
//! request for one response, and one request answered by frames until
//! either side closes. That is how a store passes to the leader what
//! only the leader holds (Leases), without this crate knowing what a
//! Lease is.
//!
//! With TLS (`tls.rs`) both ends of a connection present a certificate
//! from the cluster's CA and the callee's names the replica asked for.
//! Without it nothing here is encrypted or authenticated beyond the
//! node id in the handshake: the trusted network of §10.

use crate::sm::{SnapData, StateMachine};
use crate::tls::Conn;
use crate::types::{
    decode, encode, Applied, Batch, Cmd, Raft, Snapshot, SnapshotMeta, TypeConfig, Vote,
};
use karavel_core::state::log::{db_err, db_options};
use openraft::entry::RaftEntry;
use openraft::errors::{
    ClientWriteError, RPCError, RaftError, ReplicationClosed, StreamingError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, AppendResult, SnapshotResponse, VoteRequest,
    VoteResponse,
};
use openraft::BasicNode;
use rocksdb::IteratorMode;
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::io;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_rustls::{TlsAcceptor, TlsConnector};

const MAGIC: u64 = 0x4b52_564c_5241_4654; // "KRVLRAFT"
const MAX_FRAME: usize = 1 << 30;
const CHUNK: usize = 4 << 20;

#[derive(Serialize, Deserialize)]
enum Req {
    Append(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<TypeConfig>),
    PreVote(VoteRequest<TypeConfig>),
    /// Followed by object-set chunks and an empty frame.
    Snapshot {
        vote: Vote,
        meta: SnapshotMeta,
        index: u64,
    },
    Forward(Batch),
    /// A follower asking the leader for a read index: the log position a
    /// replica must have applied before a read is linearizable.
    ReadIndex,
    /// The application's own call: bytes in, bytes out.
    App(#[serde(with = "serde_bytes")] Vec<u8>),
    /// The application's own stream: answered by raw frames, not a
    /// `Resp`, until the callee's handler ends it or the caller hangs up.
    /// Nothing else follows on the connection.
    AppStream(#[serde(with = "serde_bytes")] Vec<u8>),
}

pub type AppCall = Arc<dyn Fn(Vec<u8>) -> Vec<u8> + Send + Sync>;
pub type AppStream = Arc<dyn Fn(Vec<u8>) -> mpsc::Receiver<Vec<u8>> + Send + Sync>;

/// What answers the application's calls on this node. Both are called
/// on a blocking thread of the node's runtime (`Handle::current()` is
/// the node's), and may block.
#[derive(Clone, Default)]
pub struct AppHandlers(Arc<RwLock<Option<(AppCall, AppStream)>>>);

impl AppHandlers {
    pub fn set(&self, call: AppCall, stream: AppStream) {
        *self.0.write().unwrap() = Some((call, stream));
    }

    fn get(&self) -> Option<(AppCall, AppStream)> {
        self.0.read().unwrap().clone()
    }
}

#[derive(Serialize, Deserialize)]
enum Resp {
    ReadIndex(Result<u64, ForwardError>),
    Append(AppendEntriesResponse<TypeConfig>),
    Vote(VoteResponse<TypeConfig>),
    Snapshot(SnapshotResponse<TypeConfig>),
    Forward(Result<Applied, ForwardError>),
    App(#[serde(with = "serde_bytes")] Vec<u8>),
    /// The callee's Raft has stopped, or the request made no sense.
    Failed(String),
}

/// Why a forwarded batch was not applied.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ForwardError {
    /// The callee is not the leader and did not append the batch; it
    /// names the leader if it knows one.
    NotLeader(Option<u64>),
    /// The callee appended the batch and then lost the log position, or
    /// stopped: the batch may or may not come to be applied.
    Unknown(String),
}

async fn write_frame(s: &mut Conn, payload: &[u8]) -> io::Result<()> {
    s.write_all(&(payload.len() as u32).to_le_bytes()).await?;
    s.write_all(payload).await?;
    // Under TLS a write may sit in the session until it is flushed.
    s.flush().await
}

async fn read_frame(s: &mut Conn) -> io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    s.read_exact(&mut len).await?;
    let len = u32::from_le_bytes(len) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut buf = vec![0u8; len];
    s.read_exact(&mut buf).await?;
    Ok(buf)
}

/// One peer, one connection, opened when first needed and reopened after
/// any failure.
pub struct Net {
    me: u64,
    target: u64,
    addr: String,
    tls: Option<TlsConnector>,
    conn: Option<Conn>,
}

/// A call that failed: before anything was sent (the peer cannot have
/// acted on it), or at some later point (it may have).
pub enum CallError {
    NotSent(io::Error),
    Lost(io::Error),
}

impl CallError {
    fn into_io(self) -> io::Error {
        match self {
            CallError::NotSent(e) | CallError::Lost(e) => e,
        }
    }
}

impl Net {
    pub fn new(me: u64, target: u64, addr: String, tls: Option<TlsConnector>) -> Net {
        Net {
            me,
            target,
            addr,
            tls,
            conn: None,
        }
    }

    async fn connect(&mut self) -> io::Result<&mut Conn> {
        if self.conn.is_none() {
            let tcp = TcpStream::connect(&self.addr).await?;
            tcp.set_nodelay(true)?;
            let mut s = Conn::client(tcp, self.tls.as_ref(), self.target).await?;
            let mut hello = Vec::with_capacity(24);
            for v in [MAGIC, self.target, self.me] {
                hello.extend_from_slice(&v.to_le_bytes());
            }
            s.write_all(&hello).await?;
            s.flush().await?;
            let mut ok = [0u8; 1];
            s.read_exact(&mut ok).await?;
            if ok[0] != 1 {
                return Err(io::Error::other(format!(
                    "{} is not node {}",
                    self.addr, self.target
                )));
            }
            self.conn = Some(s);
        }
        Ok(self.conn.as_mut().expect("just connected"))
    }

    async fn call_inner(&mut self, req: &Req) -> Result<Resp, CallError> {
        let body = encode(req).map_err(CallError::NotSent)?;
        let s = self.connect().await.map_err(CallError::NotSent)?;
        let r = async {
            write_frame(s, &body).await?;
            decode::<Resp>(&read_frame(s).await?)
        }
        .await;
        if r.is_err() {
            self.conn = None;
        }
        r.map_err(CallError::Lost)
    }

    async fn call(&mut self, req: &Req, ttl: Duration) -> Result<Resp, CallError> {
        // A link cut on purpose (`faults`): the request goes nowhere and
        // the caller finds out by waiting, as it would.
        if crate::faults::dropped(self.me, self.target) {
            self.conn = None;
            tokio::time::sleep(ttl).await;
            return Err(CallError::Lost(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("no answer from node {} in {ttl:?} (fault)", self.target),
            )));
        }
        match tokio::time::timeout(ttl, self.call_inner(req)).await {
            Ok(r) => r,
            Err(_) => {
                self.conn = None;
                Err(CallError::Lost(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("no answer from node {} in {ttl:?}", self.target),
                )))
            }
        }
    }

    /// Send a proposer's batch to this peer, which applies it if it is
    /// the leader.
    pub async fn forward(&mut self, batch: &Batch, ttl: Duration) -> Result<Applied, ForwardError> {
        // The enum owns its batch; the copy is one memcpy of a batch that
        // is about to be serialized anyway.
        match self.call(&Req::Forward(batch.clone()), ttl).await {
            Ok(Resp::Forward(r)) => r,
            Ok(Resp::Failed(e)) => Err(ForwardError::Unknown(e)),
            Ok(_) => Err(ForwardError::Unknown("unexpected response".into())),
            Err(CallError::NotSent(_)) => Err(ForwardError::NotLeader(None)),
            Err(CallError::Lost(e)) => Err(ForwardError::Unknown(e.to_string())),
        }
    }
}

/// The leader's part of a linearizable read (Raft §6.4, ReadIndex): take
/// the commit position (no lower than this term's first entry) and
/// confirm with a quorum that this node still leads, so no other leader
/// can have committed past it. `NotLeader` if it is not the leader or
/// cannot reach a quorum.
pub(crate) async fn read_index(raft: &Raft) -> Result<u64, ForwardError> {
    use openraft::errors::LinearizableReadError;
    use openraft::raft::ReadPolicy;
    match raft.get_read_linearizer(ReadPolicy::ReadIndex).await {
        Ok(lin) => Ok(lin.read_log_id().log_id().index()),
        Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(f))) => {
            Err(ForwardError::NotLeader(f.leader_id))
        }
        Err(RaftError::APIError(LinearizableReadError::QuorumNotEnough(_))) => {
            Err(ForwardError::NotLeader(None))
        }
        Err(RaftError::Fatal(e)) => Err(ForwardError::Unknown(e.to_string())),
    }
}

impl Net {
    /// The application's call, to this peer's handler.
    pub async fn app(&mut self, req: Vec<u8>, ttl: Duration) -> io::Result<Vec<u8>> {
        match self.call(&Req::App(req), ttl).await {
            Ok(Resp::App(r)) => Ok(r),
            Ok(Resp::Failed(e)) => Err(io::Error::other(e)),
            Ok(_) => Err(io::Error::other("unexpected response")),
            Err(e) => Err(e.into_io()),
        }
    }

    /// Open the application's stream on this peer: the request is sent
    /// and the connection, on which the answer's frames arrive
    /// ([`read_stream_frame`]), is handed over.
    pub async fn app_stream(mut self, req: Vec<u8>) -> io::Result<Conn> {
        if crate::faults::dropped(self.me, self.target) {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "link down (fault)"));
        }
        let body = encode(&Req::AppStream(req))?;
        let s = self.connect().await?;
        write_frame(s, &body).await?;
        Ok(self.conn.take().expect("connected"))
    }

    /// Ask this peer, as leader, for a read index.
    pub async fn read_index(&mut self, ttl: Duration) -> Result<u64, ForwardError> {
        match self.call(&Req::ReadIndex, ttl).await {
            Ok(Resp::ReadIndex(r)) => r,
            Ok(Resp::Failed(e)) => Err(ForwardError::Unknown(e)),
            Ok(_) => Err(ForwardError::Unknown("unexpected response".into())),
            Err(e) => Err(ForwardError::Unknown(e.into_io().to_string())),
        }
    }
}

fn unreachable(e: io::Error) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(&e))
}

fn unexpected() -> RPCError<TypeConfig> {
    unreachable(io::Error::other("unexpected response"))
}

impl RaftNetworkV2<TypeConfig> for Net {
    type SnapshotData = SnapData;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let prev = rpc.prev_log_id;
        let last = rpc.entries.last().map(|e| e.log_id()).or(prev);
        match self.call(&Req::Append(rpc), option.hard_ttl()).await {
            Ok(Resp::Append(r)) => Ok(r.into_append_result(prev, last)),
            Ok(Resp::Failed(e)) => Err(unreachable(io::Error::other(e))),
            Ok(_) => Err(unexpected()),
            Err(e) => Err(unreachable(e.into_io())),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match self.call(&Req::Vote(rpc), option.hard_ttl()).await {
            Ok(Resp::Vote(r)) => Ok(r),
            Ok(Resp::Failed(e)) => Err(unreachable(io::Error::other(e))),
            Ok(_) => Err(unexpected()),
            Err(e) => Err(unreachable(e.into_io())),
        }
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match self.call(&Req::PreVote(rpc), option.hard_ttl()).await {
            Ok(Resp::Vote(r)) => Ok(r),
            Ok(Resp::Failed(e)) => Err(unreachable(io::Error::other(e))),
            Ok(_) => Err(unexpected()),
            Err(e) => Err(unreachable(e.into_io())),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot<SnapData>,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let send = async {
            let header = encode(&Req::Snapshot {
                vote,
                meta: snapshot.meta.clone(),
                index: snapshot.snapshot.index,
            })?;
            // The family is walked on a thread of its own (the iterator
            // borrows the database and blocks on disk).
            let (tx, mut rx) = tokio::sync::mpsc::channel::<io::Result<Vec<u8>>>(4);
            let data = snapshot.snapshot.clone();
            std::thread::Builder::new()
                .name("raft-snapshot-send".into())
                .spawn(move || {
                    let Some(cf) = data.db.cf_handle(&data.cf) else {
                        let _ = tx.blocking_send(Err(io::Error::other("snapshot family is gone")));
                        return;
                    };
                    let mut chunk = Vec::with_capacity(CHUNK + (1 << 16));
                    for item in data.db.iterator_cf(&cf, IteratorMode::Start) {
                        let (k, v) = match item {
                            Ok(kv) => kv,
                            Err(e) => {
                                let _ = tx.blocking_send(Err(db_err(e)));
                                return;
                            }
                        };
                        chunk.extend_from_slice(&(k.len() as u32).to_le_bytes());
                        chunk.extend_from_slice(&(v.len() as u32).to_le_bytes());
                        chunk.extend_from_slice(&k);
                        chunk.extend_from_slice(&v);
                        if chunk.len() >= CHUNK {
                            let full = std::mem::replace(
                                &mut chunk,
                                Vec::with_capacity(CHUNK + (1 << 16)),
                            );
                            if tx.blocking_send(Ok(full)).is_err() {
                                return;
                            }
                        }
                    }
                    if !chunk.is_empty() {
                        let _ = tx.blocking_send(Ok(chunk));
                    }
                })?;
            self.conn = None;
            let s = self.connect().await?;
            write_frame(s, &header).await?;
            while let Some(chunk) = rx.recv().await {
                write_frame(s, &chunk?).await?;
            }
            write_frame(s, &[]).await?;
            decode::<Resp>(&read_frame(s).await?)
        };
        tokio::pin!(cancel);
        let r = tokio::select! {
            r = send => r,
            closed = &mut cancel => {
                self.conn = None;
                return Err(StreamingError::Closed(closed));
            }
        };
        match r {
            Ok(Resp::Snapshot(r)) => Ok(r),
            Ok(Resp::Failed(e)) => {
                self.conn = None;
                Err(StreamingError::Unreachable(Unreachable::new(
                    &io::Error::other(e),
                )))
            }
            Ok(_) => Err(StreamingError::Unreachable(Unreachable::new(
                &io::Error::other("unexpected response"),
            ))),
            Err(e) => {
                self.conn = None;
                Err(StreamingError::Unreachable(Unreachable::new(&e)))
            }
        }
    }
}

pub struct NetFactory {
    pub me: u64,
    pub tls: Option<TlsConnector>,
}

impl RaftNetworkFactory<TypeConfig> for NetFactory {
    type Network = Net;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Net {
        Net::new(self.me, target, node.addr.clone(), self.tls.clone())
    }
}

/// Accept peers until the listener fails.
pub async fn serve(
    listener: TcpListener,
    me: u64,
    raft: Raft,
    sm: StateMachine,
    app: AppHandlers,
    tls: Option<TlsAcceptor>,
) {
    loop {
        let Ok((tcp, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let (raft, sm, app, tls) = (raft.clone(), sm.clone(), app.clone(), tls.clone());
        tokio::spawn(async move {
            let _ = tcp.set_nodelay(true);
            // A caller that does not complete the handshake (no
            // certificate from the cluster's CA, or no TLS at all) is
            // dropped here, before a byte of the protocol is read.
            let hello = Duration::from_secs(10);
            let Ok(Ok(conn)) = tokio::time::timeout(hello, Conn::server(tcp, tls.as_ref())).await
            else {
                return;
            };
            // A peer going away ends its connection; nothing to report.
            let _ = serve_conn(conn, me, raft, sm, app).await;
        });
    }
}

/// The next frame of an application stream.
pub async fn read_stream_frame(s: &mut Conn) -> io::Result<Vec<u8>> {
    read_frame(s).await
}

async fn serve_conn(
    mut s: Conn,
    me: u64,
    raft: Raft,
    sm: StateMachine,
    app: AppHandlers,
) -> io::Result<()> {
    let mut hello = [0u8; 24];
    s.read_exact(&mut hello).await?;
    let word = |i: usize| u64::from_le_bytes(hello[i * 8..i * 8 + 8].try_into().unwrap());
    if word(0) != MAGIC || word(1) != me {
        s.write_all(&[0]).await?;
        s.flush().await?;
        return Ok(());
    }
    s.write_all(&[1]).await?;
    s.flush().await?;
    let from = word(2);
    loop {
        let req: Req = decode(&read_frame(&mut s).await?)?;
        // A request that got through a link cut on purpose is not
        // answered while it is cut (`faults`).
        while crate::faults::dropped(from, me) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let resp = match req {
            Req::Append(r) => match raft.append_entries(r).await {
                Ok(result) => Resp::Append(AppendEntriesResponse::from(result)),
                Err(e) => Resp::Failed(e.to_string()),
            },
            Req::Vote(r) => match raft.vote(r).await {
                Ok(v) => Resp::Vote(v),
                Err(e) => Resp::Failed(e.to_string()),
            },
            Req::PreVote(r) => match raft.pre_vote(r).await {
                Ok(v) => Resp::Vote(v),
                Err(e) => Resp::Failed(e.to_string()),
            },
            Req::Snapshot { vote, meta, index } => {
                let data = receive_object_set(&mut s, &sm, index).await?;
                match raft
                    .install_full_snapshot(
                        vote,
                        Snapshot::<SnapData> {
                            meta,
                            snapshot: data,
                        },
                    )
                    .await
                {
                    Ok(r) => Resp::Snapshot(r),
                    Err(e) => Resp::Failed(e.to_string()),
                }
            }
            Req::ReadIndex => Resp::ReadIndex(read_index(&raft).await),
            Req::App(b) => match app.get() {
                Some((call, _)) => match tokio::task::spawn_blocking(move || call(b)).await {
                    Ok(out) => Resp::App(out),
                    Err(e) => Resp::Failed(e.to_string()),
                },
                None => Resp::Failed("no application handler".into()),
            },
            Req::AppStream(b) => {
                let Some((_, stream)) = app.get() else {
                    return Ok(());
                };
                let mut frames = tokio::task::spawn_blocking(move || stream(b))
                    .await
                    .map_err(io::Error::other)?;
                let (mut rd, mut wr) = tokio::io::split(&mut s);
                let mut hung_up = [0u8; 1];
                loop {
                    tokio::select! {
                        f = frames.recv() => match f {
                            Some(f) => {
                                wr.write_all(&(f.len() as u32).to_le_bytes()).await?;
                                wr.write_all(&f).await?;
                                wr.flush().await?;
                            }
                            None => return Ok(()),
                        },
                        // The caller sends nothing more: anything read
                        // here is its end of the connection closing.
                        _ = rd.read(&mut hung_up) => return Ok(()),
                        _ = tokio::time::sleep(Duration::from_millis(100)) => {
                            if crate::faults::dropped(from, me) {
                                return Ok(());
                            }
                        }
                    }
                }
            }
            Req::Forward(batch) => {
                Resp::Forward(match raft.client_write(Cmd::Batch(batch)).await {
                    Ok(r) => Ok(r.data),
                    Err(RaftError::APIError(ClientWriteError::ForwardToLeader(f))) => {
                        Err(ForwardError::NotLeader(f.leader_id))
                    }
                    Err(e) => Err(ForwardError::Unknown(e.to_string())),
                })
            }
        };
        write_frame(&mut s, &encode(&resp)?).await?;
    }
}

/// Read object-set chunks into a fresh family of this replica's database.
async fn receive_object_set(s: &mut Conn, sm: &StateMachine, index: u64) -> io::Result<SnapData> {
    let db = sm.db().clone();
    let cf = sm.fresh_family(index);
    db.create_cf(&cf, &db_options()).map_err(db_err)?;
    loop {
        let chunk = read_frame(s).await?;
        if chunk.is_empty() {
            break;
        }
        let (db, cf) = (db.clone(), cf.clone());
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let handle = db.cf_handle(&cf).expect("just created");
            let mut batch = rocksdb::WriteBatch::default();
            let mut b = &chunk[..];
            while !b.is_empty() {
                if b.len() < 8 {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot chunk"));
                }
                let klen = u32::from_le_bytes(b[0..4].try_into().unwrap()) as usize;
                let vlen = u32::from_le_bytes(b[4..8].try_into().unwrap()) as usize;
                if b.len() < 8 + klen + vlen {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot chunk"));
                }
                batch.put_cf(&handle, &b[8..8 + klen], &b[8 + klen..8 + klen + vlen]);
                b = &b[8 + klen + vlen..];
            }
            db.write(batch).map_err(db_err)
        })
        .await
        .map_err(io::Error::other)??;
    }
    Ok(SnapData { db, cf, index })
}
