//! The north door's storage seam: the etcd v3 gRPC API over a unix socket,
//! served from the gateway's store, so the **stock `kube-apiserver`**
//! (`--etcd-servers=unix://...`) is the north door (ARCHITECTURE.md §3
//! "`karavel-api`"). The apiserver brings the whole semantic surface
//! (server-side apply, admission, conversion, discovery, RBAC); this
//! module gives it the one thing it needs from a store: keys, versioned
//! values, compare-and-swap transactions, and watches from a revision.
//!
//! What is mapped (`keys`): `/registry/<resource>/[<ns>/]<name>` for the
//! kinds the gateway serves (`store::KINDS`), so a pod the apiserver
//! writes is the pod the scheduler binds and kwok runs; every other key
//! goes to the opaque kind as bytes, keyed by the etcd key itself.
//! Revisions are the applier's log index (`resourceVersion`); Leases keep
//! their soft version space, consistent within the kind, which is all the
//! apiserver's per-resource caches need. Not here: list at an older
//! revision (pages after the first are read at the current one), lease
//! TTLs beyond a best-effort sweep, `version`/`create_revision` beyond
//! what the apiserver reads (`COMPATIBILITY.md` §3).

// tonic's service traits return `Result<_, tonic::Status>`; the helpers
// here match them rather than box the error.
#![allow(clippy::result_large_err)]

use crate::proto;
use crate::store::{
    ApiError, Event, EventType, Keeper, ListAtErr, Store, WatchErr, KINDS, LEASE, OPAQUE,
};
use crate::ServerHandle;
use bytes::Bytes;
use karavel_core::state::ApplyError;
use pb::etcdserverpb::{
    cluster_server::{Cluster, ClusterServer},
    compare,
    kv_server::{Kv, KvServer},
    lease_server::{Lease, LeaseServer},
    maintenance_server::{Maintenance, MaintenanceServer},
    request_op, response_op,
    watch_request::RequestUnion,
    watch_server::{Watch, WatchServer},
    *,
};
use pb::mvccpb::{event::EventType as PbType, Event as PbEvent, KeyValue};
use std::collections::HashMap;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

#[allow(clippy::all)]
pub mod pb {
    pub mod mvccpb {
        tonic::include_proto!("mvccpb");
    }
    pub mod authpb {
        tonic::include_proto!("authpb");
    }
    pub mod etcdserverpb {
        tonic::include_proto!("etcdserverpb");
    }
}

const VERSION: &str = "3.6.16";
const REGISTRY: &str = "/registry/";

/// `KARAVEL_ETCD_TRACE=1`: one line per request on stderr.
fn trace_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("KARAVEL_ETCD_TRACE").is_some())
}

macro_rules! trace {
    ($($arg:tt)*) => {
        if trace_on() {
            let t = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0);
            eprintln!("etcd: {}.{:03} {}", t / 1000, t % 1000, format!($($arg)*));
        }
    };
}

// ---- Keys ---------------------------------------------------------------

/// etcd resource path → kind. The apiserver's paths are not always the
/// plural (`minions`, `services/specs`).
const RESOURCES: &[(&str, usize)] = &[
    ("pods", crate::store::POD),
    ("minions", crate::store::NODE),
    ("leases", LEASE),
    ("events", crate::store::EVENT),
    ("namespaces", crate::store::NAMESPACE),
    ("services/specs", crate::store::SERVICE),
    ("configmaps", crate::store::CONFIGMAP),
    ("secrets", crate::store::SECRET),
    ("serviceaccounts", crate::store::SERVICEACCOUNT),
    ("runtimeclasses", crate::store::RUNTIMECLASS),
    ("csidrivers", crate::store::CSIDRIVER),
    ("csinodes", crate::store::CSINODE),
    (
        "podcertificaterequests",
        crate::store::PODCERTIFICATEREQUEST,
    ),
    ("resourceslices", crate::store::RESOURCESLICE),
];

fn resource_path(k: usize) -> &'static str {
    RESOURCES
        .iter()
        .find(|(_, kk)| *kk == k)
        .map(|(p, _)| *p)
        .expect("kind has a resource path")
}

/// The kind a key or key prefix names, and what follows the resource
/// path (`""`, `"<ns>/"`, `"<ns>/<name>"`, or `"<name>"`).
fn resource_of(key: &str) -> Option<(usize, &str)> {
    let rest = key.strip_prefix(REGISTRY)?;
    RESOURCES.iter().find_map(|(p, k)| {
        let r = rest.strip_prefix(p)?;
        match r.strip_prefix('/') {
            Some(r) => Some((*k, r)),
            None if r.is_empty() => Some((*k, "")),
            None => None,
        }
    })
}

/// The kind a key is *about*, object or not: the apiserver asks for a
/// resource's current revision with a single-key Get on the bare prefix
/// (`/registry/leases`), and the answer must be in that kind's revision
/// space (Leases have their own).
fn kind_hint(key: &str) -> usize {
    resource_of(key).map(|(k, _)| k).unwrap_or(OPAQUE)
}

/// Where one exact key lives.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Loc {
    k: usize,
    ns: String,
    name: String,
}

fn loc_of(key: &str) -> Loc {
    if let Some((k, rest)) = resource_of(key) {
        if KINDS[k].namespaced {
            if let Some((ns, name)) = rest.split_once('/') {
                if !ns.is_empty() && !name.is_empty() && !name.contains('/') {
                    return Loc {
                        k,
                        ns: ns.to_string(),
                        name: name.to_string(),
                    };
                }
            }
        } else if !rest.is_empty() && !rest.contains('/') {
            return Loc {
                k,
                ns: String::new(),
                name: rest.to_string(),
            };
        }
    }
    Loc {
        k: OPAQUE,
        ns: String::new(),
        name: opaque_name(key),
    }
}

/// Opaque objects are named by the whole etcd key, so any key the
/// apiserver uses (`compact_rev_key` has no prefix at all) round-trips.
fn opaque_name(key: &str) -> String {
    key.to_string()
}

/// The key just past every key with prefix `p`: etcd's `range_end` for a
/// prefix (last byte incremented).
fn prefix_end(p: &str) -> String {
    let mut b = p.as_bytes().to_vec();
    if let Some(last) = b.last_mut() {
        *last += 1;
    }
    String::from_utf8(b).unwrap_or_default()
}

fn etcd_key(k: usize, ns: &str, name: &str) -> String {
    if k == OPAQUE {
        return name.to_string();
    }
    let p = resource_path(k);
    if KINDS[k].namespaced {
        format!("{REGISTRY}{p}/{ns}/{name}")
    } else {
        format!("{REGISTRY}{p}/{name}")
    }
}

/// What to list for a key range `[key, end)`: the kind named by the
/// common prefix, narrowed to a namespace when the prefix contains one.
#[derive(Debug, Clone)]
struct Scope {
    k: usize,
    ns: Option<String>,
    /// Opaque kind: the name prefix to scan for.
    name_prefix: String,
}

fn scope_of(key: &str, end: &str) -> Scope {
    let lcp: String = key
        .chars()
        .zip(end.chars())
        .take_while(|(a, b)| a == b)
        .map(|(a, _)| a)
        .collect();
    if let Some((k, _)) = resource_of(&lcp) {
        // Narrow to a namespace only when the whole range lies inside it:
        // a continued page's key names one, its end does not.
        let ns = resource_of(key)
            .filter(|_| KINDS[k].namespaced)
            .and_then(|(_, rest)| rest.split_once('/'))
            .map(|(ns, _)| ns.to_string())
            .filter(|ns| {
                let p = format!("{REGISTRY}{}/{ns}/", resource_path(k));
                !ns.is_empty()
                    && key.starts_with(&p)
                    && !end.is_empty()
                    && end <= prefix_end(&p).as_str()
            });
        return Scope {
            k,
            ns,
            name_prefix: String::new(),
        };
    }
    Scope {
        k: OPAQUE,
        ns: None,
        name_prefix: opaque_name(&lcp),
    }
}

fn in_range(k: &str, key: &str, end: &str) -> bool {
    if end.is_empty() {
        k == key
    } else if end == "\0" {
        k >= key
    } else {
        k >= key && k < end
    }
}

// ---- Values -------------------------------------------------------------

/// The apiserver's stored bytes → the store's. Known kinds are stored as
/// the message inside the `runtime.Unknown` envelope; the opaque kind as
/// is (protobuf or JSON, the apiserver's choice).
fn unwrap_value(k: usize, value: &[u8]) -> Result<Bytes, Status> {
    if k == OPAQUE {
        return Ok(Bytes::copy_from_slice(value));
    }
    let (_, kind, inner) = proto::open_envelope(value)
        .map_err(|e| Status::invalid_argument(format!("{}: {e}", KINDS[k].kind)))?;
    if kind != KINDS[k].kind {
        return Err(Status::invalid_argument(format!(
            "key names a {} but the value is a {kind}",
            KINDS[k].kind
        )));
    }
    Ok(Bytes::from(inner))
}

fn wrap_value(k: usize, bytes: &[u8]) -> Vec<u8> {
    if k == OPAQUE {
        return bytes.to_vec();
    }
    proto::envelope(KINDS[k].api_version, KINDS[k].kind, bytes)
}

fn kv(key: String, value: Vec<u8>, created: u64, rv: u64) -> KeyValue {
    KeyValue {
        key: key.into_bytes(),
        create_revision: created as i64,
        mod_revision: rv as i64,
        version: if created == rv { 1 } else { 2 },
        value,
        lease: 0,
    }
}

fn utf8(b: &[u8]) -> Result<&str, Status> {
    std::str::from_utf8(b).map_err(|_| Status::invalid_argument("key is not UTF-8"))
}

// ---- The shim -----------------------------------------------------------

struct Leases {
    /// etcd lease id → (expiry, keys attached).
    by_id: HashMap<i64, (Instant, Vec<String>)>,
    next: i64,
}

/// Last value seen for each opaque key, and when it was deleted. A
/// Deleted event carries the previous object only while its arena slot
/// is still intact (COMPATIBILITY.md §3 "a watch record whose slot was
/// recycled is skipped"); the apiserver needs the previous value of
/// every delete, and for the known kinds the store re-encodes the
/// metadata it kept, but opaque bytes cannot be re-encoded, so the shim
/// remembers them. Opaque kinds are the off-scale-path ones.
#[derive(Default)]
struct OpaqueLast {
    by_key: HashMap<String, (Bytes, Option<Instant>)>,
}

#[derive(Clone)]
struct Shim {
    store: Arc<Store>,
    /// Lists at a revision (`store::Keeper`).
    keeper: Arc<Keeper>,
    leases: Arc<Mutex<Leases>>,
    next_watch: Arc<AtomicI64>,
    opaque_last: Arc<Mutex<OpaqueLast>>,
}

impl Shim {
    /// The current revision in the kind's space.
    fn rev(&self, k: usize) -> u64 {
        if k == LEASE {
            self.store.lease_rv()
        } else {
            self.store.current_rv()
        }
    }

    /// `Store::read_barrier`, failing the way etcd does without a leader.
    async fn barrier(&self) -> Result<(), Status> {
        self.store
            .read_barrier()
            .await
            .map_err(|e| Status::unavailable(format!("etcdserver: no leader ({})", e.message)))
    }

    fn header(&self, rev: u64) -> Option<ResponseHeader> {
        Some(ResponseHeader {
            cluster_id: 1,
            member_id: 1,
            revision: rev as i64,
            raft_term: 1,
        })
    }

    /// etcd's compacted and future-revision errors, by the messages the
    /// client library matches on.
    fn list_at_status(e: ListAtErr) -> Status {
        match e {
            ListAtErr::Compacted => {
                Status::out_of_range("etcdserver: mvcc: required revision has been compacted")
            }
            ListAtErr::Future => {
                Status::out_of_range("etcdserver: mvcc: required revision is a future revision")
            }
        }
    }

    async fn range(&self, r: &RangeRequest) -> Result<RangeResponse, Status> {
        let key = utf8(&r.key)?;
        let end = utf8(&r.range_end)?;
        let mut kvs: Vec<KeyValue> = Vec::new();
        let rev;
        if end.is_empty() {
            // A point read is served from now; the apiserver pins no
            // revision on one.
            let l = loc_of(key);
            if let Some(raw) = self.store.raw_get(l.k, &l.ns, &l.name) {
                let v = wrap_value(l.k, &raw.bytes);
                kvs.push(kv(key.to_string(), v, raw.rv, raw.rv));
            }
            // After the read: the header's revision is never behind the
            // value it comes with.
            rev = self.rev(kind_hint(key));
        } else {
            let s = scope_of(key, end);
            // Leases live in their own soft version space with no
            // snapshots: served from now whatever the revision asked.
            let at = (r.revision > 0 && s.k != LEASE).then_some(r.revision as u64);
            // A paged list or a count: the apiserver learns a revision it
            // may read at next (the continued pages, its consistency
            // check), so the keeper retains the snapshot.
            let retain = (r.limit > 0 || r.count_only) && s.k != LEASE;
            let (lrv, items) = if at.is_some() || retain {
                self.keeper
                    .list(at, s.k, s.ns.as_deref(), &s.name_prefix, retain)
                    .await
                    .map_err(Self::list_at_status)?
            } else {
                self.store.raw_list(s.k, s.ns.as_deref(), &s.name_prefix)
            };
            // etcd's header carries the store's revision, not the one
            // the range was read at.
            rev = if at.is_some() { self.rev(s.k) } else { lrv };
            for it in items {
                let k = etcd_key(s.k, &it.ns, &it.name);
                if in_range(&k, key, end) {
                    let v = if r.keys_only || r.count_only {
                        Vec::new()
                    } else {
                        wrap_value(s.k, &it.bytes)
                    };
                    kvs.push(kv(k, v, it.rv, it.rv));
                }
            }
            kvs.sort_by(|a, b| a.key.cmp(&b.key));
        }
        let count = kvs.len() as i64;
        let mut more = false;
        if r.limit > 0 && kvs.len() > r.limit as usize {
            kvs.truncate(r.limit as usize);
            more = true;
        }
        if r.count_only {
            kvs.clear();
        }
        trace!(
            "range {key:?}..{end:?} limit={} rev={} count_only={} -> rev {rev} count {count} more {more}",
            r.limit, r.revision, r.count_only
        );
        Ok(RangeResponse {
            header: self.header(rev),
            kvs,
            more,
            count,
        })
    }

    async fn put(&self, p: &PutRequest, expected: Option<u64>) -> Result<u64, ApplyError> {
        let key = utf8(&p.key).map_err(|_| ApplyError::Decode("key"))?;
        let l = loc_of(key);
        let bytes = unwrap_value(l.k, &p.value).map_err(|_| ApplyError::Decode("value"))?;
        if l.k == OPAQUE {
            self.opaque_last
                .lock()
                .unwrap()
                .by_key
                .insert(key.to_string(), (bytes.clone(), None));
        }
        let rv = self
            .store
            .raw_put(l.k, &l.ns, &l.name, bytes, expected)
            .await?;
        if p.lease != 0 {
            let mut ls = self.leases.lock().unwrap();
            if let Some((_, keys)) = ls.by_id.get_mut(&p.lease) {
                keys.push(key.to_string());
            }
        }
        Ok(rv)
    }

    /// Delete every key in the range; returns (revision, deleted).
    async fn delete(
        &self,
        d: &DeleteRangeRequest,
        expected: Option<u64>,
    ) -> Result<(u64, i64), ApplyError> {
        let key = utf8(&d.key).map_err(|_| ApplyError::Decode("key"))?;
        let end = utf8(&d.range_end).map_err(|_| ApplyError::Decode("key"))?;
        if end.is_empty() {
            let l = loc_of(key);
            let rv = self.store.raw_delete(l.k, &l.ns, &l.name, expected).await?;
            return Ok((rv, 1));
        }
        let s = scope_of(key, end);
        let (_, items) = self.store.raw_list(s.k, s.ns.as_deref(), &s.name_prefix);
        let mut n = 0;
        let mut rev = self.rev(s.k);
        for it in items {
            if in_range(&etcd_key(s.k, &it.ns, &it.name), key, end) {
                if let Ok(rv) = self.store.raw_delete(s.k, &it.ns, &it.name, None).await {
                    rev = rv;
                    n += 1;
                }
            }
        }
        Ok((rev, n))
    }

    /// One compare, evaluated against the store.
    fn compare(&self, c: &Compare) -> Result<bool, Status> {
        let key = utf8(&c.key)?;
        let l = loc_of(key);
        let cur = self.store.raw_get(l.k, &l.ns, &l.name).map(|r| r.rv);
        let actual: i64 = match compare::CompareTarget::try_from(c.target) {
            Ok(compare::CompareTarget::Mod) | Ok(compare::CompareTarget::Create) => {
                cur.unwrap_or(0) as i64
            }
            Ok(compare::CompareTarget::Version) => cur.map(|_| 1).unwrap_or(0),
            _ => return Err(Status::unimplemented("compare target")),
        };
        let want: i64 = match &c.target_union {
            Some(compare::TargetUnion::ModRevision(v))
            | Some(compare::TargetUnion::CreateRevision(v))
            | Some(compare::TargetUnion::Version(v)) => *v,
            _ => return Err(Status::unimplemented("compare value")),
        };
        Ok(match compare::CompareResult::try_from(c.result) {
            Ok(compare::CompareResult::Equal) => actual == want,
            Ok(compare::CompareResult::NotEqual) => actual != want,
            Ok(compare::CompareResult::Greater) => actual > want,
            Ok(compare::CompareResult::Less) => actual < want,
            Err(_) => return Err(Status::unimplemented("compare result")),
        })
    }

    async fn run_op(&self, op: &RequestOp) -> Result<ResponseOp, Status> {
        let r = match &op.request {
            Some(request_op::Request::RequestRange(r)) => {
                response_op::Response::ResponseRange(self.range(r).await?)
            }
            Some(request_op::Request::RequestPut(p)) => {
                let rv = self.put(p, None).await.map_err(apply_status)?;
                response_op::Response::ResponsePut(PutResponse {
                    header: self.header(rv),
                    prev_kv: None,
                })
            }
            Some(request_op::Request::RequestDeleteRange(d)) => {
                let (rv, n) = self.delete(d, None).await.map_err(apply_status)?;
                response_op::Response::ResponseDeleteRange(DeleteRangeResponse {
                    header: self.header(rv),
                    deleted: n,
                    prev_kvs: Vec::new(),
                })
            }
            Some(request_op::Request::RequestTxn(_)) => {
                return Err(Status::unimplemented("nested txn"))
            }
            None => return Err(Status::invalid_argument("empty op")),
        };
        Ok(ResponseOp { response: Some(r) })
    }

    /// The apiserver's three transactions are a compare on one key's
    /// `mod_revision` and one write to that key; those run as one
    /// conditional operation in the applier, so the check and the write
    /// are atomic. Anything else evaluates the compares, then runs the
    /// chosen branch.
    async fn txn(&self, t: &TxnRequest) -> Result<TxnResponse, Status> {
        if trace_on() {
            let keys: Vec<String> = t
                .compare
                .iter()
                .map(|c| format!("{:?}={:?}", utf8(&c.key).unwrap_or("?"), c.target_union))
                .collect();
            let ops = |v: &Vec<RequestOp>| -> Vec<&str> {
                v.iter()
                    .map(|o| match &o.request {
                        Some(request_op::Request::RequestPut(_)) => "put",
                        Some(request_op::Request::RequestDeleteRange(_)) => "delete",
                        Some(request_op::Request::RequestRange(_)) => "range",
                        _ => "?",
                    })
                    .collect()
            };
            trace!(
                "txn if {keys:?} then {:?} else {:?}",
                ops(&t.success),
                ops(&t.failure)
            );
        }
        if let [c] = t.compare.as_slice() {
            if let [op] = t.success.as_slice() {
                let mod_eq = matches!(
                    compare::CompareTarget::try_from(c.target),
                    Ok(compare::CompareTarget::Mod)
                ) && matches!(
                    compare::CompareResult::try_from(c.result),
                    Ok(compare::CompareResult::Equal)
                );
                let want = match &c.target_union {
                    Some(compare::TargetUnion::ModRevision(v)) => Some(*v as u64),
                    _ => None,
                };
                let same_key = |k: &[u8]| k == c.key.as_slice();
                if let (true, Some(want)) = (mod_eq, want) {
                    let outcome = match &op.request {
                        Some(request_op::Request::RequestPut(p)) if same_key(&p.key) => {
                            Some(self.put(p, Some(want)).await.map(|rv| {
                                response_op::Response::ResponsePut(PutResponse {
                                    header: self.header(rv),
                                    prev_kv: None,
                                })
                            }))
                        }
                        Some(request_op::Request::RequestDeleteRange(d))
                            if same_key(&d.key) && d.range_end.is_empty() =>
                        {
                            Some(self.delete(d, Some(want)).await.map(|(rv, n)| {
                                response_op::Response::ResponseDeleteRange(DeleteRangeResponse {
                                    header: self.header(rv),
                                    deleted: n,
                                    prev_kvs: Vec::new(),
                                })
                            }))
                        }
                        _ => None,
                    };
                    match outcome {
                        Some(Ok(resp)) => {
                            let rev = match &resp {
                                response_op::Response::ResponsePut(p) => p.header.as_ref(),
                                response_op::Response::ResponseDeleteRange(d) => d.header.as_ref(),
                                _ => None,
                            }
                            .map(|h| h.revision)
                            .unwrap_or(0);
                            return Ok(TxnResponse {
                                header: self.header(rev as u64),
                                succeeded: true,
                                responses: vec![ResponseOp {
                                    response: Some(resp),
                                }],
                            });
                        }
                        Some(Err(ApplyError::Conflict { .. }))
                        | Some(Err(ApplyError::AlreadyExists { .. }))
                        | Some(Err(ApplyError::NotFound)) => {
                            return self.txn_branch(t, false).await;
                        }
                        Some(Err(e)) => return Err(apply_status(e)),
                        None => {}
                    }
                }
            }
        }
        let mut ok = true;
        for c in &t.compare {
            ok &= self.compare(c)?;
        }
        self.txn_branch(t, ok).await
    }

    async fn txn_branch(&self, t: &TxnRequest, ok: bool) -> Result<TxnResponse, Status> {
        let ops = if ok { &t.success } else { &t.failure };
        let mut responses = Vec::with_capacity(ops.len());
        for op in ops {
            responses.push(self.run_op(op).await?);
        }
        let k = t
            .compare
            .first()
            .and_then(|c| utf8(&c.key).ok())
            .map(kind_hint)
            .unwrap_or(OPAQUE);
        Ok(TxnResponse {
            header: self.header(self.rev(k)),
            succeeded: ok,
            responses,
        })
    }

    /// Forget opaque values deleted more than a minute ago (every watcher
    /// has had its Deleted event by then).
    fn sweep_opaque(&self) {
        let cutoff = Instant::now() - Duration::from_secs(60);
        self.opaque_last
            .lock()
            .unwrap()
            .by_key
            .retain(|_, (_, deleted)| deleted.is_none_or(|t| t > cutoff));
    }

    /// Delete the keys of every expired lease (events, mostly).
    async fn sweep_leases(&self) {
        let expired: Vec<(i64, Vec<String>)> = {
            let mut ls = self.leases.lock().unwrap();
            let now = Instant::now();
            let ids: Vec<i64> = ls
                .by_id
                .iter()
                .filter(|(_, (exp, _))| *exp <= now)
                .map(|(id, _)| *id)
                .collect();
            ids.into_iter()
                .filter_map(|id| ls.by_id.remove(&id).map(|(_, keys)| (id, keys)))
                .collect()
        };
        for (_, keys) in expired {
            for key in keys {
                let l = loc_of(&key);
                let _ = self.store.raw_delete(l.k, &l.ns, &l.name, None).await;
            }
        }
    }
}

fn apply_status(e: ApplyError) -> Status {
    match e {
        ApplyError::Conflict { .. } => Status::failed_precondition("version mismatch"),
        ApplyError::AlreadyExists { .. } => Status::already_exists("key exists"),
        ApplyError::NotFound => Status::not_found("key not found"),
        ApplyError::Decode(what) => Status::invalid_argument(format!("decode {what}")),
        ApplyError::CapacityExceeded => Status::resource_exhausted("store capacity"),
        // What etcd says in the same situations; the apiserver retries.
        ApplyError::Unavailable(why) => Status::unavailable(format!("etcdserver: {why}")),
    }
}

// ---- Lease keys on a replica that is not leading (`forward.rs`) -----------

/// A unary request on a Lease key, as it goes to the leader: the etcd
/// message, encoded.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum SeamReq {
    Range(#[serde(with = "serde_bytes")] Vec<u8>),
    Put(#[serde(with = "serde_bytes")] Vec<u8>),
    DeleteRange(#[serde(with = "serde_bytes")] Vec<u8>),
    Txn(#[serde(with = "serde_bytes")] Vec<u8>),
}

/// The seam without a socket: what the leader runs another replica's
/// Lease requests through, whether or not an apiserver is connected to
/// this replica.
pub(crate) struct Headless(Shim);

impl Headless {
    pub(crate) fn new(store: Arc<Store>) -> Headless {
        Headless(Shim::new(store))
    }

    /// Run one request here and return the response message, encoded.
    pub(crate) async fn run(&self, req: SeamReq) -> Result<Vec<u8>, Status> {
        use prost::Message;
        let bad = |_| Status::invalid_argument("forwarded request does not decode");
        let shim = &self.0;
        Ok(match req {
            SeamReq::Range(b) => {
                let r = RangeRequest::decode(b.as_slice()).map_err(bad)?;
                shim.range(&r).await?.encode_to_vec()
            }
            SeamReq::Put(b) => {
                let p = PutRequest::decode(b.as_slice()).map_err(bad)?;
                let rv = shim.put(&p, None).await.map_err(apply_status)?;
                PutResponse {
                    header: shim.header(rv),
                    prev_kv: None,
                }
                .encode_to_vec()
            }
            SeamReq::DeleteRange(b) => {
                let d = DeleteRangeRequest::decode(b.as_slice()).map_err(bad)?;
                let (rv, n) = shim.delete(&d, None).await.map_err(apply_status)?;
                DeleteRangeResponse {
                    header: shim.header(rv),
                    deleted: n,
                    prev_kvs: Vec::new(),
                }
                .encode_to_vec()
            }
            SeamReq::Txn(b) => {
                let t = TxnRequest::decode(b.as_slice()).map_err(bad)?;
                shim.txn(&t).await?.encode_to_vec()
            }
        })
    }
}

impl Shim {
    fn new(store: Arc<Store>) -> Shim {
        Shim {
            keeper: Arc::new(Keeper::spawn(store.snapshot_reader())),
            store,
            leases: Arc::new(Mutex::new(Leases {
                by_id: HashMap::new(),
                next: 0x4b41_5241_5645_4c00, // "KARAVEL\0": ids a client cannot mistake for its own
            })),
            next_watch: Arc::new(AtomicI64::new(0)),
            opaque_last: Arc::new(Mutex::new(OpaqueLast::default())),
        }
    }

    /// A request on `key` that the leader has to answer (a Lease key, on
    /// a replica that is not leading): its response. `None`: answer here.
    async fn elsewhere<Rq: prost::Message, Rs: prost::Message + Default>(
        &self,
        key: &[u8],
        req: &Rq,
        wrap: fn(Vec<u8>) -> SeamReq,
    ) -> Result<Option<Rs>, Status> {
        if kind_hint(utf8(key)?) != LEASE {
            return Ok(None);
        }
        match crate::forward::lease_seam(&self.store, wrap(req.encode_to_vec())).await {
            None => Ok(None),
            Some(Err(status)) => Err(status),
            Some(Ok(msg)) => Rs::decode(msg.as_slice())
                .map(Some)
                .map_err(|e| Status::unavailable(format!("etcdserver: no leader ({e})"))),
        }
    }
}

// ---- gRPC services --------------------------------------------------------

#[tonic::async_trait]
impl Kv for Shim {
    async fn range(&self, r: Request<RangeRequest>) -> Result<Response<RangeResponse>, Status> {
        // etcd's default read is linearizable: it reflects every write
        // completed before it, whichever member is asked. On a replica
        // that takes a read index from the leader; the apiserver's
        // consistent reads and its revision checks rest on it.
        if !r.get_ref().serializable {
            self.barrier().await?;
        }
        // Leases are the leading replica's soft state (and not behind the
        // barrier: they are not in the log). Elsewhere there are none to
        // range over, and saying so would be a wrong answer: the leader
        // is asked.
        if let Some(resp) = self
            .elsewhere(&r.get_ref().key, r.get_ref(), SeamReq::Range)
            .await?
        {
            return Ok(Response::new(resp));
        }
        Ok(Response::new(Shim::range(self, r.get_ref()).await?))
    }

    async fn put(&self, r: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        if let Some(resp) = self
            .elsewhere(&r.get_ref().key, r.get_ref(), SeamReq::Put)
            .await?
        {
            return Ok(Response::new(resp));
        }
        let rv = Shim::put(self, r.get_ref(), None)
            .await
            .map_err(apply_status)?;
        Ok(Response::new(PutResponse {
            header: self.header(rv),
            prev_kv: None,
        }))
    }

    async fn delete_range(
        &self,
        r: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        if let Some(resp) = self
            .elsewhere(&r.get_ref().key, r.get_ref(), SeamReq::DeleteRange)
            .await?
        {
            return Ok(Response::new(resp));
        }
        let (rv, n) = Shim::delete(self, r.get_ref(), None)
            .await
            .map_err(apply_status)?;
        Ok(Response::new(DeleteRangeResponse {
            header: self.header(rv),
            deleted: n,
            prev_kvs: Vec::new(),
        }))
    }

    async fn txn(&self, r: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        // The apiserver's transactions are on one key: the compare's.
        let t = r.get_ref();
        let key = t.compare.first().map(|c| c.key.as_slice()).or_else(|| {
            t.success.first().and_then(|op| match &op.request {
                Some(request_op::Request::RequestPut(p)) => Some(p.key.as_slice()),
                Some(request_op::Request::RequestDeleteRange(d)) => Some(d.key.as_slice()),
                Some(request_op::Request::RequestRange(g)) => Some(g.key.as_slice()),
                _ => None,
            })
        });
        if let Some(key) = key {
            if let Some(resp) = self.elsewhere(key, t, SeamReq::Txn).await? {
                return Ok(Response::new(resp));
            }
        }
        Ok(Response::new(Shim::txn(self, r.get_ref()).await?))
    }

    async fn compact(
        &self,
        r: Request<CompactionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        // The ring is the storage policy; the floor is what the apiserver
        // asked for, so lists below it are "compacted" from now on, as
        // in etcd (the apiserver compacts every five minutes).
        let rev = r.get_ref().revision.max(0) as u64;
        trace!("compact {rev}");
        self.keeper.compact(rev);
        Ok(Response::new(CompactionResponse {
            header: self.header(self.store.current_rv()),
        }))
    }
}

type WatchOut = Pin<Box<dyn Stream<Item = Result<WatchResponse, Status>> + Send>>;

/// Serve one watch until the stream ends or the client cancels it.
async fn run_watch(
    shim: Shim,
    id: i64,
    c: WatchCreateRequest,
    tx: mpsc::Sender<Result<WatchResponse, Status>>,
    mut progress_rx: mpsc::Receiver<()>,
) {
    let header = |rev: u64| shim.header(rev);
    let (Ok(key), Ok(end)) = (
        String::from_utf8(c.key.clone()),
        String::from_utf8(c.range_end.clone()),
    ) else {
        let _ = tx
            .send(Err(Status::invalid_argument("key is not UTF-8")))
            .await;
        return;
    };
    let scope = if end.is_empty() {
        let l = loc_of(&key);
        Scope {
            k: l.k,
            ns: Some(l.ns).filter(|n| !n.is_empty()),
            name_prefix: if l.k == OPAQUE { l.name } else { String::new() },
        }
    } else {
        scope_of(&key, &end)
    };
    let after = if c.start_revision > 0 {
        c.start_revision as u64 - 1
    } else {
        0
    };
    trace!(
        "watch {id} {key:?}..{end:?} start_revision={} progress_notify={} prev_kv={} (kind {} after {after})",
        c.start_revision, c.progress_notify, c.prev_kv, KINDS[scope.k].kind
    );
    let created = WatchResponse {
        header: header(shim.rev(scope.k)),
        watch_id: id,
        created: true,
        ..Default::default()
    };
    let compacted = |rev: u64| WatchResponse {
        header: header(rev),
        watch_id: id,
        canceled: true,
        compact_revision: rev as i64,
        ..Default::default()
    };
    let (replay, mut rx) = match shim.store.raw_watch(scope.k, scope.ns.as_deref(), after) {
        Ok(w) => w,
        Err(ApiError { code: 410, .. }) => {
            let _ = tx.send(Ok(created)).await;
            let _ = tx.send(Ok(compacted(shim.rev(scope.k)))).await;
            return;
        }
        Err(e) => {
            let _ = tx
                .send(Ok(WatchResponse {
                    header: header(shim.rev(scope.k)),
                    watch_id: id,
                    created: true,
                    canceled: true,
                    cancel_reason: e.message,
                    ..Default::default()
                }))
                .await;
            return;
        }
    };
    if tx.send(Ok(created)).await.is_err() {
        return;
    }
    let to_response = |ev: &Event| -> Option<WatchResponse> {
        let k = etcd_key(scope.k, &ev.obj.meta.namespace, &ev.obj.meta.name);
        if !in_range(&k, &key, &end) {
            return None;
        }
        let value = if scope.k == OPAQUE {
            let mut last = shim.opaque_last.lock().unwrap();
            match ev.ty {
                EventType::Deleted => match last.by_key.get_mut(&k) {
                    Some((b, deleted)) => {
                        deleted.get_or_insert_with(Instant::now);
                        b.to_vec()
                    }
                    None => Store::raw_of(&ev.obj)
                        .map(|b| b.to_vec())
                        .unwrap_or_default(),
                },
                _ => {
                    let v = Store::raw_of(&ev.obj)
                        .map(|b| b.to_vec())
                        .unwrap_or_default();
                    last.by_key
                        .insert(k.clone(), (Bytes::from(v.clone()), None));
                    v
                }
            }
        } else {
            Store::raw_of(&ev.obj)
                .map(|b| wrap_value(scope.k, &b))
                .unwrap_or_default()
        };
        let pbev = match ev.ty {
            EventType::Added => PbEvent {
                r#type: PbType::Put as i32,
                kv: Some(kv(k, value, ev.rv, ev.rv)),
                prev_kv: None,
            },
            // The apiserver rejects an update without `prev_kv`, and reads
            // it only for deletes and for watches with a filter it cannot
            // push down, which the watch cache never opens: its watches
            // accept everything and take the current object alone. The
            // ring does not keep the previous version's slot, so the
            // previous value here is the current one (COMPATIBILITY.md §3).
            EventType::Modified => PbEvent {
                r#type: PbType::Put as i32,
                kv: Some(kv(k.clone(), value.clone(), 1, ev.rv)),
                prev_kv: Some(kv(k, value, 1, ev.rv.saturating_sub(1))),
            },
            EventType::Deleted => PbEvent {
                r#type: PbType::Delete as i32,
                kv: Some(kv(k.clone(), Vec::new(), 1, ev.rv)),
                prev_kv: Some(kv(k, value, 1, ev.rv.saturating_sub(1))),
            },
        };
        Some(WatchResponse {
            header: header(ev.rv),
            watch_id: id,
            events: vec![pbev],
            ..Default::default()
        })
    };
    for ev in &replay {
        if let Some(r) = to_response(ev) {
            if tx.send(Ok(r)).await.is_err() {
                return;
            }
        }
    }
    let mut progress = tokio::time::interval(Duration::from_secs(10));
    progress.tick().await;
    let mut drained_arc: Vec<Arc<Event>> = Vec::new();
    loop {
        tokio::select! {
            ev = rx.recv() => match ev {
                Ok(ev) => {
                    if let Some(r) = to_response(&ev) {
                        if tx.send(Ok(r)).await.is_err() {
                            return;
                        }
                    }
                }
                Err(WatchErr::Lagged) => {
                    trace!("watch {id} lagged: compacted");
                    let _ = tx.send(Ok(compacted(shim.rev(scope.k)))).await;
                    return;
                }
                Err(WatchErr::Closed) => return,
            },
            // A progress notification, periodic or requested: etcd sends
            // one only after every event at or below its revision, and
            // the apiserver's consistent reads from its cache rely on
            // that order. Drain the cursor to the published index first,
            // then notify at that index (Leases: their own space, which
            // their channel delivers in order).
            want = async {
                tokio::select! {
                    _ = progress.tick(), if c.progress_notify => true,
                    got = progress_rx.recv() => got.is_some(),
                }
            } => {
                if !want {
                    return;
                }
                drained_arc.clear();
                let at = match rx.drain_to_published(&mut drained_arc) {
                    Ok(at) => at,
                    Err(WatchErr::Lagged) => {
                        trace!("watch {id} lagged: compacted");
                        let _ = tx.send(Ok(compacted(shim.rev(scope.k)))).await;
                        return;
                    }
                    Err(WatchErr::Closed) => return,
                };
                for ev in &drained_arc {
                    if let Some(r) = to_response(ev) {
                        if tx.send(Ok(r)).await.is_err() {
                            return;
                        }
                    }
                }
                let rev = at.unwrap_or_else(|| shim.rev(scope.k));
                let r = WatchResponse { header: header(rev), watch_id: id, ..Default::default() };
                if tx.send(Ok(r)).await.is_err() {
                    return;
                }
            }
        }
    }
}

#[tonic::async_trait]
impl Watch for Shim {
    type WatchStream = WatchOut;

    async fn watch(
        &self,
        r: Request<Streaming<WatchRequest>>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let mut inbound = r.into_inner();
        let (tx, rx) = mpsc::channel::<Result<WatchResponse, Status>>(1024);
        let shim = self.clone();
        tokio::spawn(async move {
            let mut watches: HashMap<i64, (tokio::task::JoinHandle<()>, usize, mpsc::Sender<()>)> =
                HashMap::new();
            while let Some(msg) = inbound.next().await {
                let Ok(msg) = msg else { break };
                match msg.request_union {
                    Some(RequestUnion::CreateRequest(c)) => {
                        let id = if c.watch_id > 0 {
                            c.watch_id
                        } else {
                            shim.next_watch.fetch_add(1, Relaxed)
                        };
                        let k = if c.range_end.is_empty() {
                            std::str::from_utf8(&c.key).map(kind_hint).unwrap_or(OPAQUE)
                        } else {
                            match (
                                std::str::from_utf8(&c.key),
                                std::str::from_utf8(&c.range_end),
                            ) {
                                (Ok(a), Ok(b)) => scope_of(a, b).k,
                                _ => OPAQUE,
                            }
                        };
                        let (ptx, prx) = mpsc::channel::<()>(4);
                        let h = tokio::spawn(run_watch(shim.clone(), id, c, tx.clone(), prx));
                        watches.insert(id, (h, k, ptx));
                    }
                    Some(RequestUnion::CancelRequest(c)) => {
                        if let Some((h, k, _)) = watches.remove(&c.watch_id) {
                            h.abort();
                            let r = WatchResponse {
                                header: shim.header(shim.rev(k)),
                                watch_id: c.watch_id,
                                canceled: true,
                                ..Default::default()
                            };
                            if tx.send(Ok(r)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Some(RequestUnion::ProgressRequest(_)) => {
                        trace!(
                            "progress request on a stream with {} watches",
                            watches.len()
                        );
                        // One notification per watch, each in its kind's
                        // revision space (Leases have their own); etcd
                        // broadcasts one, but every kind here shares the
                        // log's space except Leases, so this is what a
                        // broadcast would mean.
                        // The revision a progress notification carries
                        // is a promise that nothing at or below it is
                        // still to come, and the apiserver serves its
                        // consistent reads from its cache on the strength
                        // of it; on a replica that has to be the
                        // cluster's revision, so the barrier comes first.
                        // Without a quorum there is nothing to promise.
                        if shim.barrier().await.is_err() {
                            continue;
                        }
                        watches.retain(|_, (h, _, _)| !h.is_finished());
                        if watches.is_empty() {
                            let r = WatchResponse {
                                header: shim.header(shim.store.current_rv()),
                                watch_id: -1,
                                ..Default::default()
                            };
                            if tx.send(Ok(r)).await.is_err() {
                                break;
                            }
                        }
                        // Each watch task drains its events first, then
                        // notifies; a full channel means one is pending.
                        for (_, _, ptx) in watches.values() {
                            let _ = ptx.try_send(());
                        }
                    }
                    None => {}
                }
            }
            for (h, _, _) in watches.into_values() {
                h.abort();
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

#[tonic::async_trait]
impl Lease for Shim {
    async fn lease_grant(
        &self,
        r: Request<LeaseGrantRequest>,
    ) -> Result<Response<LeaseGrantResponse>, Status> {
        let r = r.get_ref();
        let mut ls = self.leases.lock().unwrap();
        let id = if r.id != 0 {
            r.id
        } else {
            ls.next += 1;
            ls.next
        };
        let ttl = r.ttl.max(1);
        ls.by_id.insert(
            id,
            (Instant::now() + Duration::from_secs(ttl as u64), Vec::new()),
        );
        Ok(Response::new(LeaseGrantResponse {
            header: self.header(self.store.current_rv()),
            id,
            ttl,
            error: String::new(),
        }))
    }

    async fn lease_revoke(
        &self,
        r: Request<LeaseRevokeRequest>,
    ) -> Result<Response<LeaseRevokeResponse>, Status> {
        let keys = self
            .leases
            .lock()
            .unwrap()
            .by_id
            .remove(&r.get_ref().id)
            .map(|(_, k)| k)
            .unwrap_or_default();
        for key in keys {
            let l = loc_of(&key);
            let _ = self.store.raw_delete(l.k, &l.ns, &l.name, None).await;
        }
        Ok(Response::new(LeaseRevokeResponse {
            header: self.header(self.store.current_rv()),
        }))
    }

    type LeaseKeepAliveStream =
        Pin<Box<dyn Stream<Item = Result<LeaseKeepAliveResponse, Status>> + Send>>;

    async fn lease_keep_alive(
        &self,
        r: Request<Streaming<LeaseKeepAliveRequest>>,
    ) -> Result<Response<Self::LeaseKeepAliveStream>, Status> {
        let mut inbound = r.into_inner();
        let (tx, rx) = mpsc::channel(16);
        let shim = self.clone();
        tokio::spawn(async move {
            while let Some(Ok(req)) = inbound.next().await {
                let ttl = {
                    let mut ls = shim.leases.lock().unwrap();
                    match ls.by_id.get_mut(&req.id) {
                        Some((exp, _)) => {
                            let ttl = 3600;
                            *exp = Instant::now() + Duration::from_secs(ttl);
                            ttl as i64
                        }
                        None => 0,
                    }
                };
                let r = LeaseKeepAliveResponse {
                    header: shim.header(shim.store.current_rv()),
                    id: req.id,
                    ttl,
                };
                if tx.send(Ok(r)).await.is_err() {
                    break;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn lease_time_to_live(
        &self,
        r: Request<LeaseTimeToLiveRequest>,
    ) -> Result<Response<LeaseTimeToLiveResponse>, Status> {
        let r = r.get_ref();
        let ls = self.leases.lock().unwrap();
        let (ttl, keys) = match ls.by_id.get(&r.id) {
            Some((exp, keys)) => (
                exp.saturating_duration_since(Instant::now()).as_secs() as i64,
                if r.keys {
                    keys.iter().map(|k| k.clone().into_bytes()).collect()
                } else {
                    Vec::new()
                },
            ),
            None => (-1, Vec::new()),
        };
        Ok(Response::new(LeaseTimeToLiveResponse {
            header: self.header(self.store.current_rv()),
            id: r.id,
            ttl,
            granted_ttl: ttl,
            keys,
        }))
    }

    async fn lease_leases(
        &self,
        _r: Request<LeaseLeasesRequest>,
    ) -> Result<Response<LeaseLeasesResponse>, Status> {
        let leases = self
            .leases
            .lock()
            .unwrap()
            .by_id
            .keys()
            .map(|id| LeaseStatus { id: *id })
            .collect();
        Ok(Response::new(LeaseLeasesResponse {
            header: self.header(self.store.current_rv()),
            leases,
        }))
    }
}

#[tonic::async_trait]
impl Maintenance for Shim {
    async fn alarm(&self, _r: Request<AlarmRequest>) -> Result<Response<AlarmResponse>, Status> {
        Ok(Response::new(AlarmResponse {
            header: self.header(self.store.current_rv()),
            alarms: Vec::new(),
        }))
    }

    async fn status(&self, _r: Request<StatusRequest>) -> Result<Response<StatusResponse>, Status> {
        let rv = self.store.current_rv();
        trace!("status -> rev {rv}");
        // etcd reports its backend size; the nearest thing here is the
        // object count, which the apiserver only graphs.
        let db = KINDS
            .iter()
            .enumerate()
            .map(|(k, _)| self.store.count(k) as i64)
            .sum::<i64>();
        Ok(Response::new(StatusResponse {
            header: self.header(rv),
            version: VERSION.to_string(),
            db_size: db,
            leader: 1,
            raft_index: rv,
            raft_term: 1,
            raft_applied_index: rv,
            errors: Vec::new(),
            db_size_in_use: db,
            is_learner: false,
            storage_version: VERSION.to_string(),
            db_size_quota: 0,
            downgrade_info: None,
        }))
    }

    async fn defragment(
        &self,
        _r: Request<DefragmentRequest>,
    ) -> Result<Response<DefragmentResponse>, Status> {
        Ok(Response::new(DefragmentResponse {
            header: self.header(self.store.current_rv()),
        }))
    }

    async fn hash(&self, _r: Request<HashRequest>) -> Result<Response<HashResponse>, Status> {
        Err(Status::unimplemented("hash"))
    }

    async fn hash_kv(
        &self,
        _r: Request<HashKvRequest>,
    ) -> Result<Response<HashKvResponse>, Status> {
        Err(Status::unimplemented("hashkv"))
    }

    type SnapshotStream = Pin<Box<dyn Stream<Item = Result<SnapshotResponse, Status>> + Send>>;

    async fn snapshot(
        &self,
        _r: Request<SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        Err(Status::unimplemented(
            "snapshot: the store's own snapshots (`--data-dir`) are the backup",
        ))
    }

    async fn move_leader(
        &self,
        _r: Request<MoveLeaderRequest>,
    ) -> Result<Response<MoveLeaderResponse>, Status> {
        Err(Status::unimplemented("move leader"))
    }

    async fn downgrade(
        &self,
        _r: Request<DowngradeRequest>,
    ) -> Result<Response<DowngradeResponse>, Status> {
        Err(Status::unimplemented("downgrade"))
    }
}

#[tonic::async_trait]
impl Cluster for Shim {
    async fn member_add(
        &self,
        _r: Request<MemberAddRequest>,
    ) -> Result<Response<MemberAddResponse>, Status> {
        Err(Status::unimplemented("member add"))
    }

    async fn member_remove(
        &self,
        _r: Request<MemberRemoveRequest>,
    ) -> Result<Response<MemberRemoveResponse>, Status> {
        Err(Status::unimplemented("member remove"))
    }

    async fn member_update(
        &self,
        _r: Request<MemberUpdateRequest>,
    ) -> Result<Response<MemberUpdateResponse>, Status> {
        Err(Status::unimplemented("member update"))
    }

    async fn member_list(
        &self,
        _r: Request<MemberListRequest>,
    ) -> Result<Response<MemberListResponse>, Status> {
        Ok(Response::new(MemberListResponse {
            header: self.header(self.store.current_rv()),
            members: vec![Member {
                id: 1,
                name: "karavel".into(),
                peer_ur_ls: Vec::new(),
                client_ur_ls: Vec::new(),
                is_learner: false,
            }],
        }))
    }

    async fn member_promote(
        &self,
        _r: Request<MemberPromoteRequest>,
    ) -> Result<Response<MemberPromoteResponse>, Status> {
        Err(Status::unimplemented("member promote"))
    }
}

/// Serve the etcd API on a unix socket from the store, on its own runtime.
/// The socket file is replaced if it exists.
pub fn spawn_etcd(path: &Path, store: Arc<Store>, workers: usize) -> ServerHandle {
    let _ = std::fs::remove_file(path);
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let std_listener = std::os::unix::net::UnixListener::bind(path)
        .unwrap_or_else(|e| panic!("bind {}: {e}", path.display()));
    std_listener.set_nonblocking(true).expect("nonblocking");
    let shim = Shim::new(store);
    ServerHandle::new("etcd", workers, async move {
        let listener = tokio::net::UnixListener::from_std(std_listener).expect("listener");
        let incoming = tokio_stream::wrappers::UnixListenerStream::new(listener);
        let sweeper = shim.clone();
        tokio::spawn(async move {
            let mut t = tokio::time::interval(Duration::from_secs(30));
            loop {
                t.tick().await;
                sweeper.sweep_leases().await;
                sweeper.sweep_opaque();
            }
        });
        let big = usize::MAX;
        tonic::transport::Server::builder()
            .add_service(
                KvServer::new(shim.clone())
                    .max_decoding_message_size(big)
                    .max_encoding_message_size(big),
            )
            .add_service(
                WatchServer::new(shim.clone())
                    .max_decoding_message_size(big)
                    .max_encoding_message_size(big),
            )
            .add_service(LeaseServer::new(shim.clone()))
            .add_service(MaintenanceServer::new(shim.clone()))
            .add_service(ClusterServer::new(shim))
            .serve_with_incoming(incoming)
            .await
            .expect("etcd server");
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{NAMESPACE, NODE, POD, SERVICE};

    #[test]
    fn keys_map_to_kinds() {
        assert_eq!(
            loc_of("/registry/pods/default/web-1"),
            Loc {
                k: POD,
                ns: "default".into(),
                name: "web-1".into()
            }
        );
        assert_eq!(loc_of("/registry/minions/n1").k, NODE);
        assert_eq!(loc_of("/registry/namespaces/default").k, NAMESPACE);
        assert_eq!(
            loc_of("/registry/services/specs/default/kubernetes").k,
            SERVICE
        );
        let rs = loc_of("/registry/replicasets/default/web");
        assert_eq!(rs.k, OPAQUE);
        assert_eq!(rs.name, "/registry/replicasets/default/web");
        assert_eq!(
            etcd_key(OPAQUE, "", &rs.name),
            "/registry/replicasets/default/web"
        );
        let c = loc_of("compact_rev_key");
        assert_eq!((c.k, c.name.as_str()), (OPAQUE, "compact_rev_key"));
        assert_eq!(etcd_key(OPAQUE, "", "compact_rev_key"), "compact_rev_key");
        // A namespaced kind's key without a name is not an object.
        assert_eq!(loc_of("/registry/pods/default").k, OPAQUE);
        assert_eq!(
            etcd_key(POD, "default", "web-1"),
            "/registry/pods/default/web-1"
        );
        assert_eq!(etcd_key(NODE, "", "n1"), "/registry/minions/n1");
        // The bare prefix is not an object, but it is about the kind.
        assert_eq!(kind_hint("/registry/leases"), crate::store::LEASE);
        assert_eq!(
            kind_hint("/registry/leases/kube-system/x"),
            crate::store::LEASE
        );
        assert_eq!(kind_hint("/registry/deployments"), OPAQUE);
    }

    #[test]
    fn ranges_scope_to_a_kind() {
        let s = scope_of("/registry/pods/", "/registry/pods0");
        assert_eq!((s.k, s.ns.clone()), (POD, None));
        let s = scope_of("/registry/pods/kube-system/", "/registry/pods/kube-system0");
        assert_eq!((s.k, s.ns.clone()), (POD, Some("kube-system".into())));
        // A continued page: the common prefix still names the kind.
        let s = scope_of("/registry/pods/default/web-1\0", "/registry/pods0");
        assert_eq!((s.k, s.ns.clone()), (POD, None));
        let s = scope_of("/registry/minions/", "/registry/minions0");
        assert_eq!((s.k, s.ns.clone()), (NODE, None));
        let s = scope_of(
            "/registry/deployments/default/",
            "/registry/deployments/default0",
        );
        assert_eq!(
            (s.k, s.name_prefix.as_str()),
            (OPAQUE, "/registry/deployments/default")
        );
        assert_eq!(prefix_end("/registry/pods/"), "/registry/pods0");
        assert!(in_range(
            "/registry/pods/default/b",
            "/registry/pods/default/a\0",
            "/registry/pods0"
        ));
        assert!(!in_range(
            "/registry/pods/default/a",
            "/registry/pods/default/a\0",
            "/registry/pods0"
        ));
    }
}
