//! The gateway's store: an adapter over the state machine (ARCHITECTURE.md
//! §4, §6b). Every object but Leases lives in the arena as protobuf and
//! changes only through the single applier: a request becomes an [`Op`],
//! the applier thread batches whatever is queued, applies, publishes, and
//! answers each request with its log index, which is the object's
//! `resourceVersion`. Reads go to the published snapshot through
//! [`Reader`]; watches are cursors over the ring. Leases are soft state
//! held here (§4 "Heartbeats are soft state"): a renewal never reaches
//! the log, and a watch with an identity receives only the Leases that
//! identity holds, routed at publish time rather than filtered per
//! watcher (one send per renewal, whatever the number of watchers).
//!
//! JSON is the edge format (what the API speaks today); protobuf is the
//! arena's. [`proto::encode`] and [`proto::decode_object`] convert at the
//! boundary. Phase 0 cost: one dynamic encode or decode per write and
//! per read, tens of microseconds for a 10 KB pod. Protobuf responses
//! (§6b "Upward path") remove the read side.

use crate::proto;
use crate::selector::{Field, FieldSelector, LabelReq, LabelSelector};
use bytes::Bytes;
use karavel_core::state::machine::MachineStats;
use karavel_core::state::partial::{self, Layout};
use karavel_core::state::{
    ApplyError, ArenaOpts, Entry, Key, Log, LogHandle, LogOpts, LogStats, Machine, MachineOpts, Op,
    Reader, Record, RecoveryReport, Snap, SnapshotReport, KIND_NODE, KIND_OPAQUE, KIND_POD,
    OP_DELETE, OP_PUT, SET_LABEL, SET_NODE,
};
use karavel_k8s_proto::k8s::io::api::core::v1 as core;
use karavel_k8s_proto::k8s::io::apimachinery::pkg::apis::meta::v1 as meta;
use prost::Message;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Relaxed, SeqCst},
};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{broadcast, oneshot, watch};

/// A kind the gateway serves.
pub struct KindInfo {
    /// URL prefix: `/api/v1` or `/apis/<group>/<version>`.
    pub prefix: &'static str,
    pub api_version: &'static str,
    pub kind: &'static str,
    pub plural: &'static str,
    pub namespaced: bool,
}

pub const NODE: usize = 0;
pub const POD: usize = 1;
pub const LEASE: usize = 2;
pub const EVENT: usize = 3;
pub const NAMESPACE: usize = 4;
pub const SERVICE: usize = 5;
pub const CONFIGMAP: usize = 6;
pub const SECRET: usize = 7;
pub const SERVICEACCOUNT: usize = 8;
pub const RUNTIMECLASS: usize = 9;
pub const CSIDRIVER: usize = 10;
pub const CSINODE: usize = 11;
pub const PODCERTIFICATEREQUEST: usize = 12;
pub const RESOURCESLICE: usize = 13;
/// The north door's catch-all (`etcd.rs`): everything the apiserver
/// stores that the gateway has no kind for, as opaque bytes keyed by the
/// etcd key. Not served by the API (empty prefix), never decoded.
pub const OPAQUE: usize = 14;

pub const KINDS: &[KindInfo] = &[
    KindInfo {
        prefix: "/api/v1",
        api_version: "v1",
        kind: "Node",
        plural: "nodes",
        namespaced: false,
    },
    KindInfo {
        prefix: "/api/v1",
        api_version: "v1",
        kind: "Pod",
        plural: "pods",
        namespaced: true,
    },
    KindInfo {
        prefix: "/apis/coordination.k8s.io/v1",
        api_version: "coordination.k8s.io/v1",
        kind: "Lease",
        plural: "leases",
        namespaced: true,
    },
    KindInfo {
        prefix: "/api/v1",
        api_version: "v1",
        kind: "Event",
        plural: "events",
        namespaced: true,
    },
    KindInfo {
        prefix: "/api/v1",
        api_version: "v1",
        kind: "Namespace",
        plural: "namespaces",
        namespaced: false,
    },
    KindInfo {
        prefix: "/api/v1",
        api_version: "v1",
        kind: "Service",
        plural: "services",
        namespaced: true,
    },
    KindInfo {
        prefix: "/api/v1",
        api_version: "v1",
        kind: "ConfigMap",
        plural: "configmaps",
        namespaced: true,
    },
    KindInfo {
        prefix: "/api/v1",
        api_version: "v1",
        kind: "Secret",
        plural: "secrets",
        namespaced: true,
    },
    KindInfo {
        prefix: "/api/v1",
        api_version: "v1",
        kind: "ServiceAccount",
        plural: "serviceaccounts",
        namespaced: true,
    },
    KindInfo {
        prefix: "/apis/node.k8s.io/v1",
        api_version: "node.k8s.io/v1",
        kind: "RuntimeClass",
        plural: "runtimeclasses",
        namespaced: false,
    },
    KindInfo {
        prefix: "/apis/storage.k8s.io/v1",
        api_version: "storage.k8s.io/v1",
        kind: "CSIDriver",
        plural: "csidrivers",
        namespaced: false,
    },
    KindInfo {
        prefix: "/apis/storage.k8s.io/v1",
        api_version: "storage.k8s.io/v1",
        kind: "CSINode",
        plural: "csinodes",
        namespaced: false,
    },
    // kubelet >= 1.34 lists and watches these at startup (PodCertificate
    // informer) and deletes its own by `spec.nodeName` (DRA cleanup).
    KindInfo {
        prefix: "/apis/certificates.k8s.io/v1",
        api_version: "certificates.k8s.io/v1",
        kind: "PodCertificateRequest",
        plural: "podcertificaterequests",
        namespaced: true,
    },
    KindInfo {
        prefix: "/apis/resource.k8s.io/v1",
        api_version: "resource.k8s.io/v1",
        kind: "ResourceSlice",
        plural: "resourceslices",
        namespaced: false,
    },
    KindInfo {
        prefix: "",
        api_version: "karavel.internal/v1",
        kind: "Opaque",
        plural: "opaque",
        namespaced: false,
    },
];

pub fn find_kind(prefix: &str, plural: &str) -> Option<usize> {
    KINDS
        .iter()
        .position(|k| k.prefix == prefix && k.plural == plural)
}

#[derive(Debug, Clone, Default)]
pub struct Meta {
    pub name: String,
    pub namespace: String,
    pub labels: BTreeMap<String, String>,
    /// `spec.nodeName` for pods and resource slices, empty otherwise.
    pub node_name: String,
    /// `spec.clusterIP` for services, empty otherwise.
    pub cluster_ip: String,
    /// Node: `Ready` condition True. Pod: `status.phase == Running`.
    pub ready: bool,
}

/// An object as the API returns it. Objects from the machine carry the
/// arena's protobuf bytes; a protobuf response is those bytes with the
/// version merged in (`proto::with_rv`) and no decode, a JSON response is
/// decoded once on demand and kept. Leases, which live in JSON, carry JSON.
#[derive(Debug)]
pub struct Obj {
    pub rv: u64,
    pub meta: Meta,
    kind: usize,
    repr: Repr,
    json: OnceLock<Bytes>,
    pub created: Instant,
    /// Leases only: the principal that last renewed, so renewals are
    /// delivered to their holder alone.
    pub writer: Writer,
    /// Leases only: a transition of this version is on its way through
    /// the log, and no other write of it is taken until that is done.
    /// Set and read under the Lease's shard lock.
    logging: AtomicBool,
    /// Leases only: the version it was created at, 0 if before this map.
    made_rv: AtomicU64,
    /// Leases only: where `json` has the version, if it is the text of a
    /// renewal as its client sent it. 0 if it is not.
    version_at: usize,
}

#[derive(Debug, Clone)]
enum Repr {
    /// The stored message, without `resourceVersion`.
    Proto(Bytes),
    /// JSON only (Leases, synthesized objects); the `json` cell is set.
    Json,
}

impl Obj {
    fn new_proto(kind: usize, rv: u64, meta: Meta, bytes: Bytes, json: Option<Bytes>) -> Arc<Obj> {
        let cell = OnceLock::new();
        if let Some(j) = json {
            let _ = cell.set(j);
        }
        Arc::new(Obj {
            rv,
            meta,
            kind,
            repr: Repr::Proto(bytes),
            json: cell,
            created: Instant::now(),
            writer: None,
            logging: AtomicBool::new(false),
            made_rv: AtomicU64::new(0),
            version_at: 0,
        })
    }

    fn new_json(
        kind: usize,
        rv: u64,
        meta: Meta,
        json: Bytes,
        writer: Writer,
        version_at: usize,
    ) -> Arc<Obj> {
        let cell = OnceLock::new();
        let _ = cell.set(json);
        Arc::new(Obj {
            rv,
            meta,
            kind,
            repr: Repr::Json,
            json: cell,
            created: Instant::now(),
            writer,
            logging: AtomicBool::new(false),
            made_rv: AtomicU64::new(0),
            version_at,
        })
    }

    /// The same object under a new version (a Deleted event carries the
    /// last state with the deletion's version).
    fn with_rv(&self, rv: u64, writer: Writer) -> Arc<Obj> {
        let json = match self.repr {
            Repr::Json => self.json.get().cloned(),
            Repr::Proto(_) => None,
        };
        let cell = OnceLock::new();
        if let Some(j) = json {
            let _ = cell.set(j);
        }
        Arc::new(Obj {
            rv,
            meta: self.meta.clone(),
            kind: self.kind,
            repr: self.repr.clone(),
            json: cell,
            created: self.created,
            writer,
            logging: AtomicBool::new(false),
            made_rv: AtomicU64::new(0),
            version_at: 0,
        })
    }

    pub fn kind(&self) -> &'static KindInfo {
        &KINDS[self.kind]
    }

    /// JSON with `resourceVersion` set; decoded from the stored bytes the
    /// first time it is asked for.
    pub fn json(&self) -> Bytes {
        self.json
            .get_or_init(|| {
                let Repr::Proto(b) = &self.repr else {
                    unreachable!("JSON repr without JSON")
                };
                let kind = self.kind();
                if let Some(m) = crate::k8s_static::root(kind.api_version, kind.kind) {
                    if let Ok(text) =
                        crate::k8s_static::render(m, kind.api_version, kind.kind, b, Some(self.rv))
                    {
                        return Bytes::from(text);
                    }
                }
                let mut v = proto::decode_object(kind.api_version, kind.kind, b)
                    .unwrap_or_else(|e| json!({"kind": kind.kind, "apiVersion": kind.api_version, "metadata": {"name": self.meta.name, "namespace": self.meta.namespace}, "karavelDecodeError": e}));
                v["metadata"]["resourceVersion"] = Value::String(self.rv.to_string());
                Bytes::from(serde_json::to_vec(&v).expect("json encode"))
            })
            .clone()
    }

    /// That JSON, decoded. An error, not a panic, if it can't be: writes
    /// ask for it under a lock that others need.
    fn value(&self) -> Result<Value, ApiError> {
        serde_json::from_slice(&self.json()).map_err(|e| {
            let (kind, name) = (self.kind().plural, &self.meta.name);
            ApiError::internal(format!("{kind} \"{name}\" can't be read: {e}"))
        })
    }

    /// The stored message with `resourceVersion` merged in, ready for the
    /// envelope; `None` for JSON-only objects.
    pub fn proto(&self) -> Option<Bytes> {
        match &self.repr {
            Repr::Proto(b) if self.kind == OPAQUE => Some(b.clone()),
            Repr::Proto(b) => Some(Bytes::from(proto::with_rv(b, self.rv))),
            Repr::Json => None,
        }
    }

    /// An object of the opaque kind: bytes as stored, name as keyed.
    fn new_opaque(name: &str, rv: u64, bytes: Bytes) -> Arc<Obj> {
        let meta = Meta {
            name: name.to_string(),
            ..Meta::default()
        };
        Obj::new_proto(OPAQUE, rv, meta, bytes, None)
    }
}

pub type Writer = Option<Arc<str>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventType {
    Added,
    Modified,
    Deleted,
}

impl EventType {
    pub fn as_str(self) -> &'static str {
        match self {
            EventType::Added => "ADDED",
            EventType::Modified => "MODIFIED",
            EventType::Deleted => "DELETED",
        }
    }
}

#[derive(Debug)]
pub struct Event {
    pub rv: u64,
    pub ty: EventType,
    pub obj: Arc<Obj>,
}

#[derive(Debug, Clone)]
pub struct ApiError {
    pub code: u16,
    pub reason: &'static str,
    pub message: String,
}

impl ApiError {
    pub fn not_found(what: &str) -> Self {
        Self {
            code: 404,
            reason: "NotFound",
            message: format!("{what} not found"),
        }
    }
    pub fn conflict(msg: String) -> Self {
        Self {
            code: 409,
            reason: "Conflict",
            message: msg,
        }
    }
    pub fn already_exists(what: &str) -> Self {
        Self {
            code: 409,
            reason: "AlreadyExists",
            message: format!("{what} already exists"),
        }
    }
    pub fn gone(msg: String) -> Self {
        Self {
            code: 410,
            reason: "Expired",
            message: msg,
        }
    }
    pub fn bad_request(msg: String) -> Self {
        Self {
            code: 400,
            reason: "BadRequest",
            message: msg,
        }
    }
    pub fn internal(msg: String) -> Self {
        Self {
            code: 500,
            reason: "InternalError",
            message: msg,
        }
    }
    pub fn unavailable(msg: String) -> Self {
        Self {
            code: 503,
            reason: "ServiceUnavailable",
            message: msg,
        }
    }
}

/// How long a write that pins no version is retried against other
/// writers before it is given up as a conflict. Each attempt reads the
/// state the one that beat it left, so some writer always gets through;
/// this is the bound on being the unlucky one, not a number of tries
/// (eight, until 2026-11-11, which sixty-four writers on one object
/// exhausted half the time).
const UNCONDITIONAL_RETRY: Duration = Duration::from_secs(10);

/// The biggest Lease, in bytes, that is decoded with its shard locked. A
/// kubelet's is under 1 KiB. A bigger one goes the general path each time.
const LEASE_IN_PLACE: usize = 64 << 10;

/// Why a write is unavailable that reached a leader and was not answered,
/// as etcd says it: it may be in the log, or get there yet.
const OUTCOME_UNKNOWN: &str = "leader changed";

/// One binding for `Store::bind_pods`.
#[derive(Debug, Clone)]
pub struct Bind {
    pub ns: String,
    pub name: String,
    pub node: String,
    pub expected_rv: u64,
}

#[derive(Debug, Clone, Default)]
pub struct Filter {
    pub labels: Option<LabelSelector>,
    pub fields: Option<FieldSelector>,
}

impl Filter {
    pub fn matches(&self, m: &Meta) -> bool {
        self.labels.as_ref().is_none_or(|l| l.matches(&m.labels))
            && self
                .fields
                .as_ref()
                .is_none_or(|f| f.matches(&m.name, &m.namespace, &m.node_name, &m.cluster_ip))
    }

    /// As [`matches`](Self::matches), with the fields selected by path
    /// as well: those are read from the object, decoded for the purpose
    /// (and only then).
    pub fn matches_obj(&self, o: &Obj) -> bool {
        if !self.matches(&o.meta) {
            return false;
        }
        match &self.fields {
            Some(f) if f.paths().next().is_some() => serde_json::from_slice::<Value>(&o.json())
                .map(|v| f.matches_object(&v))
                .unwrap_or(false),
            _ => true,
        }
    }

    /// One exact term the indexes can serve: `spec.nodeName=X`,
    /// `metadata.name=X`, or a `key=value` label.
    pub(crate) fn exact_field(&self, field: Field) -> Option<&str> {
        self.fields.as_ref().and_then(|fs| {
            fs.0.iter()
                .find(|r| r.field == field && !r.negate && !r.value.is_empty())
                .map(|r| r.value.as_str())
        })
    }

    fn exact_label(&self) -> Option<String> {
        self.labels.as_ref().and_then(|ls| {
            ls.0.iter().find_map(|r| match r {
                LabelReq::Eq(k, v) => Some(format!("{k}={v}")),
                LabelReq::In(k, vs) if vs.len() == 1 => Some(format!("{k}={}", vs[0])),
                _ => None,
            })
        })
    }
}

/// Kind byte of an API kind in the machine's keys and slot headers.
pub fn kind_code(k: usize) -> u8 {
    match k {
        POD => KIND_POD,
        NODE => KIND_NODE,
        OPAQUE => KIND_OPAQUE,
        _ => 16 + k as u8,
    }
}

pub fn kind_index(code: u8) -> Option<usize> {
    match code {
        KIND_POD => Some(POD),
        KIND_NODE => Some(NODE),
        KIND_OPAQUE => Some(OPAQUE),
        c if c >= 16 && ((c - 16) as usize) < KINDS.len() => Some((c - 16) as usize),
        _ => None,
    }
}

/// Lease events kept for the anonymous stream's watch resumption; from
/// an older version it gets each Lease that changed as it is now, or `410
/// Gone`. Kept only once an anonymous watch has been opened: identified
/// watchers resume from their own keys and never see 410. At 100k
/// renewals/s this is 2.6 s of events.
const HISTORY: usize = 1 << 18;
/// What the store gives a Lease as it is created, and keeps.
const LEASE_IDENTITY: [&str; 2] = ["uid", "creationTimestamp"];
/// A replica's Lease versions have its term above this bit.
const LEASE_TERM_SHIFT: u32 = 44;
/// Shards of the lease map. The long walks (a list, the lifecycle sweep,
/// a resume) hold one shard at a time while renewals on the others go on.
const LEASE_SHARDS: usize = 64;
/// Events queued per identified lease watcher. A watcher that falls this
/// far behind has its stream ended and resumes from its last version.
const LEASE_QUEUE: usize = 1 << 14;
/// The same for a routed pod watcher (a kwok process at k8s-1M's shape
/// receives ~145k pods' events over the run).
const POD_QUEUE: usize = 1 << 16;

/// The protobuf field number the Lease's writer is written under in the
/// logged bytes: an unknown field to every decoder, so the object a
/// client sees is unchanged, and recovery can restore who holds the Lease
/// (a watch with an identity is routed by it). It is the writer of the
/// last transition; renewals are not logged, so an identity that only
/// renewed a Lease has its watch again once it renews after a restart.
const LEASE_WRITER_FIELD: u64 = 65000;

fn lease_bytes_with_writer(bytes: Bytes, writer: &Writer) -> Bytes {
    let Some(w) = writer else {
        return bytes;
    };
    let mut out = Vec::with_capacity(bytes.len() + w.len() + 8);
    out.extend_from_slice(&bytes);
    prost::encoding::encode_varint((LEASE_WRITER_FIELD << 3) | 2, &mut out);
    prost::encoding::encode_varint(w.len() as u64, &mut out);
    out.extend_from_slice(w.as_bytes());
    Bytes::from(out)
}

/// The writer written by [`lease_bytes_with_writer`], if any: a walk
/// over the top-level fields.
fn lease_writer(mut b: &[u8]) -> Writer {
    fn varint(b: &mut &[u8]) -> Option<u64> {
        let mut v = 0u64;
        for i in 0..10 {
            let (&c, rest) = b.split_first()?;
            *b = rest;
            v |= u64::from(c & 0x7f) << (7 * i);
            if c & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    }
    while !b.is_empty() {
        let key = varint(&mut b)?;
        let (field, wire) = (key >> 3, key & 7);
        match wire {
            0 => {
                varint(&mut b)?;
            }
            1 => b = b.get(8..)?,
            5 => b = b.get(4..)?,
            2 => {
                let n = varint(&mut b)? as usize;
                let (v, rest) = b.split_at_checked(n)?;
                b = rest;
                if field == LEASE_WRITER_FIELD {
                    return std::str::from_utf8(v).ok().map(Arc::from);
                }
            }
            _ => return None,
        }
    }
    None
}

/// Whether a write that makes `next` of `current` is a renewal: it
/// changes `spec.renewTime` and nothing else. Every other write of a
/// Lease is a transition. The managed fields do not count: the apiserver
/// puts the time of every update into them.
fn is_renewal(current: &Value, next: &Value) -> bool {
    let same_but = |a: &Value, b: &Value, skip: &[&str]| match (a.as_object(), b.as_object()) {
        (Some(a), Some(b)) => a
            .iter()
            .filter(|(k, _)| !skip.contains(&k.as_str()))
            .eq(b.iter().filter(|(k, _)| !skip.contains(&k.as_str()))),
        _ => a == b,
    };
    same_but(&current["spec"], &next["spec"], &["renewTime"])
        && same_but(
            &current["metadata"],
            &next["metadata"],
            &["resourceVersion", "managedFields"],
        )
        && same_but(current, next, &["spec", "metadata"])
}

/// How deep an object may be nested: as deep as `serde_json` reads.
const MAX_DEPTH: usize = 127;

/// How much one JSON patch may copy and move, in bytes of JSON.
const MAX_COPIED: usize = 3 << 20;

/// How deep `v` is nested, and about how long it is as JSON.
fn extent(v: &Value) -> (usize, usize) {
    let (mut depth, mut len) = (0, 2);
    let mut add = |key: usize, v: &Value| {
        let (d, l) = extent(v);
        depth = depth.max(d);
        len += key + l + 1;
    };
    match v {
        Value::Array(a) => a.iter().for_each(|v| add(0, v)),
        Value::Object(o) => o.iter().for_each(|(k, v)| add(k.len() + 3, v)),
        Value::String(s) => return (0, s.len() + 2),
        _ => return (0, 4),
    }
    (depth + 1, len)
}

/// Apply a JSON patch. It can copy a part of `doc` into that part, which
/// makes it twice as deep and twice as big each time: a few dozen such
/// operations are more than the stack or the memory hold, so each one is
/// looked at before it is done. They are applied one by one, because
/// `json_patch` panics if it can't undo those before one that fails.
fn json_patch_in_bounds(doc: &mut Value, patch: &json_patch::Patch) -> Result<(), ApiError> {
    use json_patch::PatchOperation as Op;
    let failed = |why: String| ApiError::bad_request(format!("json patch failed: {why}"));
    let mut copied = 0;
    for (i, op) in patch.iter().enumerate() {
        let (value, from) = match op {
            Op::Add(o) => (Some(&o.value), None),
            Op::Replace(o) => (Some(&o.value), None),
            Op::Copy(o) => (None, doc.pointer(o.from.as_str())),
            Op::Move(o) => (None, doc.pointer(o.from.as_str())),
            Op::Remove(_) | Op::Test(_) => (None, None),
        };
        let (depth, len) = value.or(from).map(extent).unwrap_or_default();
        copied += from.map_or(0, |_| len);
        if op.path().count() + depth > MAX_DEPTH {
            return Err(failed(format!("operation '/{i}' nests too deep")));
        }
        if copied > MAX_COPIED {
            return Err(failed(format!("operation '/{i}' copies too much")));
        }
        json_patch::patch(doc, std::slice::from_ref(op)).map_err(|mut e| {
            e.operation = i;
            failed(e.to_string())
        })?;
    }
    Ok(())
}

/// Make a field of the metadata what it was before a write, if it was.
fn put_back(v: &mut Value, field: &str, was: Value) {
    let md = &mut v["metadata"];
    if !was.is_null() {
        md[field] = was;
    } else if let Some(md) = md.as_object_mut() {
        md.remove(field);
    }
}

/// Where `what` ends in `b`.
fn find(b: &[u8], what: &[u8]) -> Option<usize> {
    let at = b
        .windows(what.len())
        .position(|w| w[0] == what[0] && w == what)?;
    Some(at + what.len())
}

/// Whether the version at `body[rv]` is the Lease's own: it is what
/// `metadata.resourceVersion` says in `sent`, which is `body` decoded, and
/// with another one there nothing else would be different.
fn is_version_at(body: &[u8], rv: std::ops::Range<usize>, sent: &Value) -> bool {
    let (mut other, mut want) = (body.to_vec(), sent.clone());
    let Some(own) = want.pointer_mut("/metadata/resourceVersion") else {
        return false;
    };
    let is = std::str::from_utf8(&body[rv.clone()]).is_ok_and(|rv| *own == rv);
    // No version starts with a 0.
    other.splice(rv, *b"0");
    *own = Value::from("0");
    is && serde_json::from_slice::<Value>(&other).is_ok_and(|other| other == want)
}

/// [`is_renewal`] without decoding anything, for a client that writes the
/// Lease back as it wrote it last time, which is every renewal but its
/// first: `body` is `stored` but for the version, whose value is at
/// `body[rv]`, and the `renewTime` in the spec after it. False decides
/// nothing.
fn is_renewal_text(stored: &[u8], body: &[u8], rv: std::ops::Range<usize>) -> bool {
    let quote = |b: &[u8]| b.iter().position(|&c| c == b'"');
    let same = || {
        let was = stored.strip_prefix(&body[..rv.start])?;
        let (was, now) = (&was[quote(was)?..], &body[rv.end..]);
        // No field of the metadata has an object under this key, and a
        // quote inside a string is escaped: this is the Lease's spec.
        let spec = find(now, b"\"spec\":{")?;
        let at = spec + find(&now[spec..], b"\"renewTime\":\"")?;
        let (was, now) = (was.strip_prefix(&now[..at])?, &now[at..]);
        let ((old, was), (new, now)) = (was.split_at(quote(was)?), now.split_at(quote(now)?));
        // As the log would give it back: that is what Go clients read.
        let time = |t: &[u8]| {
            let t = std::str::from_utf8(t).ok()?;
            (t.len() == 27 && t.contains('T') && t.ends_with('Z')).then_some(())?;
            proto::parse_rfc3339(t)
        };
        Some(time(old).is_some() && time(new).is_some() && was == now)
    };
    same().unwrap_or(false)
}

fn lease_shard_index(skey: &str) -> usize {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    skey.hash(&mut h);
    (h.finish() as usize) % LEASE_SHARDS
}

/// A lease client with an identity (a kwok process, a kubelet): the
/// watch queues it has open and the Leases it holds, by soft key. The
/// holder of a Lease is whoever last wrote it; a recovered Lease has no
/// holder until its first renewal. Entries are never removed.
#[derive(Default)]
struct LeasePrincipal {
    subs: Vec<tokio::sync::mpsc::Sender<Arc<Event>>>,
    keys: std::collections::HashSet<String>,
    /// Pod watches of this identity: fed with the pods on the nodes
    /// whose Lease it holds (§6b "Pod events are routed").
    pod_subs: Vec<tokio::sync::mpsc::Sender<Arc<Event>>>,
}

/// Lease publication: assigning a version and routing the event happen
/// under this one lock, so every queue sees its events in version order.
/// It is held for one send per event, never for a walk.
struct LeasePub {
    principals: HashMap<Arc<str>, LeasePrincipal>,
    /// Node name → the identity holding its `kube-node-lease` Lease:
    /// where that node's pod events go.
    holders: HashMap<String, Arc<str>>,
    /// The pod router is one task over the ring (started by the first
    /// routed pod watch) that decodes each pod record once and sends it
    /// to its node's holder.
    pod_router: bool,
    /// Every event, for watches without an identity. Only receivers pay.
    firehose: broadcast::Sender<Arc<Event>>,
    /// Set once an anonymous watch has been opened; `history` is kept
    /// from then on.
    anon: bool,
    history: VecDeque<Arc<Event>>,
    /// `history` has every event after this version. What changed before
    /// it, the map shows,
    kept_rv: u64,
    /// but not a delete: no watch starts from before this version.
    compacted_rv: u64,
}

/// Leases: gateway soft state. Renewals never reach the log; creation,
/// deletion and every other change do (§4). Lock order: a shard, or all of
/// them in order, then `publish`; never a shard under `publish`.
struct Leases {
    shards: Vec<Mutex<HashMap<String, Arc<Obj>>>>,
    publish: Mutex<LeasePub>,
    rv: AtomicU64,
    /// The lowest version of the map as it was last rebuilt.
    first: AtomicU64,
    /// The applier has changes checked against the map and not logged.
    proposing: AtomicBool,
    /// On a replica that is not leading: the highest Lease version it
    /// has seen come back from the leader, which is what it knows of
    /// the Lease version space.
    seen: AtomicU64,
}

impl Leases {
    fn shard(&self, skey: &str) -> &Mutex<HashMap<String, Arc<Obj>>> {
        &self.shards[lease_shard_index(skey)]
    }

    fn empty(rv: u64) -> Leases {
        Leases {
            shards: (0..LEASE_SHARDS)
                .map(|_| Mutex::new(HashMap::new()))
                .collect(),
            publish: Mutex::new(LeasePub {
                principals: HashMap::new(),
                holders: HashMap::new(),
                pod_router: false,
                firehose: broadcast::channel(1 << 16).0,
                anon: false,
                history: VecDeque::new(),
                kept_rv: 0,
                compacted_rv: 0,
            }),
            rv: AtomicU64::new(rv),
            first: AtomicU64::new(0),
            proposing: AtomicBool::new(false),
            seen: AtomicU64::new(0),
        }
    }

    /// Move the version space above every version a leader of an
    /// earlier term handed out: term in the high bits, a counter below.
    /// No clock is read, so a replica that started earlier, or whose
    /// clock is behind, cannot take Lease versions backwards when it
    /// comes to lead (2^44 versions a term: years of renewals from a
    /// million nodes).
    fn enter_term(&self, term: u64) {
        self.rv.fetch_max(term << LEASE_TERM_SHIFT, Relaxed);
    }

    /// Before a leader rebuilds its map: nothing checked against the one
    /// it has is proposed from here on. False while the applier still has
    /// some on their way to the log.
    fn retire_map(&self, term: u64) -> bool {
        self.enter_term(term);
        let first = self.rv.fetch_add(1, Relaxed) + 1;
        // The applier sets `proposing` and then reads `first`: one of the
        // two sees what the other wrote.
        self.first.store(first, SeqCst);
        !self.proposing.load(SeqCst)
    }

    /// Let go of every Lease watcher: their streams end and they come
    /// back, to whoever leads now. For a replica that stops leading,
    /// whose map nothing will update again.
    fn disconnect(&self) {
        let mut p = self.publish.lock().unwrap();
        for pp in p.principals.values_mut() {
            pp.subs.clear();
        }
        p.firehose = broadcast::channel(1 << 16).0;
        p.history.clear();
        p.anon = false;
    }
}

/// What the constructors hand to `Store::assemble`.
struct Parts {
    reader: Reader,
    tx: mpsc::Sender<Pending>,
    applier: std::thread::JoinHandle<()>,
    applied: watch::Receiver<u64>,
    leases: Arc<Leases>,
    node: Option<Arc<karavel_repl::Node>>,
    unsafe_local_reads: bool,
    stats: Arc<Stats>,
    log_stats: Option<Arc<LogStats>>,
    recovery: Option<RecoveryReport>,
    log_handle: Option<LogHandle>,
}

pub struct StoreOpts {
    /// Objects the indexes are sized for.
    pub capacity: usize,
    pub arena_chunk_bytes: usize,
    pub arena_chunks: usize,
    pub hugepages: bool,
    pub ring_capacity: usize,
    /// Most operations the applier takes per batch.
    pub batch: usize,
    /// Where the log and snapshots live. `None` is in-memory: nothing
    /// survives the process, and versions start at the epoch millisecond
    /// so a restart never hands out a version a watcher has seen.
    pub data_dir: Option<PathBuf>,
    /// A snapshot is taken after this much log has been appended since
    /// the last one.
    pub snapshot_log_bytes: u64,
    /// fsync every batch before acknowledging it. Off only to measure
    /// what durability costs.
    pub fsync: bool,
    /// Arena and watch ring in memfds the SDK door hands to co-located
    /// clients (`sdk`, ARCHITECTURE.md §8). Off: anonymous memory.
    pub shared: bool,
    /// Replicate: this store is one replica of a Raft cluster
    /// (`karavel-repl`, ARCHITECTURE.md §7). Needs `data_dir`. A write is
    /// acknowledged once a quorum has it on disk; any replica takes
    /// writes (a follower forwards them to the leader) and serves reads
    /// from its own copy; Leases, the scheduler and the lifecycle
    /// controller follow the leader ([`Store::leading`]).
    pub repl: Option<Replica>,
    /// On a replica, serve every read from the local copy without the
    /// read barrier. **Not linearizable**: a follower answers from behind
    /// and a deposed leader from the past. It exists so the
    /// linearizability checker can be shown to fail
    /// (`hack/repl/lincheck.sh`), and for measuring what the barrier
    /// costs.
    pub unsafe_local_reads: bool,
}

/// This replica's place in the cluster.
#[derive(Clone, Debug)]
pub struct Replica {
    pub id: u64,
    /// Where this replica listens for its peers.
    pub listen: String,
    /// Every replica's id and address, this one's included; the same
    /// list on every replica.
    pub peers: BTreeMap<u64, String>,
    /// Log entries kept behind a snapshot (default 2000): a replica no
    /// further behind than this catches up from the log, one further
    /// behind is sent the snapshot.
    pub keep_entries: Option<u64>,
    /// How often the leader logs its state checksum for the replicas to
    /// compare, in milliseconds (default 5000; 0: never).
    pub check_ms: Option<u64>,
    /// Join an existing cluster (the leader is then told to add this
    /// replica) instead of forming one from `peers`, which may be empty.
    pub join: bool,
    /// TLS between the replicas, all of them or none: the cluster CA,
    /// and this replica's certificate and key (`karavel_repl::tls`).
    pub tls: Option<karavel_repl::TlsOpts>,
}

impl Default for StoreOpts {
    fn default() -> Self {
        Self {
            capacity: 1 << 20,
            arena_chunk_bytes: 1 << 28,
            arena_chunks: 256,
            hugepages: false,
            ring_capacity: 1 << 22,
            batch: 4096,
            data_dir: None,
            snapshot_log_bytes: 1 << 30,
            fsync: true,
            shared: false,
            repl: None,
            unsafe_local_reads: false,
        }
    }
}

/// The applier's answer to an op.
type Logged = oneshot::Receiver<Result<u64, ApplyError>>;

struct Pending {
    op: Op,
    /// For a Lease's op: a version from the Lease map it was checked
    /// against. A replica proposes it as the leader, in the term of that
    /// map and while that is its map, or not at all: any other map, a
    /// later leader's or one this leader has rebuilt, would not learn of
    /// it.
    map: Option<u64>,
    reply: oneshot::Sender<Result<u64, ApplyError>>,
}

#[derive(Default)]
pub struct Stats {
    pub requests: AtomicU64,
    pub lists: AtomicU64,
    pub watches: AtomicU64,
    pub watch_events: AtomicU64,
    pub lease_writes: AtomicU64,
    pub conflicts: AtomicU64,
    pub node_status_patches: AtomicU64,
    pub pod_status_patches: AtomicU64,
    pub nodes_ready: AtomicU64,
    pub pods_running: AtomicU64,
    pub events_created: AtomicU64,
    pub unknown_routes: AtomicU64,
    /// Node requests the node authorizer refused.
    pub forbidden: AtomicU64,
    /// Requests that carried a bearer token.
    pub authed: AtomicU64,
    /// Distinct unhandled `METHOD /path`s, logged once each.
    pub unknown: Mutex<std::collections::BTreeSet<String>>,
    /// Microseconds from pod creation to `Running`, one sample per pod.
    pub pod_running_latency_us: Mutex<Vec<u32>>,
    /// Microseconds from node creation to `Ready`.
    pub node_ready_latency_us: Mutex<Vec<u32>>,
    /// Watch records skipped because their slot was recycled before the
    /// cursor reached them (the later record carries the current state).
    pub watch_skipped: AtomicU64,
    pub snapshots: AtomicU64,
    /// Pods bound through `bind_pods`.
    pub pods_bound: AtomicU64,
    /// Nanoseconds the applier spent in the last snapshot.
    pub snapshot_ns_last: AtomicU64,
    /// Identified lease watchers whose queue filled; their stream ended
    /// and they resumed from their last version.
    pub lease_watch_dropped: AtomicU64,
    /// Pod events routed to a node's holder, and those sent to every
    /// node watcher because the node had no Lease holder.
    pub pod_routed: AtomicU64,
    pub pod_fallback: AtomicU64,
    /// Routed pod watchers whose queue filled (stream ended, they resume).
    pub pod_watch_dropped: AtomicU64,
}

/// What the applier shares with the snapshot thread.
struct Durable {
    log: Log,
    handle: LogHandle,
    reader: Reader,
    snapshot_log_bytes: u64,
    /// Log bytes appended when the last snapshot started.
    last_snapshot_at: u64,
    snapshotting: Arc<AtomicBool>,
    stats: Arc<Stats>,
}

pub struct Store {
    reader: Reader,
    tx: Option<mpsc::Sender<Pending>>,
    applier: Mutex<Option<std::thread::JoinHandle<()>>>,
    applied: watch::Receiver<u64>,
    leases: Arc<Leases>,
    /// Replicated mode: this replica, and whether it currently leads and
    /// has rebuilt the leader's soft state.
    node: Option<Arc<karavel_repl::Node>>,
    leading: Arc<AtomicBool>,
    stopping: Arc<AtomicBool>,
    unsafe_local_reads: bool,
    uid: AtomicU64,
    uid_prefix: String,
    /// Nodes and pods created here and not yet Ready / Running, for the
    /// latency samples.
    pending_ready: Mutex<HashMap<String, Instant>>,
    /// Decoded objects by (offset, seq), shared by watch cursors so a
    /// record is decoded once however many watchers see it.
    decoded: Mutex<HashMap<(u64, u64), Arc<Obj>>>,
    pub stats: Arc<Stats>,
    pub machine_stats: Arc<MachineStats>,
    /// Durable mode only.
    pub log_stats: Option<Arc<LogStats>>,
    pub recovery: Option<RecoveryReport>,
    log_handle: Option<LogHandle>,
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Store {
    /// Close the queue and wait for the applier, so the log is closed (and
    /// its lock released) before the store is gone.
    fn drop(&mut self) {
        self.tx = None;
        self.stopping.store(true, Relaxed);
        if let Some(h) = self.applier.lock().unwrap().take() {
            let _ = h.join();
        }
        // The leadership thread holds the other reference for at most
        // one of its sleeps.
        if let Some(mut node) = self.node.take() {
            for _ in 0..100 {
                match Arc::try_unwrap(node) {
                    Ok(n) => {
                        n.shutdown();
                        break;
                    }
                    Err(n) => {
                        node = n;
                        std::thread::sleep(Duration::from_millis(20));
                    }
                }
            }
        }
    }
}

impl Store {
    fn queue(&self) -> &mpsc::Sender<Pending> {
        self.tx.as_ref().expect("store open")
    }
}

/// The applier thread: drains the queue into batches, makes each batch
/// durable (one fsync: the group commit), applies it, publishes, and
/// only then answers. A request is acknowledged, and its effect
/// visible to any reader, only once it would survive a crash.
fn applier(
    mut m: Machine,
    rx: mpsc::Receiver<Pending>,
    applied: watch::Sender<u64>,
    batch: usize,
    mut durable: Option<Durable>,
) {
    let mut ops = Vec::with_capacity(batch);
    let mut replies = Vec::with_capacity(batch);
    while let Ok(p) = rx.recv() {
        ops.push(p.op);
        replies.push(p.reply);
        while ops.len() < batch {
            match rx.try_recv() {
                Ok(p) => {
                    ops.push(p.op);
                    replies.push(p.reply);
                }
                Err(_) => break,
            }
        }
        if let Some(d) = durable.as_mut() {
            if let Err(e) = d.log.append(m.applied_index() + 1, &ops) {
                // The batch may or may not be on disk and the store can
                // no longer promise anything about later writes either
                // (a failed fsync is not retryable). Stop, as etcd does.
                eprintln!(
                    "fatal: log write failed, batch of {} not applied: {e}",
                    ops.len()
                );
                std::process::abort();
            }
            let appended = d.log.stats.bytes.load(Relaxed);
            if appended - d.last_snapshot_at >= d.snapshot_log_bytes
                && !d.snapshotting.swap(true, Relaxed)
            {
                d.last_snapshot_at = appended;
                let (handle, reader, flag, stats) = (
                    d.handle.clone(),
                    d.reader.clone(),
                    d.snapshotting.clone(),
                    d.stats.clone(),
                );
                std::thread::Builder::new()
                    .name("snapshot".into())
                    .spawn(move || {
                        match karavel_core::state::snapshot(&handle, &reader) {
                            Ok(r) => {
                                stats.snapshots.fetch_add(1, Relaxed);
                                stats
                                    .snapshot_ns_last
                                    .store(r.elapsed.as_nanos() as u64, Relaxed);
                            }
                            Err(e) => eprintln!("snapshot failed: {e}"),
                        }
                        flag.store(false, Relaxed);
                    })
                    .expect("snapshot thread");
            }
        }
        let results = m.apply(&ops);
        for (r, reply) in results.into_iter().zip(replies.drain(..)) {
            let _ = reply.send(r);
        }
        applied.send_replace(m.applied_index());
        ops.clear();
    }
}

/// The applier thread of a replica: the same batching, but a batch is
/// proposed to the cluster (`karavel_repl::Node::propose`) and it is the
/// replicated state machine that logs and applies it, here and on every
/// other replica. A batch that found no leader, or whose leader changed
/// under it, answers every waiter `Unavailable`. So does a Lease's op if
/// this replica does not lead, or its Lease map is no longer the one it
/// was checked against (`Pending::map`); the rest of its batch goes on.
fn applier_repl(
    node: Arc<karavel_repl::Node>,
    leases: Arc<Leases>,
    rx: mpsc::Receiver<Pending>,
    batch: usize,
) {
    use karavel_repl::ProposeError;
    type Reply = (oneshot::Sender<Result<u64, ApplyError>>, Option<u64>);
    let mut ops = Vec::with_capacity(batch);
    let mut replies = Vec::with_capacity(batch);
    while let Ok(p) = rx.recv() {
        ops.push(p.op);
        replies.push((p.reply, p.map));
        while ops.len() < batch {
            match rx.try_recv() {
                Ok(p) => {
                    ops.push(p.op);
                    replies.push((p.reply, p.map));
                }
                Err(_) => break,
            }
        }
        let refuse = |ops: &mut Vec<Op>, replies: &mut Vec<Reply>, stays: &dyn Fn(u64) -> bool| {
            for i in (0..ops.len()).rev() {
                if replies[i].1.is_some_and(|rv| !stays(rv)) {
                    ops.remove(i);
                    // Not proposed, and will not be.
                    let why = ApplyError::Unavailable("no leader");
                    let _ = replies.remove(i).0.send(Err(why));
                }
            }
        };
        let mut r = Err(ProposeError::NotLeading);
        if replies.iter().any(|(_, map)| map.is_some()) {
            leases.proposing.store(true, SeqCst);
            let first = leases.first.load(SeqCst);
            let term = node.status().term;
            refuse(&mut ops, &mut replies, &|rv| {
                rv >= first && rv >> LEASE_TERM_SHIFT == term
            });
            r = node.propose_here(&ops);
            leases.proposing.store(false, SeqCst);
        }
        if matches!(r, Err(ProposeError::NotLeading)) {
            refuse(&mut ops, &mut replies, &|_| false);
            r = node.propose(&ops);
        }
        match r {
            Ok(results) => {
                for (r, (reply, _)) in results.into_iter().zip(replies.drain(..)) {
                    let _ = reply.send(r);
                }
            }
            Err(e) => {
                let why = match e {
                    ProposeError::NoLeader | ProposeError::NotLeading => "no leader",
                    ProposeError::Unknown(_) => OUTCOME_UNKNOWN,
                    ProposeError::Fatal(m) => {
                        eprintln!("replication stopped: {m}");
                        OUTCOME_UNKNOWN
                    }
                };
                for (reply, _) in replies.drain(..) {
                    let _ = reply.send(Err(ApplyError::Unavailable(why)));
                }
            }
        }
        ops.clear();
    }
}

/// A replica's leadership thread. On becoming leader it first proposes
/// an empty batch, which returns once everything committed before it is
/// applied here, then rebuilds the Lease map from the machine (§4: the
/// leader keeps liveness, a new leader starts every node's grace period
/// afresh), and only then reports `leading`.
fn leadership(
    node: Arc<karavel_repl::Node>,
    reader: Reader,
    leases: Arc<Leases>,
    leading: Arc<AtomicBool>,
    stopping: Arc<AtomicBool>,
) {
    let mut confirmed = Instant::now();
    let mut led = 0;
    while !stopping.load(Relaxed) {
        // A replica whose state is not the leader's has stopped applying
        // and voting (`karavel_repl::Divergence`), but its machine is
        // still mapped and would go on answering reads that ask for no
        // barrier, watches and the SDK door from a state known to be
        // wrong. It answers nothing instead; the marker it left keeps it
        // from starting again until someone has looked.
        if let Some(d) = node.diverged() {
            eprintln!(
                "fatal: replica {}: {d}; stopping. It will not start while DIVERGED is in its data directory",
                node.id()
            );
            std::process::exit(70);
        }
        let is = node.is_leader();
        if is && leading.load(Relaxed) && node.status().term != led {
            // It lost the lead and has it again, and another replica may
            // have led between: its map is from before that.
            leading.store(false, Relaxed);
            leases.disconnect();
        }
        if is && leading.load(Relaxed) {
            // A leader that was paused, or cut off from the others, goes
            // on believing it leads until it hears otherwise. What it
            // would do meanwhile (take heartbeats, run the scheduler) is
            // the real leader's to do, so leading is re-proved against a
            // quorum several times a second and given up when it cannot
            // be.
            if confirmed.elapsed() >= Duration::from_millis(200) {
                match node.read_barrier_blocking(Some(Duration::from_secs(1))) {
                    Ok(()) => confirmed = Instant::now(),
                    Err(e) => {
                        leading.store(false, Relaxed);
                        leases.disconnect();
                        eprintln!("replica {}: no longer leading ({e})", node.id());
                    }
                }
            }
        } else if is && !leading.load(Relaxed) {
            let term = node.status().term;
            // What the applier is proposing from the map there was has to
            // be in the log before the next one is built from it.
            let settled = leases.retire_map(term);
            if settled && node.propose(&[]).is_ok() && node.is_leader() {
                led = term;
                Store::reload_leases(&reader, &leases);
                confirmed = Instant::now();
                leading.store(true, Relaxed);
                eprintln!("replica {}: leading", node.id());
            }
        } else if !is && leading.load(Relaxed) {
            leading.store(false, Relaxed);
            leases.disconnect();
            eprintln!("replica {}: no longer leading", node.id());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

impl Store {
    pub fn new() -> Self {
        Self::with_opts(StoreOpts::default())
    }

    pub fn with_opts(o: StoreOpts) -> Self {
        // Lease versions live in their own space (soft state, never
        // logged): start above anything a previous instance handed out.
        let epoch_ms = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(1);
        let mopts = MachineOpts {
            arena: ArenaOpts {
                chunk_size: o.arena_chunk_bytes,
                max_chunks: o.arena_chunks,
                hugepages: o.hugepages,
                shared: o.shared,
            },
            ring_capacity: o.ring_capacity,
            capacity: o.capacity,
            // In-memory mode: the same trick for object versions.
            first_index: epoch_ms,
        };
        let stats = Arc::new(Stats::default());
        let mut log_handle = None;
        // Lease versions live in a soft space of their own.
        let leases = Arc::new(Leases::empty(epoch_ms));
        let node = o.repl.as_ref().map(|r| {
            let dir = o
                .data_dir
                .as_ref()
                .expect("a replicated store needs a data directory");
            let mut ro = karavel_repl::ReplOpts::new(r.id, r.listen.clone(), r.peers.clone(), dir);
            ro.fsync = o.fsync;
            ro.snapshot_log_bytes = o.snapshot_log_bytes.max(1);
            if let Some(k) = r.keep_entries {
                ro.keep_entries = k;
            }
            ro.join = r.join;
            ro.tls = r.tls.clone();
            if let Some(ms) = r.check_ms {
                ro.check_every = (ms > 0).then(|| Duration::from_millis(ms));
            }
            let (node, reader) = karavel_repl::Node::start(
                ro,
                MachineOpts {
                    arena: ArenaOpts {
                        chunk_size: o.arena_chunk_bytes,
                        max_chunks: o.arena_chunks,
                        hugepages: o.hugepages,
                        shared: o.shared,
                    },
                    ring_capacity: o.ring_capacity,
                    capacity: o.capacity,
                    first_index: 1,
                },
            )
            .unwrap_or_else(|e| panic!("start replica {} in {}: {e}", r.id, dir.display()));
            (Arc::new(node), reader)
        });
        if let Some((node, reader)) = node {
            return Self::replica(o, node, reader, stats, epoch_ms);
        }
        let (machine, reader, durable, log_stats, recovery) = match &o.data_dir {
            None => {
                let (m, r) = Machine::new(mopts);
                (m, r, None, None, None)
            }
            Some(dir) => {
                let mut lo = LogOpts::new(dir);
                lo.fsync = o.fsync;
                let (m, r, log, report) = karavel_core::state::recover(lo, mopts)
                    .unwrap_or_else(|e| panic!("recover {}: {e}", dir.display()));
                eprintln!(
                    "recovered {}: snapshot at {} ({} objects), {} frames / {} ops replayed, at index {} in {:.2}s",
                    dir.display(),
                    report.snapshot_index,
                    report.snapshot_objects,
                    report.frames_replayed,
                    report.ops_replayed,
                    report.applied_index,
                    report.elapsed.as_secs_f64()
                );
                // Leases recovered from the log, with fresh soft versions.
                Self::reload_leases(&r, &leases);
                let log_stats = log.stats.clone();
                let handle = log.handle();
                log_handle = Some(handle.clone());
                let d = Durable {
                    log,
                    handle,
                    reader: r.clone(),
                    snapshot_log_bytes: o.snapshot_log_bytes.max(1),
                    last_snapshot_at: 0,
                    snapshotting: Arc::new(AtomicBool::new(false)),
                    stats: stats.clone(),
                };
                (m, r, Some(d), Some(log_stats), Some(report))
            }
        };
        let (tx, rx) = mpsc::channel();
        let (applied_tx, applied) = watch::channel(reader.index());
        let applier_thread = std::thread::Builder::new()
            .name("applier".into())
            .spawn(move || applier(machine, rx, applied_tx, o.batch.max(1), durable))
            .expect("applier thread");
        Self::assemble(Parts {
            reader,
            tx,
            applier: applier_thread,
            applied,
            leases,
            node: None,
            unsafe_local_reads: false,
            stats,
            log_stats,
            recovery,
            log_handle,
        })
    }

    /// A store that is one replica of a cluster: the machine belongs to
    /// the node, the applier proposes to it, and a thread follows
    /// leadership.
    fn replica(
        o: StoreOpts,
        node: Arc<karavel_repl::Node>,
        reader: Reader,
        stats: Arc<Stats>,
        epoch_ms: u64,
    ) -> Store {
        let (tx, rx) = mpsc::channel();
        let batch = o.batch.max(1);
        let leases = Arc::new(Leases::empty(epoch_ms));
        let (n, l) = (node.clone(), leases.clone());
        let applier = std::thread::Builder::new()
            .name("applier".into())
            .spawn(move || applier_repl(n, l, rx, batch))
            .expect("applier thread");
        Self::assemble(Parts {
            reader,
            tx,
            applier,
            applied: node.applied(),
            leases,
            node: Some(node),
            unsafe_local_reads: o.unsafe_local_reads,
            stats,
            log_stats: None,
            recovery: None,
            log_handle: None,
        })
    }

    fn assemble(p: Parts) -> Store {
        // uids are unique across restarts by a random prefix per process.
        let rand = {
            use std::hash::{BuildHasher, Hasher};
            std::collections::hash_map::RandomState::new()
                .build_hasher()
                .finish()
        };
        let leading = Arc::new(AtomicBool::new(p.node.is_none()));
        let stopping = Arc::new(AtomicBool::new(false));
        if let Some(node) = &p.node {
            let (node, reader, leases) = (node.clone(), p.reader.clone(), p.leases.clone());
            let (leading, stopping) = (leading.clone(), stopping.clone());
            std::thread::Builder::new()
                .name("leadership".into())
                .spawn(move || leadership(node, reader, leases, leading, stopping))
                .expect("leadership thread");
        }
        Store {
            machine_stats: p.reader.stats.clone(),
            reader: p.reader,
            tx: Some(p.tx),
            applier: Mutex::new(Some(p.applier)),
            applied: p.applied,
            leases: p.leases,
            node: p.node,
            leading,
            stopping,
            unsafe_local_reads: p.unsafe_local_reads,
            uid: AtomicU64::new(1),
            uid_prefix: format!("{:08x}-{:04x}", rand as u32, (rand >> 32) as u16),
            pending_ready: Mutex::new(HashMap::new()),
            decoded: Mutex::new(HashMap::new()),
            stats: p.stats,
            log_stats: p.log_stats,
            recovery: p.recovery,
            log_handle: p.log_handle,
        }
    }

    /// Rebuild the Lease map from the Leases in the machine, each with a
    /// fresh soft version and counted as renewed now: what a restart
    /// does, and what a replica does on becoming leader (§4). Holders
    /// come from the writer recorded with each Lease's last transition.
    fn reload_leases(r: &Reader, leases: &Leases) {
        let lease_kind = &KINDS[LEASE];
        let mut found: Vec<Bytes> = Vec::new();
        {
            let _g = r.pin();
            r.scan_entries(|ik, e| {
                if ik.kind == kind_code(LEASE) {
                    if let Some(b) = r.copy(&e) {
                        found.push(b);
                    }
                }
            });
        }
        let mut shards: Vec<HashMap<String, Arc<Obj>>> =
            (0..LEASE_SHARDS).map(|_| HashMap::new()).collect();
        let mut held: Vec<(Arc<str>, String)> = Vec::new();
        for b in found {
            match proto::decode_object(lease_kind.api_version, lease_kind.kind, &b) {
                Ok(v) => {
                    let rv = leases.rv.fetch_add(1, Relaxed) + 1;
                    let writer = lease_writer(&b);
                    let obj = Self::encode_obj(LEASE, v, rv, writer, None);
                    let skey = Self::lease_key(&obj.meta.namespace, &obj.meta.name);
                    if let Some(w) = &obj.writer {
                        held.push((w.clone(), skey.clone()));
                    }
                    shards[lease_shard_index(&skey)].insert(skey, obj);
                }
                Err(e) => eprintln!("recovered lease undecodable, dropped: {e}"),
            }
        }
        for (shard, new) in leases.shards.iter().zip(shards) {
            *shard.lock().unwrap() = new;
        }
        let mut p = leases.publish.lock().unwrap();
        for pp in p.principals.values_mut() {
            pp.keys.clear();
        }
        p.holders.clear();
        // Nobody here knows what was deleted before this map.
        p.compacted_rv = leases.rv.load(Relaxed);
        for (w, skey) in held {
            if let Some(node) = skey.strip_prefix("kube-node-lease/") {
                p.holders.insert(node.to_string(), w.clone());
            }
            p.principals.entry(w).or_default().keys.insert(skey);
        }
    }

    /// Whether this store may act as the leader does: always, unless it
    /// is a replica, and then only while it leads and has rebuilt the
    /// leader's soft state. Lease writes are refused elsewhere; the
    /// scheduler and the lifecycle controller run only where this holds.
    pub fn leading(&self) -> bool {
        self.leading.load(Relaxed)
    }

    /// The replica behind this store, if it is one.
    pub fn replica_node(&self) -> Option<&Arc<karavel_repl::Node>> {
        self.node.as_ref()
    }

    /// Where Lease calls go. Leases exist as soft state on the leading
    /// replica only (§4), so a replica that is not leading passes each
    /// one to the leader (`forward.rs`): `Some` is this replica's node
    /// and the leader to ask, `None` means this store answers itself (it
    /// leads, or is not a replica), and an error is a replica that knows
    /// of no leader to ask.
    pub(crate) fn lease_leader(&self) -> Result<Option<(&Arc<karavel_repl::Node>, u64)>, ApiError> {
        let Some(node) = &self.node else {
            return Ok(None);
        };
        if self.leading() {
            return Ok(None);
        }
        match node.leader() {
            Some(l) if l != node.id() => Ok(Some((node, l))),
            _ => Err(ApiError::unavailable(
                "Leases are served by the leader replica, and this one knows of none".into(),
            )),
        }
    }

    /// A Lease version seen in an answer from the leader.
    pub(crate) fn note_lease_rv(&self, rv: u64) {
        self.leases.seen.fetch_max(rv, Relaxed);
    }

    /// A Lease as the leader sent it.
    pub(crate) fn lease_obj(rv: u64, json: Bytes, writer: Writer) -> Arc<Obj> {
        let meta = serde_json::from_slice::<Value>(&json)
            .map(|v| Self::extract_meta(&KINDS[LEASE], &v))
            .unwrap_or_default();
        Obj::new_json(LEASE, rv, meta, json, writer, 0)
    }

    /// The last resort behind the forwarding at the doors: a Lease call
    /// that reaches a store that is not leading is refused, not answered
    /// from a map nobody keeps.
    pub(crate) fn lease_gate(&self) -> Result<(), ApiError> {
        if self.leading() {
            Ok(())
        } else {
            Err(ApiError::unavailable(
                "Leases are served by the leader replica; this one is not leading".into(),
            ))
        }
    }

    /// The log's handle (durable mode), for checkpoints.
    pub fn log_handle(&self) -> Option<&LogHandle> {
        self.log_handle.as_ref()
    }

    /// Take a snapshot now (durable mode), on the calling thread.
    pub fn snapshot(&self) -> std::io::Result<SnapshotReport> {
        if let Some(node) = &self.node {
            node.snapshot()?;
            self.stats.snapshots.fetch_add(1, Relaxed);
            return Ok(SnapshotReport {
                index: self.reader.index(),
                objects: self.reader.len() as u64,
                object_bytes: 0,
                frames_removed: 0,
                elapsed: Duration::ZERO,
            });
        }
        let h = self.log_handle.as_ref().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::Unsupported, "in-memory store")
        })?;
        let r = karavel_core::state::snapshot(h, &self.reader)?;
        self.stats.snapshots.fetch_add(1, Relaxed);
        Ok(r)
    }

    pub fn reader(&self) -> &Reader {
        &self.reader
    }

    /// Before a read that must be current (Kubernetes' default: no
    /// `resourceVersion` given; etcd's default: not `serializable`).
    /// On a replica, returns once this store holds every write
    /// acknowledged anywhere before the call (`Node::read_barrier`), or
    /// 503 if no leader with a quorum can vouch for that: a replica that
    /// has been cut off must not answer from what it has. On a single
    /// node, nothing: the one copy is the current one.
    pub async fn read_barrier(&self) -> Result<(), ApiError> {
        match &self.node {
            None => Ok(()),
            Some(_) if self.unsafe_local_reads => Ok(()),
            Some(n) => n.read_barrier().await.map_err(|e| {
                ApiError::unavailable(format!("this replica cannot serve a current read: {e}"))
            }),
        }
    }

    /// As [`read_barrier`](Self::read_barrier), for a read that only has
    /// to be at least as new as `version` (`resourceVersion=N`): nothing
    /// if this store is already there.
    pub async fn read_barrier_at(&self, version: u64) -> Result<(), ApiError> {
        if self.current_rv() >= version {
            return Ok(());
        }
        self.read_barrier().await
    }

    /// The published log index: the version a list is consistent with.
    pub fn current_rv(&self) -> u64 {
        self.reader.index()
    }

    pub fn count(&self, k: usize) -> usize {
        if k == LEASE {
            return self
                .leases
                .shards
                .iter()
                .map(|s| s.lock().unwrap().len())
                .sum();
        }
        self.reader.stats.live.get(kind_code(k)) as usize
    }

    fn key(k: usize, ns: &str, name: &str) -> Key {
        let kind = &KINDS[k];
        Key {
            kind: kind_code(k),
            ns: Arc::from(if kind.namespaced { ns } else { "" }),
            name: Arc::from(name),
        }
    }

    fn skey(k: usize, ns: &str, name: &str) -> String {
        if KINDS[k].namespaced {
            format!("{k}/{ns}/{name}")
        } else {
            format!("{k}/{name}")
        }
    }

    fn extract_meta(kind: &KindInfo, v: &Value) -> Meta {
        let md = &v["metadata"];
        let mut labels = BTreeMap::new();
        if let Some(obj) = md["labels"].as_object() {
            for (k, val) in obj {
                if let Some(s) = val.as_str() {
                    labels.insert(k.clone(), s.to_string());
                }
            }
        }
        let node_name = if kind.kind == "Pod" || kind.kind == "ResourceSlice" {
            v["spec"]["nodeName"].as_str().unwrap_or("").to_string()
        } else {
            String::new()
        };
        let cluster_ip = if kind.kind == "Service" {
            v["spec"]["clusterIP"].as_str().unwrap_or("").to_string()
        } else {
            String::new()
        };
        let ready = match kind.kind {
            "Node" => v["status"]["conditions"].as_array().is_some_and(|cs| {
                cs.iter()
                    .any(|c| c["type"] == "Ready" && c["status"] == "True")
            }),
            "Pod" => v["status"]["phase"] == "Running",
            _ => false,
        };
        Meta {
            name: md["name"].as_str().unwrap_or("").to_string(),
            namespace: md["namespace"].as_str().unwrap_or("").to_string(),
            labels,
            node_name,
            cluster_ip,
            ready,
        }
    }

    /// An object from its JSON (what a JSON write produced), with the
    /// version spliced in and, when the write encoded it, the stored bytes
    /// so a protobuf reader gets them without a second conversion.
    fn encode_obj(
        k: usize,
        mut v: Value,
        rv: u64,
        writer: Writer,
        bytes: Option<Bytes>,
    ) -> Arc<Obj> {
        let kind = &KINDS[k];
        v["metadata"]["resourceVersion"] = Value::String(rv.to_string());
        let meta = Self::extract_meta(kind, &v);
        let json = Bytes::from(serde_json::to_vec(&v).expect("json encode"));
        match bytes {
            Some(b) => Obj::new_proto(k, rv, meta, b, Some(json)),
            None => Obj::new_json(k, rv, meta, json, writer, 0),
        }
    }

    /// Index keys and readiness from the stored bytes, by the same partial
    /// decode the applier uses: no JSON. Kinds whose selector fields the
    /// partial decoder does not read (`Service.spec.clusterIP`,
    /// `ResourceSlice.spec.nodeName`) fall back to a full decode; neither
    /// is on the scale path.
    fn meta_from_proto(k: usize, bytes: &[u8]) -> Result<Meta, ApiError> {
        let kind = &KINDS[k];
        if k == OPAQUE {
            return Ok(Meta::default());
        }
        if k == SERVICE || k == RESOURCESLICE {
            let v = proto::decode_object(kind.api_version, kind.kind, bytes)
                .map_err(|e| ApiError::internal(format!("decode {}: {e}", kind.kind)))?;
            return Ok(Self::extract_meta(kind, &v));
        }
        let layout = match k {
            POD => Layout::Pod,
            NODE => Layout::Node,
            _ => Layout::Generic,
        };
        let p = partial::decode(layout, bytes)
            .map_err(|e| ApiError::internal(format!("decode {}: {}", kind.kind, e.0)))?;
        let mut labels = BTreeMap::new();
        for (a, b) in &p.labels {
            labels.insert(a.to_string(), b.to_string());
        }
        Ok(Meta {
            name: p.name.to_string(),
            namespace: p.namespace.to_string(),
            labels,
            node_name: p.node_name.to_string(),
            cluster_ip: String::new(),
            ready: p.ready,
        })
    }

    fn to_bytes(kind: &KindInfo, v: &Value) -> Result<Bytes, ApiError> {
        if extent(v).0 > MAX_DEPTH {
            let why = format!("{} nests too deep", kind.kind);
            return Err(ApiError::bad_request(why));
        }
        proto::encode(kind.api_version, kind.kind, v)
            .map(Bytes::from)
            .map_err(|e| ApiError::bad_request(format!("encode {}: {e}", kind.kind)))
    }

    fn from_bytes(k: usize, bytes: Bytes, rv: u64) -> Result<Arc<Obj>, ApiError> {
        let meta = Self::meta_from_proto(k, &bytes)?;
        Ok(Obj::new_proto(k, rv, meta, bytes, None))
    }

    fn api_err(kind: &KindInfo, name: &str, e: ApplyError) -> ApiError {
        match e {
            ApplyError::Conflict { .. } => ApiError::conflict(format!(
                "Operation cannot be fulfilled on {} \"{}\": the object has been modified; please apply your changes to the latest version and try again",
                kind.plural, name
            )),
            ApplyError::NotFound => ApiError::not_found(&format!("{} \"{}\"", kind.plural, name)),
            ApplyError::AlreadyExists { .. } => {
                ApiError::already_exists(&format!("{} \"{}\"", kind.plural, name))
            }
            ApplyError::Decode(e) => ApiError::bad_request(format!("{}: {e}", kind.kind)),
            ApplyError::CapacityExceeded => ApiError::internal("store capacity exceeded".into()),
            ApplyError::Unavailable(why) => ApiError::unavailable(why.to_string()),
        }
    }

    /// Put `op` in the applier's queue, which keeps the order of the
    /// calls. The answer comes once it is logged and applied, or not.
    fn enqueue(&self, op: Op, map: Option<u64>) -> Result<Logged, ApplyError> {
        let (reply, rx) = oneshot::channel();
        match self.queue().send(Pending { op, map, reply }) {
            Ok(()) => Ok(rx),
            Err(_) => Err(ApplyError::Decode("applier stopped")),
        }
    }

    async fn submit(&self, op: Op) -> Result<u64, ApplyError> {
        self.enqueue(op, None)?
            .await
            .unwrap_or(Err(ApplyError::Decode("applier stopped")))
    }

    /// For callers outside the runtime (harnesses writing directly).
    fn submit_blocking(&self, op: Op) -> Result<u64, ApplyError> {
        self.enqueue(op, None)?
            .blocking_recv()
            .unwrap_or(Err(ApplyError::Decode("applier stopped")))
    }

    fn on_write(&self, k: usize, skey: &str, obj: &Obj, created: bool) {
        if k != NODE && k != POD {
            return;
        }
        if obj.meta.ready {
            let t0 = self.pending_ready.lock().unwrap().remove(skey);
            if let Some(t0) = t0 {
                let us = t0.elapsed().as_micros().min(u32::MAX as u128) as u32;
                match k {
                    NODE => {
                        self.stats.nodes_ready.fetch_add(1, Relaxed);
                        self.stats.node_ready_latency_us.lock().unwrap().push(us);
                    }
                    _ => {
                        self.stats.pods_running.fetch_add(1, Relaxed);
                        self.stats.pod_running_latency_us.lock().unwrap().push(us);
                    }
                }
            }
        } else if created {
            self.pending_ready
                .lock()
                .unwrap()
                .insert(skey.to_string(), Instant::now());
        }
    }

    /// Fill in what the apiserver sets on create: type, name from
    /// `generateName`, namespace from the URL, defaults, uid, timestamp.
    fn prepare_create(&self, k: usize, ns: &str, mut v: Value) -> Result<(Key, Value), ApiError> {
        let kind = &KINDS[k];
        v["kind"] = Value::String(kind.kind.to_string());
        v["apiVersion"] = Value::String(kind.api_version.to_string());
        if !v["metadata"].is_object() {
            v["metadata"] = json!({});
        }
        let mut name = v["metadata"]["name"].as_str().unwrap_or("").to_string();
        if name.is_empty() {
            let gen = v["metadata"]["generateName"].as_str().unwrap_or("");
            if gen.is_empty() {
                return Err(ApiError::bad_request("metadata.name is required".into()));
            }
            name = format!("{gen}{:05x}", self.uid.fetch_add(1, Relaxed) & 0xfffff);
            v["metadata"]["name"] = Value::String(name.clone());
        }
        if kind.namespaced {
            let got = v["metadata"]["namespace"].as_str().unwrap_or("");
            if !got.is_empty() && !ns.is_empty() && got != ns {
                return Err(ApiError::bad_request(
                    "namespace in body does not match URL".into(),
                ));
            }
            let ns = if ns.is_empty() { got } else { ns };
            v["metadata"]["namespace"] = Value::String(ns.to_string());
        } else {
            v["metadata"].as_object_mut().unwrap().remove("namespace");
        }
        let ns = v["metadata"]["namespace"]
            .as_str()
            .unwrap_or("")
            .to_string();
        if k == POD {
            crate::defaults::pod(&mut v);
        }
        // A uid or timestamp already set is the north door's (the
        // apiserver generated them and checks the uid in preconditions).
        if v["metadata"]["uid"].as_str().unwrap_or("").is_empty() {
            let uid = self.uid.fetch_add(1, Relaxed);
            v["metadata"]["uid"] =
                Value::String(format!("{}-4000-8000-{uid:012x}", self.uid_prefix));
        }
        // A Go client's zero time arrives as 1970 (or year 1), not as
        // nothing: that is "not set" too.
        let set = v["metadata"]["creationTimestamp"]
            .as_str()
            .and_then(crate::proto::parse_rfc3339)
            .is_some_and(|(secs, _)| secs > 0);
        if !set {
            v["metadata"]["creationTimestamp"] = Value::String(rfc3339_now());
        }
        Ok((Self::key(k, &ns, &name), v))
    }

    fn finish_create(&self, k: usize, key: &Key, v: Value, rv: u64, bytes: Bytes) -> Arc<Obj> {
        let obj = Self::encode_obj(k, v, rv, None, Some(bytes));
        self.on_write(k, &Self::skey(k, &key.ns, &key.name), &obj, true);
        obj
    }

    /// What the apiserver sets on create, on the generated metadata type.
    fn prepare_meta_proto(
        &self,
        kind: &KindInfo,
        ns: &str,
        md: &mut meta::ObjectMeta,
    ) -> Result<(), ApiError> {
        if md.name.as_deref().unwrap_or("").is_empty() {
            let gen = md.generate_name.clone().unwrap_or_default();
            if gen.is_empty() {
                return Err(ApiError::bad_request("metadata.name is required".into()));
            }
            md.name = Some(format!(
                "{gen}{:05x}",
                self.uid.fetch_add(1, Relaxed) & 0xfffff
            ));
        }
        if kind.namespaced {
            let got = md.namespace.clone().unwrap_or_default();
            if !got.is_empty() && !ns.is_empty() && got != ns {
                return Err(ApiError::bad_request(
                    "namespace in body does not match URL".into(),
                ));
            }
            md.namespace = Some(if ns.is_empty() { got } else { ns.to_string() });
        } else {
            md.namespace = None;
        }
        if md.uid.as_deref().unwrap_or("").is_empty() {
            let uid = self.uid.fetch_add(1, Relaxed);
            md.uid = Some(format!("{}-4000-8000-{uid:012x}", self.uid_prefix));
        }
        // Go marshals a zero time as a Time with no seconds, not as no
        // Time: "not set" either way.
        if md
            .creation_timestamp
            .as_ref()
            .is_none_or(|t| t.seconds.unwrap_or(0) <= 0)
        {
            let now = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            md.creation_timestamp = Some(meta::Time {
                seconds: Some(now),
                nanos: Some(0),
            });
        }
        md.resource_version = None;
        Ok(())
    }

    /// Create from a protobuf body as kubelet sends it, for the kinds with
    /// a static path (Pod, Node): decode on the generated type, fill in
    /// what the apiserver sets, default, encode, store. No JSON anywhere;
    /// the response is the stored bytes.
    pub async fn create_proto(&self, k: usize, ns: &str, raw: &[u8]) -> Result<Arc<Obj>, ApiError> {
        let kind = &KINDS[k];
        let bad = |e: prost::DecodeError| ApiError::bad_request(format!("{}: {e}", kind.kind));
        let bytes = match k {
            POD => {
                let mut p = core::Pod::decode(raw).map_err(bad)?;
                self.prepare_meta_proto(kind, ns, p.metadata.get_or_insert_with(Default::default))?;
                crate::defaults::pod_proto(&mut p);
                Bytes::from(p.encode_to_vec())
            }
            NODE => {
                let mut n = core::Node::decode(raw).map_err(bad)?;
                self.prepare_meta_proto(kind, ns, n.metadata.get_or_insert_with(Default::default))?;
                Bytes::from(n.encode_to_vec())
            }
            _ => {
                return Err(ApiError::internal(format!(
                    "no static protobuf path for {}",
                    kind.kind
                )))
            }
        };
        // JSON inside may nest too deep, but only if there is enough of it.
        let opens = |b: &&u8| matches!(**b, b'[' | b'{');
        if bytes.iter().filter(opens).count() > MAX_DEPTH / 2 {
            let v = proto::decode_object(kind.api_version, kind.kind, &bytes)
                .map_err(|e| ApiError::bad_request(format!("decode {}: {e}", kind.kind)))?;
            Self::to_bytes(kind, &v)?;
        }
        let meta = Self::meta_from_proto(k, &bytes)?;
        let key = Self::key(k, &meta.namespace, &meta.name);
        let op = Op::Put {
            key: key.clone(),
            expected_rv: Some(0),
            bytes: bytes.clone(),
        };
        match self.submit(op).await {
            Ok(rv) => {
                let obj = Obj::new_proto(k, rv, meta, bytes, None);
                self.on_write(k, &Self::skey(k, &key.ns, &key.name), &obj, true);
                Ok(obj)
            }
            Err(e) => Err(Self::api_err(kind, &key.name, e)),
        }
    }

    /// Create. `ns` is the URL namespace (ignored for cluster-scoped kinds).
    pub async fn create_as(
        &self,
        k: usize,
        ns: &str,
        v: Value,
        writer: Writer,
    ) -> Result<Arc<Obj>, ApiError> {
        if k == LEASE {
            return self.lease_create_as(ns, v, writer).await;
        }
        let (key, v) = self.prepare_create(k, ns, v)?;
        let bytes = Self::to_bytes(&KINDS[k], &v)?;
        let op = Op::Put {
            key: key.clone(),
            expected_rv: Some(0),
            bytes: bytes.clone(),
        };
        match self.submit(op).await {
            Ok(rv) => Ok(self.finish_create(k, &key, v, rv, bytes)),
            Err(e) => Err(Self::api_err(&KINDS[k], &key.name, e)),
        }
    }

    /// Blocking create for harnesses outside the runtime.
    pub fn create(&self, k: usize, ns: &str, v: Value) -> Result<Arc<Obj>, ApiError> {
        if k == LEASE {
            return self.lease_create(ns, v, None);
        }
        let (key, v) = self.prepare_create(k, ns, v)?;
        let bytes = Self::to_bytes(&KINDS[k], &v)?;
        let op = Op::Put {
            key: key.clone(),
            expected_rv: Some(0),
            bytes: bytes.clone(),
        };
        match self.submit_blocking(op) {
            Ok(rv) => Ok(self.finish_create(k, &key, v, rv, bytes)),
            Err(e) => Err(Self::api_err(&KINDS[k], &key.name, e)),
        }
    }

    /// Blocking bulk create: every item is queued before the first reply
    /// is awaited, so the applier takes them in a few batches.
    pub fn create_many(
        &self,
        k: usize,
        ns: &str,
        items: Vec<Value>,
    ) -> Vec<Result<Arc<Obj>, ApiError>> {
        assert!(k != LEASE, "bulk lease create");
        enum Q {
            Sent(
                Key,
                Value,
                Bytes,
                oneshot::Receiver<Result<u64, ApplyError>>,
            ),
            Failed(ApiError),
        }
        // Encode everything first, then queue everything: the applier
        // drains what is queued when it wakes, so sending as each item is
        // encoded would hand it one op at a time.
        let prepared: Vec<Result<(Key, Value, Bytes), ApiError>> = items
            .into_iter()
            .map(|v| {
                let (key, v) = self.prepare_create(k, ns, v)?;
                let bytes = Self::to_bytes(&KINDS[k], &v)?;
                Ok((key, v, bytes))
            })
            .collect();
        let mut queued = Vec::with_capacity(prepared.len());
        for p in prepared {
            let q = match p {
                Err(e) => Q::Failed(e),
                Ok((key, v, bytes)) => {
                    let (reply, rx) = oneshot::channel();
                    let op = Op::Put {
                        key: key.clone(),
                        expected_rv: Some(0),
                        bytes: bytes.clone(),
                    };
                    if self
                        .queue()
                        .send(Pending {
                            op,
                            map: None,
                            reply,
                        })
                        .is_err()
                    {
                        Q::Failed(ApiError::internal("applier stopped".into()))
                    } else {
                        Q::Sent(key, v, bytes, rx)
                    }
                }
            };
            queued.push(q);
        }
        queued
            .into_iter()
            .map(|q| match q {
                Q::Failed(e) => Err(e),
                Q::Sent(key, v, bytes, rx) => match rx
                    .blocking_recv()
                    .unwrap_or(Err(ApplyError::Decode("applier stopped")))
                {
                    Ok(rv) => Ok(self.finish_create(k, &key, v, rv, bytes)),
                    Err(e) => Err(Self::api_err(&KINDS[k], &key.name, e)),
                },
            })
            .collect()
    }

    /// Bind pods: set `spec.nodeName` on each, conditional on the version
    /// the scheduler saw, as one applier batch. Blocking (scheduler
    /// threads, not the runtime). Errors are `Conflict` (the pod changed),
    /// `NotFound` (it went away) or `AlreadyExists`-shaped stale versions.
    pub fn bind_pods(&self, binds: &[Bind]) -> Vec<Result<u64, ApplyError>> {
        let mut queued = Vec::with_capacity(binds.len());
        for b in binds {
            let key = Self::key(POD, &b.ns, &b.name);
            let cur = {
                let _g = self.reader.pin();
                match self.reader.entry(&key) {
                    Some(e) => self.reader.copy(&e).map(|bytes| (bytes, e.rv)),
                    None => None,
                }
            };
            let Some((bytes, rv)) = cur else {
                queued.push(Err(ApplyError::NotFound));
                continue;
            };
            if rv != b.expected_rv {
                queued.push(Err(ApplyError::Conflict { current: rv }));
                continue;
            }
            let mut pod = match core::Pod::decode(bytes.as_ref()) {
                Ok(p) => p,
                Err(_) => {
                    queued.push(Err(ApplyError::Decode("pod")));
                    continue;
                }
            };
            pod.spec.get_or_insert_with(Default::default).node_name = Some(b.node.clone());
            // The Binding subresource sets PodScheduled=True upstream.
            set_pod_scheduled(&mut pod, true, "", "");
            let (reply, rx) = oneshot::channel();
            let op = Op::Put {
                key,
                expected_rv: Some(rv),
                bytes: pod.encode_to_vec().into(),
            };
            if self
                .queue()
                .send(Pending {
                    op,
                    map: None,
                    reply,
                })
                .is_err()
            {
                queued.push(Err(ApplyError::Decode("applier stopped")));
            } else {
                queued.push(Ok(rx));
            }
        }
        queued
            .into_iter()
            .map(|q| match q {
                Err(e) => Err(e),
                Ok(rx) => {
                    let r = rx
                        .blocking_recv()
                        .unwrap_or(Err(ApplyError::Decode("applier stopped")));
                    if r.is_ok() {
                        self.stats.pods_bound.fetch_add(1, Relaxed);
                    }
                    r
                }
            })
            .collect()
    }

    /// `PodScheduled=False` (Unschedulable) on pods the scheduler found
    /// no node for, each at its expected version; returns the new
    /// versions. Blocking, from the scheduler's thread.
    pub fn mark_unschedulable(
        &self,
        pods: &[(crate::sched::PodKey, u64)],
        message: &str,
    ) -> Vec<Result<u64, ApplyError>> {
        let mut queued = Vec::with_capacity(pods.len());
        for ((ns, name), expected) in pods {
            let key = Self::key(POD, ns, name);
            let cur = {
                let _g = self.reader.pin();
                match self.reader.entry(&key) {
                    Some(e) => self.reader.copy(&e).map(|bytes| (bytes, e.rv)),
                    None => None,
                }
            };
            let Some((bytes, rv)) = cur else {
                queued.push(Err(ApplyError::NotFound));
                continue;
            };
            if rv != *expected {
                queued.push(Err(ApplyError::Conflict { current: rv }));
                continue;
            }
            let mut pod = match core::Pod::decode(bytes.as_ref()) {
                Ok(p) => p,
                Err(_) => {
                    queued.push(Err(ApplyError::Decode("pod")));
                    continue;
                }
            };
            set_pod_scheduled(&mut pod, false, "Unschedulable", message);
            let (reply, rx) = oneshot::channel();
            let op = Op::Put {
                key,
                expected_rv: Some(rv),
                bytes: pod.encode_to_vec().into(),
            };
            if self
                .queue()
                .send(Pending {
                    op,
                    map: None,
                    reply,
                })
                .is_err()
            {
                queued.push(Err(ApplyError::Decode("applier stopped")));
            } else {
                queued.push(Ok(rx));
            }
        }
        queued
            .into_iter()
            .map(|q| match q {
                Err(e) => Err(e),
                Ok(rx) => rx
                    .blocking_recv()
                    .unwrap_or(Err(ApplyError::Decode("applier stopped"))),
            })
            .collect()
    }

    pub fn get(&self, k: usize, ns: &str, name: &str) -> Option<Arc<Obj>> {
        if k == LEASE {
            return self.lease_get(ns, name);
        }
        let key = Self::key(k, ns, name);
        let (bytes, rv) = {
            let _g = self.reader.pin();
            let e = self.reader.entry(&key)?;
            (self.reader.copy(&e)?, e.rv)
        };
        Self::from_bytes(k, bytes, rv).ok()
    }

    /// List. Returns the version the list is consistent with. Exact
    /// terms go through the indexes: `spec.nodeName=X` (node set),
    /// `key=value` (label set), `metadata.name=X` (one lookup).
    pub fn list(&self, k: usize, ns: Option<&str>, f: &Filter) -> (u64, Vec<Arc<Obj>>) {
        if k == LEASE {
            return self.lease_list(ns, f);
        }
        let kind = &KINDS[k];
        let code = kind_code(k);
        let by_name = f
            .exact_field(Field::Name)
            .filter(|_| !kind.namespaced || ns.is_some());
        let (rv, raw) = {
            // One snapshot for the version and for every lookup: the
            // list is the state at `rv`, not a later one a batch
            // published between two of them.
            let _g = self.reader.pin();
            let snap = self.reader.snapshot();
            let rv = snap.index;
            let v = self.reader.view_at(snap);
            let set = |kind: u8, of: &str| -> Vec<u32> {
                self.reader
                    .interner
                    .lookup(of)
                    .map(|id| v.set_members(kind, id))
                    .unwrap_or_default()
            };
            let mut entries: Vec<Entry> = Vec::new();
            if let Some(node) = f.exact_field(Field::NodeName) {
                entries.extend(set(SET_NODE, node).into_iter().filter_map(|id| v.by_id(id)));
            } else if let Some(name) = by_name {
                let ik = self.reader.ikey(&Self::key(k, ns.unwrap_or(""), name));
                entries.extend(ik.and_then(|ik| v.get(ik)));
            } else if let Some(kv) = f.exact_label() {
                entries.extend(set(SET_LABEL, &kv).into_iter().filter_map(|id| v.by_id(id)));
            } else {
                v.for_each(|ik, e| {
                    if ik.kind == code {
                        entries.push(e);
                    }
                });
            }
            let raw: Vec<(Bytes, u64)> = entries
                .into_iter()
                .filter(|e| self.reader.kind_of(e) == code)
                .filter_map(|e| self.reader.copy(&e).map(|b| (b, e.rv)))
                .collect();
            (rv, raw)
        };
        let items = raw
            .into_iter()
            .filter_map(|(b, rv)| Self::from_bytes(k, b, rv).ok())
            .filter(|o| ns.is_none_or(|n| o.meta.namespace == n) && f.matches_obj(o))
            .collect();
        (rv, items)
    }

    /// Read-modify-write with the applier's version check. `sent_rv` is a
    /// version the client pinned (a PUT or patch carrying
    /// `resourceVersion`): a mismatch is the client's conflict. Without
    /// one, a race with another writer is retried on the new state, as
    /// the apiserver retries patches.
    pub(crate) async fn modify(
        &self,
        k: usize,
        ns: &str,
        name: &str,
        sent_rv: Option<u64>,
        f: impl Fn(Value) -> Result<Value, ApiError>,
    ) -> Result<Arc<Obj>, ApiError> {
        let kind = &KINDS[k];
        let key = Self::key(k, ns, name);
        let skey = Self::skey(k, ns, name);
        let give_up = Instant::now() + UNCONDITIONAL_RETRY;
        loop {
            let old = self
                .get(k, ns, name)
                .ok_or_else(|| ApiError::not_found(&format!("{} \"{}\"", kind.plural, name)))?;
            if let Some(rv) = sent_rv {
                if rv != old.rv {
                    self.stats.conflicts.fetch_add(1, Relaxed);
                    return Err(Self::api_err(
                        kind,
                        name,
                        ApplyError::Conflict { current: old.rv },
                    ));
                }
            }
            let next = f(old.value()?)?;
            if deletion_due(&next) {
                // The last finalizer of a terminating object was cleared:
                // the update removes it, as upstream's registry does.
                match self
                    .submit(Op::Delete {
                        key: key.clone(),
                        expected_rv: Some(old.rv),
                    })
                    .await
                {
                    Ok(rv) => {
                        self.pending_ready.lock().unwrap().remove(&skey);
                        return Ok(Self::encode_obj(k, next, rv, None, None));
                    }
                    Err(ApplyError::Conflict { .. })
                        if sent_rv.is_none() && Instant::now() < give_up =>
                    {
                        continue;
                    }
                    Err(e) => return Err(Self::api_err(kind, name, e)),
                }
            }
            let bytes = Self::to_bytes(kind, &next)?;
            let op = Op::Put {
                key: key.clone(),
                expected_rv: Some(old.rv),
                bytes: bytes.clone(),
            };
            match self.submit(op).await {
                Ok(rv) => {
                    let obj = Self::encode_obj(k, next, rv, None, Some(bytes));
                    self.on_write(k, &skey, &obj, false);
                    return Ok(obj);
                }
                Err(ApplyError::Conflict { .. })
                    if sent_rv.is_none() && Instant::now() < give_up =>
                {
                    self.stats.conflicts.fetch_add(1, Relaxed);
                }
                Err(e) => return Err(Self::api_err(kind, name, e)),
            }
        }
    }

    fn sent_rv(v: &Value) -> Result<Option<u64>, ApiError> {
        match v["metadata"]["resourceVersion"].as_str() {
            None | Some("") => Ok(None),
            Some(s) => s
                .parse()
                .map(Some)
                .map_err(|_| ApiError::bad_request(format!("invalid resourceVersion {s:?}"))),
        }
    }

    /// What a replace keeps from the stored object: `status` (unless this
    /// is the status subresource, which replaces only that), uid and
    /// creation timestamp, as the apiserver's update strategies do.
    /// A replace: the body, with what a client cannot change kept from
    /// the stored object (its identity, uid, creation time, and its
    /// status unless this is the status subresource). The body may leave
    /// the name and namespace out, as the URL has them; if it gives
    /// them they must be the object's, as upstream requires.
    fn merge_update(
        kind: &KindInfo,
        mut current: Value,
        body: &Value,
        status_only: bool,
    ) -> Result<Value, ApiError> {
        if status_only {
            current["status"] = body["status"].clone();
            return Ok(current);
        }
        for field in ["name", "namespace"] {
            let has = current["metadata"][field].as_str().unwrap_or("");
            let sent = body["metadata"][field].as_str().unwrap_or("");
            if !sent.is_empty() && sent != has {
                return Err(ApiError::bad_request(format!(
                    "the {field} of the provided object ({sent}) does not match the {field} on the URL ({has})"
                )));
            }
        }
        let status = current["status"].take();
        let uid = current["metadata"]["uid"].take();
        let ts = current["metadata"]["creationTimestamp"].take();
        let name = current["metadata"]["name"].take();
        let namespace = current["metadata"]["namespace"].take();
        let mut next = body.clone();
        next["kind"] = Value::String(kind.kind.to_string());
        next["apiVersion"] = Value::String(kind.api_version.to_string());
        if !status.is_null() {
            next["status"] = status;
        }
        if !next["metadata"].is_object() {
            next["metadata"] = json!({});
        }
        next["metadata"]["uid"] = uid;
        next["metadata"]["creationTimestamp"] = ts;
        next["metadata"]["name"] = name;
        put_back(&mut next, "namespace", namespace);
        Ok(next)
    }

    /// Replace (PUT).
    pub async fn update_as(
        &self,
        k: usize,
        ns: &str,
        name: &str,
        body: Value,
        status_only: bool,
        writer: Writer,
    ) -> Result<Arc<Obj>, ApiError> {
        if k == LEASE {
            return self.lease_update(ns, name, body, status_only, writer).await;
        }
        let kind = &KINDS[k];
        let sent = Self::sent_rv(&body)?;
        self.modify(k, ns, name, sent, |cur| {
            Self::merge_update(kind, cur, &body, status_only)
        })
        .await
    }

    /// Blocking replace for harnesses outside the runtime. Lease renewals
    /// only: the one write a harness makes directly (`karavel-bench
    /// leaseflood`), and the one that waits for nothing.
    pub fn update(
        &self,
        k: usize,
        ns: &str,
        name: &str,
        body: Value,
        status_only: bool,
    ) -> Result<Arc<Obj>, ApiError> {
        assert_eq!(k, LEASE, "blocking update is for leases");
        futures_util::FutureExt::now_or_never(self.lease_update(ns, name, body, status_only, None))
            .expect("blocking update is for renewals")
    }

    /// Patch. `content_type` selects JSON merge patch (RFC 7386), JSON
    /// patch (RFC 6902), or strategic merge patch (`smp.rs`, what kubelet
    /// sends).
    pub async fn patch(
        &self,
        k: usize,
        ns: &str,
        name: &str,
        content_type: &str,
        patch: &[u8],
        status_only: bool,
    ) -> Result<Arc<Obj>, ApiError> {
        let kind = &KINDS[k];
        let patch: Value = serde_json::from_slice(patch)
            .map_err(|e| ApiError::bad_request(format!("invalid patch: {e}")))?;
        let json_patch = content_type == "application/json-patch+json";
        let sent = if json_patch {
            None
        } else {
            Self::sent_rv(&patch)?
        };
        if k == LEASE {
            return self
                .lease_modify(ns, name, sent, None, |cur| {
                    Self::apply_patch(kind, cur, content_type, &patch, status_only)
                })
                .await;
        }
        self.modify(k, ns, name, sent, |cur| {
            Self::apply_patch(kind, cur, content_type, &patch, status_only)
        })
        .await
    }

    /// The object a patch makes of `original`. What a client cannot
    /// change is kept: name and namespace, uid and creation time, and the
    /// status unless this is the status subresource, which changes nothing
    /// else.
    ///
    /// The object is patched in place rather than on a copy. That needs
    /// the patch to say nothing about one part of the object by way of
    /// another, which holds for a merge patch and for a strategic one
    /// without a directive at its root; a JSON patch (`copy`, `move`,
    /// `test` across the object) and a root directive take the copy.
    fn apply_patch(
        kind: &KindInfo,
        mut original: Value,
        content_type: &str,
        patch: &Value,
        status_only: bool,
    ) -> Result<Value, ApiError> {
        let strategic = content_type.starts_with("application/strategic-merge-patch+json");
        let apply = |current: &mut Value, patch: &Value| -> Result<(), ApiError> {
            if content_type == "application/json-patch+json" {
                let p: json_patch::Patch = serde_json::from_value(patch.clone())
                    .map_err(|e| ApiError::bad_request(format!("invalid json patch: {e}")))?;
                json_patch_in_bounds(current, &p)?;
                // A patch may replace the root itself.
                if !current.is_object() {
                    return Err(ApiError::bad_request(
                        "json patch failed: the result is not an object".into(),
                    ));
                }
                Ok(())
            } else if !patch.is_object() {
                // A merge patch that is not an object replaces the whole
                // document with itself (RFC 7386), which is no object.
                Err(ApiError::bad_request(
                    "invalid patch: a merge patch must be a JSON object".into(),
                ))
            } else if strategic {
                crate::smp::apply(kind.kind, current, patch)
                    .map_err(|e| ApiError::bad_request(format!("strategic merge patch: {e}")))
            } else {
                json_patch::merge(current, patch);
                Ok(())
            }
        };
        let by_member = content_type != "application/json-patch+json"
            && original.is_object()
            && patch
                .as_object()
                .is_some_and(|p| !p.keys().any(|k| k.starts_with('$')));
        let saved_meta = ["name", "namespace", "uid", "creationTimestamp"]
            .map(|f| (f, original["metadata"][f].clone()));
        let mut current = if by_member && status_only {
            // Only the patch's `status` can reach the object's.
            let mut part = serde_json::Map::new();
            if let Some(st) = original.as_object_mut().and_then(|o| o.remove("status")) {
                part.insert("status".into(), st);
            }
            let mut part = Value::Object(part);
            let mut only = serde_json::Map::new();
            if let Some(st) = patch.get("status") {
                only.insert("status".into(), st.clone());
            }
            apply(&mut part, &Value::Object(only))?;
            original["status"] = part["status"].take();
            original
        } else if by_member {
            // The stored status is put back whatever the patch did to it.
            // (With none stored, the patch's own stands, as it did.)
            let saved = match original.as_object_mut() {
                Some(o) if o.get("status").is_some_and(|st| !st.is_null()) => o.remove("status"),
                _ => None,
            };
            apply(&mut original, patch)?;
            if let Some(st) = saved {
                original["status"] = st;
            }
            original
        } else {
            let mut current = original.clone();
            let saved_status = current["status"].clone();
            apply(&mut current, patch)?;
            if status_only {
                let new_status = current["status"].take();
                current = original;
                current["status"] = new_status;
            } else if !saved_status.is_null() {
                current["status"] = saved_status;
            }
            current
        };
        let md = current.get("metadata");
        if md.is_some_and(|md| !md.is_object() && !md.is_null()) {
            return Err(ApiError::bad_request(
                "invalid patch: metadata is not an object".into(),
            ));
        }
        for (f, is) in saved_meta {
            put_back(&mut current, f, is);
        }
        current["kind"] = Value::String(kind.kind.to_string());
        current["apiVersion"] = Value::String(kind.api_version.to_string());
        Ok(current)
    }

    /// Delete. A pod bound to a node with a grace period is deleted the
    /// way the apiserver does it: `deletionTimestamp` and
    /// `deletionGracePeriodSeconds` are set and a MODIFIED event goes
    /// out; the kubelet stops the containers and deletes again with grace
    /// 0, which removes it. `grace` is the request's `gracePeriodSeconds`
    /// (None = the pod's `terminationGracePeriodSeconds`).
    pub async fn delete(
        &self,
        k: usize,
        ns: &str,
        name: &str,
        grace: Option<i64>,
    ) -> Result<Arc<Obj>, ApiError> {
        if k == LEASE {
            return self.lease_delete(ns, name, None).await;
        }
        let kind = &KINDS[k];
        if k == POD && grace != Some(0) {
            let old = self
                .get(k, ns, name)
                .ok_or_else(|| ApiError::not_found(&format!("pods \"{name}\"")))?;
            if !old.meta.node_name.is_empty() {
                // Already terminating with a grace period no longer than
                // this one: nothing to write (upstream's BeforeDelete),
                // or a client that deletes on every event it sees of a
                // terminating pod writes it in a loop.
                let cur = old.value()?;
                let period = grace
                    .or_else(|| cur["spec"]["terminationGracePeriodSeconds"].as_i64())
                    .unwrap_or(30);
                if !cur["metadata"]["deletionTimestamp"].is_null()
                    && cur["metadata"]["deletionGracePeriodSeconds"]
                        .as_i64()
                        .is_some_and(|g| g <= period)
                {
                    return Ok(old);
                }
                return self
                    .modify(k, ns, name, None, |mut v| {
                        let period = grace
                            .or_else(|| v["spec"]["terminationGracePeriodSeconds"].as_i64())
                            .unwrap_or(30);
                        if v["metadata"]["deletionTimestamp"].is_null() {
                            let now = SystemTime::now()
                                .duration_since(SystemTime::UNIX_EPOCH)
                                .map(|d| d.as_secs() as i64)
                                .unwrap_or(0);
                            v["metadata"]["deletionTimestamp"] =
                                Value::String(proto::rfc3339(now + period, 0, 0));
                        }
                        v["metadata"]["deletionGracePeriodSeconds"] = Value::from(period);
                        Ok(v)
                    })
                    .await;
            }
        }
        // Finalizers keep the object, as upstream: it is marked deleted
        // (deletionTimestamp, grace 0) and removed by the update that
        // clears the last finalizer (`modify`), or by the apiserver when
        // that update comes through the north door.
        let old = self
            .get(k, ns, name)
            .ok_or_else(|| ApiError::not_found(&format!("{} \"{}\"", kind.plural, name)))?;
        if has_finalizers(&old)? {
            let cur = old.value()?;
            if !cur["metadata"]["deletionTimestamp"].is_null()
                && cur["metadata"]["deletionGracePeriodSeconds"].as_i64() == Some(0)
            {
                // Already marked: a repeat is a no-op, not a write.
                return Ok(old);
            }
            return self
                .modify(k, ns, name, None, |mut v| {
                    if v["metadata"]["deletionTimestamp"].is_null() {
                        v["metadata"]["deletionTimestamp"] = Value::String(rfc3339_now());
                    }
                    v["metadata"]["deletionGracePeriodSeconds"] = Value::from(0);
                    Ok(v)
                })
                .await;
        }
        let key = Self::key(k, ns, name);
        let give_up = Instant::now() + UNCONDITIONAL_RETRY;
        loop {
            let old = self
                .get(k, ns, name)
                .ok_or_else(|| ApiError::not_found(&format!("{} \"{}\"", kind.plural, name)))?;
            let op = Op::Delete {
                key: key.clone(),
                expected_rv: Some(old.rv),
            };
            match self.submit(op).await {
                Ok(rv) => {
                    self.pending_ready
                        .lock()
                        .unwrap()
                        .remove(&Self::skey(k, ns, name));
                    return Ok(old.with_rv(rv, None));
                }
                Err(ApplyError::Conflict { .. }) if Instant::now() < give_up => {}
                Err(e) => return Err(Self::api_err(kind, name, e)),
            }
        }
    }

    /// Subscribe. `from_rv == 0` means "from now, after synthesizing
    /// ADDED for everything that exists", the apiserver behaviour for an
    /// unversioned watch; the list and the cursor start share one
    /// snapshot index so no event is missed or duplicated. Otherwise the
    /// cursor starts after `from_rv`, or `410 Gone` if the ring no longer
    /// holds it.
    pub fn watch(
        self: &Arc<Self>,
        k: usize,
        ns: Option<&str>,
        f: &Filter,
        from_rv: u64,
    ) -> Result<(Vec<Arc<Event>>, WatchRx), ApiError> {
        self.watch_as(k, ns, f, from_rv, None, false)
    }

    /// [`Store::watch`] with the client's identity. For Leases, a `node`
    /// identity (a kubelet, a kwok process) gets the Leases it holds and
    /// nothing else; everyone else gets the full stream.
    pub fn watch_as(
        self: &Arc<Self>,
        k: usize,
        ns: Option<&str>,
        f: &Filter,
        from_rv: u64,
        principal: Writer,
        node: bool,
    ) -> Result<(Vec<Arc<Event>>, WatchRx), ApiError> {
        if k == LEASE {
            return self.lease_watch(ns, f, from_rv, principal.filter(|_| node));
        }
        if k == POD {
            if let Some(who) = principal.filter(|_| node) {
                return self.pod_watch_routed(ns, f, from_rv, who);
            }
        }
        let (replay, after) = if from_rv == 0 {
            let (rv, items) = self.list(k, ns, f);
            let replay = items
                .into_iter()
                .map(|o| {
                    Arc::new(Event {
                        rv: o.rv,
                        ty: EventType::Added,
                        obj: o,
                    })
                })
                .collect();
            (replay, rv)
        } else {
            let mut none = Vec::new();
            if let Err(oldest) = self.reader.records_after(from_rv, 0, &mut none) {
                return Err(ApiError::gone(format!(
                    "too old resource version: {from_rv} ({oldest})"
                )));
            }
            (Vec::new(), from_rv)
        };
        Ok((
            replay,
            WatchRx::Ring(Cursor {
                store: self.clone(),
                k,
                code: kind_code(k),
                ns: ns.map(String::from),
                filter: f.clone(),
                after,
                buf: VecDeque::new(),
                recs: Vec::new(),
                applied: self.applied.clone(),
            }),
        ))
    }

    /// The event a ring record describes, decoded once per (offset, seq)
    /// for every cursor. `None` when the slot was recycled before this
    /// cursor got to it: a later record for the key holds the current
    /// state (ARCHITECTURE.md §4 "Watch ring").
    fn event_for(&self, k: usize, rec: &Record) -> Option<Arc<Event>> {
        match rec.op {
            OP_PUT => {
                let ty = if rec.prev_rv == 0 {
                    EventType::Added
                } else {
                    EventType::Modified
                };
                let cached = self
                    .decoded
                    .lock()
                    .unwrap()
                    .get(&(rec.offset, rec.seq))
                    .cloned();
                let obj = match cached {
                    Some(o) => o,
                    None => {
                        let bytes = self.reader.arena.copy_checked(rec.offset, rec.seq)?;
                        let o = self.obj_from_record(k, rec, Bytes::from(bytes))?;
                        let mut c = self.decoded.lock().unwrap();
                        if c.len() >= 1 << 16 {
                            c.clear();
                        }
                        c.insert((rec.offset, rec.seq), o.clone());
                        o
                    }
                };
                Some(Arc::new(Event {
                    rv: rec.index,
                    ty,
                    obj,
                }))
            }
            OP_DELETE => {
                let kind = &KINDS[k];
                let obj = match self.reader.arena.copy_checked(rec.offset, rec.seq) {
                    Some(b) => self.obj_from_record(k, rec, Bytes::from(b))?,
                    None => {
                        // Last state gone; the key alone is what a client
                        // needs to drop the object.
                        let name = self.reader.interner.resolve(rec.name_id)?;
                        let ns = self
                            .reader
                            .interner
                            .resolve(rec.ns_id)
                            .unwrap_or_else(|| Arc::from(""));
                        let mut v = json!({"metadata": {"name": &*name}});
                        if kind.namespaced {
                            v["metadata"]["namespace"] = Value::String(ns.to_string());
                        }
                        v["kind"] = Value::String(kind.kind.to_string());
                        v["apiVersion"] = Value::String(kind.api_version.to_string());
                        Self::encode_obj(k, v, rec.index, None, None)
                    }
                };
                Some(Arc::new(Event {
                    rv: rec.index,
                    ty: EventType::Deleted,
                    obj,
                }))
            }
            _ => None,
        }
    }

    /// The object a ring record's bytes describe; the opaque kind has no
    /// decodable name, so it takes the record's.
    fn obj_from_record(&self, k: usize, rec: &Record, bytes: Bytes) -> Option<Arc<Obj>> {
        if k == OPAQUE {
            let name = self.reader.interner.resolve(rec.name_id)?;
            return Some(Obj::new_opaque(&name, rec.index, bytes));
        }
        Self::from_bytes(k, bytes, rec.index).ok()
    }

    // ---- Pod events routed to the node's holder -------------------

    /// A pod watch from a node identity: a queue fed by the pod router
    /// with the pods on the nodes whose Lease that identity holds (every
    /// kwok process watches all bound pods and keeps its own; this is one
    /// send per event instead of one per watcher). The replay is the
    /// current pods on those nodes at `from_rv` 0, or the ring records
    /// after `from_rv` on those nodes; the queue is registered first and
    /// may overlap it (duplicates, never a gap). Pods on nodes with no
    /// Lease holder go to every routed watcher.
    fn pod_watch_routed(
        self: &Arc<Self>,
        ns: Option<&str>,
        f: &Filter,
        from_rv: u64,
        who: Arc<str>,
    ) -> Result<(Vec<Arc<Event>>, WatchRx), ApiError> {
        if from_rv != 0 {
            let mut none = Vec::new();
            if let Err(oldest) = self.reader.records_after(from_rv, 0, &mut none) {
                return Err(ApiError::gone(format!(
                    "too old resource version: {from_rv} ({oldest})"
                )));
            }
        }
        let (tx, rx) = tokio::sync::mpsc::channel(POD_QUEUE);
        let (nodes, start_router) = {
            let mut p = self.leases.publish.lock().unwrap();
            let pp = p.principals.entry(who).or_default();
            pp.pod_subs.push(tx);
            let nodes: Vec<String> = pp
                .keys
                .iter()
                .filter_map(|k| k.strip_prefix("kube-node-lease/").map(String::from))
                .collect();
            let start = !p.pod_router;
            p.pod_router = true;
            (nodes, start)
        };
        if start_router {
            self.spawn_pod_router();
        }
        let matches = |o: &Obj| ns.is_none_or(|n| o.meta.namespace == n) && f.matches_obj(o);
        let mut replay = Vec::new();
        if from_rv == 0 {
            for n in &nodes {
                let by_node = Filter {
                    labels: None,
                    fields: Some(
                        FieldSelector::parse(&format!("spec.nodeName={n}")).expect("selector"),
                    ),
                };
                let (_, items) = self.list(POD, ns, &by_node);
                replay.extend(items.into_iter().filter(|o| matches(o)).map(|o| {
                    Arc::new(Event {
                        rv: o.rv,
                        ty: EventType::Added,
                        obj: o,
                    })
                }));
            }
            replay.sort_by_key(|e| e.rv);
        } else {
            let held: std::collections::HashSet<String> = nodes.into_iter().collect();
            let mut c = self.cursor(POD, ns, f, from_rv);
            c.scan_to_published(&mut replay, |o| held.contains(&o.meta.node_name))
                .map_err(|_| ApiError::gone(format!("too old resource version: {from_rv}")))?;
        }
        Ok((replay, WatchRx::Queue(rx)))
    }

    fn cursor(self: &Arc<Self>, k: usize, ns: Option<&str>, f: &Filter, after: u64) -> Cursor {
        Cursor {
            store: self.clone(),
            k,
            code: kind_code(k),
            ns: ns.map(String::from),
            filter: f.clone(),
            after,
            buf: VecDeque::new(),
            recs: Vec::new(),
            applied: self.applied.clone(),
        }
    }

    /// One task over the ring's pod records, decoding each once and
    /// sending it to the holder of its node. Runs for the life of the
    /// store once started. If it falls behind the ring (it should not: it
    /// is one reader doing one lookup per record) every routed queue is
    /// ended so the clients resume from their last version.
    fn spawn_pod_router(self: &Arc<Self>) {
        let store = self.clone();
        // Where it starts is where the store is now, as the first routed
        // watch registers, not where it is when this task first gets to
        // run: a pod bound in between is in neither that watch's replay
        // (read after this) nor, read from a later position, the
        // router's stream, and its node would never hear of it.
        let from = self.reader.index();
        tokio::spawn(async move {
            let mut c = store.cursor(POD, None, &Filter::default(), from);
            loop {
                match c.recv().await {
                    Ok(ev) => store.route_pod_event(ev),
                    Err(WatchErr::Lagged) => {
                        let mut p = store.leases.publish.lock().unwrap();
                        for pp in p.principals.values_mut() {
                            pp.pod_subs.clear();
                        }
                        drop(p);
                        c = store.cursor(POD, None, &Filter::default(), store.reader.index());
                    }
                    Err(WatchErr::Closed) => break,
                }
            }
        });
    }

    fn route_pod_event(&self, ev: Arc<Event>) {
        use tokio::sync::mpsc::error::TrySendError;
        let node = &ev.obj.meta.node_name;
        let mut p = self.leases.publish.lock().unwrap();
        let dropped = &self.stats.pod_watch_dropped;
        let send = |subs: &mut Vec<tokio::sync::mpsc::Sender<Arc<Event>>>| {
            subs.retain(|s| match s.try_send(ev.clone()) {
                Ok(()) => true,
                Err(TrySendError::Full(_)) => {
                    dropped.fetch_add(1, Relaxed);
                    false
                }
                Err(TrySendError::Closed(_)) => false,
            });
        };
        let holder = if node.is_empty() {
            None
        } else {
            p.holders.get(node).cloned()
        };
        match holder {
            Some(w) => {
                self.stats.pod_routed.fetch_add(1, Relaxed);
                if let Some(pp) = p.principals.get_mut(&w) {
                    send(&mut pp.pod_subs);
                }
            }
            None => {
                self.stats.pod_fallback.fetch_add(1, Relaxed);
                for pp in p.principals.values_mut() {
                    send(&mut pp.pod_subs);
                }
            }
        }
    }

    // ---- Leases: soft state ------------------------------------------

    fn lease_key(ns: &str, name: &str) -> String {
        format!("{ns}/{name}")
    }

    /// Assigns the next soft version, builds the object with it, stores it
    /// in `shard` (the caller's lock on the key's shard), and routes the
    /// event: one send to each queue of the Lease's holder, and the
    /// firehose. Holding `publish` across the version and the sends is
    /// what keeps each queue in version order; the shard lock is what
    /// serializes writers of one key.
    fn lease_publish(
        leases: &Leases,
        stats: &Stats,
        shard: &mut HashMap<String, Arc<Obj>>,
        skey: &str,
        ty: EventType,
        build: impl FnOnce(u64) -> Arc<Obj>,
    ) -> Arc<Obj> {
        use tokio::sync::mpsc::error::TrySendError;
        let mut p = leases.publish.lock().unwrap();
        let rv = leases.rv.fetch_add(1, Relaxed) + 1;
        let obj = build(rv);
        let old = shard.get(skey);
        let made_rv = old.map_or(rv, |o| o.made_rv.load(Relaxed));
        obj.made_rv.store(made_rv, Relaxed);
        let before = old.and_then(|o| o.writer.clone());
        let after = match ty {
            EventType::Deleted => {
                shard.remove(skey);
                None
            }
            _ => {
                shard.insert(skey.to_string(), obj.clone());
                obj.writer.clone()
            }
        };
        // The holder's key set follows the last writer (a delete may have
        // taken the object out of the shard already: use the event's).
        let gone = if ty == EventType::Deleted {
            obj.writer.as_ref()
        } else {
            None
        };
        for w in [before.as_ref(), gone].into_iter().flatten() {
            if Some(w) != after.as_ref() {
                if let Some(pp) = p.principals.get_mut(w) {
                    pp.keys.remove(skey);
                }
            }
        }
        if let Some(w) = &after {
            if before.as_ref() != Some(w) {
                p.principals
                    .entry(w.clone())
                    .or_default()
                    .keys
                    .insert(skey.to_string());
            }
        }
        if let Some(node) = skey.strip_prefix("kube-node-lease/") {
            match &after {
                Some(w) => {
                    p.holders.insert(node.to_string(), w.clone());
                }
                None => {
                    p.holders.remove(node);
                }
            }
        }
        let ev = Arc::new(Event {
            rv,
            ty,
            obj: obj.clone(),
        });
        if let Some(w) = &obj.writer {
            if let Some(pp) = p.principals.get_mut(w) {
                let dropped = &stats.lease_watch_dropped;
                pp.subs.retain(|s| match s.try_send(ev.clone()) {
                    Ok(()) => true,
                    Err(TrySendError::Full(_)) => {
                        dropped.fetch_add(1, Relaxed);
                        false
                    }
                    Err(TrySendError::Closed(_)) => false,
                });
            }
        }
        if p.anon {
            if p.history.len() >= HISTORY {
                if let Some(old) = p.history.pop_front() {
                    p.kept_rv = old.rv;
                    if old.ty == EventType::Deleted {
                        p.compacted_rv = old.rv;
                    }
                }
            }
            p.history.push_back(ev.clone());
            let _ = p.firehose.send(ev);
        } else if ty == EventType::Deleted {
            p.compacted_rv = rv;
        }
        obj
    }

    /// A Lease's creation, its deletion, and every write that changes more
    /// of it than `renewTime` are transitions and go through the log;
    /// renewals never do (§4). Recovery rebuilds the soft map from the
    /// logged objects, so a node whose Lease existed keeps renewing it
    /// across a gateway restart. Before this, every Lease vanished with the
    /// process and kwok, which never re-creates one, got 404 on every
    /// renewal for the rest of its life (`phase0/soak`).
    fn lease_prepare(
        &self,
        ns: &str,
        v: Value,
        writer: &Writer,
    ) -> Result<(Key, Value, Bytes), ApiError> {
        self.lease_gate()?;
        let kind = &KINDS[LEASE];
        let (key, v) = self.prepare_create(LEASE, ns, v)?;
        let skey = Self::lease_key(&key.ns, &key.name);
        if self.leases.shard(&skey).lock().unwrap().contains_key(&skey) {
            return Err(ApiError::already_exists(&format!(
                "{} \"{}\"",
                kind.plural, key.name
            )));
        }
        let (v, bytes) = Self::lease_as_logged(&v)?;
        Ok((key, v, lease_bytes_with_writer(bytes, writer)))
    }

    /// A Lease as it goes into the log, and as it comes out again: with
    /// every field a Lease has in the form it has there, and no other. The
    /// map has it like that from the start, not only after a failover.
    fn lease_as_logged(v: &Value) -> Result<(Value, Bytes), ApiError> {
        let kind = &KINDS[LEASE];
        let bytes = Self::to_bytes(kind, v)?;
        let v = proto::decode_object(kind.api_version, kind.kind, &bytes)
            .map_err(|e| ApiError::bad_request(format!("decode Lease: {e}")))?;
        Ok((v, bytes))
    }

    /// Versions stay in the soft space (`leases.rv`), not the log's, so a
    /// watcher that listed before the create sees the Added event.
    fn lease_commit(&self, key: &Key, v: Value, writer: Writer) -> Arc<Obj> {
        let skey = Self::lease_key(&key.ns, &key.name);
        let mut shard = self.leases.shard(&skey).lock().unwrap();
        Self::lease_publish(
            &self.leases,
            &self.stats,
            &mut shard,
            &skey,
            EventType::Added,
            |rv| Self::encode_obj(LEASE, v, rv, writer, None),
        )
    }

    fn lease_create(&self, ns: &str, v: Value, writer: Writer) -> Result<Arc<Obj>, ApiError> {
        let (key, v, bytes) = self.lease_prepare(ns, v, &writer)?;
        let op = Op::Put {
            key: key.clone(),
            expected_rv: Some(0),
            bytes,
        };
        match self.submit_blocking(op) {
            Ok(_) => Ok(self.lease_commit(&key, v, writer)),
            Err(e) => Err(Self::api_err(&KINDS[LEASE], &key.name, e)),
        }
    }

    async fn lease_create_as(
        &self,
        ns: &str,
        v: Value,
        writer: Writer,
    ) -> Result<Arc<Obj>, ApiError> {
        let (key, v, bytes) = self.lease_prepare(ns, v, &writer)?;
        let skey = Self::lease_key(&key.ns, &key.name);
        let logged = {
            // Looked at again as it is queued: behind another create and
            // that one's delete, its answer would find the Lease still
            // there. The version first, so that it is not a later map's.
            let shard = self.leases.shard(&skey).lock().unwrap();
            let map = self.leases.rv.load(Relaxed);
            self.lease_gate()?;
            if shard.contains_key(&skey) {
                Err(ApplyError::AlreadyExists { current: 0 })
            } else {
                let op = Op::Put {
                    key: key.clone(),
                    expected_rv: Some(0),
                    bytes,
                };
                self.enqueue(op, Some(map)).map(|logged| (logged, map))
            }
        };
        let (logged, map) = logged.map_err(|e| Self::api_err(&KINDS[LEASE], &key.name, e))?;
        self.lease_finish(&key, logged, map, None, EventType::Added, |rv| {
            Self::encode_obj(LEASE, v, rv, writer, None)
        })
        .await
    }

    /// Wait for a transition of a Lease to be logged, then put it in the
    /// map. `map`: a version from the map it was checked against. `old`: the
    /// Lease it changes, marked as being logged.
    ///
    /// On a task of its own: a client that goes away drops its request,
    /// and what is in the log by then has to be in the map too.
    async fn lease_finish(
        &self,
        key: &Key,
        logged: Logged,
        map: u64,
        old: Option<Arc<Obj>>,
        ty: EventType,
        build: impl FnOnce(u64) -> Arc<Obj> + Send + 'static,
    ) -> Result<Arc<Obj>, ApiError> {
        let (leases, stats, key) = (self.leases.clone(), self.stats.clone(), key.clone());
        tokio::spawn(async move {
            let logged = logged
                .await
                .unwrap_or(Err(ApplyError::Decode("applier stopped")));
            let skey = Self::lease_key(&key.ns, &key.name);
            let mut shard = leases.shard(&skey).lock().unwrap();
            let first = leases.first.load(SeqCst);
            // In a map that was given up, a Lease that has changed since is
            // nobody's to renew: it stays marked, and its writers wait for
            // the next map. So it does if nobody can say whether it has:
            // then another replica leads, and this one is about to hear.
            let stays = match &logged {
                Ok(_) => map >= first,
                Err(e) => *e != ApplyError::Unavailable(OUTCOME_UNKNOWN),
            };
            if let Some(old) = old.filter(|_| stays) {
                old.logging.store(false, Relaxed);
            }
            logged.map_err(|e| Self::api_err(&KINDS[LEASE], &key.name, e))?;
            // Otherwise this replica stopped leading and leads again, with a
            // map it rebuilt from a log that has this transition, and may
            // have later ones of the same Lease. This one was made all the
            // same; its version is one from before all that are in the map.
            if map < first {
                return Ok(build(first));
            }
            Ok(Self::lease_publish(
                &leases, &stats, &mut shard, &skey, ty, build,
            ))
        })
        .await
        .unwrap_or_else(|e| Err(ApiError::internal(format!("lease write: {e}"))))
    }

    /// Do `f` to a Lease under its shard's lock, once no transition of it
    /// is being logged.
    async fn lease_settled<T>(
        &self,
        ns: &str,
        name: &str,
        mut f: impl FnMut(&mut HashMap<String, Arc<Obj>>, Arc<Obj>) -> Result<T, ApiError>,
    ) -> Result<T, ApiError> {
        let skey = Self::lease_key(ns, name);
        loop {
            {
                let mut shard = self.leases.shard(&skey).lock().unwrap();
                self.lease_gate()?;
                let old = shard
                    .get(&skey)
                    .cloned()
                    .ok_or_else(|| ApiError::not_found(&format!("leases \"{name}\"")))?;
                if !old.logging.load(Relaxed) {
                    return f(&mut shard, old);
                }
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Send a transition of `old` to the log, as the leader whose map `old`
    /// is in, and at the version the log has of it. Under its shard's lock.
    fn lease_log(&self, old: &Obj, op: impl FnOnce(Option<u64>) -> Op) -> Result<Logged, ApiError> {
        let (ns, name) = (&old.meta.namespace, &old.meta.name);
        let rv = {
            let _g = self.reader.pin();
            self.reader.entry(&Self::key(LEASE, ns, name)).map(|e| e.rv)
        };
        let logged = self
            .enqueue(op(rv.or(Some(0))), Some(old.rv))
            .map_err(|e| Self::api_err(&KINDS[LEASE], name, e))?;
        old.logging.store(true, Relaxed);
        Ok(logged)
    }

    /// Node Leases (`kube-node-lease`) with the time since each was last
    /// renewed, as the lifecycle controller reads liveness; no allocation,
    /// one shard's lock held at a time. A recovered Lease counts as
    /// renewed at recovery.
    pub fn for_each_node_lease(&self, mut f: impl FnMut(&str, std::time::Duration)) {
        for shard in &self.leases.shards {
            let shard = shard.lock().unwrap();
            for o in shard.values() {
                if o.meta.namespace == "kube-node-lease" {
                    f(&o.meta.name, o.created.elapsed());
                }
            }
        }
    }

    fn lease_get(&self, ns: &str, name: &str) -> Option<Arc<Obj>> {
        let skey = Self::lease_key(ns, name);
        self.leases.shard(&skey).lock().unwrap().get(&skey).cloned()
    }

    /// Shard by shard: the version is read first, so the result is at
    /// least that version (a renewal during the walk may show up newer,
    /// which a watch from `rv` delivers again; never older).
    fn lease_list(&self, ns: Option<&str>, f: &Filter) -> (u64, Vec<Arc<Obj>>) {
        let rv = self.leases.rv.load(Relaxed);
        let mut items = Vec::new();
        for shard in &self.leases.shards {
            let shard = shard.lock().unwrap();
            items.extend(
                shard
                    .values()
                    .filter(|o| ns.is_none_or(|n| o.meta.namespace == n) && f.matches_obj(o))
                    .cloned(),
            );
        }
        (rv, items)
    }

    async fn lease_update(
        &self,
        ns: &str,
        name: &str,
        body: Value,
        status_only: bool,
        writer: Writer,
    ) -> Result<Arc<Obj>, ApiError> {
        if !body.is_object() {
            return Err(ApiError::bad_request("a Lease is an object".into()));
        }
        let sent = Self::sent_rv(&body)?;
        self.lease_modify(ns, name, sent, Some(writer), |cur| {
            Self::merge_update(&KINDS[LEASE], cur, &body, status_only)
        })
        .await
    }

    /// Any write of an existing Lease. `writer`: who holds it from here on
    /// (`None`: whoever did).
    ///
    /// A renewal is taken in memory, without waiting for anything. A
    /// transition is logged first and seen after, like a write of any
    /// other kind: were it only in memory, the Lease would go back to its
    /// previous holder when this process dies, with both believing they
    /// have it. Between the two the Lease stays as it was and its other
    /// writers wait, since a renewal acknowledged meanwhile would be
    /// undone by the transition.
    async fn lease_modify(
        &self,
        ns: &str,
        name: &str,
        sent: Option<u64>,
        writer: Option<Writer>,
        f: impl Fn(Value) -> Result<Value, ApiError>,
    ) -> Result<Arc<Obj>, ApiError> {
        let kind = &KINDS[LEASE];
        let skey = Self::lease_key(ns, name);
        let key = Self::key(LEASE, ns, name);
        let give_up = Instant::now() + UNCONDITIONAL_RETRY;
        let (logged, old, next, writer) = loop {
            // What the write makes of the Lease is worked out with its
            // shard free, which other Leases are in too.
            let found = self.lease_settled(ns, name, |_, old| {
                let writer = writer.clone().unwrap_or_else(|| old.writer.clone());
                if sent.is_some_and(|rv| rv != old.rv) {
                    self.stats.conflicts.fetch_add(1, Relaxed);
                    self.lease_resync(&old, &writer);
                    let e = ApplyError::Conflict { current: old.rv };
                    return Err(Self::api_err(kind, name, e));
                }
                Ok((old, writer))
            });
            let (old, writer) = found.await?;
            let mut current = old.value()?;
            self.lease_identity(ns, name, &mut current);
            let (next, bytes) = Self::lease_as_logged(&f(current.clone())?)?;
            let renewal = is_renewal(&current, &next);
            let bytes = lease_bytes_with_writer(bytes, &writer);
            let took = self.lease_settled(ns, name, |shard, now| {
                if !Arc::ptr_eq(&now, &old) {
                    return Ok(None);
                }
                if renewal {
                    let (next, writer) = (next.clone(), writer.clone());
                    let build = |rv| Self::encode_obj(LEASE, next, rv, writer, None);
                    let (leases, ty) = (&self.leases, EventType::Modified);
                    let o = Self::lease_publish(leases, &self.stats, shard, &skey, ty, build);
                    return Ok(Some(Err(o)));
                }
                let logged = self.lease_log(&old, |expected_rv| Op::Put {
                    key: key.clone(),
                    expected_rv,
                    bytes: bytes.clone(),
                })?;
                Ok(Some(Ok(logged)))
            });
            match took.await? {
                Some(Ok(logged)) => break (logged, old, next, writer),
                Some(Err(renewed)) => return Ok(renewed),
                // Another write was first: a conflict, or once more.
                None if sent.is_some() || Instant::now() < give_up => {}
                None => {
                    let e = ApplyError::Conflict { current: old.rv };
                    return Err(Self::api_err(kind, name, e));
                }
            }
        };
        self.lease_finish(&key, logged, old.rv, Some(old), EventType::Modified, |rv| {
            Self::encode_obj(LEASE, next, rv, writer, None)
        })
        .await
    }

    /// Put back what makes a Lease the one it is, if its last renewal left
    /// it out (its body is kept as it came): a transition must not log the
    /// Lease without its namespace, or under another uid than it has.
    fn lease_identity(&self, ns: &str, name: &str, v: &mut Value) {
        const FIELDS: [&str; 2] = LEASE_IDENTITY;
        let md = &v["metadata"];
        if md["name"] == name && md["namespace"] == ns && FIELDS.iter().all(|f| !md[f].is_null()) {
            return;
        }
        v["metadata"]["name"] = Value::from(name);
        v["metadata"]["namespace"] = Value::from(ns);
        let kind = &KINDS[LEASE];
        let logged = {
            let _g = self.reader.pin();
            let entry = self.reader.entry(&Self::key(LEASE, ns, name));
            entry.and_then(|e| self.reader.copy(&e))
        };
        let logged =
            logged.and_then(|b| proto::decode_object(kind.api_version, kind.kind, &b).ok());
        if let Some(logged) = logged {
            for field in FIELDS {
                v["metadata"][field] = logged["metadata"][field].clone();
            }
        }
    }

    /// The Lease stays, and its writers wait, until the delete is logged.
    /// `expected`: the version to delete, looked at as the Lease is taken.
    async fn lease_delete(
        &self,
        ns: &str,
        name: &str,
        expected: Option<u64>,
    ) -> Result<Arc<Obj>, ApiError> {
        let key = Self::key(LEASE, ns, name);
        let taken = self.lease_settled(ns, name, |_, old| {
            if expected.is_some_and(|rv| rv != old.rv) {
                let e = ApplyError::Conflict { current: old.rv };
                return Err(Self::api_err(&KINDS[LEASE], name, e));
            }
            let key = key.clone();
            let logged = self.lease_log(&old, |expected_rv| Op::Delete { key, expected_rv })?;
            Ok((logged, old))
        });
        let (logged, old) = taken.await?;
        let gone = old.clone();
        let map = old.rv;
        self.lease_finish(
            &key,
            logged,
            map,
            Some(old),
            EventType::Deleted,
            move |rv| gone.with_rv(rv, gone.writer.clone()),
        )
        .await
    }

    /// A renewal that conflicted: the client's copy is stale, so hand the
    /// current version to that client's own watch queues (a GET it did not
    /// have to make; nobody else sees anything). client-go retries from
    /// its cache on the next tick. Called with the Lease's shard locked, or
    /// a later event of it could be in the queue before this one.
    fn lease_resync(&self, current: &Arc<Obj>, writer: &Writer) {
        let Some(w) = writer else {
            return;
        };
        let mut p = self.leases.publish.lock().unwrap();
        if let Some(pp) = p.principals.get_mut(w) {
            let ev = Arc::new(Event {
                rv: current.rv,
                ty: EventType::Modified,
                obj: current.clone(),
            });
            pp.subs.retain(|s| s.try_send(ev.clone()).is_ok());
        }
    }

    /// Lease renewal short-circuit (§6b "Upward path"): a Lease PUT that
    /// changes only `renewTime` is a heartbeat, so the body is taken as-is
    /// with the new `resourceVersion` spliced into the bytes; nothing is
    /// decoded once the stored bytes are this client's own. The conflict
    /// check still applies, since kwok and kubelet both send the version
    /// they last saw. Returns `None` if the body has no resourceVersion to
    /// splice or is not a renewal (or not yet known to be one: a transition
    /// is being logged), or is too big to look at with its shard locked; the
    /// caller then falls back to the general path.
    pub fn renew_lease(
        &self,
        ns: &str,
        name: &str,
        body: &[u8],
    ) -> Option<Result<Arc<Obj>, ApiError>> {
        self.renew_lease_as(ns, name, body, None)
    }

    pub fn renew_lease_as(
        &self,
        ns: &str,
        name: &str,
        body: &[u8],
        writer: Writer,
    ) -> Option<Result<Arc<Obj>, ApiError>> {
        if let Err(e) = self.lease_gate() {
            return Some(Err(e));
        }
        const KEY: &[u8] = b"\"resourceVersion\":\"";
        let p = find(body, KEY)?;
        let end = body[p..].iter().position(|&c| c == b'"')? + p;
        let sent: u64 = std::str::from_utf8(&body[p..end]).ok()?.parse().ok()?;
        let skey = Self::lease_key(ns, name);
        let mut shard = self.leases.shard(&skey).lock().unwrap();
        let Some(old) = shard.get(&skey).cloned() else {
            return Some(Err(ApiError::not_found(&format!("leases \"{name}\""))));
        };
        let stored = old.json();
        let same = sent == old.rv && p == old.version_at;
        if !(same && !old.logging.load(Relaxed) && is_renewal_text(&stored, body, p..end)) {
            if body.len().max(stored.len()) > LEASE_IN_PLACE {
                return None;
            }
            let decoded: Value = serde_json::from_slice(body).ok()?;
            if !is_version_at(body, p..end, &decoded) {
                return None;
            }
            if sent != old.rv {
                self.stats.conflicts.fetch_add(1, Relaxed);
                self.lease_resync(&old, &writer);
                return Some(Err(ApiError::conflict(format!(
                "Operation cannot be fulfilled on leases \"{name}\": the object has been modified; please apply your changes to the latest version and try again"
                ))));
            }
            if old.logging.load(Relaxed) {
                return None;
            }
            let (sent, mut current) = (decoded, old.value().ok()?);
            self.lease_identity(ns, name, &mut current);
            let next = Self::merge_update(&KINDS[LEASE], current.clone(), &sent, false).ok()?;
            let (logged, _) = Self::lease_as_logged(&next).ok()?;
            // The body is kept as it came, so it has to say what the log
            // would. It may leave out what a client cannot change, but not
            // say otherwise.
            let same = |of: &str, fields: &[&str]| {
                fields.iter().all(|f| {
                    let at = format!("{of}/{f}");
                    sent.pointer(&at).is_none() || sent.pointer(&at) == next.pointer(&at)
                })
            };
            let (mut said, mut is) = (next.clone(), logged.clone());
            for v in [&mut said, &mut is] {
                v["metadata"]["resourceVersion"].take();
            }
            if !(same("", &["apiVersion", "kind", "status"])
                && same("/metadata", &["name", "namespace"])
                && same("/metadata", &LEASE_IDENTITY)
                && said == is
                && is_renewal(&current, &logged))
            {
                return None;
            }
        }
        let obj = Self::lease_publish(
            &self.leases,
            &self.stats,
            &mut shard,
            &skey,
            EventType::Modified,
            |rv| {
                let rv_s = rv.to_string();
                let mut out = Vec::with_capacity(body.len() + 8);
                out.extend_from_slice(&body[..p]);
                out.extend_from_slice(rv_s.as_bytes());
                out.extend_from_slice(&body[end..]);
                Obj::new_json(LEASE, rv, old.meta.clone(), Bytes::from(out), writer, p)
            },
        );
        Some(Ok(obj))
    }

    /// A Lease watch. With an identity: a queue of its own, fed only with
    /// the Leases that identity holds, and a replay of those newer than
    /// `from_rv` (all of them at 0) read from the shards after the queue
    /// is registered, so nothing in between is lost; the same version may
    /// then arrive twice, which is harmless, and it never gets `410`.
    /// Without: the firehose, as the API's full view. What changed since
    /// `from_rv` is replayed from the history, or if that doesn't go so
    /// far back, each Lease once as it is now; but it is `410` if a Lease
    /// may have been deleted that neither shows.
    fn lease_watch(
        &self,
        ns: Option<&str>,
        f: &Filter,
        from_rv: u64,
        principal: Writer,
    ) -> Result<(Vec<Arc<Event>>, WatchRx), ApiError> {
        self.lease_watch_from(ns, f, Some(from_rv), principal)
    }

    /// `from_rv`: `None` is from now with no replay (the seam's watch
    /// without a revision), which only the replica that holds the
    /// Leases can turn into a version.
    pub(crate) fn lease_watch_from(
        &self,
        ns: Option<&str>,
        f: &Filter,
        from_rv: Option<u64>,
        principal: Writer,
    ) -> Result<(Vec<Arc<Event>>, WatchRx), ApiError> {
        if let Some((node, leader)) = self.lease_leader()? {
            // The leader's watch, relayed: its replay arrives as the
            // stream's first frame, and a stream that ends (the leader
            // changed, or went away) ends the watch, which the client
            // opens again.
            let rx = crate::forward::open_lease_watch(node, leader, ns, from_rv, &principal);
            return Ok((
                Vec::new(),
                WatchRx::Remote(Box::new(RemoteWatch {
                    leases: self.leases.clone(),
                    rx,
                    ns: ns.map(str::to_string),
                    filter: f.clone(),
                    pending: VecDeque::new(),
                    routed: principal.is_some(),
                })),
            ));
        }
        let matches = |o: &Obj| ns.is_none_or(|n| o.meta.namespace == n) && f.matches_obj(o);
        let event = |o: &Arc<Obj>| {
            let made_rv = o.made_rv.load(Relaxed);
            Arc::new(Event {
                rv: o.rv,
                ty: if from_rv.is_some_and(|from| from == 0 || made_rv > from) {
                    EventType::Added
                } else {
                    EventType::Modified
                },
                obj: o.clone(),
            })
        };
        // Under `publish`, so that a replica that stops leading either is
        // seen here or lets go of this watch (`disconnect`), and so that no
        // Lease changes between "now" and the first event.
        let begin = || {
            self.lease_gate()?;
            Ok(from_rv.unwrap_or_else(|| self.leases.rv.load(Relaxed)))
        };
        if let Some(who) = principal {
            let (tx, rx) = tokio::sync::mpsc::channel(LEASE_QUEUE);
            let from;
            let keys: Vec<String> = {
                let mut p = self.leases.publish.lock().unwrap();
                from = begin()?;
                let pp = p.principals.entry(who).or_default();
                pp.subs.push(tx);
                pp.keys.iter().cloned().collect()
            };
            let mut replay = Vec::new();
            for k in &keys {
                let shard = self.leases.shard(k).lock().unwrap();
                if let Some(o) = shard.get(k) {
                    if o.rv > from && matches(o) {
                        replay.push(event(o));
                    }
                }
            }
            replay.sort_by_key(|e| e.rv);
            return Ok((replay, WatchRx::Queue(rx)));
        }
        // The map as it is at the version the watch goes on from.
        let shards = self.leases.shards.iter().map(|s| s.lock().unwrap());
        let shards: Vec<_> = shards.collect();
        let mut p = self.leases.publish.lock().unwrap();
        let from = begin()?;
        // Also if it is refused: then its client lists again, and what is
        // deleted meanwhile has to be kept for it.
        if !p.anon {
            p.anon = true;
            p.kept_rv = self.leases.rv.load(Relaxed);
        }
        if from != 0 && from < p.compacted_rv {
            return Err(ApiError::gone(format!(
                "too old resource version: {} ({})",
                from, p.compacted_rv
            )));
        }
        let rx = WatchRx::Lease(p.firehose.subscribe());
        let mut replay: Vec<Arc<Event>> = if from != 0 && from >= p.kept_rv {
            let seen = p.history.partition_point(|e| e.rv <= from);
            let events = p.history.range(seen..);
            events.filter(|e| matches(&e.obj)).cloned().collect()
        } else {
            let leases = shards.iter().flat_map(|s| s.values());
            // The map doesn't show a delete, but one that is kept.
            let gone = p.history.iter().filter(|e| {
                from != 0 && e.ty == EventType::Deleted && e.rv > from && matches(&e.obj)
            });
            leases
                .filter(|o| o.rv > from && matches(o))
                .map(event)
                .chain(gone.cloned())
                .collect()
        };
        drop((p, shards));
        replay.sort_by_key(|e| e.rv);
        Ok((replay, rx))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchErr {
    /// The ring (or the lease history) no longer holds what the cursor
    /// needs; the client relists.
    Lagged,
    Closed,
}

/// A watch cursor over the ring: records after `after`, of one kind,
/// resolved to events and filtered. Wakes on the applier's publish.
pub struct Cursor {
    store: Arc<Store>,
    k: usize,
    code: u8,
    ns: Option<String>,
    filter: Filter,
    after: u64,
    buf: VecDeque<Record>,
    recs: Vec<Record>,
    applied: watch::Receiver<u64>,
}

impl Cursor {
    /// Every event after the cursor's position up to the published index,
    /// without waiting: what a resume replays before its live queue.
    fn scan_to_published(
        &mut self,
        out: &mut Vec<Arc<Event>>,
        keep: impl Fn(&Obj) -> bool,
    ) -> Result<(), WatchErr> {
        let published = *self.applied.borrow();
        loop {
            self.recs.clear();
            if self
                .store
                .reader
                .records_after(self.after, 512, &mut self.recs)
                .is_err()
            {
                return Err(WatchErr::Lagged);
            }
            self.recs.retain(|r| r.index <= published);
            let Some(last) = self.recs.last() else {
                return Ok(());
            };
            self.after = last.index;
            for rec in self.recs.drain(..) {
                if rec.kind != self.code {
                    continue;
                }
                let Some(ev) = self.store.event_for(self.k, &rec) else {
                    continue;
                };
                let m = &ev.obj.meta;
                if self.ns.as_deref().is_none_or(|n| m.namespace == n)
                    && self.filter.matches_obj(&ev.obj)
                    && keep(&ev.obj)
                {
                    out.push(ev);
                }
            }
        }
    }

    async fn recv(&mut self) -> Result<Arc<Event>, WatchErr> {
        loop {
            while let Some(rec) = self.buf.pop_front() {
                if rec.kind != self.code {
                    continue;
                }
                let Some(ev) = self.store.event_for(self.k, &rec) else {
                    self.store.stats.watch_skipped.fetch_add(1, Relaxed);
                    continue;
                };
                let m = &ev.obj.meta;
                if self.ns.as_deref().is_none_or(|n| m.namespace == n)
                    && self.filter.matches_obj(&ev.obj)
                {
                    return Ok(ev);
                }
            }
            // Mark the current publish seen before reading, so a publish
            // between the read and the wait is not lost. Its value is also
            // the cap: the applier appends a batch's records to the ring
            // before it publishes the snapshot, and a record must not be
            // delivered before a get at that version can see the object.
            let published = *self.applied.borrow_and_update();
            self.recs.clear();
            match self
                .store
                .reader
                .records_after(self.after, 512, &mut self.recs)
            {
                Ok(_) => {
                    self.recs.retain(|r| r.index <= published);
                    if self.recs.is_empty() {
                        self.applied.changed().await.map_err(|_| WatchErr::Closed)?;
                    } else {
                        self.after = self.recs.last().map(|r| r.index).unwrap_or(self.after);
                        self.buf.extend(self.recs.drain(..));
                    }
                }
                Err(_) => return Err(WatchErr::Lagged),
            }
        }
    }
}

pub enum WatchRx {
    /// Every Lease event: the anonymous firehose.
    Lease(broadcast::Receiver<Arc<Event>>),
    /// One node identity's own events: its Leases, or the pods on its
    /// nodes, routed at publish time.
    Queue(tokio::sync::mpsc::Receiver<Arc<Event>>),
    Ring(Cursor),
    /// A Lease watch on a replica that is not leading: the leader's,
    /// relayed.
    Remote(Box<RemoteWatch>),
}

pub struct RemoteWatch {
    leases: Arc<Leases>,
    rx: tokio::sync::mpsc::Receiver<Vec<u8>>,
    ns: Option<String>,
    filter: Filter,
    pending: VecDeque<Arc<Event>>,
    /// The leader's side is a node identity's queue.
    routed: bool,
}

impl RemoteWatch {
    async fn recv(&mut self) -> Result<Arc<Event>, WatchErr> {
        loop {
            if let Some(ev) = self.pending.pop_front() {
                return Ok(ev);
            }
            let frame = self.rx.recv().await.ok_or(WatchErr::Closed)?;
            let events = crate::forward::lease_watch_frame(&frame)?;
            if let Some(rv) = events.iter().map(|e| e.rv).max() {
                self.leases.seen.fetch_max(rv, Relaxed);
            }
            let (ns, f) = (&self.ns, &self.filter);
            self.pending.extend(events.into_iter().filter(|e| {
                ns.as_deref().is_none_or(|n| e.obj.meta.namespace == n) && f.matches_obj(&e.obj)
            }));
        }
    }
}

impl WatchRx {
    pub async fn recv(&mut self) -> Result<Arc<Event>, WatchErr> {
        match self {
            WatchRx::Lease(rx) => rx.recv().await.map_err(|e| match e {
                broadcast::error::RecvError::Lagged(_) => WatchErr::Lagged,
                broadcast::error::RecvError::Closed => WatchErr::Closed,
            }),
            WatchRx::Queue(rx) => rx.recv().await.ok_or(WatchErr::Closed),
            WatchRx::Ring(c) => c.recv().await,
            WatchRx::Remote(r) => r.recv().await,
        }
    }

    /// Whether events arrive in strictly increasing version order, so a
    /// version at or below the last delivered one is a duplicate. A
    /// routed queue's replay is read after the queue is registered and
    /// may overlap it, so its events are delivered as they come.
    pub fn ordered(&self) -> bool {
        match self {
            WatchRx::Queue(_) => false,
            WatchRx::Remote(r) => !r.routed,
            _ => true,
        }
    }

    /// Every event up to the published index, without waiting, and that
    /// index: what a progress notification must be preceded by (etcd
    /// sends one only after every event at or below its revision). For
    /// the channel-fed variants there is no position to drain to; `None`.
    pub fn drain_to_published(
        &mut self,
        out: &mut Vec<Arc<Event>>,
    ) -> Result<Option<u64>, WatchErr> {
        match self {
            WatchRx::Ring(c) => {
                let published = *c.applied.borrow();
                c.scan_to_published(out, |_| true)?;
                Ok(Some(published))
            }
            _ => Ok(None),
        }
    }
}

// ---- The north door's seam (`etcd.rs`) --------------------------------
//
// Raw access for the etcd-shaped server: bytes in, bytes out, versions as
// the applier assigns them, no JSON and no defaulting (the apiserver has
// done both). Leases go through the soft-state path with a conversion.

/// One object as the seam sees it.
pub(crate) struct Raw {
    pub ns: String,
    pub name: String,
    /// The stored message with the version merged in (`Obj::proto`), a
    /// Lease encoded from its JSON, or the opaque kind's bytes verbatim.
    pub bytes: Bytes,
    pub rv: u64,
}

impl Store {
    /// The soft version space Leases live in (`leases.rv`), which is not
    /// the log's.
    pub(crate) fn lease_rv(&self) -> u64 {
        if self.node.is_some() && !self.leading() {
            return self.leases.seen.load(Relaxed);
        }
        self.leases.rv.load(Relaxed)
    }

    /// The stored message, or for an object that only has JSON (Leases;
    /// a Deleted event whose slot was recycled before the cursor read it,
    /// which then carries the key alone) the JSON encoded: the apiserver
    /// needs *an* object of the kind for every event, metadata will do
    /// for a delete. The opaque kind cannot be encoded: `None`.
    pub(crate) fn raw_of(obj: &Obj) -> Option<Bytes> {
        if let Some(b) = obj.proto() {
            return Some(b);
        }
        if obj.kind == OPAQUE {
            return None;
        }
        let kind = &KINDS[obj.kind];
        let v: Value = serde_json::from_slice(&obj.json()).ok()?;
        proto::encode(kind.api_version, kind.kind, &v)
            .ok()
            .map(Bytes::from)
    }

    fn raw_item(obj: &Obj) -> Option<Raw> {
        Some(Raw {
            ns: obj.meta.namespace.clone(),
            name: obj.meta.name.clone(),
            bytes: Self::raw_of(obj)?,
            rv: obj.rv,
        })
    }

    pub(crate) fn raw_get(&self, k: usize, ns: &str, name: &str) -> Option<Raw> {
        if k == OPAQUE {
            let key = Self::key(k, ns, name);
            let (bytes, rv) = {
                let _g = self.reader.pin();
                let e = self.reader.entry(&key)?;
                (self.reader.copy(&e)?, e.rv)
            };
            return Some(Raw {
                ns: String::new(),
                name: name.to_string(),
                bytes,
                rv,
            });
        }
        Self::raw_item(&*self.get(k, ns, name)?)
    }

    /// Every object of the kind (in `ns` if given) with the version the
    /// list is consistent with. The opaque kind is keyed by name alone
    /// (an etcd key suffix); `name_prefix` narrows it.
    pub(crate) fn raw_list(
        &self,
        k: usize,
        ns: Option<&str>,
        name_prefix: &str,
    ) -> (u64, Vec<Raw>) {
        if k == LEASE {
            let (rv, items) = self.list(k, ns, &Filter::default());
            return (rv, items.iter().filter_map(|o| Self::raw_item(o)).collect());
        }
        let _g = self.reader.pin();
        let snap = self.reader.snapshot();
        (
            snap.index,
            Self::raw_list_at(&self.reader, snap, k, ns, name_prefix),
        )
    }

    /// `raw_list` over a snapshot the caller holds a pin for (the current
    /// one, or one the keeper retained for a list at that revision).
    /// Not for Leases, which live outside the machine.
    pub(crate) fn raw_list_at(
        reader: &Reader,
        snap: Snap,
        k: usize,
        ns: Option<&str>,
        name_prefix: &str,
    ) -> Vec<Raw> {
        let code = kind_code(k);
        let mut out = Vec::new();
        if k == OPAQUE {
            reader.scan_entries_at(snap, |ik, e| {
                if ik.kind != code {
                    return;
                }
                let Some(name) = reader.interner.resolve(ik.name) else {
                    return;
                };
                if !name.starts_with(name_prefix) {
                    return;
                }
                if let Some(b) = reader.copy(&e) {
                    out.push(Raw {
                        ns: String::new(),
                        name: name.to_string(),
                        bytes: b,
                        rv: e.rv,
                    });
                }
            });
            return out;
        }
        let mut raw: Vec<(Bytes, u64)> = Vec::new();
        reader.scan_entries_at(snap, |ik, e| {
            if ik.kind == code {
                if let Some(b) = reader.copy(&e) {
                    raw.push((b, e.rv));
                }
            }
        });
        for (b, rv) in raw {
            let Ok(obj) = Self::from_bytes(k, b, rv) else {
                continue;
            };
            if ns.is_some_and(|n| obj.meta.namespace != n) {
                continue;
            }
            if let Some(r) = Self::raw_item(&obj) {
                out.push(r);
            }
        }
        out
    }

    /// A read side of its own for the keeper thread.
    pub(crate) fn snapshot_reader(&self) -> Reader {
        self.reader.clone()
    }

    /// Put with the applier's version check: `None` unconditional,
    /// `Some(0)` must not exist, `Some(rv)` must be at that version.
    /// Returns the new version.
    pub(crate) async fn raw_put(
        &self,
        k: usize,
        ns: &str,
        name: &str,
        bytes: Bytes,
        expected: Option<u64>,
    ) -> Result<u64, ApplyError> {
        if k == LEASE {
            return self.raw_put_lease(ns, name, &bytes, expected).await;
        }
        self.submit(Op::Put {
            key: Self::key(k, ns, name),
            expected_rv: expected,
            bytes,
        })
        .await
    }

    fn lease_apply_err(&self, ns: &str, name: &str, e: ApiError) -> ApplyError {
        let current = self.lease_get(ns, name).map(|o| o.rv).unwrap_or(0);
        match e.reason {
            "AlreadyExists" => ApplyError::AlreadyExists { current },
            "Conflict" => ApplyError::Conflict { current },
            "NotFound" => ApplyError::NotFound,
            "ServiceUnavailable" if e.message == OUTCOME_UNKNOWN => {
                ApplyError::Unavailable(OUTCOME_UNKNOWN)
            }
            "ServiceUnavailable" => ApplyError::Unavailable("no leader"),
            _ => ApplyError::Decode("lease"),
        }
    }

    async fn raw_put_lease(
        &self,
        ns: &str,
        name: &str,
        bytes: &[u8],
        expected: Option<u64>,
    ) -> Result<u64, ApplyError> {
        let mut v = proto::decode_object("coordination.k8s.io/v1", "Lease", bytes)
            .map_err(|_| ApplyError::Decode("lease"))?;
        v["metadata"]["name"] = Value::String(name.to_string());
        v["metadata"]["namespace"] = Value::String(ns.to_string());
        let r = match expected {
            Some(0) => self.lease_create_as(ns, v, None).await,
            e => {
                v["metadata"]["resourceVersion"] = match e {
                    Some(rv) => Value::String(rv.to_string()),
                    None => Value::Null,
                };
                self.lease_update(ns, name, v, false, None).await
            }
        };
        r.map(|o| o.rv)
            .map_err(|e| self.lease_apply_err(ns, name, e))
    }

    /// Delete with the version check; returns the deletion's version.
    pub(crate) async fn raw_delete(
        &self,
        k: usize,
        ns: &str,
        name: &str,
        expected: Option<u64>,
    ) -> Result<u64, ApplyError> {
        if k == LEASE {
            return self
                .lease_delete(ns, name, expected)
                .await
                .map(|o| o.rv)
                .map_err(|e| self.lease_apply_err(ns, name, e));
        }
        let rv = self
            .submit(Op::Delete {
                key: Self::key(k, ns, name),
                expected_rv: expected,
            })
            .await?;
        self.pending_ready
            .lock()
            .unwrap()
            .remove(&Self::skey(k, ns, name));
        Ok(rv)
    }

    /// A batch of raw writes from a thread outside the runtime (the SDK
    /// door): queued together, so the applier takes them as one batch
    /// (one fsync) unless it is already mid-batch, and answered in order.
    /// Not for Leases.
    pub(crate) fn raw_batch(&self, ops: Vec<RawOp>) -> Vec<Result<u64, ApplyError>> {
        let mut waits = Vec::with_capacity(ops.len());
        for op in ops {
            let (skey, op) = match op {
                RawOp::Put {
                    k,
                    ns,
                    name,
                    bytes,
                    expected,
                } => {
                    let op = Op::Put {
                        key: Self::key(k, &ns, &name),
                        expected_rv: expected,
                        bytes,
                    };
                    (None, op)
                }
                RawOp::Delete {
                    k,
                    ns,
                    name,
                    expected,
                } => {
                    let op = Op::Delete {
                        key: Self::key(k, &ns, &name),
                        expected_rv: expected,
                    };
                    (Some(Self::skey(k, &ns, &name)), op)
                }
            };
            let (reply, rx) = oneshot::channel();
            let sent = self
                .queue()
                .send(Pending {
                    op,
                    map: None,
                    reply,
                })
                .is_ok();
            waits.push((skey, sent.then_some(rx)));
        }
        waits
            .into_iter()
            .map(|(skey, rx)| {
                let r = rx
                    .and_then(|rx| rx.blocking_recv().ok())
                    .unwrap_or(Err(ApplyError::Decode("applier stopped")));
                if let (Ok(_), Some(skey)) = (&r, skey) {
                    self.pending_ready.lock().unwrap().remove(&skey);
                }
                r
            })
            .collect()
    }

    /// Events of a kind after `after` (a version in the kind's space), no
    /// replay at 0; `410 Gone` as an error if the history is gone.
    pub(crate) fn raw_watch(
        self: &Arc<Self>,
        k: usize,
        ns: Option<&str>,
        after: u64,
    ) -> Result<(Vec<Arc<Event>>, WatchRx), ApiError> {
        if k == LEASE {
            let from = (after != 0).then_some(after);
            return self.lease_watch_from(ns, &Filter::default(), from, None);
        }
        let after = if after == 0 { self.current_rv() } else { after };
        self.watch(k, ns, &Filter::default(), after)
    }
}

/// One write of [`Store::raw_batch`]: the stored bytes of an object under
/// its key, with the applier's version check (`None` unconditional,
/// `Some(0)` must not exist, `Some(rv)` must be at that version).
pub(crate) enum RawOp {
    Put {
        k: usize,
        ns: String,
        name: String,
        bytes: Bytes,
        expected: Option<u64>,
    },
    Delete {
        k: usize,
        ns: String,
        name: String,
        expected: Option<u64>,
    },
}

/// Set the `PodScheduled` condition on a pod message, replacing any
/// present; `reason`/`message` only when `false` (Unschedulable).
pub(crate) fn set_pod_scheduled(pod: &mut core::Pod, scheduled: bool, reason: &str, message: &str) {
    let status = pod.status.get_or_insert_with(Default::default);
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let want = if scheduled { "True" } else { "False" };
    let cond = core::PodCondition {
        r#type: Some("PodScheduled".into()),
        status: Some(want.into()),
        reason: (!reason.is_empty()).then(|| reason.to_string()),
        message: (!message.is_empty()).then(|| message.to_string()),
        last_transition_time: Some(meta::Time {
            seconds: Some(now),
            nanos: Some(0),
        }),
        ..Default::default()
    };
    match status
        .conditions
        .iter_mut()
        .find(|c| c.r#type.as_deref() == Some("PodScheduled"))
    {
        Some(c) => {
            if c.status.as_deref() == Some(want) {
                // Unchanged status keeps its transition time.
                c.reason = cond.reason;
                c.message = cond.message;
            } else {
                *c = cond;
            }
        }
        None => status.conditions.push(cond),
    }
}

/// Whether the stored object carries finalizers.
fn has_finalizers(obj: &Obj) -> Result<bool, ApiError> {
    let finalizers = obj.value()?["metadata"]["finalizers"].take();
    Ok(finalizers.as_array().is_some_and(|a| !a.is_empty()))
}

/// Upstream's rule for removing an object on update: it is terminating,
/// its grace period is over (0), and no finalizer remains.
fn deletion_due(v: &Value) -> bool {
    let m = &v["metadata"];
    !m["deletionTimestamp"].is_null()
        && m["deletionGracePeriodSeconds"].as_i64() == Some(0)
        && m["finalizers"].as_array().is_none_or(|a| a.is_empty())
}

pub fn rfc3339_now() -> String {
    let secs = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    proto::rfc3339(secs, 0, 0)
}

/// Why a list at a revision could not be served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ListAtErr {
    /// Older than anything retained: etcd's "compacted".
    Compacted,
    /// Newer than the store.
    Future,
}

struct KeepReq {
    /// `None`: the current snapshot.
    rev: Option<u64>,
    k: usize,
    ns: Option<String>,
    name_prefix: String,
    /// Retain the current snapshot: the caller learned its revision and
    /// may come back for it (a paged list, the apiserver's revision probe).
    retain: bool,
    reply: tokio::sync::oneshot::Sender<Result<(u64, Vec<Raw>), ListAtErr>>,
}

struct Retained {
    index: u64,
    snap: Snap,
    since: Instant,
    _pin: karavel_core::state::EpochGuard,
}

/// Lists at a revision, for the north door's seam. etcd keeps every
/// revision until compaction, and the apiserver reads at recent ones:
/// the continued pages of a paginated list (`WithRev` of the first
/// page's revision), its cache consistency check (a list at the cache's
/// revision), an `Exact` list. The machine has no history, but a
/// snapshot stays readable while an epoch pin taken with it is held, and
/// a pin cannot cross threads: this thread takes the pins, keeps a
/// snapshot once a second while the log moves plus one for every
/// revision a caller just learned (a paged list, a count), each for
/// `RETAIN_FOR`, and serves a list of kind `k` at revision `R` from a
/// retained snapshot `S` when the ring shows no write to `k` between `S`
/// and `R`, which makes it the exact list at `R`. Anything else is
/// "compacted", which the apiserver turns into the `410` a client
/// restarts from. A pin held delays the applier's slot reuse for every
/// write since, so the retention is bounded in time, count and ring
/// distance (`RETAIN_RECORDS`): under a flood the window shortens, as
/// etcd's does under compaction.
pub(crate) struct Keeper {
    tx: std::sync::mpsc::Sender<KeepReq>,
    /// The apiserver's `Compact` floor: revisions below it are gone, as
    /// in etcd, even when a quiet snapshot could still serve them (the
    /// apiserver compacts every five minutes, and clients are written to
    /// meet the `410` that follows).
    compacted: Arc<AtomicU64>,
}

const RETAIN_FOR: Duration = Duration::from_secs(60);
const RETAIN_MAX: usize = 128;
const RETAIN_RECORDS: u64 = 500_000;
const PERIODIC: Duration = Duration::from_secs(1);

impl Keeper {
    pub(crate) fn spawn(reader: Reader) -> Keeper {
        let (tx, rx) = std::sync::mpsc::channel::<KeepReq>();
        let compacted = Arc::new(AtomicU64::new(0));
        let floor = compacted.clone();
        std::thread::Builder::new()
            .name("snapshot-keeper".into())
            .spawn(move || Self::run(reader, rx, floor))
            .expect("snapshot keeper thread");
        Keeper { tx, compacted }
    }

    /// etcd's `Compact(rev)`: nothing below `rev` is served afterwards.
    pub(crate) fn compact(&self, rev: u64) {
        self.compacted.fetch_max(rev, Relaxed);
    }

    fn run(reader: Reader, rx: std::sync::mpsc::Receiver<KeepReq>, compacted: Arc<AtomicU64>) {
        // Ascending by index.
        let mut held: Vec<Retained> = Vec::new();
        let mut last_periodic = Instant::now();
        let take = |held: &mut Vec<Retained>, now: Instant| -> Snap {
            let pin = reader.pin();
            let snap = reader.snapshot();
            if held.last().is_none_or(|r| r.index < snap.index) {
                held.push(Retained {
                    index: snap.index,
                    snap,
                    since: now,
                    _pin: pin,
                });
            }
            snap
        };
        loop {
            let req = match rx.recv_timeout(PERIODIC) {
                Ok(r) => Some(r),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => None,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return,
            };
            let now = Instant::now();
            let current = reader.index();
            held.retain(|r| {
                now.duration_since(r.since) < RETAIN_FOR
                    && current.saturating_sub(r.index) <= RETAIN_RECORDS
            });
            while held.len() >= RETAIN_MAX {
                held.remove(0);
            }
            if now.duration_since(last_periodic) >= PERIODIC
                && held.last().is_none_or(|r| r.index < current)
            {
                last_periodic = now;
                take(&mut held, now);
            }
            let Some(req) = req else {
                continue;
            };
            let res = match req.rev {
                None => {
                    // Pin before loading the snapshot, for the scan.
                    let _pin = reader.pin();
                    let snap = if req.retain {
                        take(&mut held, now)
                    } else {
                        reader.snapshot()
                    };
                    Ok((
                        snap.index,
                        Store::raw_list_at(
                            &reader,
                            snap,
                            req.k,
                            req.ns.as_deref(),
                            &req.name_prefix,
                        ),
                    ))
                }
                Some(rev) if rev > current => Err(ListAtErr::Future),
                Some(rev) if rev < compacted.load(Relaxed) => Err(ListAtErr::Compacted),
                Some(rev) => {
                    // A snapshot on either side of `rev` is the kind's
                    // state at `rev` if the kind was quiet in between;
                    // the nearest ones are the likeliest and cheapest to
                    // check.
                    let mut near: Vec<&Retained> = held.iter().collect();
                    near.sort_by_key(|r| r.index.abs_diff(rev));
                    near.truncate(4);
                    match near.iter().find(|r| {
                        let (lo, hi) = (r.index.min(rev), r.index.max(rev));
                        Self::quiet(&reader, req.k, &req.name_prefix, lo, hi)
                    }) {
                        Some(r) => Ok((
                            rev,
                            Store::raw_list_at(
                                &reader,
                                r.snap,
                                req.k,
                                req.ns.as_deref(),
                                &req.name_prefix,
                            ),
                        )),
                        None => Err(ListAtErr::Compacted),
                    }
                }
            };
            let _ = req.reply.send(res);
        }
    }

    /// Whether no record in `(after, upto]` writes an object of kind `k`
    /// (for the opaque kind: with a name under `prefix`), so a snapshot
    /// at either end is the kind's exact state at the other.
    fn quiet(reader: &Reader, k: usize, prefix: &str, after: u64, upto: u64) -> bool {
        if after == upto {
            return true;
        }
        let code = kind_code(k);
        let mut recs = Vec::new();
        let mut from = after;
        loop {
            recs.clear();
            let Ok(last) = reader.records_after(from, 4096, &mut recs) else {
                return false;
            };
            for r in &recs {
                if r.index > upto {
                    return true;
                }
                if r.kind != code {
                    continue;
                }
                if k != OPAQUE {
                    return false;
                }
                let under = reader
                    .interner
                    .resolve(r.name_id)
                    .is_some_and(|n| n.starts_with(prefix));
                if under {
                    return false;
                }
            }
            if recs.is_empty() || last >= upto {
                return true;
            }
            from = last;
        }
    }

    /// The list at `rev` (`None`: now, retaining the snapshot when
    /// `retain`), with its revision.
    pub(crate) async fn list(
        &self,
        rev: Option<u64>,
        k: usize,
        ns: Option<&str>,
        name_prefix: &str,
        retain: bool,
    ) -> Result<(u64, Vec<Raw>), ListAtErr> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        self.tx
            .send(KeepReq {
                rev,
                k,
                ns: ns.map(str::to_string),
                name_prefix: name_prefix.to_string(),
                retain,
                reply,
            })
            .map_err(|_| ListAtErr::Compacted)?;
        rx.await.map_err(|_| ListAtErr::Compacted)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// `apply_patch` as it was before it patched in place: on a copy of
    /// the whole object. The reference the in-place one is held to.
    fn apply_patch_on_a_copy(
        kind: &KindInfo,
        original: Value,
        content_type: &str,
        patch: &Value,
        status_only: bool,
    ) -> Result<Value, ApiError> {
        let mut current = original.clone();
        let saved_status = current["status"].clone();
        let saved_meta = ["name", "namespace", "uid", "creationTimestamp"]
            .map(|f| (f, current["metadata"][f].clone()));
        match content_type {
            "application/json-patch+json" => {
                let p: json_patch::Patch = serde_json::from_value(patch.clone())
                    .map_err(|e| ApiError::bad_request(format!("invalid json patch: {e}")))?;
                json_patch::patch(&mut current, &p)
                    .map_err(|e| ApiError::bad_request(format!("json patch failed: {e}")))?;
            }
            ct if ct.starts_with("application/strategic-merge-patch+json") => {
                crate::smp::apply(kind.kind, &mut current, patch)
                    .map_err(|e| ApiError::bad_request(format!("strategic merge patch: {e}")))?;
            }
            _ => json_patch::merge(&mut current, patch),
        }
        if status_only {
            let new_status = current["status"].take();
            current = original;
            current["status"] = new_status;
        } else if !saved_status.is_null() {
            current["status"] = saved_status;
        }
        for (f, is) in saved_meta {
            put_back(&mut current, f, is);
        }
        current["kind"] = Value::String(kind.kind.to_string());
        current["apiVersion"] = Value::String(kind.api_version.to_string());
        Ok(current)
    }

    #[test]
    fn patching_in_place_is_patching_a_copy() {
        let originals = [
            json!({"apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "p", "namespace": "ns", "uid": "u1",
                    "creationTimestamp": "2026-11-15T00:00:00Z", "labels": {"a": "b"},
                    "finalizers": ["x", "y"]},
                "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "i"}]},
                "status": {"phase": "Pending", "conditions": [
                    {"type": "Ready", "status": "False"},
                    {"type": "PodScheduled", "status": "True"}]}}),
            json!({"apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "p", "namespace": "ns", "uid": "u1"},
                "spec": {"containers": [{"name": "c", "image": "i"}]}}),
            json!({"apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "p", "uid": "u1"}, "spec": {}, "status": null}),
        ];
        let patches = [
            json!({}),
            json!({"status": {"phase": "Running"}}),
            json!({"status": {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]}}),
            json!({"status": {"conditions": [{"type": "Ready", "$patch": "delete"}], "podIP": "10.0.0.1"}}),
            json!({"status": null}),
            json!({"status": "broken"}),
            json!({"spec": {"nodeName": "n2"}, "status": {"phase": "Failed"}}),
            json!({"metadata": {"labels": {"a": null, "c": "d"}, "uid": "other",
                "creationTimestamp": null}}),
            json!({"metadata": {"finalizers": ["z"], "$deleteFromPrimitiveList/finalizers": ["x"]}}),
            json!({"metadata": null, "spec": null}),
            json!({"kind": "Node", "apiVersion": "v2"}),
            json!({"$patch": "replace", "metadata": {"name": "q"}, "status": {"phase": "Unknown"}}),
            json!({"$retainKeys": ["status"], "status": {"phase": "Succeeded"}}),
            json!({"spec": {"containers": [{"name": "c", "image": "j"}, {"name": "d", "image": "k"}]}}),
            json!("not an object"),
            json!(null),
            json!([{"op": "replace", "path": "/status/phase", "value": "Running"}]),
            json!([{"op": "copy", "from": "/spec/nodeName", "path": "/status/hostIP"}]),
            json!([{"op": "move", "from": "/status/phase", "path": "/metadata/labels/phase"}]),
            json!([{"op": "test", "path": "/spec/nodeName", "value": "nope"}]),
            json!([{"op": "remove", "path": "/status"}]),
        ];
        let kind = &KINDS[POD];
        let mut compared = 0;
        for original in &originals {
            for patch in &patches {
                for ct in [
                    "application/merge-patch+json",
                    "application/strategic-merge-patch+json",
                    "application/json-patch+json",
                ] {
                    if (ct == "application/json-patch+json") != patch.is_array() {
                        continue;
                    }
                    if !patch.is_object() && !patch.is_array() {
                        // The copy panicked on these; see the next test.
                        continue;
                    }
                    for status_only in [false, true] {
                        let ours =
                            Store::apply_patch(kind, original.clone(), ct, patch, status_only);
                        let copy =
                            apply_patch_on_a_copy(kind, original.clone(), ct, patch, status_only);
                        let at = format!("{ct} status_only={status_only}\n {original}\n {patch}");
                        match (ours, copy) {
                            (Ok(a), Ok(b)) => assert_eq!(a, b, "{at}"),
                            (Err(a), Err(b)) => assert_eq!(a.message, b.message, "{at}"),
                            (a, b) => panic!("{at}\n ours {:?}\n copy {:?}", a.is_ok(), b.is_ok()),
                        }
                        compared += 1;
                    }
                }
            }
        }
        assert!(compared > 100, "{compared}");
    }

    /// `cargo test --release -p karavel-gateway --lib patch_costs -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn patch_costs() {
        let pod = crate::proto::timing::pod_json(2);
        let kind = &KINDS[POD];
        let status = json!({"status": {"phase": "Running", "conditions": [
            {"type": "Ready", "status": "True", "lastTransitionTime": "2026-11-15T00:00:00Z"}]}});
        let labels = json!({"metadata": {"labels": {"tier": "backend"}}});
        let n = 20000;
        let time = |f: &dyn Fn() -> Value| {
            let t = Instant::now();
            for _ in 0..n {
                std::hint::black_box(f());
            }
            t.elapsed().as_secs_f64() * 1e6 / n as f64
        };
        for (what, ct, patch, status_only) in [
            (
                "status, strategic",
                "application/strategic-merge-patch+json",
                &status,
                true,
            ),
            (
                "status, merge",
                "application/merge-patch+json",
                &status,
                true,
            ),
            (
                "labels, merge",
                "application/merge-patch+json",
                &labels,
                false,
            ),
        ] {
            println!(
                "{what}: clone alone {:.1} µs, on a copy {:.1} µs, in place {:.1} µs",
                time(&|| pod.clone()),
                time(&|| apply_patch_on_a_copy(kind, pod.clone(), ct, patch, status_only).unwrap()),
                time(&|| Store::apply_patch(kind, pod.clone(), ct, patch, status_only).unwrap()),
            );
        }
    }

    /// A patch that would leave something other than an object is a bad
    /// request. It was a panic in the handler.
    #[test]
    fn a_patch_that_is_not_an_object_is_refused() {
        let pod = json!({"apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "uid": "u1"}, "status": {"phase": "Pending"}});
        let kind = &KINDS[POD];
        for (ct, patch) in [
            ("application/merge-patch+json", json!("a string")),
            ("application/merge-patch+json", json!(null)),
            ("application/merge-patch+json", json!([1, 2])),
            ("application/strategic-merge-patch+json", json!(7)),
            (
                "application/json-patch+json",
                json!([{"op": "replace", "path": "", "value": "x"}]),
            ),
        ] {
            for status_only in [false, true] {
                let e = Store::apply_patch(kind, pod.clone(), ct, &patch, status_only)
                    .expect_err(&format!("{ct} {patch}"));
                assert_eq!(e.code, 400, "{ct} {patch}: {}", e.message);
            }
        }
    }
    #[test]
    fn create_patch_watch() {
        let s = Arc::new(Store::new());
        let n = s
            .create(
                NODE,
                "",
                json!({"metadata": {"name": "n1", "labels": {"kwok-group": "0"}}}),
            )
            .unwrap();
        assert_eq!(n.meta.name, "n1");
        assert_eq!(s.get(NODE, "", "n1").unwrap().rv, n.rv);
        let (rv, items) = s.list(
            NODE,
            None,
            &Filter {
                labels: Some(LabelSelector::parse("kwok-group=0").unwrap()),
                fields: None,
            },
        );
        assert_eq!(items.len(), 1);
        assert_eq!(s.list(NODE, None, &Filter::default()).1.len(), 1);
        let (replay, mut rx) = s.watch(NODE, None, &Filter::default(), rv).unwrap();
        assert!(replay.is_empty());
        let p = br#"{"status":{"conditions":[{"type":"Ready","status":"True"}]}}"#;
        let n2 = rt()
            .block_on(s.patch(NODE, "", "n1", "application/merge-patch+json", p, true))
            .unwrap();
        assert!(n2.meta.ready);
        assert_eq!(s.stats.nodes_ready.load(Relaxed), 1);
        let ev = rt().block_on(rx.recv()).unwrap();
        assert_eq!(ev.ty, EventType::Modified);
        assert_eq!(ev.rv, n2.rv);
        assert_eq!(ev.obj.meta.name, "n1");
        // Stale update conflicts.
        let stale = json!({"metadata": {"name": "n1", "resourceVersion": n.rv.to_string()}});
        assert_eq!(
            rt().block_on(s.update_as(NODE, "", "n1", stale, false, None))
                .unwrap_err()
                .code,
            409
        );
        // A watch from an older version streams what followed.
        let (replay, mut rx) = s.watch(NODE, None, &Filter::default(), n.rv).unwrap();
        assert!(replay.is_empty());
        let ev = rt().block_on(rx.recv()).unwrap();
        assert_eq!(ev.rv, n2.rv);
        // An unversioned watch synthesizes ADDED.
        let (replay, _) = s.watch(NODE, None, &Filter::default(), 0).unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].ty, EventType::Added);
        // Delete: counted, and the watch sees it.
        let d = rt().block_on(s.delete(NODE, "", "n1", None)).unwrap();
        assert!(d.rv > n2.rv);
        assert_eq!(s.count(NODE), 0);
        let ev = rt().block_on(rx.recv()).unwrap();
        assert_eq!(ev.ty, EventType::Deleted);
        assert_eq!(ev.obj.meta.name, "n1");
        assert_eq!(rfc3339_now().len(), 20);
    }

    /// Durable mode: acknowledged writes survive a restart, from the log
    /// alone and from a snapshot plus log; versions continue; a watch
    /// from before the snapshot is told to relist.
    #[test]
    fn durable_restart() {
        let dir = std::env::temp_dir().join(format!("karavel-store-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let opts = || StoreOpts {
            capacity: 4096,
            arena_chunk_bytes: 1 << 22,
            arena_chunks: 16,
            ring_capacity: 1 << 10,
            data_dir: Some(dir.clone()),
            fsync: false,
            ..StoreOpts::default()
        };
        let s = Arc::new(Store::with_opts(opts()));
        assert_eq!(s.recovery.as_ref().unwrap().applied_index, 0);
        let n1 = s
            .create(NODE, "", json!({"metadata": {"name": "n1"}}))
            .unwrap();
        assert_eq!(n1.rv, 1);
        let p1 = s
            .create(
                POD,
                "default",
                json!({"metadata": {"name": "p1"}, "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "x"}]}}),
            )
            .unwrap();
        let patch = br#"{"status":{"phase":"Running"}}"#;
        let p1b = rt()
            .block_on(s.patch(
                POD,
                "default",
                "p1",
                "application/merge-patch+json",
                patch,
                true,
            ))
            .unwrap();
        let p2 = s
            .create(POD, "default", json!({"metadata": {"name": "p2"}, "spec": {"containers": [{"name": "c", "image": "x"}]}}))
            .unwrap();
        rt().block_on(s.delete(POD, "default", "p2", Some(0)))
            .unwrap();
        // A Lease's creation is logged, with its creator; its renewals
        // are not.
        let l1 = rt()
            .block_on(s.create_as(
                LEASE,
                "kube-node-lease",
                json!({"metadata": {"name": "n1"}, "spec": {"holderIdentity": "n1", "leaseDurationSeconds": 40, "renewTime": "2026-10-25T00:00:00.000000Z"}}),
                Some(Arc::from("kwok-0")),
            ))
            .unwrap();
        let mut renew: Value = serde_json::from_slice(&l1.json()).unwrap();
        renew["spec"]["renewTime"] = json!("2026-10-25T00:00:10.000000Z");
        let l1b = s
            .renew_lease(
                "kube-node-lease",
                "n1",
                &serde_json::to_vec(&renew).unwrap(),
            )
            .unwrap()
            .unwrap();
        assert!(l1b.rv > l1.rv);
        let rv_end = s.current_rv();
        let json_before = s.get(POD, "default", "p1").unwrap().json();
        drop((s, n1, p1, p2));

        // Log only.
        let s = Arc::new(Store::with_opts(opts()));
        let rec = s.recovery.clone().unwrap();
        assert_eq!(rec.snapshot_index, 0);
        assert_eq!(rec.applied_index, rv_end);
        assert_eq!(s.current_rv(), rv_end);
        assert_eq!(s.count(POD), 1);
        assert_eq!(s.count(NODE), 1);
        let got = s.get(POD, "default", "p1").unwrap();
        assert_eq!(got.rv, p1b.rv);
        assert!(got.meta.ready);
        assert_eq!(got.json(), json_before);
        assert!(s.get(POD, "default", "p2").is_none());
        assert_eq!(s.list(POD, None, &Filter::default()).1.len(), 1);
        // The Lease is back as created (the renewal was soft), renewable
        // against its new version, and its deletion is logged too.
        assert_eq!(s.count(LEASE), 1);
        let l1r = s.get(LEASE, "kube-node-lease", "n1").unwrap();
        let lv: Value = serde_json::from_slice(&l1r.json()).unwrap();
        assert_eq!(lv["spec"]["holderIdentity"], "n1");
        assert_eq!(lv["spec"]["leaseDurationSeconds"], 40);
        assert_eq!(lv["spec"]["renewTime"], "2026-10-25T00:00:00.000000Z");
        assert!(l1r.rv > l1b.rv, "soft versions move past the old process");
        assert_eq!(l1r.writer.as_deref(), Some("kwok-0"));
        let (replay, _) = s
            .watch_as(
                LEASE,
                None,
                &Filter::default(),
                0,
                Some(Arc::from("kwok-0")),
                true,
            )
            .unwrap();
        assert_eq!(
            replay.len(),
            1,
            "the creator's watch finds its Lease after a restart"
        );
        assert_eq!(replay[0].rv, l1r.rv);
        assert!(
            lv["metadata"]["annotations"].is_null(),
            "the creator is not in the object"
        );
        let mut renew = lv.clone();
        renew["spec"]["renewTime"] = json!("2026-10-25T00:01:00.000000Z");
        s.renew_lease(
            "kube-node-lease",
            "n1",
            &serde_json::to_vec(&renew).unwrap(),
        )
        .unwrap()
        .unwrap();
        rt().block_on(s.delete(LEASE, "kube-node-lease", "n1", None))
            .unwrap();
        assert_eq!(s.count(LEASE), 0);
        // Versions continue from where they were (the Lease delete above
        // took one index).
        let n2 = s
            .create(NODE, "", json!({"metadata": {"name": "n2"}}))
            .unwrap();
        assert_eq!(n2.rv, rv_end + 2);
        // Snapshot, then more writes, then restart from both.
        let sr = s.snapshot().unwrap();
        assert_eq!(sr.index, rv_end + 2);
        assert_eq!(sr.objects, 3);
        let n3 = s
            .create(NODE, "", json!({"metadata": {"name": "n3"}}))
            .unwrap();
        drop(s);
        let s = Arc::new(Store::with_opts(opts()));
        let rec = s.recovery.clone().unwrap();
        assert_eq!(rec.snapshot_index, rv_end + 2);
        assert_eq!(rec.snapshot_objects, 3);
        assert_eq!(rec.ops_replayed, 1);
        assert_eq!(s.current_rv(), n3.rv);
        assert_eq!(s.count(NODE), 3);
        assert_eq!(s.get(NODE, "", "n3").unwrap().rv, n3.rv);
        assert_eq!(s.get(POD, "default", "p1").unwrap().json(), json_before);
        assert!(s.get(LEASE, "kube-node-lease", "n1").is_none());
        // History below the snapshot is gone: relist. From it: fine.
        match s.watch(NODE, None, &Filter::default(), 1) {
            Err(e) => assert_eq!(e.code, 410),
            Ok(_) => panic!("watch below the snapshot must be Gone"),
        }
        let (replay, mut rx) = s.watch(NODE, None, &Filter::default(), sr.index).unwrap();
        assert!(replay.is_empty());
        let ev = rt().block_on(rx.recv()).unwrap();
        assert_eq!(ev.obj.meta.name, "n3");
        // uids differ per process, so a recreated name never reuses one.
        let p3 = s
            .create(POD, "default", json!({"metadata": {"generateName": "g-"}, "spec": {"containers": [{"name": "c", "image": "x"}]}}))
            .unwrap();
        assert!(p3.meta.name.starts_with("g-"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn protobuf_create_round_trip() {
        let s = Arc::new(Store::new());
        let pod = core::Pod {
            metadata: Some(meta::ObjectMeta {
                name: Some("mirror".into()),
                labels: [("app".to_string(), "x".to_string())].into_iter().collect(),
                ..Default::default()
            }),
            spec: Some(core::PodSpec {
                node_name: Some("n1".into()),
                containers: vec![core::Container {
                    name: Some("c".into()),
                    image: Some("busybox".into()),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        };
        let o = rt()
            .block_on(s.create_proto(POD, "kube-system", &pod.encode_to_vec()))
            .unwrap();
        assert_eq!(o.meta.namespace, "kube-system");
        assert_eq!(o.meta.node_name, "n1");
        assert_eq!(o.meta.labels["app"], "x");
        assert!(!o.meta.ready);
        // Protobuf out: the stored bytes with the version merged in.
        let raw = o.proto().unwrap();
        let back = core::Pod::decode(&raw[..]).unwrap();
        let md = back.metadata.unwrap();
        assert_eq!(
            md.resource_version.as_deref(),
            Some(o.rv.to_string().as_str())
        );
        assert!(md.uid.is_some() && md.creation_timestamp.is_some());
        assert_eq!(back.spec.unwrap().restart_policy.as_deref(), Some("Always"));
        // JSON out, lazily, says the same.
        let v: Value = serde_json::from_slice(&o.json()).unwrap();
        assert_eq!(v["metadata"]["resourceVersion"], o.rv.to_string());
        assert_eq!(v["spec"]["dnsPolicy"], "ClusterFirst");
        // Reads see it through the node index without a JSON decode.
        let f = Filter {
            labels: None,
            fields: Some(FieldSelector::parse("spec.nodeName=n1").unwrap()),
        };
        let (_, items) = s.list(POD, Some("kube-system"), &f);
        assert_eq!(items.len(), 1);
        assert!(items[0].proto().is_some());
        let dup = rt().block_on(s.create_proto(POD, "kube-system", &pod.encode_to_vec()));
        assert_eq!(dup.unwrap_err().code, 409);
    }

    /// A list's version is the version of what it holds: under writes,
    /// no item is newer than the list says it is, by any of the paths a
    /// list takes (a scan, a label, a name). A client that lists and
    /// then watches from that version would otherwise be handed again
    /// what it already has.
    #[test]
    fn a_list_is_no_newer_than_its_version() {
        let s = Arc::new(Store::new());
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let (s, stop) = (s.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut i = 0u64;
                while !stop.load(Relaxed) {
                    i += 1;
                    let cm = json!({"metadata": {"name": format!("c{}", i % 64), "labels": {"app": "x"}}, "data": {"i": i.to_string()}});
                    if s.create(CONFIGMAP, "default", cm).is_err() {
                        let _ = rt().block_on(s.delete(
                            CONFIGMAP,
                            "default",
                            &format!("c{}", i % 64),
                            None,
                        ));
                    }
                }
            })
        };
        let by_label = Filter {
            labels: Some(crate::selector::LabelSelector::parse("app=x").unwrap()),
            fields: None,
        };
        let by_name = Filter {
            labels: None,
            fields: Some(crate::selector::FieldSelector::parse("metadata.name=c7").unwrap()),
        };
        let t = Instant::now();
        let mut lists = 0u64;
        while t.elapsed() < Duration::from_millis(1500) {
            for f in [&Filter::default(), &by_label, &by_name] {
                let (rv, items) = s.list(CONFIGMAP, Some("default"), f);
                lists += 1;
                if let Some(newer) = items.iter().find(|o| o.rv > rv) {
                    stop.store(true, Relaxed);
                    panic!(
                        "after {lists} lists: a list at version {rv} holds {} at version {}",
                        newer.meta.name, newer.rv
                    );
                }
            }
        }
        stop.store(true, Relaxed);
        writer.join().unwrap();
    }

    /// A replace whose body leaves out the name and namespace (the URL
    /// has them) replaces that object: it is still in its namespace's
    /// list, under its name. One that names another object is refused.
    #[test]
    fn a_replace_keeps_the_objects_identity() {
        let s = Arc::new(Store::new());
        let made = s
            .create(
                CONFIGMAP,
                "default",
                json!({"metadata": {"name": "c"}, "data": {"k": "1"}}),
            )
            .unwrap();
        let put =
            |body: Value| rt().block_on(s.update_as(CONFIGMAP, "default", "c", body, false, None));
        let o = put(json!({"metadata": {}, "data": {"k": "2"}})).unwrap();
        assert_eq!(
            (o.meta.name.as_str(), o.meta.namespace.as_str()),
            ("c", "default")
        );
        let o = put(json!({"data": {"k": "3"}})).unwrap();
        assert!(o.rv > made.rv);
        let v: Value = serde_json::from_slice(&o.json()).unwrap();
        assert_eq!(v["metadata"]["namespace"], "default");
        assert_eq!(
            v["metadata"]["uid"],
            serde_json::from_slice::<Value>(&made.json()).unwrap()["metadata"]["uid"]
        );
        let (_, items) = s.list(CONFIGMAP, Some("default"), &Filter::default());
        assert_eq!(items.len(), 1, "the replaced object left its namespace");
        assert_eq!(items[0].rv, o.rv);
        for other in [
            json!({"metadata": {"name": "d"}}),
            json!({"metadata": {"name": "c", "namespace": "kube-system"}}),
        ] {
            assert_eq!(put(other).unwrap_err().code, 400);
        }
        // Leases go the same way.
        s.create(
            LEASE,
            "kube-node-lease",
            json!({"metadata": {"name": "n1"}, "spec": {"holderIdentity": "n1"}}),
        )
        .unwrap();
        let l = s
            .update(
                LEASE,
                "kube-node-lease",
                "n1",
                json!({"spec": {"holderIdentity": "n1"}}),
                false,
            )
            .unwrap();
        assert_eq!(l.meta.namespace, "kube-node-lease");
        let (_, items) = s.list(LEASE, Some("kube-node-lease"), &Filter::default());
        assert_eq!(items.len(), 1);
    }

    /// A replace or a delete that pins no version cannot conflict: it is
    /// the store's to retry against whoever got in first, as the
    /// apiserver does, however many writers there are.
    #[test]
    fn an_unconditional_write_is_not_refused() {
        let s = Arc::new(Store::new());
        s.create(
            CONFIGMAP,
            "default",
            json!({"metadata": {"name": "c"}, "data": {"k": "0"}}),
        )
        .unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()
            .unwrap();
        let refused = Arc::new(AtomicU64::new(0));
        let done = rt.block_on(async {
            let mut tasks = Vec::new();
            for t in 0..64u64 {
                let (s, refused) = (s.clone(), refused.clone());
                tasks.push(tokio::spawn(async move {
                    for i in 0..60u64 {
                        let body = json!({"data": {"k": format!("{t}-{i}")}});
                        if s.update_as(CONFIGMAP, "default", "c", body, false, None)
                            .await
                            .is_err()
                        {
                            refused.fetch_add(1, Relaxed);
                        }
                    }
                }));
            }
            let mut n = 0;
            for t in tasks {
                t.await.unwrap();
                n += 1;
            }
            n
        });
        assert_eq!(done, 64);
        assert_eq!(
            refused.load(Relaxed),
            0,
            "of {} unconditional replaces",
            64 * 60
        );
    }

    /// A Go client's object carries a creation time of zero, not none
    /// (a kubelet's Node, its Lease, its Events): that is "not set", and
    /// the object is created now, not in 1970.
    #[test]
    fn a_zero_creation_time_is_not_a_creation_time() {
        let s = Store::new();
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        for (i, zero) in [
            Some(meta::Time {
                seconds: Some(0),
                nanos: Some(0),
            }),
            Some(meta::Time::default()),
            None,
        ]
        .into_iter()
        .enumerate()
        {
            let pod = core::Pod {
                metadata: Some(meta::ObjectMeta {
                    name: Some(format!("p{i}")),
                    creation_timestamp: zero,
                    ..Default::default()
                }),
                spec: Some(core::PodSpec::default()),
                ..Default::default()
            };
            let o = rt()
                .block_on(s.create_proto(POD, "default", &pod.encode_to_vec()))
                .unwrap();
            let back = core::Pod::decode(&o.proto().unwrap()[..]).unwrap();
            let at = back
                .metadata
                .unwrap()
                .creation_timestamp
                .unwrap()
                .seconds
                .unwrap_or(0);
            assert!((at - now).abs() < 60, "p{i} created at {at}");
        }
        // The same through JSON, as a Lease or an Event arrives.
        let l = s
            .create(LEASE, "kube-node-lease", json!({"metadata": {"name": "n1", "creationTimestamp": "1970-01-01T00:00:00Z"}, "spec": {}}))
            .unwrap();
        let v: Value = serde_json::from_slice(&l.json()).unwrap();
        assert!(
            v["metadata"]["creationTimestamp"]
                .as_str()
                .unwrap()
                .starts_with("20"),
            "{v}"
        );
        // A real one, the north door's, is kept.
        let c = s
            .create(
                CONFIGMAP,
                "default",
                json!({"metadata": {"name": "c", "creationTimestamp": "2024-05-06T07:08:09Z"}}),
            )
            .unwrap();
        let v: Value = serde_json::from_slice(&c.json()).unwrap();
        assert_eq!(v["metadata"]["creationTimestamp"], "2024-05-06T07:08:09Z");
    }

    #[test]
    fn lease_fast_path() {
        let s = Store::new();
        let l = s
            .create(
                LEASE,
                "kube-node-lease",
                json!({"metadata": {"name": "n1"}, "spec": {"renewTime": "2026-10-24T00:00:00Z"}}),
            )
            .unwrap();
        let body = String::from_utf8(l.json().to_vec())
            .unwrap()
            .replace("00:00:00.000000Z", "00:00:10.000000Z");
        let l2 = s
            .renew_lease("kube-node-lease", "n1", body.as_bytes())
            .unwrap()
            .unwrap();
        assert!(l2.rv > l.rv);
        let v: Value = serde_json::from_slice(&l2.json()).unwrap();
        assert_eq!(v["metadata"]["resourceVersion"], l2.rv.to_string());
        assert_eq!(v["spec"]["renewTime"], "2026-10-24T00:00:10.000000Z");
        assert_eq!(
            s.renew_lease("kube-node-lease", "n1", body.as_bytes())
                .unwrap()
                .unwrap_err()
                .code,
            409
        );
        assert!(s
            .renew_lease("kube-node-lease", "n1", br#"{"spec":{}}"#)
            .is_none());
        assert_eq!(s.count(LEASE), 1);
    }

    /// A Lease PUT as the API takes it: the renewal path, and the general
    /// one for what that leaves.
    async fn put_lease(s: &Store, name: &str, v: &Value, who: &str) -> Result<Arc<Obj>, ApiError> {
        let who: Writer = Some(Arc::from(who));
        let body = serde_json::to_vec(v).unwrap();
        match s.renew_lease_as("default", name, &body, who.clone()) {
            Some(r) => r,
            None => {
                s.update_as(LEASE, "default", name, v.clone(), false, who)
                    .await
            }
        }
    }

    fn held_lease(name: &str, holder: &str) -> Value {
        json!({"metadata": {"name": name}, "spec": {"holderIdentity": holder, "leaseDurationSeconds": 15,
            "leaseTransitions": 0, "acquireTime": "2026-10-25T00:00:00.000000Z", "renewTime": "2026-10-25T00:00:00.000000Z"}})
    }

    /// `v` with `holder` in it, as leader election writes a takeover.
    fn taken_over(o: &Obj, holder: &str) -> Value {
        let mut v: Value = serde_json::from_slice(&o.json()).unwrap();
        v["spec"]["holderIdentity"] = json!(holder);
        v["spec"]["leaseTransitions"] =
            json!(v["spec"]["leaseTransitions"].as_i64().unwrap_or(0) + 1);
        v["spec"]["acquireTime"] = json!("2026-10-25T00:01:00.000000Z");
        v["spec"]["renewTime"] = json!("2026-10-25T00:01:00.000000Z");
        v
    }

    /// Only a renewal is soft. Whatever else a write changes in a Lease
    /// (who holds it above all: leader election is a Lease changing
    /// hands) is there after a restart, and after a failover, which
    /// rebuilds the map the same way.
    #[test]
    fn a_lease_that_changed_hands_stays_so() {
        let dir = std::env::temp_dir().join(format!("karavel-lease-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let opts = || StoreOpts {
            capacity: 4096,
            arena_chunk_bytes: 1 << 22,
            arena_chunks: 16,
            ring_capacity: 1 << 10,
            data_dir: Some(dir.clone()),
            fsync: false,
            ..StoreOpts::default()
        };
        let rt = rt();
        let s = Store::with_opts(opts());
        let who = |n: &str| -> Writer { Some(Arc::from(n)) };
        for n in ["put", "patch", "released", "label", "no-uid"] {
            rt.block_on(s.create_as(LEASE, "default", held_lease(n, "a"), who("a")))
                .unwrap();
        }
        let get = |s: &Store, n: &str| s.get(LEASE, "default", n).unwrap();
        let json = |o: &Obj| -> Value { serde_json::from_slice(&o.json()).unwrap() };

        let took = rt
            .block_on(put_lease(&s, "put", &taken_over(&get(&s, "put"), "b"), "b"))
            .unwrap();
        // A renewal of b's, lost like any other.
        let mut renewed = json(&took);
        renewed["spec"]["renewTime"] = json!("2026-10-25T00:02:00.000000Z");
        rt.block_on(put_lease(&s, "put", &renewed, "b")).unwrap();
        rt.block_on(s.patch(
            LEASE,
            "default",
            "patch",
            "application/merge-patch+json",
            br#"{"spec":{"holderIdentity":"b","leaseTransitions":1}}"#,
            false,
        ))
        .unwrap();
        // What client-go writes on ReleaseOnCancel.
        let mut v = json(&get(&s, "released"));
        v["spec"]["holderIdentity"] = json!("");
        v["spec"]["leaseDurationSeconds"] = json!(1);
        rt.block_on(put_lease(&s, "released", &v, "a")).unwrap();
        let mut v = json(&get(&s, "label"));
        v["metadata"]["labels"] = json!({"k": "v"});
        let o = rt.block_on(put_lease(&s, "label", &v, "a")).unwrap();
        assert_eq!(
            o.meta.labels.get("k").map(String::as_str),
            Some("v"),
            "a selector sees the label"
        );
        // A client that leaves the uid out does not take it away.
        let uid = json(&get(&s, "no-uid"))["metadata"]["uid"].clone();
        for holder in ["a", "b"] {
            let rv = get(&s, "no-uid").rv.to_string();
            let mut v = held_lease("no-uid", holder);
            v["metadata"]["resourceVersion"] = json!(rv);
            rt.block_on(put_lease(&s, "no-uid", &v, holder)).unwrap();
        }
        drop(s);

        let s = Store::with_opts(opts());
        let o = get(&s, "put");
        let v = json(&o);
        assert_eq!(v["spec"]["holderIdentity"], "b");
        assert_eq!(v["spec"]["leaseTransitions"], 1);
        assert_eq!(v["spec"]["acquireTime"], "2026-10-25T00:01:00.000000Z");
        assert_eq!(v["spec"]["renewTime"], "2026-10-25T00:01:00.000000Z");
        assert_eq!(o.writer.as_deref(), Some("b"), "and its watch goes to b");
        assert_eq!(json(&get(&s, "patch"))["spec"]["holderIdentity"], "b");
        let v = json(&get(&s, "released"));
        assert_eq!(v["spec"]["holderIdentity"].as_str().unwrap_or(""), "");
        assert_eq!(v["spec"]["leaseDurationSeconds"], 1);
        assert_eq!(json(&get(&s, "label"))["metadata"]["labels"]["k"], "v");
        let v = json(&get(&s, "no-uid"));
        assert_eq!(v["spec"]["holderIdentity"], "b");
        assert_eq!(v["metadata"]["uid"], uid);
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Renewals are what the log is spared (§4), however the client
    /// writes its JSON and whichever path takes them.
    #[test]
    fn a_lease_renewal_is_not_logged() {
        let s = Store::new();
        let rt = rt();
        let mut o = rt
            .block_on(s.create_as(LEASE, "default", held_lease("l", "a"), None))
            .unwrap();
        let logged = s.current_rv();
        let uid = serde_json::from_slice::<Value>(&o.json()).unwrap()["metadata"]["uid"]
            .as_str()
            .unwrap()
            .to_string();
        for i in 0..50 {
            // client-go's field order, which is not the store's.
            let body = format!(
                r#"{{"kind":"Lease","apiVersion":"coordination.k8s.io/v1","metadata":{{"name":"l","namespace":"default","uid":"{uid}","resourceVersion":"{}"}},"spec":{{"holderIdentity":"a","leaseDurationSeconds":15,"acquireTime":"2026-10-25T00:00:00.000000Z","renewTime":"2026-10-25T00:00:{i:02}.000000Z","leaseTransitions":0}}}}"#,
                o.rv
            );
            o = s
                .renew_lease("default", "l", body.as_bytes())
                .expect("a renewal takes the short path")
                .unwrap();
            let v: Value = serde_json::from_slice(&o.json()).unwrap();
            assert_eq!(v["metadata"]["resourceVersion"], o.rv.to_string());
            assert_eq!(
                v["spec"]["renewTime"],
                format!("2026-10-25T00:00:{i:02}.000000Z")
            );
        }
        for i in 0..50 {
            let mut v: Value = serde_json::from_slice(&o.json()).unwrap();
            v["spec"]["renewTime"] = json!(format!("2026-10-25T00:01:{i:02}.000000Z"));
            // What a renewal through the apiserver looks like.
            v["metadata"]["managedFields"] = json!([{"manager": "a", "operation": "Update",
                "apiVersion": "coordination.k8s.io/v1", "fieldsType": "FieldsV1",
                "time": format!("2026-10-25T00:01:{i:02}Z"), "fieldsV1": {"f:spec": {"f:renewTime": {}}}}]);
            o = rt
                .block_on(s.update_as(LEASE, "default", "l", v, false, None))
                .unwrap();
        }
        assert_eq!(s.current_rv(), logged, "a hundred renewals, no log entry");
        rt.block_on(put_lease(&s, "l", &taken_over(&o, "b"), "b"))
            .unwrap();
        assert_eq!(s.current_rv(), logged + 1, "a takeover, one");
    }

    /// Of the writers that saw a Lease at one version, one gets it: the
    /// holder's renewal is in memory while a rival's takeover is on its
    /// way through the log, and both being told they have it is two
    /// leaders.
    #[test]
    fn a_lease_has_one_taker_at_a_version() {
        let s = Arc::new(Store::new());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut o = s
                .create_as(LEASE, "default", held_lease("l", "w0"), None)
                .await
                .unwrap();
            for round in 0..200 {
                let holder = serde_json::from_slice::<Value>(&o.json()).unwrap()["spec"]
                    ["holderIdentity"]
                    .as_str()
                    .unwrap()
                    .to_string();
                let mut tasks = Vec::new();
                for w in 0..6 {
                    let (s, me) = (s.clone(), format!("w{w}"));
                    let v = if me == holder {
                        let mut v: Value = serde_json::from_slice(&o.json()).unwrap();
                        v["spec"]["renewTime"] = json!(format!(
                            "2026-10-25T01:{:02}:{:02}.000000Z",
                            round / 60,
                            round % 60
                        ));
                        v
                    } else {
                        taken_over(&o, &me)
                    };
                    tasks.push(tokio::spawn(async move {
                        put_lease(&s, "l", &v, &me).await.map(|o| (me, o))
                    }));
                }
                let mut won = Vec::new();
                for t in tasks {
                    match t.await.unwrap() {
                        Ok(w) => won.push(w),
                        Err(e) => assert_eq!(e.code, 409),
                    }
                }
                assert_eq!(won.len(), 1, "round {round}");
                o = s.get(LEASE, "default", "l").unwrap();
                assert_eq!(o.rv, won[0].1.rv);
                let v: Value = serde_json::from_slice(&o.json()).unwrap();
                assert_eq!(v["spec"]["holderIdentity"], won[0].0);
            }
        });
    }

    /// A client that goes away while its takeover is being logged leaves
    /// the Lease as the log has it, and writable.
    #[test]
    fn a_lease_takeover_outlives_its_request() {
        let s = Store::new();
        let rt = rt();
        rt.block_on(async {
            let mut o = s
                .create_as(LEASE, "default", held_lease("l", "a"), None)
                .await
                .unwrap();
            for i in 0..100 {
                let holder = format!("h{i}");
                let v = taken_over(&o, &holder);
                let mut put = Box::pin(put_lease(&s, "l", &v, &holder));
                // One poll hands it to the log; then the connection drops.
                let _ = futures_util::poll!(put.as_mut());
                drop(put);
                // An unconditional write waits for it rather than failing.
                o = s
                    .patch(
                        LEASE,
                        "default",
                        "l",
                        "application/merge-patch+json",
                        br#"{"spec":{"leaseDurationSeconds":15}}"#,
                        false,
                    )
                    .await
                    .unwrap();
                let v: Value = serde_json::from_slice(&o.json()).unwrap();
                assert_eq!(v["spec"]["holderIdentity"], holder);
                let e = s.reader.entry(&Store::key(LEASE, "default", "l")).unwrap();
                let b = s.reader.copy(&e).unwrap();
                let v = proto::decode_object("coordination.k8s.io/v1", "Lease", &b).unwrap();
                assert_eq!(v["spec"]["holderIdentity"], holder);
            }
        });
    }

    /// What the log holds of a Lease, decoded.
    fn logged_lease(s: &Store, name: &str) -> Option<Value> {
        let b = {
            let _g = s.reader.pin();
            let e = s.reader.entry(&Store::key(LEASE, "default", name))?;
            s.reader.copy(&e)?
        };
        Some(proto::decode_object("coordination.k8s.io/v1", "Lease", &b).unwrap())
    }

    /// A delete or a create whose client goes away is finished all the
    /// same, and a Lease deleted and created again at once is there.
    #[test]
    fn a_lease_in_the_log_is_in_the_map() {
        let s = Store::new();
        let rt = rt();
        rt.block_on(async {
            let create = || s.create_as(LEASE, "default", held_lease("l", "a"), None);
            {
                let mut f = Box::pin(create());
                let _ = futures_util::poll!(f.as_mut());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(s.lease_get("default", "l").is_some(), "created");
            {
                let mut f = Box::pin(s.delete(LEASE, "default", "l", None));
                let _ = futures_util::poll!(f.as_mut());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(logged_lease(&s, "l").is_none());
            create().await.unwrap();
            for _ in 0..200 {
                // The create is asked for before the delete is answered,
                // and answered first.
                let del = s.delete(LEASE, "default", "l", None);
                let again = async {
                    tokio::task::yield_now().await;
                    while let Err(e) = create().await {
                        assert_eq!(e.code, 409);
                        tokio::task::yield_now().await;
                    }
                };
                let (_, d) = futures_util::future::join(again, del).await;
                d.unwrap();
                assert!(logged_lease(&s, "l").is_some());
                assert!(s.lease_get("default", "l").is_some(), "created again");
            }
        });
    }

    /// A patch does not take a Lease's name from it, or give it another:
    /// it is logged under the name it is asked for by, and comes back
    /// under the one it has.
    #[test]
    fn a_patched_lease_keeps_its_name() {
        let s = Store::new();
        rt().block_on(async {
            for (name, patch) in [
                ("gone", json!({"metadata": null})),
                (
                    "other",
                    json!({"metadata": {"name": "x", "namespace": "y", "labels": {"a": "b"}}}),
                ),
            ] {
                s.create_as(LEASE, "default", held_lease(name, "a"), None)
                    .await
                    .unwrap();
                let merge = "application/merge-patch+json";
                let take = json!({"spec": {"holderIdentity": "b"}});
                for p in [patch, take] {
                    s.patch(
                        LEASE,
                        "default",
                        name,
                        merge,
                        p.to_string().as_bytes(),
                        false,
                    )
                    .await
                    .unwrap_or_else(|e| panic!("{name}: {p}: {}", e.message));
                }
                Store::reload_leases(&s.reader, &s.leases);
                let o = s.lease_get("default", name).expect(name);
                let v: Value = serde_json::from_slice(&o.json()).unwrap();
                assert_eq!(v["metadata"]["name"], name);
                assert_eq!(v["metadata"]["namespace"], "default");
                assert_eq!(v["spec"]["holderIdentity"], "b");
            }
        });
    }

    /// Nor does one patched to another's name take that one's place.
    #[test]
    fn a_lease_patched_to_a_taken_name_is_not_that_lease() {
        let s = Store::new();
        rt().block_on(async {
            for (name, holder) in [("one", "a"), ("two", "b")] {
                s.create_as(LEASE, "default", held_lease(name, holder), None)
                    .await
                    .unwrap();
            }
            let p = json!({"metadata": {"name": "two"}, "spec": {"holderIdentity": "c"}});
            let merge = "application/merge-patch+json";
            s.patch(
                LEASE,
                "default",
                "one",
                merge,
                p.to_string().as_bytes(),
                false,
            )
            .await
            .unwrap();
            Store::reload_leases(&s.reader, &s.leases);
            for (name, holder) in [("one", "c"), ("two", "b")] {
                let o = s.lease_get("default", name).expect(name);
                let v: Value = serde_json::from_slice(&o.json()).unwrap();
                assert_eq!(v["spec"]["holderIdentity"], holder, "{name}");
            }
        });
    }

    /// A renewal is kept as its client sent it, so what is taken as one
    /// must be JSON, and must not bring another uid into the next change
    /// that is logged.
    #[test]
    fn a_renewal_leaves_a_lease_whole() {
        let s = Store::new();
        rt().block_on(async {
            let o = s
                .create_as(LEASE, "default", held_lease("l", "a"), None)
                .await
                .unwrap();
            let uid = |o: &Obj| -> Value {
                serde_json::from_slice::<Value>(&o.json()).unwrap()["metadata"]["uid"].clone()
            };
            let own = uid(&o);

            let mut v: Value = serde_json::from_slice(&o.json()).unwrap();
            v["spec"]["renewTime"] = json!("2026-10-25T00:00:01.000000Z");
            let o = s
                .renew_lease("default", "l", v.to_string().as_bytes())
                .unwrap()
                .unwrap();
            let body = String::from_utf8(o.json().to_vec()).unwrap();
            let body = body.replacen("2026-10-25T00:00:01", "2027\"y", 1);
            assert!(serde_json::from_str::<Value>(&body).is_err(), "{body}");
            assert!(s.renew_lease("default", "l", body.as_bytes()).is_none());

            let o = s.lease_get("default", "l").unwrap();
            let mut v: Value = serde_json::from_slice(&o.json()).unwrap();
            v["spec"]["renewTime"] = json!("2027-01-01T00:00:00.000000Z");
            v["metadata"]["uid"] = json!("another");
            let o = match s.renew_lease("default", "l", v.to_string().as_bytes()) {
                Some(r) => r.unwrap(),
                None => put_lease(&s, "l", &v, "a").await.unwrap(),
            };
            let taken = taken_over(&o, "b");
            put_lease(&s, "l", &taken, "b").await.unwrap();
            assert_eq!(logged_lease(&s, "l").unwrap()["metadata"]["uid"], own);
        });
    }

    /// A patch whose result has no metadata to speak of is refused, and
    /// does not take the Lease's shard down with it.
    #[test]
    fn a_patch_leaves_an_object_its_metadata() {
        let s = Store::new();
        rt().block_on(async {
            s.create_as(LEASE, "default", held_lease("l", "a"), None)
                .await
                .unwrap();
            let merge = "application/merge-patch+json";
            let json = "application/json-patch+json";
            for (kind, patch) in [
                (merge, r#"{"metadata":5}"#),
                (merge, r#"{"metadata":[1]}"#),
                (json, r#"[{"op":"replace","path":"/metadata","value":"s"}]"#),
            ] {
                let r = s.patch(LEASE, "default", "l", kind, patch.as_bytes(), false);
                assert_eq!(r.await.expect_err(patch).code, 400);
            }
            let o = s.lease_get("default", "l").unwrap();
            put_lease(&s, "l", &taken_over(&o, "b"), "b").await.unwrap();
        });
    }

    /// The text of a renewal is kept with the new version written over
    /// the one it was sent with, so that has to be the Lease's own: not
    /// one in an annotation, or in metadata that a second one replaces.
    #[test]
    fn a_renewal_has_its_version_where_a_lease_has_it() {
        let s = Store::new();
        rt().block_on(async {
            let text = |o: &Obj| String::from_utf8(o.json().to_vec()).unwrap();
            type Edit = fn(&str, &Value) -> String;
            let cases: [(&str, Edit); 7] = [
                ("5", |t, _| t.into()),
                ("5", |t, v| {
                    let rv = &v["metadata"]["resourceVersion"];
                    t.replacen(
                        r#""resourceVersion":"5""#,
                        &format!(r#""resourceVersion":{rv}"#),
                        1,
                    )
                }),
                ("1\"q", |t, v| {
                    let rv = v["metadata"]["resourceVersion"].as_str().unwrap();
                    t.replacen(r#":"1\"q""#, &format!(r#":"{rv}"q""#), 1)
                }),
                ("", |_, v| {
                    let (rv, spec) = (&v["metadata"]["resourceVersion"], &v["spec"]);
                    format!(r#"{{"metadata":[{{"resourceVersion":{rv}}}],"spec":{spec}}}"#)
                }),
                ("", |_, v| {
                    let (rv, spec) = (&v["metadata"]["resourceVersion"], &v["spec"]);
                    format!(
                        r#"{{"metadata":{{"resourceVersion":{rv}}},"metadata":5,"spec":{spec}}}"#
                    )
                }),
                ("", |_, v| {
                    let (md, spec) = (&v["metadata"], &v["spec"]);
                    format!(r#"{{"metadata":{md},"metadata":{md},"spec":{spec}}}"#)
                }),
                ("", |_, v| {
                    let (rv, spec) = (&v["metadata"]["resourceVersion"], &v["spec"]);
                    format!(
                        r#"{{"metadata":{{"resourceVersion":{rv},"resourceVersion":"0"}},"spec":{spec}}}"#
                    )
                }),
            ];
            for (i, (annotation, body)) in cases.into_iter().enumerate() {
                let name = format!("l{i}");
                let mut v = held_lease(&name, "a");
                if !annotation.is_empty() {
                    v["metadata"]["annotations"] = json!({"resourceVersion": annotation});
                }
                let o = s.create_as(LEASE, "default", v, None).await.unwrap();
                let v = serde_json::from_slice(&o.json()).unwrap();
                let body = body(&text(&o), &v);
                // As the server takes a PUT: the short path, then the other.
                let r = match s.renew_lease("default", &name, body.as_bytes()) {
                    Some(r) => r,
                    None => match serde_json::from_str(&body) {
                        Ok(v) => put_lease(&s, &name, &v, "a").await,
                        Err(e) => Err(ApiError::bad_request(e.to_string())),
                    },
                };
                if i == 0 {
                    r.expect("a renewal as the Lease was read");
                }
                let now = s.lease_get("default", &name).unwrap();
                let v: Value = serde_json::from_slice(&now.json()).expect(&body);
                assert_eq!(now.meta.name, name, "{body}");
                assert_eq!(
                    v["metadata"]["resourceVersion"],
                    now.rv.to_string(),
                    "{body}"
                );
                let taken = taken_over(&now, "b");
                put_lease(&s, &name, &taken, "b").await.unwrap();
            }
        });
    }

    /// A renewal is kept as its client sent it, so it has to say of the
    /// Lease only what is so, and nothing that could not be logged with
    /// the next change or read by the apiserver.
    #[test]
    fn a_renewal_is_of_a_lease_that_can_be_logged() {
        let s = Store::new();
        rt().block_on(async {
            let bad = [
                ("/spec/renewTime", json!("banana")),
                ("/spec/renewTime", json!(5)),
                ("/spec/renewTime", json!("0")),
                ("/spec/renewTime", json!("2026-99-25T00:00:00Z")),
                ("/spec/renewTime", json!("9999-12-31T23:59:59-01:00")),
                ("/metadata/managedFields", json!(5)),
                ("/metadata/managedFields", json!([{"time": "x"}])),
            ];
            let wrong = [
                ("/metadata/name", json!(5)),
                ("/metadata/namespace", json!([])),
                ("/metadata/uid", Value::Null),
                ("/kind", json!("Pod")),
                ("/apiVersion", json!("v1")),
                ("/status", json!({"a": 1})),
                ("/spec/leaseTransitions", json!("0")),
                ("/spec/x", json!({"a": 1})),
                ("/spec/renewTime", json!("2026-10-25T00:00:07Z")),
                (
                    "/metadata/labels",
                    json!({"spec": {"renewTime": "2026-10-25T00:00:07.000000Z"}}),
                ),
            ];
            let cases = bad
                .iter()
                .map(|c| (c, 400))
                .chain(wrong.iter().map(|c| (c, 200)));
            // As the first renewal of the Lease, and as a later one.
            let cases = cases.flat_map(|c| [(c, false), (c, true)]);
            for (i, (((at, value), code), renewed)) in cases.enumerate() {
                let name = format!("l{i}");
                let v = held_lease(&name, "a");
                let mut o = s.create_as(LEASE, "default", v, None).await.unwrap();
                if renewed {
                    let body = String::from_utf8(o.json().to_vec()).unwrap();
                    let at = body.find("renewTime").unwrap();
                    let body = body[..at].to_string() + &body[at..].replace("00:00:00", "00:00:09");
                    let r = s.renew_lease("default", &name, body.as_bytes());
                    o = r.unwrap().unwrap();
                }
                let is: Value = serde_json::from_slice(&o.json()).unwrap();
                let mut v = is.clone();
                let (of, field) = at.rsplit_once('/').unwrap();
                v.pointer_mut(of).unwrap()[field] = value.clone();
                let merge = "application/merge-patch+json";
                let patch = json!({field: value});
                let patch = match of.strip_prefix('/') {
                    Some(of) => json!({of: patch}),
                    None => patch,
                };
                let put = put_lease(&s, &name, &v, "a").await;
                assert_eq!(put.map_or_else(|e| e.code, |_| 200), code, "{at} {value}");
                if code == 400 {
                    let patch = serde_json::to_vec(&patch).unwrap();
                    let r = s.patch(LEASE, "default", &name, merge, &patch, false).await;
                    assert_eq!(r.expect_err("by patch").code, 400, "{at} {value}");
                }
                let now = s.lease_get("default", &name).unwrap();
                let v: Value = serde_json::from_slice(&now.json()).unwrap();
                for at in ["/kind", "/apiVersion", "/metadata/name", "/metadata/uid"] {
                    assert_eq!(v.pointer(at), is.pointer(at), "{at}");
                }
                let raw = s.raw_get(LEASE, "default", &name).unwrap().bytes;
                let raw = proto::decode_object("coordination.k8s.io/v1", "Lease", &raw).unwrap();
                for at in ["/metadata/labels", "/spec"] {
                    assert_eq!(v.pointer(at), raw.pointer(at), "{at} {value}");
                }
                let logged = logged_lease(&s, &name).unwrap();
                assert_eq!(v["metadata"]["labels"], logged["metadata"]["labels"]);
                let takeover = br#"{"spec":{"holderIdentity":"b"}}"#;
                s.patch(LEASE, "default", &name, merge, takeover, false)
                    .await
                    .unwrap();
            }
        });
    }

    /// A change whose fate is not known may be in the log: the Lease is
    /// not its old holder's to renew. One that surely isn't there leaves
    /// the Lease as it was.
    #[test]
    fn a_change_that_may_be_logged_keeps_the_lease() {
        let s = Store::new();
        rt().block_on(async {
            let key = Store::key(LEASE, "default", "l");
            let v = held_lease("l", "a");
            let old = s.create_as(LEASE, "default", v, None).await.unwrap();
            for (why, stays) in [("no leader", true), (OUTCOME_UNKNOWN, false)] {
                let (reply, logged) = oneshot::channel();
                old.logging.store(true, Relaxed);
                reply.send(Err(ApplyError::Unavailable(why))).unwrap();
                let (gone, map) = (Some(old.clone()), old.rv);
                let r = s.lease_finish(&key, logged, map, gone, EventType::Modified, |_| {
                    unreachable!("not made")
                });
                assert_eq!(r.await.expect_err(why).code, 503);
                assert_eq!(!old.logging.load(Relaxed), stays, "{why}");
            }
            // The etcd door says which of the two it was.
            old.logging.store(false, Relaxed);
            s.leading.store(false, SeqCst);
            let r = s.raw_delete(LEASE, "default", "l", None).await;
            assert_eq!(r, Err(ApplyError::Unavailable("no leader")));
        });
    }

    /// What a write makes of a Lease is worked out with its shard free:
    /// a big patch takes its time, and others are in that shard.
    #[test]
    fn a_lease_write_holds_no_lock_as_it_works() {
        let s = Store::new();
        rt().block_on(async {
            let v = held_lease("l", "a");
            s.create_as(LEASE, "default", v, None).await.unwrap();
            let tries = AtomicU64::new(0);
            let write = s.lease_modify("default", "l", None, None, |mut v| {
                // Another write gets in between, once.
                if tries.fetch_add(1, Relaxed) == 0 {
                    let shard = s.leases.shard("default/l").try_lock();
                    drop(shard.expect("the shard is locked"));
                    let o = s.lease_get("default", "l").unwrap();
                    s.renew_lease("default", "l", &o.json()).unwrap().unwrap();
                }
                v["spec"]["holderIdentity"] = json!("b");
                Ok(v)
            });
            let o = write.await.unwrap();
            assert_eq!(tries.load(Relaxed), 2);
            let v: Value = serde_json::from_slice(&o.json()).unwrap();
            assert_eq!(v["spec"]["holderIdentity"], "b");
        });
    }
    /// A writer whose copy is stale is sent the Lease as it is, never as
    /// it was before an event that it has.
    #[test]
    fn a_conflict_sends_no_older_lease() {
        let s = Store::new();
        let who: Writer = Some(Arc::from("w"));
        let v = held_lease("l", "a");
        rt().block_on(s.create_as(LEASE, "default", v.clone(), who.clone()))
            .unwrap();
        let watch = || s.lease_watch_from(None, &Filter::default(), None, who.clone());
        let mut stale = v;
        stale["metadata"]["resourceVersion"] = json!("1");
        let done = AtomicBool::new(false);
        std::thread::scope(|t| {
            t.spawn(|| {
                while !done.load(Relaxed) {
                    let (v, who) = (stale.clone(), who.clone());
                    let r = rt().block_on(s.update_as(LEASE, "default", "l", v, false, who));
                    assert_eq!(r.unwrap_err().code, 409);
                }
            });
            let mut rx = watch().unwrap().1;
            let mut last = 0;
            for _ in 0..40_000 {
                let o = s.lease_get("default", "l").unwrap();
                let r = s.renew_lease_as("default", "l", &o.json(), who.clone());
                r.unwrap().unwrap();
                let WatchRx::Queue(q) = &mut rx else {
                    panic!("not a queue")
                };
                while let Ok(e) = q.try_recv() {
                    if e.rv < last {
                        done.store(true, Relaxed);
                        panic!("{} after {last}", e.rv);
                    }
                    last = e.rv;
                }
                if q.is_closed() {
                    rx = watch().unwrap().1;
                }
            }
            done.store(true, Relaxed);
        });
    }

    /// A big Lease is decoded with its shard free.
    #[test]
    fn a_big_lease_is_not_decoded_under_the_lock() {
        let s = Store::new();
        let mut v = held_lease("l", "a");
        v["metadata"]["annotations"] = json!({"a": "a".repeat(LEASE_IN_PLACE)});
        rt().block_on(async {
            let o = s.create_as(LEASE, "default", v, None).await.unwrap();
            let mut v: Value = serde_json::from_slice(&o.json()).unwrap();
            v["spec"]["renewTime"] = json!("2026-10-25T00:00:10.000000Z");
            let body = format!(" {v}");
            assert!(s.renew_lease("default", "l", body.as_bytes()).is_none());
            s.update(LEASE, "default", "l", v, false).unwrap();
        });
    }

    /// Whatever a patch does to the metadata, the object is the one that
    /// was patched: its key says so, and a list goes by its own word.
    #[test]
    fn a_patched_object_keeps_its_name() {
        let s = Store::new();
        let (merge, json) = (
            "application/merge-patch+json",
            "application/json-patch+json",
        );
        rt().block_on(async {
            for (k, ns) in [(CONFIGMAP, "default"), (NODE, ""), (LEASE, "default")] {
                let v = json!({"metadata": {"name": "o", "labels": {"a": "b"}}});
                let o = s.create_as(k, ns, v, None).await.unwrap();
                let is: Value = serde_json::from_slice(&o.json()).unwrap();
                let mut v = is.clone();
                v["metadata"]["namespace"] = json!(5);
                let o = s.update_as(k, ns, "o", v, false, None).await.unwrap();
                assert_eq!(o.meta.namespace, ns);
                for (kind, patch) in [
                    (merge, r#"{"metadata":null}"#),
                    (merge, r#"{"metadata":{"name":"p","namespace":"q"}}"#),
                    (json, r#"[{"op":"remove","path":"/metadata"}]"#),
                    (json, r#"[{"op":"replace","path":"/metadata","value":{}}]"#),
                    (json, r#"[{"op":"replace","path":"","value":{}}]"#),
                ] {
                    s.patch(k, ns, "o", kind, patch.as_bytes(), false)
                        .await
                        .expect(patch);
                    let of = (!ns.is_empty()).then_some(ns);
                    let (_, all) = s.list(k, of, &Filter::default());
                    let v: Value = serde_json::from_slice(&all[0].json()).unwrap();
                    for f in ["name", "namespace", "uid", "creationTimestamp"] {
                        assert_eq!(v["metadata"][f], is["metadata"][f], "{f}: {patch}");
                    }
                }
            }
        });
    }

    /// JSON inside a protobuf message is read from its own start, so an
    /// object can nest deeper than it may. It is refused as it comes, and
    /// one that is there all the same is not taken for what it isn't.
    #[test]
    fn a_protobuf_object_nests_no_deeper_than_json() {
        let s = Store::new();
        let deep = (0..125).fold(json!([]), |v, _| json!([v]));
        let object = |kind: &str| {
            let meta = json!({"name": "o", "finalizers": ["a/b"],
                "managedFields": [{"manager": "m", "fieldsV1": deep}]});
            let v =
                json!({"metadata": meta, "spec": {"containers": [{"name": "c", "image": "i"}]}});
            proto::encode("v1", kind, &v).unwrap()
        };
        rt().block_on(async {
            let pod = object("Pod");
            let r = s.create_proto(POD, "default", &pod).await;
            assert_eq!(r.expect_err("a Pod").code, 400);
            let map = object("ConfigMap");
            let v = proto::decode_object("v1", "ConfigMap", &map).unwrap();
            let r = s.create_as(CONFIGMAP, "default", v, None).await;
            assert_eq!(r.expect_err("a ConfigMap").code, 400);
            // The apiserver's own, which it has looked at.
            let put = s.raw_put(CONFIGMAP, "default", "o", map.into(), Some(0));
            put.await.unwrap();
            let r = s.delete(CONFIGMAP, "default", "o", None).await;
            assert_eq!(r.expect_err("it has a finalizer").code, 500);
            assert!(s.get(CONFIGMAP, "default", "o").is_some());
        });
    }

    /// A JSON patch can copy a part of an object into itself, over and
    /// over. What it makes has to be an object that can be read again.
    #[test]
    fn a_json_patch_makes_nothing_too_deep_or_too_big() {
        let s = Store::new();
        let json = "application/json-patch+json";
        let deep = |n: usize| (0..n).fold(json!([]), |v, _| json!([v]));
        rt().block_on(async {
            for (k, name) in [(CONFIGMAP, "c"), (LEASE, "l")] {
                let v = if k == LEASE {
                    held_lease(name, "a")
                } else {
                    json!({"metadata": {"name": name}})
                };
                s.create_as(k, "default", v, None).await.unwrap();
                let patch = |ops: Value| {
                    let ops = serde_json::to_vec(&ops).unwrap();
                    let s = &s;
                    async move { s.patch(k, "default", name, json, &ops, false).await }
                };
                // One that fails after a move that can't be undone in place.
                let ops = json!([
                    {"op": "move", "from": "/metadata/name", "path": "/metadata"},
                    {"op": "remove", "path": "/nope"}
                ]);
                assert_eq!(patch(ops).await.expect_err("fails").code, 400);
                // Twice as deep each time.
                let mut ops = vec![json!({"op": "add", "path": "/junk", "value": []})];
                for i in 0..8 {
                    let path = format!("/junk{}/-", "/0".repeat((1 << i) - 1));
                    ops.push(json!({"op": "copy", "from": "/junk", "path": path}));
                }
                assert_eq!(patch(json!(ops)).await.expect_err("depth").code, 400);
                // Twice as big each time.
                let mut ops =
                    vec![json!({"op": "add", "path": "/junk", "value": {"a": "x".repeat(99)}})];
                for i in 0..16 {
                    ops.push(json!({"op": "copy", "from": "/junk", "path": format!("/junk/{i}")}));
                }
                assert_eq!(patch(json!(ops)).await.expect_err("size").code, 400);
                // Deeper with every patch, as far as it goes.
                for n in 0..10 {
                    let path = match n {
                        0 => String::from("/junk"),
                        n => format!("/junk{}/-", "/0".repeat(40 * n - 1)),
                    };
                    let op = json!([{"op": "add", "path": path, "value": deep(39)}]);
                    if let Err(e) = patch(op).await {
                        assert_eq!(e.code, 400);
                        break;
                    }
                    let op =
                        json!([{"op": "add", "path": "/metadata/labels", "value": {"a": "b"}}]);
                    patch(op).await.unwrap();
                }
                // Other kinds drop a field that isn't theirs as they are stored.
                let o = s.get(k, "default", name).unwrap();
                serde_json::from_slice::<Value>(&o.json()).unwrap();
            }
            let o = s.lease_get("default", "l").unwrap();
            let o = put_lease(&s, "l", &taken_over(&o, "b"), "b").await.unwrap();
            // The managed fields have JSON of their own inside, which is read
            // from its own start as the apiserver sends it.
            let mut v: Value = serde_json::from_slice(&o.json()).unwrap();
            v["metadata"]["managedFields"] = json!([{"manager": "m", "fieldsV1": deep(125)}]);
            let bytes = proto::encode("coordination.k8s.io/v1", "Lease", &v).unwrap();
            let r = s
                .raw_put(LEASE, "default", "l", bytes.into(), Some(o.rv))
                .await;
            assert!(r.is_err());
            let o = s.lease_get("default", "l").unwrap();
            put_lease(&s, "l", &taken_over(&o, "c"), "c").await.unwrap();
        });
    }

    /// The seam's delete names the version it deletes: a Lease taken over
    /// while the delete was on its way is another version, and stays.
    #[test]
    fn a_conditional_delete_spares_a_lease_taken_over() {
        let s = Store::new();
        rt().block_on(async {
            let o = s
                .create_as(LEASE, "default", held_lease("l", "a"), None)
                .await
                .unwrap();
            let v = taken_over(&o, "b");
            let mut take = Box::pin(put_lease(&s, "l", &v, "b"));
            // b's takeover is at the log when the delete comes.
            assert!(futures_util::poll!(take.as_mut()).is_pending());
            let (took, gone) =
                futures_util::future::join(take, s.raw_delete(LEASE, "default", "l", Some(o.rv)))
                    .await;
            took.unwrap();
            assert!(
                matches!(gone, Err(ApplyError::Conflict { .. })),
                "deleted at a version that was gone: {gone:?}"
            );
            assert_eq!(
                logged_lease(&s, "l").unwrap()["spec"]["holderIdentity"],
                "b"
            );
        });
    }

    /// A leader that could not reach the others for a second rebuilds its
    /// map, in the same term if nobody else was elected. A change checked
    /// against the map before that, and still queued, must not be logged:
    /// the new map would not learn of it.
    #[test]
    fn a_rebuilt_map_gets_no_changes_from_the_old_one() {
        let dir = std::env::temp_dir().join(format!("karavel-rebuilt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let listen = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listen.local_addr().unwrap().to_string();
        drop(listen);
        let s = Store::with_opts(StoreOpts {
            capacity: 4096,
            arena_chunk_bytes: 1 << 22,
            arena_chunks: 16,
            ring_capacity: 1 << 10,
            data_dir: Some(dir.clone()),
            fsync: false,
            repl: Some(Replica {
                id: 1,
                listen: addr.clone(),
                peers: BTreeMap::from([(1, addr)]),
                keep_entries: None,
                check_ms: None,
                join: false,
                tls: None,
            }),
            ..StoreOpts::default()
        });
        let t0 = Instant::now();
        while !s.leading() {
            assert!(t0.elapsed() < Duration::from_secs(20), "no leader");
            std::thread::sleep(Duration::from_millis(5));
        }
        rt().block_on(async {
            for n in ["take", "delete"] {
                s.create_as(LEASE, "default", held_lease(n, "a"), None)
                    .await
                    .unwrap();
            }
            let v = taken_over(&s.lease_get("default", "take").unwrap(), "b");
            // What the leadership thread does first. From here on the map
            // is the old one.
            let old = s.leases.rv.load(Relaxed);
            s.leases.retire_map(old >> LEASE_TERM_SHIFT);
            let take = put_lease(&s, "take", &v, "b").await;
            let delete = s.delete(LEASE, "default", "delete", None).await;
            for r in [take, delete] {
                assert_eq!(r.expect_err("from the old map").code, 503);
            }
            let create = Op::Put {
                key: Store::key(LEASE, "default", "create"),
                expected_rv: Some(0),
                bytes: Store::to_bytes(&KINDS[LEASE], &held_lease("create", "b")).unwrap(),
            };
            let create = s.enqueue(create, Some(old)).unwrap().await.unwrap();
            assert!(matches!(create, Err(ApplyError::Unavailable(_))));
            Store::reload_leases(&s.reader, &s.leases);
            let holder = |v: Option<Value>| v.map(|v| v["spec"]["holderIdentity"].clone());
            for n in ["take", "delete", "create"] {
                let seen = s
                    .lease_get("default", n)
                    .map(|o| serde_json::from_slice(&o.json()).unwrap());
                assert_eq!(holder(seen), holder(logged_lease(&s, n)), "{n}");
            }
            let v = taken_over(&s.lease_get("default", "take").unwrap(), "b");
            put_lease(&s, "take", &v, "b").await.unwrap();

            // A create and a takeover are logged, and their requests hear of
            // it only after the map was rebuilt with both, and the created
            // Lease deleted. Both happened, and say so, at a version that
            // no Lease has now.
            let late = s.create_as(LEASE, "default", held_lease("late", "a"), None);
            let v = taken_over(&s.lease_get("default", "take").unwrap(), "c");
            let take = put_lease(&s, "take", &v, "c");
            let (mut late, mut take) = (std::pin::pin!(late), std::pin::pin!(take));
            assert!(futures_util::poll!(late.as_mut()).is_pending());
            assert!(futures_util::poll!(take.as_mut()).is_pending());
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    while logged_lease(&s, "late").is_none()
                        || logged_lease(&s, "take").unwrap()["spec"]["holderIdentity"] != "c"
                    {
                        std::thread::yield_now();
                    }
                    s.leases
                        .retire_map(s.leases.rv.load(Relaxed) >> LEASE_TERM_SHIFT);
                    Store::reload_leases(&s.reader, &s.leases);
                    rt().block_on(s.delete(LEASE, "default", "late", None))
                        .unwrap();
                });
            });
            let (late, take) = (late.await.unwrap(), take.await.unwrap());
            assert!(s.lease_get("default", "late").is_none());
            let now = s.lease_get("default", "take").unwrap();
            assert!(late.rv < now.rv && take.rv < now.rv);
            let stale = put_lease(&s, "take", &taken_over(&take, "d"), "d").await;
            assert_eq!(stale.expect_err("at a version that is gone").code, 409);
            put_lease(&s, "take", &taken_over(&now, "d"), "d")
                .await
                .unwrap();

            // Nor is the Lease its old holder's again on the map that was
            // given up, for as long as that is the one there is.
            let old = s.lease_get("default", "take").unwrap();
            let v = taken_over(&old, "e");
            let take = put_lease(&s, "take", &v, "e");
            let mut take = std::pin::pin!(take);
            assert!(futures_util::poll!(take.as_mut()).is_pending());
            // Not letting its request hear of it yet.
            while logged_lease(&s, "take").unwrap()["spec"]["holderIdentity"] != "e" {
                std::thread::sleep(Duration::from_millis(1));
            }
            s.leases
                .retire_map(s.leases.rv.load(Relaxed) >> LEASE_TERM_SHIFT);
            take.await.unwrap();
            let renewed = s.renew_lease("default", "take", &old.json());
            assert!(renewed.is_none(), "{:?}", renewed.unwrap().map(|o| o.rv));

            // The next map waits for what the applier took from this one.
            s.leases.proposing.store(true, SeqCst);
            s.leading.store(false, Relaxed);
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!s.leading(), "rebuilt with a change on its way to the log");
            s.leases.proposing.store(false, SeqCst);
            let t0 = Instant::now();
            while !s.leading() {
                assert!(t0.elapsed() < Duration::from_secs(20), "no leader");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// For up to a second a leader that was replaced goes on answering
    /// for Leases. What it sends to the log must not arrive there: the
    /// new leader would log it and not know, and its Lease would have one
    /// holder in the log and another in its answers.
    #[test]
    fn a_deposed_leader_changes_no_lease() {
        let dir = std::env::temp_dir().join(format!("karavel-deposed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let addrs: Vec<String> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect::<Vec<_>>()
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        let peers: BTreeMap<u64, String> = (1..=3).zip(addrs.iter().cloned()).collect();
        let stores: Vec<Store> = peers
            .iter()
            .map(|(id, listen)| {
                Store::with_opts(StoreOpts {
                    capacity: 4096,
                    arena_chunk_bytes: 1 << 22,
                    arena_chunks: 16,
                    ring_capacity: 1 << 10,
                    data_dir: Some(dir.join(id.to_string())),
                    fsync: false,
                    repl: Some(Replica {
                        id: *id,
                        listen: listen.clone(),
                        peers: peers.clone(),
                        keep_entries: None,
                        check_ms: None,
                        join: false,
                        tls: None,
                    }),
                    ..StoreOpts::default()
                })
            })
            .collect();
        // One that has led for a second: the first elections, while the
        // replicas are still starting, can go to one and then another.
        let (t0, mut leader, mut since) = (Instant::now(), None, Instant::now());
        while leader.is_none() || since.elapsed() < Duration::from_secs(1) {
            let now = stores.iter().position(|s| s.leading());
            if now != leader {
                (leader, since) = (now, Instant::now());
            }
            assert!(t0.elapsed() < Duration::from_secs(20), "no leader");
            std::thread::sleep(Duration::from_millis(5));
        }
        let leader = leader.unwrap();
        let (lead, old) = (&stores[leader], &stores[(leader + 1) % 3]);
        let rt = rt();
        rt.block_on(async {
            for n in ["take", "delete"] {
                lead.create_as(LEASE, "default", held_lease(n, "a"), None)
                    .await
                    .unwrap();
            }
            while logged_lease(old, "delete").is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // `old` as it is in that second: a map from when it led, and
            // the belief that it does.
            let term = old.node.as_ref().unwrap().status().term;
            // From an earlier term, and then from this one, which a
            // replica can be in and not lead.
            for (term, what) in [term - 1, term]
                .into_iter()
                .flat_map(|t| (0..3).map(move |w| (t, w)))
            {
                let first = term << LEASE_TERM_SHIFT;
                old.leases.rv.store(first, Relaxed);
                Store::reload_leases(&old.reader, &old.leases);
                let v = taken_over(&old.lease_get("default", "take").unwrap(), "b");
                old.leading.store(true, Relaxed);
                let r = match what {
                    0 => put_lease(old, "take", &v, "b").await,
                    1 => old.delete(LEASE, "default", "delete", None).await,
                    _ => {
                        old.create_as(LEASE, "default", held_lease("create", "b"), None)
                            .await
                    }
                };
                assert_eq!(r.expect_err("not this replica's to do").code, 503);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            let holder = |v: Option<Value>| v.map(|v| v["spec"]["holderIdentity"].clone());
            for n in ["take", "delete", "create"] {
                let seen = lead
                    .lease_get("default", n)
                    .map(|o| serde_json::from_slice(&o.json()).unwrap());
                assert_eq!(holder(seen), holder(logged_lease(lead, n)), "{n}");
            }
        });
        drop(stores);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What a watch of all Leases starts with is the map at one moment: an
    /// event that comes later is newer than all of it.
    #[test]
    fn a_lease_watch_starts_from_one_moment() {
        let s = Store::new();
        let names: Vec<String> = (0..64).map(|n| format!("l{n}")).collect();
        for n in &names {
            s.create(LEASE, "default", held_lease(n, "a")).unwrap();
        }
        let done = AtomicBool::new(false);
        std::thread::scope(|t| {
            t.spawn(|| {
                while !done.load(Relaxed) {
                    for n in &names {
                        let o = s.lease_get("default", n).unwrap();
                        s.renew_lease("default", n, &o.json()).unwrap().unwrap();
                    }
                }
            });
            let late = (0..300).find_map(|_| {
                let watch = s.lease_watch_from(None, &Filter::default(), Some(0), None);
                let (replay, mut rx) = watch.unwrap();
                let newest = replay.iter().map(|e| e.rv).max().unwrap();
                let WatchRx::Lease(rx) = &mut rx else {
                    panic!("not the firehose")
                };
                let first = loop {
                    if let Ok(e) = rx.try_recv() {
                        break e.rv;
                    }
                };
                (first <= newest).then_some((first, newest))
            });
            done.store(true, Relaxed);
            assert_eq!(late, None, "an event is older than what came before");
        });
    }

    /// A watch begins while this replica leads, and at the version there is
    /// as it begins: what changes before it has the lock is not missed.
    #[test]
    fn a_lease_watch_begins_under_the_lock() {
        let s = Arc::new(Store::new());
        let during = |from, who: Writer, f: &dyn Fn()| {
            let p = s.leases.publish.lock().unwrap();
            let s2 = s.clone();
            let t = std::thread::spawn(move || {
                let all = Filter::default();
                s2.lease_watch_from(None, &all, from, who).map(|_| ())
            });
            std::thread::sleep(Duration::from_millis(50));
            f();
            drop(p);
            t.join().unwrap()
        };
        during(None, None, &|| {
            s.leases.rv.fetch_add(5, Relaxed);
        })
        .expect("from now");
        for who in [None, Some(Arc::from("w"))] {
            let r = during(Some(1), who, &|| s.leading.store(false, Relaxed));
            assert_eq!(r.expect_err("not leading").code, 503);
            s.leading.store(true, Relaxed);
        }
    }

    /// A watch of all Leases that starts where nothing was kept of what
    /// has changed since is told so, and its client lists again.
    #[test]
    fn a_lease_watch_misses_nothing_unsaid() {
        let s = Arc::new(Store::new());
        let renew = |t: u32| {
            let o = s.get(LEASE, "default", "l").unwrap();
            let body = String::from_utf8(o.json().to_vec()).unwrap();
            let at = body.find("renewTime\":\"").unwrap() + 12;
            let body = format!(
                "{}2026-10-26T00:00:{t:02}.000000Z{}",
                &body[..at],
                &body[at + 27..]
            );
            s.renew_lease("default", "l", body.as_bytes())
                .unwrap()
                .unwrap()
                .rv
        };
        let watch = |rv| {
            s.watch(LEASE, None, &Filter::default(), rv)
                .map(|(r, rx)| (r.len(), rx))
        };
        s.create(LEASE, "default", held_lease("k", "a")).unwrap();
        let listed = s.list(LEASE, None, &Filter::default()).0;
        s.create(LEASE, "default", held_lease("l", "a")).unwrap();
        renew(0);
        let (made, _) = s
            .watch(LEASE, None, &Filter::default(), listed)
            .expect("nothing was deleted");
        assert_eq!(made.len(), 1);
        assert_eq!(made[0].ty, EventType::Added, "l is new to this watch");
        s.leases.disconnect();
        let listed = s.list(LEASE, None, &Filter::default()).0;
        renew(1);
        // Nobody watched, so that event was not kept; the Lease is there.
        assert_eq!(watch(listed).unwrap().0, 1);
        let listed = s.list(LEASE, None, &Filter::default()).0;
        renew(2);
        renew(3);
        assert_eq!(watch(listed).unwrap().0, 2);
        s.leases.disconnect();
        assert_eq!(watch(listed).unwrap().0, 1);
        // A delete that nobody watched can't be told from the map.
        s.leases.disconnect();
        s.create(LEASE, "default", held_lease("m", "a")).unwrap();
        rt().block_on(s.delete(LEASE, "default", "m", None))
            .unwrap();
        assert_eq!(watch(listed).err().expect("a delete").code, 410);
        let listed = s.list(LEASE, None, &Filter::default()).0;
        assert_eq!(watch(listed).unwrap().0, 0);
        // One that somebody watched is in the history.
        s.leases.disconnect();
        s.create(LEASE, "default", held_lease("m", "a")).unwrap();
        let listed = s.list(LEASE, None, &Filter::default()).0;
        renew(4);
        let now = s.list(LEASE, None, &Filter::default()).0;
        let _watching = watch(now).unwrap();
        rt().block_on(s.delete(LEASE, "default", "m", None))
            .unwrap();
        let (missed, _) = s.watch(LEASE, None, &Filter::default(), listed).unwrap();
        let types: Vec<EventType> = missed.iter().map(|e| e.ty).collect();
        assert_eq!(types, [EventType::Modified, EventType::Deleted]);
        // Who lists again gets there, whatever is deleted meanwhile.
        s.leases.disconnect();
        let refused = [(); 2].map(|()| {
            s.create(LEASE, "default", held_lease("m", "a")).unwrap();
            let listed = s.list(LEASE, None, &Filter::default()).0;
            rt().block_on(s.delete(LEASE, "default", "m", None))
                .unwrap();
            watch(listed).is_err()
        });
        assert_eq!(refused, [true, false]);
        // What a replica does when it stops leading and leads again.
        s.leases.disconnect();
        s.leases
            .retire_map(s.leases.rv.load(Relaxed) >> LEASE_TERM_SHIFT);
        Store::reload_leases(&s.reader, &s.leases);
        assert_eq!(watch(listed).err().expect("from another map").code, 410);
        let listed = s.list(LEASE, None, &Filter::default()).0;
        assert_eq!(watch(listed).unwrap().0, 0);
    }

    /// A Lease watch with an identity receives the Leases that identity
    /// holds and nothing else; an anonymous watch receives everything;
    /// a resume replays from the holder's keys; a recovered (writerless)
    /// Lease joins whoever renews it.
    #[test]
    fn lease_watch_routes_to_holder() {
        let s = Arc::new(Store::new());
        let who = |n: &str| -> Writer { Some(Arc::from(n)) };
        let lease = |n: &str| json!({"metadata": {"name": n}, "spec": {"holderIdentity": n, "renewTime": "2026-10-26T00:00:00Z"}});
        let n1 = rt()
            .block_on(s.create_as(LEASE, "kube-node-lease", lease("n1"), who("kwok-0")))
            .unwrap();
        rt().block_on(s.create_as(LEASE, "kube-node-lease", lease("n2"), who("kwok-1")))
            .unwrap();
        // A lease with no writer, as recovery leaves them.
        let n3 = s.create(LEASE, "kube-node-lease", lease("n3")).unwrap();
        assert_eq!(s.count(LEASE), 3);
        assert_eq!(s.list(LEASE, None, &Filter::default()).1.len(), 3);

        let (replay, mut k0) = s
            .watch_as(LEASE, None, &Filter::default(), 0, who("kwok-0"), true)
            .unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].obj.meta.name, "n1");
        let (replay, mut anon) = s.watch(LEASE, None, &Filter::default(), 0).unwrap();
        assert_eq!(replay.len(), 3);

        let renew = |o: &Arc<Obj>, w: &str| {
            let body = String::from_utf8(o.json().to_vec())
                .unwrap()
                .replace("00:00:00.000000Z", "00:00:10.000000Z");
            s.renew_lease_as("kube-node-lease", &o.meta.name, body.as_bytes(), who(w))
                .unwrap()
                .unwrap()
        };
        let n1b = renew(&n1, "kwok-0");
        let n2 = s.get(LEASE, "kube-node-lease", "n2").unwrap();
        renew(&n2, "kwok-1");
        let n3b = renew(&n3, "kwok-2");
        let ev = rt().block_on(k0.recv()).unwrap();
        assert_eq!((ev.obj.meta.name.as_str(), ev.rv), ("n1", n1b.rv));
        // kwok-1's and kwok-2's renewals never reach kwok-0's queue.
        match &mut k0 {
            WatchRx::Queue(rx) => assert!(rx.try_recv().is_err()),
            _ => panic!("queue"),
        }
        for want in ["n1", "n2", "n3"] {
            assert_eq!(rt().block_on(anon.recv()).unwrap().obj.meta.name, want);
        }
        // n3 now belongs to kwok-2.
        let (replay, _k2) = s
            .watch_as(LEASE, None, &Filter::default(), 0, who("kwok-2"), true)
            .unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].rv, n3b.rv);
        // Resume: only what is newer than the version the client has.
        let (replay, _) = s
            .watch_as(LEASE, None, &Filter::default(), n1b.rv, who("kwok-0"), true)
            .unwrap();
        assert!(replay.is_empty());
        let (replay, _) = s
            .watch_as(LEASE, None, &Filter::default(), n1.rv, who("kwok-0"), true)
            .unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].ty, EventType::Modified);
        // Delete reaches the holder, and leaves its key set.
        rt().block_on(s.delete(LEASE, "kube-node-lease", "n1", None))
            .unwrap();
        let ev = rt().block_on(k0.recv()).unwrap();
        assert_eq!(ev.ty, EventType::Deleted);
        let (replay, _) = s
            .watch_as(LEASE, None, &Filter::default(), 0, who("kwok-0"), true)
            .unwrap();
        assert!(replay.is_empty());
        assert_eq!(s.count(LEASE), 2);
        let mut seen = 0;
        s.for_each_node_lease(|_, _| seen += 1);
        assert_eq!(seen, 2);
        assert_eq!(s.stats.lease_watch_dropped.load(Relaxed), 0);
        // An identity that is not a node gets the full stream.
        let (replay, _) = s
            .watch_as(LEASE, None, &Filter::default(), 0, who("admin"), false)
            .unwrap();
        assert_eq!(replay.len(), 2);
        // A stale renewal is answered with 409 and the current version
        // on the renewer's own queue.
        let stale = String::from_utf8(n3.json().to_vec()).unwrap();
        let (_, mut k2) = s
            .watch_as(LEASE, None, &Filter::default(), n3b.rv, who("kwok-2"), true)
            .unwrap();
        assert_eq!(
            s.renew_lease_as("kube-node-lease", "n3", stale.as_bytes(), who("kwok-2"))
                .unwrap()
                .unwrap_err()
                .code,
            409
        );
        let ev = rt().block_on(k2.recv()).unwrap();
        assert_eq!((ev.rv, ev.obj.meta.name.as_str()), (n3b.rv, "n3"));
    }

    /// A pod watch from a node identity receives the pods on the nodes
    /// whose Lease it holds, pods on nodes nobody holds, and nothing
    /// else; a non-node identity sees everything through the ring.
    #[test]
    fn pod_watch_routes_to_node_holder() {
        let rt = rt();
        rt.block_on(async {
            let s = Arc::new(Store::new());
            let who = |n: &str| -> Writer { Some(Arc::from(n)) };
            for (n, w) in [("n1", "kwok-0"), ("n2", "kwok-1")] {
                s.create_as(
                    LEASE,
                    "kube-node-lease",
                    json!({"metadata": {"name": n}, "spec": {"holderIdentity": n}}),
                    who(w),
                )
                .await
                .unwrap();
            }
            let pod = |name: &str, node: &str| {
                json!({"metadata": {"name": name}, "spec": {"nodeName": node, "containers": [{"name": "c", "image": "x"}]}})
            };
            let p1 = s.create_as(POD, "default", pod("p1", "n1"), None).await.unwrap();
            s.create_as(POD, "default", pod("p2", "n2"), None).await.unwrap();
            let bound = Filter {
                labels: None,
                fields: Some(FieldSelector::parse("spec.nodeName!=").unwrap()),
            };
            let (replay, mut k0) = s.watch_as(POD, None, &bound, 0, who("kwok-0"), true).unwrap();
            assert_eq!(replay.len(), 1);
            assert_eq!(replay[0].obj.meta.name, "p1");
            let (replay, _all) = s.watch_as(POD, None, &bound, 0, who("admin"), false).unwrap();
            assert_eq!(replay.len(), 2);
            // Live: p3 on n1 reaches kwok-0, p4 on n2 does not, p5 on a
            // node with no Lease holder does (fallback).
            s.create_as(POD, "default", pod("p3", "n1"), None).await.unwrap();
            s.create_as(POD, "default", pod("p4", "n2"), None).await.unwrap();
            s.create_as(POD, "default", pod("p5", "n9"), None).await.unwrap();
            let ev = tokio::time::timeout(std::time::Duration::from_secs(5), k0.recv())
                .await
                .expect("routed")
                .unwrap();
            assert_eq!(ev.obj.meta.name, "p3");
            let ev = tokio::time::timeout(std::time::Duration::from_secs(5), k0.recv())
                .await
                .expect("fallback")
                .unwrap();
            assert_eq!(ev.obj.meta.name, "p5");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            match &mut k0 {
                WatchRx::Queue(rx) => assert!(rx.try_recv().is_err(), "p4 is kwok-1's"),
                _ => panic!("queue"),
            }
            assert_eq!(s.stats.pod_routed.load(Relaxed), 2);
            assert_eq!(s.stats.pod_fallback.load(Relaxed), 1);
            // Resume from p1's version: the ring records on held nodes.
            let (replay, _) = s.watch_as(POD, None, &bound, p1.rv, who("kwok-0"), true).unwrap();
            let names: Vec<&str> = replay.iter().map(|e| e.obj.meta.name.as_str()).collect();
            assert_eq!(names, ["p3"]);
            // A delete on a held node is routed too.
            s.delete(POD, "default", "p3", Some(0)).await.unwrap();
            let ev = tokio::time::timeout(std::time::Duration::from_secs(5), k0.recv())
                .await
                .expect("delete")
                .unwrap();
            assert_eq!((ev.ty, ev.obj.meta.name.as_str()), (EventType::Deleted, "p3"));
        });
    }

    #[test]
    fn pod_running_latency_and_lists() {
        let s = Store::new();
        s.create(
            POD,
            "default",
            json!({"metadata": {"name": "p"}, "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "busybox"}]}}),
        )
        .unwrap();
        let f = Filter {
            labels: None,
            fields: Some(FieldSelector::parse("spec.nodeName=n1").unwrap()),
        };
        assert_eq!(s.list(POD, None, &f).1.len(), 1);
        let other = Filter {
            labels: None,
            fields: Some(FieldSelector::parse("spec.nodeName=n2").unwrap()),
        };
        assert_eq!(s.list(POD, None, &other).1.len(), 0);
        let by_name = Filter {
            labels: None,
            fields: Some(FieldSelector::parse("metadata.name=p").unwrap()),
        };
        assert_eq!(s.list(POD, Some("default"), &by_name).1.len(), 1);
        assert_eq!(s.list(POD, None, &by_name).1.len(), 1);
        assert_eq!(s.list(POD, Some("other"), &Filter::default()).1.len(), 0);
        let p = rt()
            .block_on(s.patch(
                POD,
                "default",
                "p",
                "application/merge-patch+json",
                br#"{"status":{"phase":"Running","podIP":"10.0.0.1"}}"#,
                true,
            ))
            .unwrap();
        assert!(p.meta.ready);
        let v: Value = serde_json::from_slice(&p.json()).unwrap();
        assert_eq!(v["spec"]["containers"][0]["image"], "busybox");
        assert_eq!(v["spec"]["restartPolicy"], "Always");
        assert_eq!(s.stats.pods_running.load(Relaxed), 1);
        assert_eq!(s.stats.pod_running_latency_us.lock().unwrap().len(), 1);
        let graceful = rt()
            .block_on(s.delete(POD, "default", "p", Some(5)))
            .unwrap();
        assert_eq!(s.count(POD), 1);
        let v: Value = serde_json::from_slice(&graceful.json()).unwrap();
        assert_eq!(v["metadata"]["deletionGracePeriodSeconds"], 5);
        assert!(v["metadata"]["deletionTimestamp"].is_string());
        rt().block_on(s.delete(POD, "default", "p", Some(0)))
            .unwrap();
        assert_eq!(s.count(POD), 0);
        assert!(s.get(POD, "default", "p").is_none());
        // Bulk create lands in few batches.
        let items: Vec<Value> = (0..500)
            .map(|i| json!({"metadata": {"name": format!("b{i}")}, "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "x:1"}]}}))
            .collect();
        let r = s.create_many(POD, "default", items);
        assert!(r.iter().all(|x| x.is_ok()));
        assert_eq!(s.count(POD), 500);
        assert_eq!(s.list(POD, None, &f).1.len(), 500);
        assert!(s.machine_stats.batches.load(Relaxed) < 50);
    }

    #[test]
    fn keeper_serves_recent_revisions_exactly() {
        let s = Arc::new(Store::new());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let keeper = Keeper::spawn(s.snapshot_reader());
        let put = |ns: &str, name: &str, v: &str| {
            rt.block_on(s.raw_put(OPAQUE, ns, name, Bytes::from(v.to_string()), None))
                .unwrap()
        };
        for i in 0..3 {
            put("", &format!("/registry/widgets/ns/w{i}"), "v1");
        }
        // A retained read (a count, a paged list) at R1.
        let (r1, items) = rt
            .block_on(keeper.list(None, OPAQUE, None, "/registry/widgets/", true))
            .unwrap();
        assert_eq!(items.len(), 3);
        // Other kinds move on; a widget changes after R2.
        put("", "/registry/gadgets/ns/g0", "g");
        let (r2, _) = rt
            .block_on(keeper.list(None, OPAQUE, None, "/registry/gadgets/", true))
            .unwrap();
        let r3 = put("", "/registry/widgets/ns/w0", "v2");
        // At R1 and at R2 (no widget writes between them) the old value.
        for r in [r1, r2] {
            let (_, at) = rt
                .block_on(keeper.list(Some(r), OPAQUE, None, "/registry/widgets/", false))
                .unwrap();
            let w0 = at.iter().find(|i| i.name.ends_with("/w0")).unwrap();
            assert_eq!(&w0.bytes[..], b"v1", "at {r}");
        }
        // At R3 (the write itself) nothing retained is quiet around it
        // yet; once a snapshot after it exists, the new value.
        assert_eq!(
            rt.block_on(keeper.list(Some(r3), OPAQUE, None, "/registry/widgets/", false))
                .err(),
            Some(ListAtErr::Compacted)
        );
        rt.block_on(keeper.list(None, OPAQUE, None, "/registry/gadgets/", true))
            .unwrap();
        let (_, at) = rt
            .block_on(keeper.list(Some(r3), OPAQUE, None, "/registry/widgets/", false))
            .unwrap();
        assert_eq!(
            &at.iter().find(|i| i.name.ends_with("/w0")).unwrap().bytes[..],
            b"v2"
        );
        // Gadgets at R1: none existed. Before anything retained: compacted.
        let (_, g) = rt
            .block_on(keeper.list(Some(r1), OPAQUE, None, "/registry/gadgets/", false))
            .unwrap();
        assert!(g.is_empty());
        assert_eq!(
            rt.block_on(keeper.list(Some(r1 - 1), OPAQUE, None, "/registry/widgets/", false))
                .err(),
            Some(ListAtErr::Compacted)
        );
        assert_eq!(
            rt.block_on(keeper.list(Some(r3 + 1000), OPAQUE, None, "/registry/widgets/", false))
                .err(),
            Some(ListAtErr::Future)
        );
        // A compaction makes older revisions gone, servable or not.
        keeper.compact(r3);
        assert_eq!(
            rt.block_on(keeper.list(Some(r2), OPAQUE, None, "/registry/widgets/", false))
                .err(),
            Some(ListAtErr::Compacted)
        );
        assert!(rt
            .block_on(keeper.list(Some(r3), OPAQUE, None, "/registry/widgets/", false))
            .is_ok());
    }

    #[test]
    fn finalizers_keep_a_deleted_object() {
        let s = Arc::new(Store::new());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        s.create(
            POD,
            "default",
            json!({"metadata": {"name": "p", "namespace": "default", "finalizers": ["example.com/keep"]},
                   "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "x"}]}}),
        )
        .unwrap();
        // kwok's grace-0 delete of a terminating pod: kept, marked.
        let kept = rt.block_on(s.delete(POD, "default", "p", Some(0))).unwrap();
        let v: Value = serde_json::from_slice(&kept.json()).unwrap();
        assert!(v["metadata"]["deletionTimestamp"].is_string(), "{v}");
        assert_eq!(v["metadata"]["deletionGracePeriodSeconds"], 0);
        assert!(s.get(POD, "default", "p").is_some());
        // A repeat (kwok deletes on every event of a terminating pod)
        // writes nothing: same version.
        let again = rt.block_on(s.delete(POD, "default", "p", Some(0))).unwrap();
        assert_eq!(again.rv, kept.rv, "a repeated delete must not write");
        let again = rt.block_on(s.delete(POD, "default", "p", None)).unwrap();
        assert_eq!(
            again.rv, kept.rv,
            "a graceful repeat on a grace-0 pod must not write"
        );
        // Clearing the finalizer removes it.
        rt.block_on(s.patch(
            POD,
            "default",
            "p",
            "application/merge-patch+json",
            br#"{"metadata":{"finalizers":null}}"#,
            false,
        ))
        .unwrap();
        assert!(s.get(POD, "default", "p").is_none());
        // Without finalizers a grace-0 delete removes at once.
        s.create(
            CONFIGMAP,
            "default",
            json!({"metadata": {"name": "cm", "namespace": "default"}}),
        )
        .unwrap();
        rt.block_on(s.delete(CONFIGMAP, "default", "cm", None))
            .unwrap();
        assert!(s.get(CONFIGMAP, "default", "cm").is_none());
    }
}
