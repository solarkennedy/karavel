//! Phase 0 object store behind the south door: a per-kind table of
//! already-encoded JSON objects, one global `resourceVersion` counter, and a
//! per-table event history so watches can resume from a version.
//!
//! This stands in for the arena and the log. The shape is deliberately the
//! one §6b describes: a watch is a cursor over events filtered by selector,
//! delivering the stored bytes to the socket without re-serialization. What
//! is *not* yet here: the shared-memory ring to core, protobuf, and the
//! Lease short-circuit into the heartbeat batch.

use crate::selector::{FieldSelector, LabelSelector};
use bytes::Bytes;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime};
use tokio::sync::broadcast;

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

#[derive(Debug)]
pub struct Obj {
    pub rv: u64,
    pub meta: Meta,
    pub json: Bytes,
    /// When the object was first created in this store (for latency).
    pub created: Instant,
    /// Principal that last wrote the object (bearer token or cert identity),
    /// used to deliver Lease renewals only to their holder.
    pub writer: Writer,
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
}

/// Events kept per table for watch resumption. Beyond this a watch from an
/// older version gets `410 Gone` and the client relists, as upstream.
const HISTORY: usize = 1 << 18;

struct Inner {
    objs: HashMap<String, Arc<Obj>>,
    /// `spec.nodeName` → keys, the index every per-node pod list and watch
    /// uses (§6b). Empty for kinds without a node name.
    by_node: HashMap<String, std::collections::HashSet<String>>,
    history: VecDeque<Arc<Event>>,
    /// Highest rv dropped from `history`; watches from below it are Gone.
    compacted_rv: u64,
}

impl Inner {
    fn insert(&mut self, key: String, obj: Arc<Obj>) {
        if let Some(old) = self.objs.get(&key) {
            if old.meta.node_name != obj.meta.node_name && !old.meta.node_name.is_empty() {
                if let Some(set) = self.by_node.get_mut(&old.meta.node_name) {
                    set.remove(&key);
                }
            }
        }
        if !obj.meta.node_name.is_empty() {
            self.by_node
                .entry(obj.meta.node_name.clone())
                .or_default()
                .insert(key.clone());
        }
        self.objs.insert(key, obj);
    }

    fn remove(&mut self, key: &str) -> Option<Arc<Obj>> {
        let old = self.objs.remove(key)?;
        if !old.meta.node_name.is_empty() {
            if let Some(set) = self.by_node.get_mut(&old.meta.node_name) {
                set.remove(key);
                if set.is_empty() {
                    self.by_node.remove(&old.meta.node_name);
                }
            }
        }
        Some(old)
    }
}

pub struct Table {
    pub kind: &'static KindInfo,
    inner: Mutex<Inner>,
    tx: broadcast::Sender<Arc<Event>>,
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
    /// Requests that carried a bearer token.
    pub authed: AtomicU64,
    /// Distinct unhandled `METHOD /path`s, logged once each.
    pub unknown: Mutex<std::collections::BTreeSet<String>>,
    /// Microseconds from pod creation to `Running`, one sample per pod.
    pub pod_running_latency_us: Mutex<Vec<u32>>,
    /// Microseconds from node creation to `Ready`.
    pub node_ready_latency_us: Mutex<Vec<u32>>,
}

pub struct Store {
    rv: AtomicU64,
    uid: AtomicU64,
    tables: Vec<Table>,
    pub stats: Stats,
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

impl Store {
    pub fn new() -> Self {
        let tables = KINDS
            .iter()
            .map(|k| Table {
                kind: k,
                inner: Mutex::new(Inner {
                    objs: HashMap::new(),
                    by_node: HashMap::new(),
                    history: VecDeque::new(),
                    compacted_rv: 0,
                }),
                tx: broadcast::channel(1 << 16).0,
            })
            .collect();
        Store {
            // Start above any version a previous in-memory instance handed
            // out, so a client watching from its last version after a
            // gateway restart sees new events rather than a silent gap.
            rv: AtomicU64::new(
                SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(1),
            ),
            uid: AtomicU64::new(1),
            tables,
            stats: Stats::default(),
        }
    }

    pub fn table(&self, k: usize) -> &Table {
        &self.tables[k]
    }

    pub fn current_rv(&self) -> u64 {
        self.rv.load(Relaxed)
    }

    fn key(kind: &KindInfo, ns: &str, name: &str) -> String {
        if kind.namespaced {
            format!("{ns}/{name}")
        } else {
            name.to_string()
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

    fn encode(
        kind: &KindInfo,
        mut v: Value,
        rv: u64,
        created: Instant,
        writer: Writer,
    ) -> Arc<Obj> {
        v["metadata"]["resourceVersion"] = Value::String(rv.to_string());
        let meta = Self::extract_meta(kind, &v);
        let json = Bytes::from(serde_json::to_vec(&v).expect("json encode"));
        Arc::new(Obj {
            rv,
            meta,
            json,
            created,
            writer,
        })
    }

    fn publish(&self, t: &Table, inner: &mut Inner, ty: EventType, obj: Arc<Obj>) {
        let ev = Arc::new(Event {
            rv: obj.rv,
            ty,
            obj,
        });
        if inner.history.len() >= HISTORY {
            if let Some(old) = inner.history.pop_front() {
                inner.compacted_rv = old.rv;
            }
        }
        inner.history.push_back(ev.clone());
        let _ = t.tx.send(ev);
    }

    fn on_replace(&self, k: usize, old: Option<&Arc<Obj>>, new: &Arc<Obj>) {
        let was_ready = old.is_some_and(|o| o.meta.ready);
        if !was_ready && new.meta.ready {
            let us = new.created.elapsed().as_micros().min(u32::MAX as u128) as u32;
            match k {
                NODE => {
                    self.stats.nodes_ready.fetch_add(1, Relaxed);
                    self.stats.node_ready_latency_us.lock().unwrap().push(us);
                }
                POD => {
                    self.stats.pods_running.fetch_add(1, Relaxed);
                    self.stats.pod_running_latency_us.lock().unwrap().push(us);
                }
                _ => {}
            }
        }
    }

    /// Create. `ns` is the URL namespace (ignored for cluster-scoped kinds).
    pub fn create(&self, k: usize, ns: &str, v: Value) -> Result<Arc<Obj>, ApiError> {
        self.create_as(k, ns, v, None)
    }

    pub fn create_as(
        &self,
        k: usize,
        ns: &str,
        mut v: Value,
        writer: Writer,
    ) -> Result<Arc<Obj>, ApiError> {
        let t = &self.tables[k];
        let kind = t.kind;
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
        }
        let ns = v["metadata"]["namespace"]
            .as_str()
            .unwrap_or("")
            .to_string();
        if k == POD {
            crate::defaults::pod(&mut v);
        }
        let uid = self.uid.fetch_add(1, Relaxed);
        v["metadata"]["uid"] = Value::String(format!("00000000-0000-4000-8000-{uid:012x}"));
        v["metadata"]["creationTimestamp"] = Value::String(rfc3339_now());
        let key = Self::key(kind, &ns, &name);
        let mut inner = t.inner.lock().unwrap();
        if inner.objs.contains_key(&key) {
            return Err(ApiError::already_exists(&format!(
                "{} \"{}\"",
                kind.plural, name
            )));
        }
        let rv = self.rv.fetch_add(1, Relaxed) + 1;
        let obj = Self::encode(kind, v, rv, Instant::now(), writer);
        inner.insert(key, obj.clone());
        self.on_replace(k, None, &obj);
        self.publish(t, &mut inner, EventType::Added, obj.clone());
        Ok(obj)
    }

    pub fn get(&self, k: usize, ns: &str, name: &str) -> Option<Arc<Obj>> {
        let t = &self.tables[k];
        let key = Self::key(t.kind, ns, name);
        t.inner.lock().unwrap().objs.get(&key).cloned()
    }

    /// List. Returns the store version the list is consistent with.
    pub fn list(&self, k: usize, ns: Option<&str>, f: &Filter) -> (u64, Vec<Arc<Obj>>) {
        use crate::selector::Field;
        let t = &self.tables[k];
        let inner = t.inner.lock().unwrap();
        let rv = self.current_rv();
        let keep = |o: &&Arc<Obj>| ns.is_none_or(|n| o.meta.namespace == n) && f.matches(&o.meta);
        // Exact field terms narrow the scan: `spec.nodeName=X` through the
        // node index, `metadata.name=X` to one key when the namespace is known.
        let exact = |field: Field| {
            f.fields.as_ref().and_then(|fs| {
                fs.0.iter()
                    .find(|r| r.field == field && !r.negate && !r.value.is_empty())
                    .map(|r| r.value.as_str())
            })
        };
        let items: Vec<Arc<Obj>> = if let Some(node) = exact(Field::NodeName) {
            inner
                .by_node
                .get(node)
                .map(|keys| {
                    keys.iter()
                        .filter_map(|k| inner.objs.get(k))
                        .filter(keep)
                        .cloned()
                        .collect()
                })
                .unwrap_or_default()
        } else if let Some(name) = exact(Field::Name).filter(|_| !t.kind.namespaced || ns.is_some())
        {
            inner
                .objs
                .get(&Self::key(t.kind, ns.unwrap_or(""), name))
                .filter(keep)
                .cloned()
                .into_iter()
                .collect()
        } else {
            inner.objs.values().filter(keep).cloned().collect()
        };
        (rv, items)
    }

    pub fn count(&self, k: usize) -> usize {
        self.tables[k].inner.lock().unwrap().objs.len()
    }

    fn decode(obj: &Obj) -> Value {
        serde_json::from_slice(&obj.json).expect("stored json decodes")
    }

    /// Lease renewal short-circuit (§6b "Upward path"): a Lease PUT is a
    /// heartbeat, so the body is taken as-is with the new `resourceVersion`
    /// spliced into the bytes; nothing is decoded. The conflict check still
    /// applies, since kwok and kubelet both send the version they last saw.
    /// Returns `None` if the body has no resourceVersion to splice, in which
    /// case the caller falls back to the general path.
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
        const KEY: &[u8] = b"\"resourceVersion\":\"";
        let p = body.windows(KEY.len()).position(|w| w == KEY)? + KEY.len();
        let end = body[p..].iter().position(|&c| c == b'"')? + p;
        let sent: u64 = std::str::from_utf8(&body[p..end]).ok()?.parse().ok()?;
        let t = &self.tables[LEASE];
        let key = Self::key(t.kind, ns, name);
        let mut inner = t.inner.lock().unwrap();
        let Some(old) = inner.objs.get(&key).cloned() else {
            return Some(Err(ApiError::not_found(&format!("leases \"{name}\""))));
        };
        if sent != old.rv {
            self.stats.conflicts.fetch_add(1, Relaxed);
            return Some(Err(ApiError::conflict(format!(
                "Operation cannot be fulfilled on leases \"{name}\": the object has been modified; please apply your changes to the latest version and try again"
            ))));
        }
        let rv = self.rv.fetch_add(1, Relaxed) + 1;
        let rv_s = rv.to_string();
        let mut out = Vec::with_capacity(body.len() + 8);
        out.extend_from_slice(&body[..p]);
        out.extend_from_slice(rv_s.as_bytes());
        out.extend_from_slice(&body[end..]);
        let obj = Arc::new(Obj {
            rv,
            meta: old.meta.clone(),
            json: Bytes::from(out),
            created: old.created,
            writer,
        });
        inner.insert(key, obj.clone());
        self.publish(t, &mut inner, EventType::Modified, obj.clone());
        Some(Ok(obj))
    }

    /// Replace (PUT). With `status_only`, only `status` is taken from the
    /// body; otherwise the body replaces everything but `status`, `uid` and
    /// `creationTimestamp`, as the apiserver's update strategies do.
    pub fn update(
        &self,
        k: usize,
        ns: &str,
        name: &str,
        body: Value,
        status_only: bool,
    ) -> Result<Arc<Obj>, ApiError> {
        self.update_as(k, ns, name, body, status_only, None)
    }

    pub fn update_as(
        &self,
        k: usize,
        ns: &str,
        name: &str,
        body: Value,
        status_only: bool,
        writer: Writer,
    ) -> Result<Arc<Obj>, ApiError> {
        let t = &self.tables[k];
        let kind = t.kind;
        let key = Self::key(kind, ns, name);
        let mut inner = t.inner.lock().unwrap();
        let old = inner
            .objs
            .get(&key)
            .cloned()
            .ok_or_else(|| ApiError::not_found(&format!("{} \"{}\"", kind.plural, name)))?;
        if let Some(rv) = body["metadata"]["resourceVersion"].as_str() {
            if !rv.is_empty() && rv != old.rv.to_string() {
                self.stats.conflicts.fetch_add(1, Relaxed);
                return Err(ApiError::conflict(format!(
                    "Operation cannot be fulfilled on {} \"{}\": the object has been modified; please apply your changes to the latest version and try again",
                    kind.plural, name
                )));
            }
        }
        let mut current = Self::decode(&old);
        let mut body = body;
        if status_only {
            current["status"] = body["status"].take();
        } else {
            let status = current["status"].take();
            let uid = current["metadata"]["uid"].take();
            let ts = current["metadata"]["creationTimestamp"].take();
            current = body;
            current["kind"] = Value::String(kind.kind.to_string());
            current["apiVersion"] = Value::String(kind.api_version.to_string());
            if !status.is_null() {
                current["status"] = status;
            }
            current["metadata"]["uid"] = uid;
            current["metadata"]["creationTimestamp"] = ts;
        }
        let rv = self.rv.fetch_add(1, Relaxed) + 1;
        let obj = Self::encode(kind, current, rv, old.created, writer);
        inner.insert(key, obj.clone());
        self.on_replace(k, Some(&old), &obj);
        self.publish(t, &mut inner, EventType::Modified, obj.clone());
        Ok(obj)
    }

    /// Patch. `content_type` selects JSON merge patch (RFC 7386), JSON patch
    /// (RFC 6902), or strategic merge patch (`smp.rs`, what kubelet sends).
    pub fn patch(
        &self,
        k: usize,
        ns: &str,
        name: &str,
        content_type: &str,
        patch: &[u8],
        status_only: bool,
    ) -> Result<Arc<Obj>, ApiError> {
        let t = &self.tables[k];
        let kind = t.kind;
        let key = Self::key(kind, ns, name);
        let patch: Value = serde_json::from_slice(patch)
            .map_err(|e| ApiError::bad_request(format!("invalid patch: {e}")))?;
        let mut inner = t.inner.lock().unwrap();
        let old = inner
            .objs
            .get(&key)
            .cloned()
            .ok_or_else(|| ApiError::not_found(&format!("{} \"{}\"", kind.plural, name)))?;
        let mut current = Self::decode(&old);
        let saved_status = current["status"].clone();
        let saved_meta = (
            current["metadata"]["uid"].clone(),
            current["metadata"]["creationTimestamp"].clone(),
        );
        match content_type {
            "application/json-patch+json" => {
                let p: json_patch::Patch = serde_json::from_value(patch)
                    .map_err(|e| ApiError::bad_request(format!("invalid json patch: {e}")))?;
                json_patch::patch(&mut current, &p)
                    .map_err(|e| ApiError::bad_request(format!("json patch failed: {e}")))?;
            }
            _ => {
                if let Some(rv) = patch["metadata"]["resourceVersion"].as_str() {
                    if !rv.is_empty() && rv != old.rv.to_string() {
                        self.stats.conflicts.fetch_add(1, Relaxed);
                        return Err(ApiError::conflict(format!(
                            "Operation cannot be fulfilled on {} \"{}\": the object has been modified",
                            kind.plural, name
                        )));
                    }
                }
                if content_type.starts_with("application/strategic-merge-patch+json") {
                    crate::smp::apply(kind.kind, &mut current, &patch).map_err(|e| {
                        ApiError::bad_request(format!("strategic merge patch: {e}"))
                    })?;
                } else {
                    json_patch::merge(&mut current, &patch);
                }
            }
        }
        if status_only {
            let new_status = current["status"].take();
            current = Self::decode(&old);
            current["status"] = new_status;
        } else if !saved_status.is_null() {
            current["status"] = saved_status;
        }
        current["metadata"]["uid"] = saved_meta.0;
        current["metadata"]["creationTimestamp"] = saved_meta.1;
        current["kind"] = Value::String(kind.kind.to_string());
        current["apiVersion"] = Value::String(kind.api_version.to_string());
        let rv = self.rv.fetch_add(1, Relaxed) + 1;
        let obj = Self::encode(kind, current, rv, old.created, old.writer.clone());
        inner.insert(key, obj.clone());
        self.on_replace(k, Some(&old), &obj);
        self.publish(t, &mut inner, EventType::Modified, obj.clone());
        Ok(obj)
    }

    /// Delete. A pod bound to a node with a grace period is deleted the
    /// way the apiserver does it: `deletionTimestamp` and
    /// `deletionGracePeriodSeconds` are set and a MODIFIED event goes out;
    /// the kubelet stops the containers and deletes again with grace 0,
    /// which removes it. `grace` is the request's `gracePeriodSeconds`
    /// (None = the pod's `terminationGracePeriodSeconds`).
    pub fn delete(
        &self,
        k: usize,
        ns: &str,
        name: &str,
        grace: Option<i64>,
    ) -> Result<Arc<Obj>, ApiError> {
        let t = &self.tables[k];
        let kind = t.kind;
        let key = Self::key(kind, ns, name);
        let mut inner = t.inner.lock().unwrap();
        if k == POD && grace != Some(0) {
            let Some(old) = inner.objs.get(&key).cloned() else {
                return Err(ApiError::not_found(&format!("pods \"{name}\"")));
            };
            if !old.meta.node_name.is_empty() {
                let mut v = Self::decode(&old);
                let period = grace
                    .or_else(|| v["spec"]["terminationGracePeriodSeconds"].as_i64())
                    .unwrap_or(30);
                if v["metadata"]["deletionTimestamp"].is_null() {
                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs() as i64)
                        .unwrap_or(0);
                    v["metadata"]["deletionTimestamp"] =
                        Value::String(crate::proto::rfc3339(now + period, 0, 0));
                }
                v["metadata"]["deletionGracePeriodSeconds"] = Value::from(period);
                let rv = self.rv.fetch_add(1, Relaxed) + 1;
                let obj = Self::encode(kind, v, rv, old.created, old.writer.clone());
                inner.insert(key, obj.clone());
                self.publish(t, &mut inner, EventType::Modified, obj.clone());
                return Ok(obj);
            }
        }
        let old = inner
            .remove(&key)
            .ok_or_else(|| ApiError::not_found(&format!("{} \"{}\"", kind.plural, name)))?;
        let rv = self.rv.fetch_add(1, Relaxed) + 1;
        // Deleted events carry the last state with the deletion's version.
        let obj = Arc::new(Obj {
            rv,
            meta: old.meta.clone(),
            json: old.json.clone(),
            created: old.created,
            writer: old.writer.clone(),
        });
        self.publish(t, &mut inner, EventType::Deleted, obj.clone());
        Ok(obj)
    }

    /// Subscribe to a table's events. `from_rv == 0` means "from now, after
    /// synthesizing ADDED for everything that exists", which is the apiserver
    /// behaviour for an unversioned watch. Otherwise events after `from_rv`
    /// are replayed from history, or `410 Gone` if compacted. Subscription
    /// and replay happen under the table lock so no event is missed or
    /// duplicated.
    pub fn watch(
        &self,
        k: usize,
        ns: Option<&str>,
        f: &Filter,
        from_rv: u64,
    ) -> Result<(Vec<Arc<Event>>, broadcast::Receiver<Arc<Event>>), ApiError> {
        let t = &self.tables[k];
        let inner = t.inner.lock().unwrap();
        let rx = t.tx.subscribe();
        let matches = |o: &Obj| ns.is_none_or(|n| o.meta.namespace == n) && f.matches(&o.meta);
        let replay = if from_rv == 0 {
            inner
                .objs
                .values()
                .filter(|o| matches(o))
                .map(|o| {
                    Arc::new(Event {
                        rv: o.rv,
                        ty: EventType::Added,
                        obj: o.clone(),
                    })
                })
                .collect()
        } else {
            if from_rv < inner.compacted_rv {
                return Err(ApiError::gone(format!(
                    "too old resource version: {} ({})",
                    from_rv, inner.compacted_rv
                )));
            }
            inner
                .history
                .iter()
                .filter(|e| e.rv > from_rv && matches(&e.obj))
                .cloned()
                .collect()
        };
        Ok((replay, rx))
    }
}

pub fn rfc3339_now() -> String {
    let secs = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    // Civil-from-days (Howard Hinnant), good for any date in range.
    let days = (secs / 86400) as i64;
    let rem = secs % 86400;
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        y,
        m,
        d,
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_patch_watch() {
        let s = Store::new();
        let n = s
            .create(
                NODE,
                "",
                json!({"metadata": {"name": "n1", "labels": {"kwok-group": "0"}}}),
            )
            .unwrap();
        assert_eq!(n.meta.name, "n1");
        let (rv, items) = s.list(
            NODE,
            None,
            &Filter {
                labels: Some(LabelSelector::parse("kwok-group=0").unwrap()),
                fields: None,
            },
        );
        assert_eq!(items.len(), 1);
        let (replay, mut rx) = s.watch(NODE, None, &Filter::default(), rv).unwrap();
        assert!(replay.is_empty());
        let p = br#"{"status":{"conditions":[{"type":"Ready","status":"True"}]}}"#;
        let n2 = s
            .patch(NODE, "", "n1", "application/merge-patch+json", p, true)
            .unwrap();
        assert!(n2.meta.ready);
        assert_eq!(s.stats.nodes_ready.load(Relaxed), 1);
        let ev = rx.try_recv().unwrap();
        assert_eq!(ev.ty, EventType::Modified);
        assert_eq!(ev.rv, n2.rv);
        // Stale update conflicts.
        let stale = json!({"metadata": {"name": "n1", "resourceVersion": n.rv.to_string()}});
        assert_eq!(
            s.update(NODE, "", "n1", stale, false).unwrap_err().code,
            409
        );
        // Replay from an older version.
        let (replay, _) = s.watch(NODE, None, &Filter::default(), n.rv).unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(rfc3339_now().len(), 20);
    }

    #[test]
    fn lease_fast_path() {
        let s = Store::new();
        let l = s
            .create(
                LEASE,
                "kube-node-lease",
                json!({"metadata": {"name": "n1"}, "spec": {"renewTime": "t0"}}),
            )
            .unwrap();
        let body = String::from_utf8(l.json.to_vec())
            .unwrap()
            .replace("t0", "t1");
        let l2 = s
            .renew_lease("kube-node-lease", "n1", body.as_bytes())
            .unwrap()
            .unwrap();
        assert!(l2.rv > l.rv);
        let v: Value = serde_json::from_slice(&l2.json).unwrap();
        assert_eq!(v["metadata"]["resourceVersion"], l2.rv.to_string());
        assert_eq!(v["spec"]["renewTime"], "t1");
        // Stale version conflicts; missing version falls back.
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
    }

    #[test]
    fn pod_running_latency() {
        let s = Store::new();
        s.create(
            POD,
            "default",
            json!({"metadata": {"name": "p"}, "spec": {"nodeName": "n1"}}),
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
        s.patch(
            POD,
            "default",
            "p",
            "application/merge-patch+json",
            br#"{"status":{"phase":"Running","podIP":"10.0.0.1"}}"#,
            true,
        )
        .unwrap();
        assert_eq!(s.stats.pods_running.load(Relaxed), 1);
        assert_eq!(s.stats.pod_running_latency_us.lock().unwrap().len(), 1);
        let graceful = s.delete(POD, "default", "p", Some(5)).unwrap();
        assert_eq!(s.count(POD), 1);
        let v: Value = serde_json::from_slice(&graceful.json).unwrap();
        assert_eq!(v["metadata"]["deletionGracePeriodSeconds"], 5);
        assert!(v["metadata"]["deletionTimestamp"].is_string());
        s.delete(POD, "default", "p", Some(0)).unwrap();
        assert_eq!(s.count(POD), 0);
    }
}
