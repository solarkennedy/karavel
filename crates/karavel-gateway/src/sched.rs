//! The scheduler on the state machine (ARCHITECTURE.md §6 "Commit path").
//!
//! One coordinator thread keeps the columnar node table and the queue of
//! unbound pods current from the store's watch cursors, then runs the
//! in-process scheduler (`karavel_core::sched`) over the queue in cycles.
//! A binding is a `Put` of the pod with `spec.nodeName` set, conditional
//! on the version the pod had when it was queued, submitted through the
//! store like any other write: it is in the log, fsynced, and visible to
//! kubelet's watch when the applier publishes it. Capacity is asserted
//! under the binder's lock against the table before the write and the
//! reservation is released if the write conflicts (the pod changed or
//! went away), so no node is ever overcommitted by this scheduler.
//!
//! Scope today: resource requests, `nodeSelector`, required node affinity
//! `In` terms, tolerations, Ready and unschedulable flags. Topology spread
//! and inter-pod affinity are implemented in the scheduler but not yet
//! fed from live pods; priorities and preemption are not implemented
//! (COMPATIBILITY.md). Pods naming another scheduler are left alone.

use crate::store::{EventType, Filter, Store, WatchErr, WatchRx, EVENT, NODE, POD};
use karavel_core::sched::{
    quantity, Binder, Binding, Effect, NodeSpec, NodeTable, PodRequest, PodTable, Resources,
    Scheduler, SchedulerConfig, SpreadIndex, Taint, Toleration, Verdict,
};
use karavel_k8s_proto::k8s::io::api::core::v1 as core;
use prost::Message;
use rustc_hash::FxHashMap;
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

#[derive(Debug, Clone)]
pub struct LiveOpts {
    pub cfg: SchedulerConfig,
    /// Most pods one scheduling cycle takes from the queue.
    pub max_per_cycle: usize,
    /// How long intake waits for events when nothing is queued.
    pub idle: Duration,
    /// Back-off for a pod found unschedulable, unless the node set changes.
    pub retry_after: Duration,
    /// Record the scheduler's Events: `Scheduled` on a bind,
    /// `FailedScheduling` on a pod's first failed attempt, as upstream's
    /// scheduler does and clients (the conformance suite among them)
    /// wait for. One Event per bind on the pod-creation path; off for a
    /// measurement that does not want it.
    pub events: bool,
}

impl Default for LiveOpts {
    fn default() -> Self {
        LiveOpts {
            cfg: SchedulerConfig::default(),
            max_per_cycle: 50_000,
            idle: Duration::from_millis(2),
            retry_after: Duration::from_secs(1),
            events: true,
        }
    }
}

#[derive(Default)]
pub struct LiveStats {
    pub cycles: AtomicU64,
    /// Scheduler Events the store refused.
    pub event_failures: AtomicU64,
    pub scheduled: AtomicU64,
    /// Capacity rejections at bind time (retried).
    pub rejected: AtomicU64,
    /// Bindings whose conditional write conflicted (pod changed or gone).
    pub dropped: AtomicU64,
    /// Pods currently queued and currently found unschedulable.
    pub pending: AtomicU64,
    pub unschedulable: AtomicU64,
    pub nodes: AtomicU64,
    pub events: AtomicU64,
    /// Relists after a lagged watch.
    pub resyncs: AtomicU64,
    pub attempts: AtomicU64,
    pub attempt_ns_total: AtomicU64,
    pub bind_ns_total: AtomicU64,
    pub binds: AtomicU64,
}

pub struct LiveScheduler {
    pub stats: Arc<LiveStats>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl LiveScheduler {
    pub fn spawn(store: Arc<Store>, opts: LiveOpts) -> LiveScheduler {
        let stats = Arc::new(LiveStats::default());
        let stop = Arc::new(AtomicBool::new(false));
        let (s2, st2) = (stats.clone(), stop.clone());
        let handle = std::thread::Builder::new()
            .name("scheduler".into())
            .spawn(move || Live::new(store, opts, s2, st2).run())
            .expect("scheduler thread");
        LiveScheduler {
            stats,
            stop,
            handle: Some(handle),
        }
    }

    pub fn stop(mut self) {
        self.stop.store(true, Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

pub(crate) type PodKey = (Arc<str>, Arc<str>);

struct Pending {
    rv: u64,
    /// For the Events' involvedObject.
    uid: String,
    req: Resources,
    required: Vec<Vec<(String, String)>>,
    toleration_set: u32,
    attempts: u32,
    next_try: Instant,
}

struct Live {
    store: Arc<Store>,
    opts: LiveOpts,
    stats: Arc<LiveStats>,
    stop: Arc<AtomicBool>,
    rt: tokio::runtime::Runtime,
    nodes: NodeTable,
    /// Bumped when a slot is removed, so a stale release is ignored.
    slot_gen: Vec<u32>,
    pods: PodTable,
    spread: SpreadIndex,
    pending: FxHashMap<PodKey, Pending>,
    /// Bound pods whose requests are reserved: node slot, slot generation.
    bound: FxHashMap<PodKey, (u32, u32, Resources)>,
    node_rx: Option<WatchRx>,
    pod_rx: Option<WatchRx>,
    nodes_changed: bool,
}

fn effect(s: &str) -> Option<Effect> {
    match s {
        "NoSchedule" => Some(Effect::NoSchedule),
        "PreferNoSchedule" => Some(Effect::PreferNoSchedule),
        "NoExecute" => Some(Effect::NoExecute),
        _ => None,
    }
}

fn node_spec(n: &core::Node, ready: bool) -> NodeSpec {
    let md = n.metadata.clone().unwrap_or_default();
    let spec = n.spec.clone().unwrap_or_default();
    let status = n.status.clone().unwrap_or_default();
    let alloc = if status.allocatable.is_empty() {
        &status.capacity
    } else {
        &status.allocatable
    };
    let q = |k: &str| alloc.get(k).and_then(|q| q.string.as_deref());
    let allocatable = Resources::new(
        q("cpu").and_then(quantity::cpu_milli).unwrap_or(0),
        q("memory").and_then(quantity::bytes).unwrap_or(0),
        q("pods").and_then(quantity::count).unwrap_or(0),
    );
    let name = md.name.unwrap_or_default();
    // `metadata.name` as a label, so a required term's `matchFields`
    // (what the DaemonSet controller pins its pods with) is one more
    // label term.
    let labels = md
        .labels
        .into_iter()
        .chain(std::iter::once(("metadata.name".to_string(), name.clone())))
        .collect();
    NodeSpec {
        name,
        allocatable,
        labels,
        taints: spec
            .taints
            .iter()
            .filter_map(|t| {
                Some(Taint {
                    key: t.key.clone()?,
                    value: t.value.clone().unwrap_or_default(),
                    effect: effect(t.effect.as_deref()?)?,
                })
            })
            .collect(),
        unschedulable: spec.unschedulable.unwrap_or(false),
        not_ready: !ready,
    }
}

/// Requests as upstream computes them: sum over containers, max with each
/// init container. Pods count as one.
fn requests(spec: &core::PodSpec) -> Resources {
    let (mut cpu, mut mem) = (0i64, 0i64);
    for c in &spec.containers {
        if let Some(r) = &c.resources {
            cpu += r
                .requests
                .get("cpu")
                .and_then(|q| q.string.as_deref())
                .and_then(quantity::cpu_milli)
                .unwrap_or(0);
            mem += r
                .requests
                .get("memory")
                .and_then(|q| q.string.as_deref())
                .and_then(quantity::bytes)
                .unwrap_or(0);
        }
    }
    for c in &spec.init_containers {
        if let Some(r) = &c.resources {
            cpu = cpu.max(
                r.requests
                    .get("cpu")
                    .and_then(|q| q.string.as_deref())
                    .and_then(quantity::cpu_milli)
                    .unwrap_or(0),
            );
            mem = mem.max(
                r.requests
                    .get("memory")
                    .and_then(|q| q.string.as_deref())
                    .and_then(quantity::bytes)
                    .unwrap_or(0),
            );
        }
    }
    Resources::new(cpu, mem, 1)
}

fn ours(spec: &core::PodSpec) -> bool {
    matches!(
        spec.scheduler_name.as_deref(),
        None | Some("") | Some("default-scheduler")
    )
}

impl Live {
    fn new(
        store: Arc<Store>,
        opts: LiveOpts,
        stats: Arc<LiveStats>,
        stop: Arc<AtomicBool>,
    ) -> Live {
        Live {
            store,
            opts,
            stats,
            stop,
            rt: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime"),
            nodes: NodeTable::new(),
            slot_gen: Vec::new(),
            pods: PodTable::new(),
            spread: SpreadIndex::new(),
            pending: FxHashMap::default(),
            bound: FxHashMap::default(),
            node_rx: None,
            pod_rx: None,
            nodes_changed: false,
        }
    }

    /// (Re)list everything and start the cursors. Also the recovery from a
    /// lagged watch: the table is rebuilt from the published state.
    fn resync(&mut self) {
        self.nodes = NodeTable::new();
        self.slot_gen.clear();
        self.pending.clear();
        self.bound.clear();
        let (nodes, node_rx) = self
            .store
            .watch(NODE, None, &Filter::default(), 0)
            .expect("node watch");
        for ev in nodes {
            self.on_node(ev.ty, &ev.obj);
        }
        let (pods, pod_rx) = self
            .store
            .watch(POD, None, &Filter::default(), 0)
            .expect("pod watch");
        for ev in pods {
            self.on_pod(ev.ty, &ev.obj);
        }
        self.node_rx = Some(node_rx);
        self.pod_rx = Some(pod_rx);
        self.nodes_changed = true;
    }

    fn on_node(&mut self, ty: EventType, obj: &crate::store::Obj) {
        self.stats.events.fetch_add(1, Relaxed);
        self.nodes_changed = true;
        match ty {
            EventType::Deleted => {
                if let Some(slot) = self.nodes.slot_of(&obj.meta.name) {
                    self.nodes.remove(slot);
                    self.slot_gen[slot as usize] += 1;
                }
            }
            _ => {
                let Some(bytes) = obj.proto() else { return };
                let Ok(n) = core::Node::decode(bytes.as_ref()) else {
                    return;
                };
                let slot = self.nodes.add(node_spec(&n, obj.meta.ready));
                if slot as usize >= self.slot_gen.len() {
                    self.slot_gen.resize(slot as usize + 1, 0);
                }
            }
        }
        self.stats.nodes.store(self.nodes.live() as u64, Relaxed);
    }

    fn on_pod(&mut self, ty: EventType, obj: &crate::store::Obj) {
        self.stats.events.fetch_add(1, Relaxed);
        let key: PodKey = (
            Arc::from(obj.meta.namespace.as_str()),
            Arc::from(obj.meta.name.as_str()),
        );
        if ty == EventType::Deleted {
            self.pending.remove(&key);
            if let Some((slot, gen, req)) = self.bound.remove(&key) {
                if self.slot_gen.get(slot as usize) == Some(&gen) {
                    self.nodes.release(slot, &req);
                }
            }
            return;
        }
        let Some(bytes) = obj.proto() else { return };
        let Ok(p) = core::Pod::decode(bytes.as_ref()) else {
            return;
        };
        let spec = p.spec.unwrap_or_default();
        let deleting = p
            .metadata
            .as_ref()
            .is_some_and(|m| m.deletion_timestamp.is_some());
        let uid = p
            .metadata
            .as_ref()
            .and_then(|m| m.uid.clone())
            .unwrap_or_default();
        if !obj.meta.node_name.is_empty() {
            // Bound, by us or by anyone: account for it once.
            self.pending.remove(&key);
            if !self.bound.contains_key(&key) {
                let req = requests(&spec);
                if let Some(slot) = self.nodes.slot_of(&obj.meta.node_name) {
                    // Outside bindings may overcommit; upstream's cache
                    // records them regardless, so do we.
                    if !self.nodes.reserve(slot, &req) {
                        self.nodes.force_reserve(slot, &req);
                    }
                    self.bound
                        .insert(key, (slot, self.slot_gen[slot as usize], req));
                }
            }
            return;
        }
        if deleting || !ours(&spec) {
            self.pending.remove(&key);
            return;
        }
        let mut required: Vec<Vec<(String, String)>> = spec
            .node_selector
            .iter()
            .map(|(k, v)| vec![(k.clone(), v.clone())])
            .collect();
        if let Some(req) = spec
            .affinity
            .as_ref()
            .and_then(|a| a.node_affinity.as_ref())
            .and_then(|na| {
                na.required_during_scheduling_ignored_during_execution
                    .as_ref()
            })
        {
            // One term (AND of expressions); several terms are an OR
            // upstream, which the request model does not express yet.
            if let Some(term) = req.node_selector_terms.first() {
                for e in &term.match_expressions {
                    if e.operator.as_deref() == Some("In") {
                        let k = e.key.clone().unwrap_or_default();
                        required.push(e.values.iter().map(|v| (k.clone(), v.clone())).collect());
                    }
                }
                // Upstream supports `metadata.name` alone here.
                for e in &term.match_fields {
                    if e.operator.as_deref() == Some("In")
                        && e.key.as_deref() == Some("metadata.name")
                    {
                        required.push(
                            e.values
                                .iter()
                                .map(|v| ("metadata.name".to_string(), v.clone()))
                                .collect(),
                        );
                    }
                }
            }
        }
        let tolerations: Vec<Toleration> = spec
            .tolerations
            .iter()
            .map(|t| Toleration {
                key: t.key.clone().filter(|k| !k.is_empty()),
                value: if t.operator.as_deref() == Some("Exists") {
                    None
                } else {
                    Some(t.value.clone().unwrap_or_default())
                },
                effect: t.effect.as_deref().and_then(effect),
            })
            .collect();
        let toleration_set = self.pods.intern_tolerations(tolerations);
        let attempts = self.pending.get(&key).map(|p| p.attempts).unwrap_or(0);
        self.pending.insert(
            key,
            Pending {
                rv: obj.rv,
                uid,
                req: requests(&spec),
                required,
                toleration_set,
                attempts,
                next_try: Instant::now(),
            },
        );
    }

    /// Drain the cursors, waiting at most `wait` for the first event.
    /// Returns false when the store is gone.
    fn intake(&mut self, wait: Duration) -> bool {
        let mut node_rx = self.node_rx.take().expect("cursor");
        let mut pod_rx = self.pod_rx.take().expect("cursor");
        let mut events: Vec<(bool, Arc<crate::store::Event>)> = Vec::new();
        let mut lagged = false;
        let mut closed = false;
        self.rt.block_on(async {
            let mut wait = wait;
            loop {
                let got = tokio::select! {
                    r = node_rx.recv() => r.map(|e| (true, e)),
                    r = pod_rx.recv() => r.map(|e| (false, e)),
                    _ = tokio::time::sleep(wait) => break,
                };
                wait = Duration::ZERO;
                match got {
                    Ok(e) => events.push(e),
                    Err(WatchErr::Lagged) => {
                        lagged = true;
                        break;
                    }
                    Err(WatchErr::Closed) => {
                        closed = true;
                        break;
                    }
                }
                if events.len() >= 65_536 {
                    break;
                }
            }
        });
        self.node_rx = Some(node_rx);
        self.pod_rx = Some(pod_rx);
        if closed {
            return false;
        }
        if lagged {
            self.stats.resyncs.fetch_add(1, Relaxed);
            self.resync();
            return true;
        }
        for (is_node, ev) in events {
            if is_node {
                self.on_node(ev.ty, &ev.obj);
            } else {
                self.on_pod(ev.ty, &ev.obj);
            }
        }
        true
    }

    fn run(mut self) {
        self.resync();
        while !self.stop.load(Relaxed) {
            let now = Instant::now();
            let ready = self.pending.values().any(|p| p.next_try <= now);
            let wait = if ready {
                Duration::ZERO
            } else {
                self.opts.idle
            };
            if !self.intake(wait) {
                return;
            }
            if self.nodes_changed {
                self.nodes_changed = false;
                let now = Instant::now();
                for p in self.pending.values_mut() {
                    p.next_try = now;
                }
            }
            self.stats.pending.store(self.pending.len() as u64, Relaxed);
            self.cycle();
        }
    }

    /// One Event from the scheduler, as upstream's recorder writes them.
    fn event(&self, k: &PodKey, uid: &str, ty: &str, reason: &str, message: &str) {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default();
        let ts = crate::proto::rfc3339(now.as_secs() as i64, 0, 0);
        let ev = json!({
            "metadata": {"name": format!("{}.{:x}", k.1, now.as_nanos()), "namespace": k.0.as_ref()},
            "involvedObject": {"kind": "Pod", "apiVersion": "v1", "namespace": k.0.as_ref(), "name": k.1.as_ref(), "uid": uid},
            "reason": reason, "message": message, "type": ty,
            "source": {"component": "default-scheduler"},
            "reportingComponent": "default-scheduler", "reportingInstance": "default-scheduler-karavel",
            "firstTimestamp": ts, "lastTimestamp": ts, "count": 1,
        });
        if let Err(e) = self.store.create(EVENT, &k.0, ev) {
            self.stats.event_failures.fetch_add(1, Relaxed);
            if self.stats.event_failures.load(Relaxed) == 1 {
                eprintln!(
                    "scheduler: event for {}/{} not recorded: {}",
                    k.0, k.1, e.message
                );
            }
        }
    }

    fn cycle(&mut self) {
        let now = Instant::now();
        if self.nodes.live() == 0 {
            return;
        }
        let mut keys: Vec<PodKey> = self
            .pending
            .iter()
            .filter(|(_, p)| p.next_try <= now)
            .map(|(k, _)| k.clone())
            .take(self.opts.max_per_cycle)
            .collect();
        if keys.is_empty() {
            return;
        }
        keys.sort();
        let reqs: Vec<PodRequest> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let p = &self.pending[k];
                PodRequest {
                    id: i as u32,
                    req: p.req,
                    required: p
                        .required
                        .iter()
                        .map(|term| {
                            term.iter()
                                .filter_map(|kv| self.nodes.label_kv.lookup(kv))
                                .collect()
                        })
                        .collect(),
                    preferred: vec![],
                    toleration_set: p.toleration_set,
                    spread: vec![],
                    member_of: vec![],
                    affinity: vec![],
                    sym: vec![],
                }
            })
            .collect();
        let binder = StoreBinder {
            store: &self.store,
            nodes: &self.nodes,
            keys: &keys,
            rvs: keys.iter().map(|k| self.pending[k].rv).collect(),
            lock: Mutex::new(()),
            outcome: Mutex::new(vec![None; keys.len()]),
            stats: &self.stats,
        };
        let sched = Scheduler::new(&self.nodes, &self.pods, &self.spread, self.opts.cfg.clone());
        let rs = sched.run(&reqs, &binder);
        let outcome = binder.outcome.into_inner().unwrap();
        let mut unschedulable = 0u64;
        // Pods found unschedulable on their first attempt get the
        // PodScheduled=False condition upstream's scheduler sets, once.
        let mut marks: Vec<(PodKey, u64)> = Vec::new();
        let mut scheduled: Vec<(PodKey, String, String)> = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            match outcome[i] {
                Some(Ok(slot)) => {
                    let p = self.pending.remove(k).expect("queued");
                    if self.opts.events {
                        scheduled.push((
                            k.clone(),
                            p.uid.clone(),
                            self.nodes.name(slot).to_string(),
                        ));
                    }
                    self.bound
                        .insert(k.clone(), (slot, self.slot_gen[slot as usize], p.req));
                }
                Some(Err(())) => {
                    // The conditional write lost: the pod changed under us.
                    // Re-read it now rather than trusting the cursor's order
                    // relative to this cycle; intake refines it later.
                    match self.store.get(POD, &k.0, &k.1) {
                        Some(o) if o.meta.node_name.is_empty() => {
                            let p = self.pending.get_mut(k).expect("queued");
                            p.rv = o.rv;
                            p.next_try = Instant::now();
                        }
                        _ => {
                            self.pending.remove(k);
                        }
                    }
                }
                None => {
                    let p = self.pending.get_mut(k).expect("queued");
                    p.attempts += 1;
                    p.next_try = Instant::now() + self.opts.retry_after;
                    unschedulable += 1;
                    if p.attempts == 1 {
                        marks.push((k.clone(), p.rv));
                    }
                }
            }
        }
        if !marks.is_empty() {
            let n = self.nodes.len();
            let message = format!("0/{n} nodes are available: no node fits the pod's constraints.");
            let results = self.store.mark_unschedulable(&marks, &message);
            for ((k, _), r) in marks.iter().zip(results) {
                // The pod moved on under us; the next intake refines it.
                if let (Ok(rv), Some(p)) = (r, self.pending.get_mut(k)) {
                    p.rv = rv;
                }
            }
            if self.opts.events {
                for (k, _) in &marks {
                    let uid = self
                        .pending
                        .get(k)
                        .map(|p| p.uid.clone())
                        .unwrap_or_default();
                    self.event(k, &uid, "Warning", "FailedScheduling", &message);
                }
            }
        }
        for (k, uid, node) in &scheduled {
            let message = format!("Successfully assigned {}/{} to {node}", k.0, k.1);
            self.event(k, uid, "Normal", "Scheduled", &message);
        }
        let s = &self.stats;
        s.cycles.fetch_add(1, Relaxed);
        s.scheduled.fetch_add(rs.scheduled, Relaxed);
        s.rejected.fetch_add(rs.rejected, Relaxed);
        s.dropped.fetch_add(rs.dropped, Relaxed);
        s.unschedulable.store(unschedulable, Relaxed);
        s.attempts.fetch_add(rs.attempt_ns.len() as u64, Relaxed);
        s.attempt_ns_total.fetch_add(
            rs.attempt_ns.iter().map(|&n| n as u64).sum::<u64>(),
            Relaxed,
        );
    }
}

/// The apply side: capacity under one lock, then the conditional write.
struct StoreBinder<'a> {
    store: &'a Store,
    nodes: &'a NodeTable,
    keys: &'a [PodKey],
    rvs: Vec<u64>,
    lock: Mutex<()>,
    /// Per pod: bound to slot, or conflicted.
    outcome: Mutex<Vec<Option<Result<u32, ()>>>>,
    stats: &'a LiveStats,
}

impl Binder for StoreBinder<'_> {
    fn bind(&self, batch: &[Binding], out: &mut Vec<Verdict>) {
        let mut reserved: Vec<bool> = Vec::with_capacity(batch.len());
        {
            let _g = self.lock.lock().unwrap();
            for b in batch {
                reserved.push(self.nodes.reserve(b.node, &b.req));
            }
        }
        let binds: Vec<crate::store::Bind> = batch
            .iter()
            .zip(&reserved)
            .filter(|(_, &r)| r)
            .map(|(b, _)| {
                let (ns, name) = &self.keys[b.pod as usize];
                crate::store::Bind {
                    ns: ns.to_string(),
                    name: name.to_string(),
                    node: self.nodes.name(b.node).to_string(),
                    expected_rv: self.rvs[b.pod as usize],
                }
            })
            .collect();
        let t = Instant::now();
        let results = self.store.bind_pods(&binds);
        self.stats
            .bind_ns_total
            .fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
        self.stats.binds.fetch_add(1, Relaxed);
        let mut results = results.into_iter();
        let mut outcome = self.outcome.lock().unwrap();
        for (b, r) in batch.iter().zip(&reserved) {
            if !r {
                out.push(Verdict::Rejected);
                continue;
            }
            match results.next().expect("one result per bind") {
                Ok(_) => {
                    outcome[b.pod as usize] = Some(Ok(b.node));
                    out.push(Verdict::Bound);
                }
                Err(e) => {
                    let (ns, name) = &self.keys[b.pod as usize];
                    eprintln!("scheduler: bind of {ns}/{name} dropped: {e:?}");
                    self.nodes.release(b.node, &b.req);
                    outcome[b.pod as usize] = Some(Err(()));
                    out.push(Verdict::Dropped);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn node(name: &str, zone: &str, pods: u32) -> serde_json::Value {
        json!({
            "metadata": {"name": name, "labels": {"zone": zone}},
            "spec": {"taints": [{"key": "kwok.x-k8s.io/node", "value": "fake", "effect": "NoSchedule"}]},
            "status": {
                "allocatable": {"cpu": "4", "memory": "8Gi", "pods": pods.to_string()},
                "conditions": [{"type": "Ready", "status": "True"}],
            },
        })
    }

    fn pod(
        name: &str,
        cpu: &str,
        selector: Option<(&str, &str)>,
        tolerate: bool,
    ) -> serde_json::Value {
        let mut v = json!({
            "metadata": {"name": name},
            "spec": {"containers": [{"name": "c", "image": "x",
                "resources": {"requests": {"cpu": cpu, "memory": "100Mi"}}}]},
        });
        if let Some((k, val)) = selector {
            v["spec"]["nodeSelector"] = json!({k: val});
        }
        if tolerate {
            v["spec"]["tolerations"] = json!([{"key": "kwok.x-k8s.io/node", "operator": "Exists", "effect": "NoSchedule"}]);
        }
        v
    }

    fn wait(store: &Store, f: impl Fn() -> bool) {
        let t = Instant::now();
        while !f() {
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "timed out; bound {}",
                store.stats.pods_bound.load(Relaxed)
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn places_pods_within_capacity_and_selectors() {
        let store = Arc::new(Store::new());
        store.create(NODE, "", node("n-a", "east", 10)).unwrap();
        store.create(NODE, "", node("n-b", "west", 10)).unwrap();
        // A pod bound by hand before the scheduler starts counts against n-a.
        let mut pre = pod("pre", "3", None, true);
        pre["spec"]["nodeName"] = json!("n-a");
        store.create(POD, "default", pre).unwrap();
        let mut o = LiveOpts::default();
        o.cfg.threads = 2;
        o.retry_after = Duration::from_millis(50);
        let sched = LiveScheduler::spawn(store.clone(), o);

        // Five schedulable pods (500m each): n-a has 1 cpu left, n-b has 4.
        for i in 0..5 {
            store
                .create(POD, "default", pod(&format!("p{i}"), "500m", None, true))
                .unwrap();
        }
        // One pinned to the west zone; one that tolerates nothing; one
        // that cannot fit anywhere.
        store
            .create(
                POD,
                "default",
                pod("west", "500m", Some(("zone", "west")), true),
            )
            .unwrap();
        store
            .create(POD, "default", pod("notol", "100m", None, false))
            .unwrap();
        store
            .create(POD, "default", pod("huge", "100", None, true))
            .unwrap();
        wait(&store, || store.stats.pods_bound.load(Relaxed) >= 6);
        let bound = |name: &str| {
            store
                .get(POD, "default", name)
                .unwrap()
                .meta
                .node_name
                .clone()
        };
        let mut on_a = 0;
        let mut cpu_a = 3000;
        let mut cpu_b = 0;
        for i in 0..5 {
            match bound(&format!("p{i}")).as_str() {
                "n-a" => {
                    on_a += 1;
                    cpu_a += 500;
                }
                "n-b" => cpu_b += 500,
                other => panic!("p{i} on {other:?}"),
            }
        }
        assert!(on_a <= 2, "n-a had one cpu free, got {on_a} pods");
        assert_eq!(bound("west"), "n-b");
        let mut pinned = pod("pinned", "100m", None, true);
        pinned["spec"]["affinity"] = json!({"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
            "nodeSelectorTerms": [{"matchFields": [{"key": "metadata.name", "operator": "In", "values": ["n-b"]}]}]}}});
        store.create(POD, "default", pinned).unwrap();
        let t0 = Instant::now();
        while bound("pinned").is_empty() && t0.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(bound("pinned"), "n-b", "matchFields metadata.name");
        // Gone again, so the capacity arithmetic below holds.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(store.delete(POD, "default", "pinned", Some(0)))
            .unwrap();
        std::thread::sleep(Duration::from_millis(200));
        cpu_b += 500;
        assert!(cpu_a <= 4000 && cpu_b <= 4000);
        // Both are retried every second; under a loaded test host the
        // first attempt can take a while to be counted.
        let t0 = Instant::now();
        while sched.stats.unschedulable.load(Relaxed) < 2 && t0.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(bound("notol"), "", "untolerated taint");
        assert_eq!(bound("huge"), "", "does not fit");
        assert_eq!(sched.stats.unschedulable.load(Relaxed), 2);
        // The conditions upstream sets: PodScheduled=True from the bind,
        // PodScheduled=False/Unschedulable on the pods without a node.
        let cond = |name: &str| -> (String, String) {
            let v: Value =
                serde_json::from_slice(&store.get(POD, "default", name).unwrap().json()).unwrap();
            let c = v["status"]["conditions"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .find(|c| c["type"] == "PodScheduled")
                .unwrap_or_else(|| panic!("{name}: no PodScheduled condition in {v}"));
            (
                c["status"].as_str().unwrap_or("").to_string(),
                c["reason"].as_str().unwrap_or("").to_string(),
            )
        };
        assert_eq!(cond("p1"), ("True".into(), String::new()));
        let t0 = Instant::now();
        while cond("huge").0 != "False" && t0.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(cond("huge"), ("False".into(), "Unschedulable".into()));
        assert_eq!(cond("notol"), ("False".into(), "Unschedulable".into()));
        // The scheduler's Events, as upstream's recorder writes them.
        let (_, events) = store.list(EVENT, Some("default"), &Filter::default());
        let reasons = |name: &str| -> Vec<String> {
            events
                .iter()
                .map(|e| serde_json::from_slice::<Value>(&e.json()).unwrap())
                .filter(|v| v["involvedObject"]["name"] == name)
                .map(|v| v["reason"].as_str().unwrap_or("").to_string())
                .collect()
        };
        assert_eq!(reasons("p1"), vec!["Scheduled"]);
        assert_eq!(reasons("huge"), vec!["FailedScheduling"]);
        // Deleting a pod frees its node; a new node makes the pinned-out
        // pod schedulable.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(store.delete(POD, "default", "p0", Some(0)))
            .unwrap();
        store.create(NODE, "", node("n-c", "west", 10)).unwrap();
        let mut big = pod("big", "100", None, true);
        big["spec"]["containers"][0]["resources"]["requests"]["cpu"] = json!("1");
        store.create(POD, "default", big).unwrap();
        wait(&store, || store.stats.pods_bound.load(Relaxed) >= 8); // the pinned pod was the 7th
        assert!(!bound("big").is_empty());
        assert_eq!(sched.stats.dropped.load(Relaxed), 0);
        sched.stop();
    }
}
