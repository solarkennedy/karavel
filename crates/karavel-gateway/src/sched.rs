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
//! `In` terms, tolerations, Ready and unschedulable flags, and the
//! constraints between pods: `topologySpreadConstraints` and
//! `podAffinity` / `podAntiAffinity`, required and preferred, own and
//! symmetric. Those are counters per (namespaces, selector, topology
//! key) kept in `karavel_core::sched::SpreadIndex`; this file registers a
//! group the first time a pod names one, counts into it the bound pods
//! that match (those already there, then each as it is bound or goes),
//! and re-checks the hard ones under the binder's lock before a write.
//! Pods are placed highest priority first, and one that fits nowhere
//! makes room for itself among pods of lower priority (`Live::preempt`).
//! Pods naming another scheduler are left alone.

use crate::store::{EventType, Filter, Store, WatchErr, WatchRx, EVENT, NAMESPACE, NODE, POD};
use karavel_core::sched::{
    quantity, tolerates_all, AffinityTerm, Binder, Binding, Effect, NodeSpec, NodeTable,
    PodRequest, PodTable, Resources, Scheduler, SchedulerConfig, SpreadConstraint, SpreadIndex,
    SymTerm, Taint, Toleration, Verdict, NO_DOMAIN,
};
use karavel_k8s_proto::k8s::io::api::core::v1 as core;
use karavel_k8s_proto::k8s::io::apimachinery::pkg::apis::meta::v1 as metav1;
use prost::Message;
use rustc_hash::FxHashMap;
use serde_json::json;
use std::collections::BTreeMap;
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
    /// Pods that made room for themselves, and the pods removed for them.
    pub preemptions: AtomicU64,
    pub victims: AtomicU64,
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
    /// `nodeSelector`: every pair.
    required: Vec<Vec<(String, String)>>,
    /// Required node affinity: any of these terms, each all of its
    /// expressions. Empty: none asked.
    node_terms: Arc<Vec<Vec<NodeExpr>>>,
    /// Preferred node affinity, where a term is one `In` expression:
    /// each `key=value` it names, with the term's weight. (A term of
    /// several expressions is not scored.)
    preferred: Vec<((String, String), i32)>,
    toleration_set: u32,
    attempts: u32,
    next_try: Instant,
    between: Arc<Between>,
    /// `spec.priority`, which admission resolves from the pod's
    /// PriorityClass: higher is placed first, and may make room for
    /// itself among lower (`preempt`, unless `preemptionPolicy: Never`).
    priority: i32,
    preempt: bool,
    /// What it asks of the resources without a column.
    extra: Extra,
    /// When this pod last had pods removed for it: they take a moment
    /// to go, and it does not ask again meanwhile.
    preempted_at: Option<Instant>,
}

/// One expression of a node selector term, on a label or (`matchFields`)
/// on the node's name, which the table carries as the label
/// `metadata.name`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct NodeExpr {
    key: String,
    /// `In`, `NotIn`, `Exists`, `DoesNotExist`, `Gt`, `Lt`.
    op: String,
    values: Vec<String>,
}

/// The nodes a required node affinity leaves: any term, all of its
/// expressions (upstream's `NodeSelector`; a term with no expression
/// selects nothing).
fn eligible(nodes: &NodeTable, terms: &[Vec<NodeExpr>]) -> roaring::RoaringBitmap {
    use roaring::RoaringBitmap;
    let live = nodes.live_slots();
    let with = |e: &NodeExpr, keep: &dyn Fn(&str) -> bool| -> RoaringBitmap {
        let mut bm = RoaringBitmap::new();
        for (v, on) in nodes.label_values(&e.key) {
            if keep(v) {
                bm |= on;
            }
        }
        bm
    };
    let number = |e: &NodeExpr| e.values.first().and_then(|v| v.parse::<i64>().ok());
    let mut any = RoaringBitmap::new();
    for term in terms {
        if term.is_empty() {
            continue;
        }
        let mut all = live.clone();
        for e in term {
            all &= match e.op.as_str() {
                "In" => with(e, &|v| e.values.iter().any(|x| x == v)),
                "NotIn" => &live - with(e, &|v| e.values.iter().any(|x| x == v)),
                "Exists" => with(e, &|_| true),
                "DoesNotExist" => &live - with(e, &|_| true),
                // Integers both sides, as upstream: anything else
                // matches no node.
                "Gt" => match number(e) {
                    Some(n) => with(e, &|v| v.parse::<i64>().is_ok_and(|v| v > n)),
                    None => RoaringBitmap::new(),
                },
                "Lt" => match number(e) {
                    Some(n) => with(e, &|v| v.parse::<i64>().is_ok_and(|v| v < n)),
                    None => RoaringBitmap::new(),
                },
                _ => RoaringBitmap::new(),
            };
        }
        any |= all;
    }
    any
}

/// One requirement of a label selector, values sorted.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Req {
    key: String,
    /// `In` or `NotIn` with `values`; `Exists` or `DoesNotExist` without.
    op: &'static str,
    values: Vec<String>,
}

/// A label selector as a pod carries one (`matchLabels` and
/// `matchExpressions`), in one canonical form, so that two pods naming
/// the same pods name the same group.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct Sel(Vec<Req>);

impl Sel {
    /// `Ok(None)`: no selector, which matches no pod. `Err`: an operator
    /// this does not know.
    fn of(ls: Option<&metav1::LabelSelector>) -> Result<Option<Sel>, String> {
        let Some(ls) = ls else {
            return Ok(None);
        };
        let mut reqs: Vec<Req> = ls
            .match_labels
            .iter()
            .map(|(k, v)| Req {
                key: k.clone(),
                op: "In",
                values: vec![v.clone()],
            })
            .collect();
        for e in &ls.match_expressions {
            let op = match e.operator.as_deref() {
                Some("In") => "In",
                Some("NotIn") => "NotIn",
                Some("Exists") => "Exists",
                Some("DoesNotExist") => "DoesNotExist",
                other => return Err(format!("label selector operator {other:?}")),
            };
            let mut values = e.values.clone();
            values.sort();
            values.dedup();
            reqs.push(Req {
                key: e.key.clone().unwrap_or_default(),
                op,
                values,
            });
        }
        let mut sel = Sel(reqs);
        sel.canon();
        Ok(Some(sel))
    }

    fn canon(&mut self) {
        self.0
            .sort_by(|a, b| (&a.key, a.op, &a.values).cmp(&(&b.key, b.op, &b.values)));
        self.0.dedup();
    }

    /// One more requirement: the label `key` is, or is not, `value`
    /// (`matchLabelKeys`, `mismatchLabelKeys`).
    fn and(&mut self, key: &str, value: &str, equal: bool) {
        self.0.push(Req {
            key: key.to_string(),
            op: if equal { "In" } else { "NotIn" },
            values: vec![value.to_string()],
        });
        self.canon();
    }

    fn matches(&self, labels: &BTreeMap<String, String>) -> bool {
        self.0.iter().all(|r| {
            let has = labels.get(&r.key);
            match r.op {
                "In" => has.is_some_and(|v| r.values.contains(v)),
                "NotIn" => has.is_none_or(|v| !r.values.contains(v)),
                "Exists" => has.is_some(),
                _ => has.is_none(),
            }
        })
    }

    /// The pods of `ns` this selects, for counting the ones already
    /// bound when a group is first registered: through the label index
    /// when the selector has an equality in it.
    fn list(&self, store: &Store, ns: &str) -> Vec<Arc<crate::store::Obj>> {
        let exact = self
            .0
            .iter()
            .find(|r| r.op == "In" && r.values.len() == 1)
            .and_then(|r| {
                crate::selector::LabelSelector::parse(&format!("{}={}", r.key, r.values[0])).ok()
            });
        let filter = Filter {
            labels: exact,
            fields: None,
        };
        let (_, pods) = store.list(POD, Some(ns), &filter);
        pods.into_iter()
            .filter(|p| self.matches(&p.meta.labels))
            .collect()
    }
}

/// A `topologySpreadConstraints` entry.
#[derive(Debug, Clone, PartialEq)]
struct SpreadSpec {
    sel: Sel,
    key: String,
    max_skew: u32,
    hard: bool,
    min_domains: u32,
}

/// A `podAffinity` or `podAntiAffinity` term: the pods it names
/// (`namespaces`, sorted, the carrier's own when the term lists none;
/// `sel`), where (`key`), which way, and required (`weight` `None`) or
/// preferred.
#[derive(Debug, Clone, PartialEq)]
struct TermSpec {
    namespaces: Vec<String>,
    /// `namespaceSelector`, until it is resolved against the namespaces
    /// there are (`Live::resolve`): the term then also names the pods of
    /// every namespace it selects. `None` in a registered term.
    ns_sel: Option<Sel>,
    sel: Sel,
    key: String,
    anti: bool,
    weight: Option<i32>,
}

/// What a pod asks of the pods around it, and what it offers them: its
/// labels.
#[derive(Debug, Default)]
struct Between {
    labels: BTreeMap<String, String>,
    spread: Vec<SpreadSpec>,
    terms: Vec<TermSpec>,
    /// `hostPort`s: protocol, port, and the address it is asked on
    /// (empty: every address of the node).
    ports: Vec<(String, i32, String)>,
    /// A constraint this scheduler does not implement: the pod is left
    /// pending and says so, rather than placed as if it had not asked.
    unsupported: Option<String>,
}

impl Between {
    fn of(ns: &str, labels: &BTreeMap<String, String>, spec: &core::PodSpec) -> Between {
        let mut b = Between {
            labels: labels.clone(),
            ..Default::default()
        };
        // A claim has to be bound to a volume the node can reach, in a
        // zone the node is in, within the node's attach limits: none of
        // which this scheduler knows. Placing the pod as if it had no
        // volume strands it, so it is not placed; the stock scheduler
        // takes such pods (hack/north/volume-handoff.yaml).
        if spec.volumes.iter().any(|v| {
            v.volume_source
                .as_ref()
                .is_some_and(|s| s.persistent_volume_claim.is_some() || s.ephemeral.is_some())
        }) {
            b.unsupported = Some(
                "a PersistentVolumeClaim (volume binding; hand such pods to a stock \
                 kube-scheduler, hack/north/volume-handoff.yaml)"
                    .into(),
            );
        }
        for c in spec.containers.iter().chain(&spec.init_containers) {
            for p in &c.ports {
                if let Some(port) = p.host_port.filter(|p| *p > 0) {
                    let ip = p.host_ip.clone().unwrap_or_default();
                    b.ports.push((
                        p.protocol.clone().unwrap_or_else(|| "TCP".into()),
                        port,
                        if ip == "0.0.0.0" || ip == "::" {
                            String::new()
                        } else {
                            ip
                        },
                    ));
                }
            }
        }
        let unsupported = |b: &mut Between, what: String| {
            b.unsupported.get_or_insert(what);
        };
        for c in &spec.topology_spread_constraints {
            let mut sel = match Sel::of(c.label_selector.as_ref()) {
                Ok(Some(s)) => s,
                // No selector counts no pod: nothing to keep even.
                Ok(None) => continue,
                Err(e) => {
                    unsupported(&mut b, format!("topologySpreadConstraints: {e}"));
                    continue;
                }
            };
            for k in &c.match_label_keys {
                if let Some(v) = labels.get(k) {
                    sel.and(k, v, true);
                }
            }
            b.spread.push(SpreadSpec {
                min_domains: c.min_domains.unwrap_or(0).max(0) as u32,
                sel,
                key: c.topology_key.clone().unwrap_or_default(),
                max_skew: c.max_skew.unwrap_or(1).max(1) as u32,
                hard: c.when_unsatisfiable.as_deref() != Some("ScheduleAnyway"),
            });
        }
        let Some(aff) = &spec.affinity else {
            return b;
        };
        let term = |b: &mut Between, t: &core::PodAffinityTerm, anti: bool, weight: Option<i32>| {
            let ns_sel = match Sel::of(t.namespace_selector.as_ref()) {
                Ok(s) => s,
                Err(e) => {
                    unsupported(b, format!("pod affinity namespaceSelector: {e}"));
                    return;
                }
            };
            let mut sel = match Sel::of(t.label_selector.as_ref()) {
                Ok(Some(s)) => s,
                Ok(None) => return,
                Err(e) => {
                    unsupported(b, format!("pod affinity: {e}"));
                    return;
                }
            };
            for k in &t.match_label_keys {
                if let Some(v) = labels.get(k) {
                    sel.and(k, v, true);
                }
            }
            for k in &t.mismatch_label_keys {
                if let Some(v) = labels.get(k) {
                    sel.and(k, v, false);
                }
            }
            // The pod's own namespace when the term names none, by list
            // or by selector.
            let mut namespaces = if t.namespaces.is_empty() && ns_sel.is_none() {
                vec![ns.to_string()]
            } else {
                t.namespaces.clone()
            };
            namespaces.sort();
            namespaces.dedup();
            b.terms.push(TermSpec {
                namespaces,
                ns_sel,
                sel,
                key: t.topology_key.clone().unwrap_or_default(),
                anti,
                weight,
            });
        };
        if let Some(a) = &aff.pod_affinity {
            for t in &a.required_during_scheduling_ignored_during_execution {
                term(&mut b, t, false, None);
            }
            for w in &a.preferred_during_scheduling_ignored_during_execution {
                if let Some(t) = &w.pod_affinity_term {
                    term(&mut b, t, false, Some(w.weight.unwrap_or(1)));
                }
            }
        }
        if let Some(a) = &aff.pod_anti_affinity {
            for t in &a.required_during_scheduling_ignored_during_execution {
                term(&mut b, t, true, None);
            }
            for w in &a.preferred_during_scheduling_ignored_during_execution {
                if let Some(t) = &w.pod_affinity_term {
                    term(&mut b, t, true, Some(w.weight.unwrap_or(1)));
                }
            }
        }
        b
    }
}

/// A group of the spread index that counts, per domain of `key`, the
/// bound pods in `namespaces` that `sel` selects. A spread constraint
/// and an affinity term naming the same pods over the same key share
/// one.
struct MatchGroup {
    namespaces: Vec<String>,
    sel: Sel,
    key: String,
    group: u32,
}

/// A group that counts, per domain, the bound pods *carrying* a term:
/// what a pod the term selects has to respect (the symmetric side).
struct TermRec {
    spec: TermSpec,
    carrier: u32,
}

/// A bound pod as the scheduler accounts for it: where, what it holds
/// there, and the (group, domain) counters it was counted into, which
/// are given back when it goes.
struct Bound {
    slot: u32,
    gen: u32,
    req: Resources,
    counted: Vec<(u32, u32)>,
    priority: i32,
    extra: Extra,
}

/// Amounts of the resources the node table has no column for: every
/// name a node reports or a pod asks for beyond `cpu`, `memory` and
/// `pods` (extended resources such as a vendor's GPUs, `hugepages-*`,
/// `ephemeral-storage`), by the id the scheduler gave the name, sorted.
type Extra = Vec<(u32, i64)>;

fn extra_of(e: &Extra, res: u32) -> i64 {
    e.iter().find(|(r, _)| *r == res).map_or(0, |(_, q)| *q)
}

fn extra_add(e: &mut Extra, res: u32, q: i64) {
    match e.iter_mut().find(|(r, _)| *r == res) {
        Some((_, have)) => *have += q,
        None => {
            e.push((res, q));
            e.sort_unstable();
        }
    }
}

/// Those resources per node: what each has, and what the pods bound to
/// it hold. Read and written under one lock, the binder's included, so
/// a unit of a resource is handed out once however many scheduler
/// threads propose it.
#[derive(Default)]
struct ExtraBook {
    alloc: Vec<Extra>,
    used: Vec<Extra>,
}

impl ExtraBook {
    fn slot(&mut self, slot: u32) {
        if slot as usize >= self.alloc.len() {
            self.alloc.resize_with(slot as usize + 1, Vec::new);
            self.used.resize_with(slot as usize + 1, Vec::new);
        }
    }

    fn free(&self, slot: u32, res: u32) -> i64 {
        let of = |v: &Vec<Extra>| v.get(slot as usize).map_or(0, |e| extra_of(e, res));
        of(&self.alloc) - of(&self.used)
    }

    fn fits(&self, slot: u32, need: &Extra) -> bool {
        need.iter().all(|(r, q)| self.free(slot, *r) >= *q)
    }

    fn take(&mut self, slot: u32, need: &Extra) {
        self.slot(slot);
        for (r, q) in need {
            extra_add(&mut self.used[slot as usize], *r, *q);
        }
    }

    fn give(&mut self, slot: u32, held: &Extra) {
        self.slot(slot);
        for (r, q) in held {
            extra_add(&mut self.used[slot as usize], *r, -*q);
        }
    }
}

/// A quantity of a resource that is not CPU: a count, or bytes.
fn extra_quantity(
    q: &karavel_k8s_proto::k8s::io::apimachinery::pkg::api::resource::Quantity,
) -> i64 {
    q.string.as_deref().and_then(quantity::bytes).unwrap_or(0)
}

fn has_column(resource: &str) -> bool {
    matches!(resource, "cpu" | "memory" | "pods")
}

/// How long a pod that had pods removed for it waits before asking for
/// more: time for them to go (their grace periods are the kubelet's).
const PREEMPT_AGAIN: Duration = Duration::from_secs(5);
/// Nodes looked at for a place to preempt on, per pod and attempt.
const PREEMPT_CANDIDATES: usize = 100;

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
    groups: Vec<MatchGroup>,
    terms: Vec<TermRec>,
    /// Groups counting, per node, the bound pods that hold a host port:
    /// (protocol, port, which) with which `*` for any address, empty for
    /// every address, or the one address.
    port_groups: FxHashMap<(String, i32, String), u32>,
    pending: FxHashMap<PodKey, Pending>,
    /// Bound pods whose requests are reserved.
    bound: FxHashMap<PodKey, Bound>,
    /// The bound pods of each node, for finding who could make room.
    on_slot: FxHashMap<u32, Vec<PodKey>>,
    /// Names of the resources without a column, and their books.
    resources: karavel_core::sched::Interner<String>,
    book: Mutex<ExtraBook>,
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
    let mut taints: Vec<Taint> = spec
        .taints
        .iter()
        .filter_map(|t| {
            Some(Taint {
                key: t.key.clone()?,
                value: t.value.clone().unwrap_or_default(),
                effect: effect(t.effect.as_deref()?)?,
            })
        })
        .collect();
    // A cordoned node, and a node that is not ready, are closed to pods
    // the way upstream closes them: by a taint a pod may tolerate. The
    // scheduler's NodeUnschedulable plugin reads `spec.unschedulable` as
    // the taint `node.kubernetes.io/unschedulable:NoSchedule`; the node
    // lifecycle controller puts `node.kubernetes.io/not-ready` on a node
    // whose Ready condition is not True, and where that controller has
    // not (yet) done so the same taint stands in for it here.
    let mut closed_by = |key: &str| {
        if !taints
            .iter()
            .any(|t| t.key == key && t.effect == Effect::NoSchedule)
        {
            taints.push(Taint {
                key: key.to_string(),
                value: String::new(),
                effect: Effect::NoSchedule,
            });
        }
    };
    if spec.unschedulable.unwrap_or(false) {
        closed_by("node.kubernetes.io/unschedulable");
    }
    if !ready {
        closed_by("node.kubernetes.io/not-ready");
    }
    NodeSpec {
        name,
        allocatable,
        labels,
        taints,
        // Neither closes the node by itself: the taints above do, for
        // the pods that do not tolerate them.
        unschedulable: false,
        not_ready: false,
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
            groups: Vec::new(),
            terms: Vec::new(),
            port_groups: FxHashMap::default(),
            pending: FxHashMap::default(),
            bound: FxHashMap::default(),
            on_slot: FxHashMap::default(),
            resources: karavel_core::sched::Interner::new(),
            book: Mutex::new(ExtraBook::default()),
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
        self.spread = SpreadIndex::new();
        self.groups.clear();
        self.terms.clear();
        self.port_groups.clear();
        self.pending.clear();
        self.bound.clear();
        self.on_slot.clear();
        *self.book.lock().unwrap() = ExtraBook::default();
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
                    let mut book = self.book.lock().unwrap();
                    book.slot(slot);
                    book.alloc[slot as usize].clear();
                    book.used[slot as usize].clear();
                    drop(book);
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
                // What it has of the resources without a column.
                let status = n.status.clone().unwrap_or_default();
                let alloc = if status.allocatable.is_empty() {
                    &status.capacity
                } else {
                    &status.allocatable
                };
                let mut extra = Extra::new();
                for (name, q) in alloc.iter().filter(|(n, _)| !has_column(n)) {
                    let amount = extra_quantity(q);
                    if amount > 0 {
                        extra_add(&mut extra, self.resources.intern(name.clone()), amount);
                    }
                }
                let mut book = self.book.lock().unwrap();
                book.slot(slot);
                book.alloc[slot as usize] = extra;
                drop(book);
                if slot as usize >= self.slot_gen.len() {
                    self.slot_gen.resize(slot as usize + 1, 0);
                }
                // A node may bring a zone, or a host, no group has seen.
                self.spread.sync_domains(&self.nodes);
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
            if let Some(b) = self.bound.remove(&key) {
                if self.slot_gen.get(b.slot as usize) == Some(&b.gen) {
                    self.nodes.release(b.slot, &b.req);
                    self.book.lock().unwrap().give(b.slot, &b.extra);
                }
                for (g, d) in b.counted {
                    self.spread.on_unbind(g, d);
                }
                if let Some(pods) = self.on_slot.get_mut(&b.slot) {
                    pods.retain(|k| *k != key);
                }
                // Room was made: whoever is waiting for some looks again
                // now, not at the end of its back-off.
                self.nodes_changed = true;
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
                    let extra = self.extra(&spec);
                    self.book.lock().unwrap().take(slot, &extra);
                    // It counts toward every group that selects it, and
                    // toward the terms it carries, which are registered
                    // here if this is the first pod seen with them.
                    let between = Between::of(&key.0, &obj.meta.labels, &spec);
                    let mut carried: Vec<u32> = between
                        .terms
                        .iter()
                        .filter_map(|t| self.term_for(&self.resolve(t)))
                        .collect();
                    carried.extend(self.ports(&between).0);
                    let counted =
                        self.domains(slot, self.member_of(&key.0, &between.labels, &carried));
                    for &(g, d) in &counted {
                        self.spread.on_bind(g, d);
                    }
                    let gen = self.slot_gen[slot as usize];
                    self.on_slot.entry(slot).or_default().push(key.clone());
                    self.bound.insert(
                        key,
                        Bound {
                            slot,
                            gen,
                            req,
                            counted,
                            priority: spec.priority.unwrap_or(0),
                            extra,
                        },
                    );
                }
            }
            return;
        }
        if deleting || !ours(&spec) {
            self.pending.remove(&key);
            return;
        }
        let required: Vec<Vec<(String, String)>> = spec
            .node_selector
            .iter()
            .map(|(k, v)| vec![(k.clone(), v.clone())])
            .collect();
        let mut node_terms: Vec<Vec<NodeExpr>> = Vec::new();
        if let Some(req) = spec
            .affinity
            .as_ref()
            .and_then(|a| a.node_affinity.as_ref())
            .and_then(|na| {
                na.required_during_scheduling_ignored_during_execution
                    .as_ref()
            })
        {
            let expr = |e: &core::NodeSelectorRequirement| NodeExpr {
                key: e.key.clone().unwrap_or_default(),
                op: e.operator.clone().unwrap_or_default(),
                values: e.values.clone(),
            };
            for term in &req.node_selector_terms {
                node_terms.push(
                    term.match_expressions
                        .iter()
                        .map(expr)
                        // Upstream supports `metadata.name` alone here.
                        .chain(term.match_fields.iter().map(expr))
                        .collect(),
                );
            }
            // Asked, with no term that can match: no node.
            if node_terms.is_empty() {
                node_terms.push(Vec::new());
            }
        }
        let mut preferred: Vec<((String, String), i32)> = Vec::new();
        for w in spec
            .affinity
            .as_ref()
            .and_then(|a| a.node_affinity.as_ref())
            .map(|na| &na.preferred_during_scheduling_ignored_during_execution[..])
            .unwrap_or_default()
        {
            let Some(term) = &w.preference else { continue };
            if let ([e], []) = (&term.match_expressions[..], &term.match_fields[..]) {
                if e.operator.as_deref() == Some("In") {
                    let k = e.key.clone().unwrap_or_default();
                    for v in &e.values {
                        preferred.push(((k.clone(), v.clone()), w.weight.unwrap_or(1)));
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
        let (attempts, preempted_at) = self
            .pending
            .get(&key)
            .map(|p| (p.attempts, p.preempted_at))
            .unwrap_or((0, None));
        let between = Arc::new(Between::of(&key.0, &obj.meta.labels, &spec));
        let extra = self.extra(&spec);
        self.pending.insert(
            key,
            Pending {
                between,
                rv: obj.rv,
                uid,
                req: requests(&spec),
                required,
                node_terms: Arc::new(node_terms),
                preferred,
                toleration_set,
                attempts,
                next_try: Instant::now(),
                priority: spec.priority.unwrap_or(0),
                preempt: spec.preemption_policy.as_deref() != Some("Never"),
                extra,
                preempted_at,
            },
        );
    }

    /// The group counting, per domain of `key`, the bound pods of
    /// `namespaces` that `sel` selects; registered on first use, with the
    /// pods already bound counted in. `None`: no node carries `key`, so
    /// there is no domain to count in.
    fn group_for(&mut self, namespaces: &[String], sel: &Sel, key: &str) -> Option<u32> {
        if let Some(g) = self
            .groups
            .iter()
            .find(|g| g.namespaces == namespaces && g.sel == *sel && g.key == key)
        {
            return Some(g.group);
        }
        let kid = self.nodes.topology_key(key)?;
        let group = self.spread.register(&self.nodes, kid);
        self.groups.push(MatchGroup {
            namespaces: namespaces.to_vec(),
            sel: sel.clone(),
            key: key.to_string(),
            group,
        });
        // The pods this scheduler already accounts for as bound, and
        // only those: one it has not seen bound yet is counted when its
        // event arrives, with this group among those that select it.
        for ns in namespaces {
            for p in sel.list(&self.store, ns) {
                let k: PodKey = (Arc::from(ns.as_str()), Arc::from(p.meta.name.as_str()));
                if let Some(b) = self.bound.get_mut(&k) {
                    let d = self.nodes.topology(kid).domain_of[b.slot as usize];
                    if d != NO_DOMAIN {
                        self.spread.on_bind(group, d);
                        b.counted.push((group, d));
                    }
                }
            }
        }
        Some(group)
    }

    /// A term with its `namespaceSelector` turned into the namespaces it
    /// selects now, added to the ones it lists. A namespace created or
    /// relabelled later is picked up when a pending pod is next tried;
    /// a term a bound pod carries keeps the namespaces it had when the
    /// pod was bound.
    fn resolve(&self, t: &TermSpec) -> TermSpec {
        let Some(ns_sel) = &t.ns_sel else {
            return t.clone();
        };
        let (_, all) = self.store.list(NAMESPACE, None, &Filter::default());
        let mut namespaces = t.namespaces.clone();
        namespaces.extend(
            all.iter()
                .filter(|n| ns_sel.matches(&n.meta.labels))
                .map(|n| n.meta.name.clone()),
        );
        namespaces.sort();
        namespaces.dedup();
        TermSpec {
            namespaces,
            ns_sel: None,
            ..t.clone()
        }
    }

    /// The group counting the bound pods that carry term `t`.
    fn term_for(&mut self, t: &TermSpec) -> Option<u32> {
        if let Some(r) = self.terms.iter().find(|r| r.spec == *t) {
            return Some(r.carrier);
        }
        let kid = self.nodes.topology_key(&t.key)?;
        let carrier = self.spread.register(&self.nodes, kid);
        self.terms.push(TermRec {
            spec: t.clone(),
            carrier,
        });
        Some(carrier)
    }

    /// What a pod asks of the resources without a column, as upstream
    /// sums requests: over its containers, and no less than any one init
    /// container asks. A limit stands for the request where only the
    /// limit is given (extended resources are written that way).
    fn extra(&mut self, spec: &core::PodSpec) -> Extra {
        let mut of = |c: &core::Container| -> Extra {
            let mut e = Extra::new();
            let Some(r) = &c.resources else { return e };
            for (name, q) in r
                .requests
                .iter()
                .chain(
                    r.limits
                        .iter()
                        .filter(|(n, _)| !r.requests.contains_key(*n)),
                )
                .filter(|(n, _)| !has_column(n) && *n != "cpu" && *n != "memory")
            {
                let amount = extra_quantity(q);
                if amount > 0 {
                    extra_add(&mut e, self.resources.intern(name.clone()), amount);
                }
            }
            e
        };
        let mut sum = Extra::new();
        for c in &spec.containers {
            for (r, q) in of(c) {
                extra_add(&mut sum, r, q);
            }
        }
        for c in &spec.init_containers {
            for (r, q) in of(c) {
                let have = extra_of(&sum, r);
                if q > have {
                    extra_add(&mut sum, r, q - have);
                }
            }
        }
        sum
    }

    /// A pod's host ports as groups: those it is counted into when it is
    /// bound, and those that must be empty on a node for it to go there
    /// (upstream's NodePorts: same protocol and port, and the same
    /// address or either on every address). A node is its own domain,
    /// by the name every node carries as a label.
    fn ports(&mut self, b: &Between) -> (Vec<u32>, Vec<u32>) {
        let (mut member, mut anti) = (Vec::new(), Vec::new());
        let Some(kid) = self.nodes.topology_key("metadata.name") else {
            return (member, anti);
        };
        for (proto, port, ip) in &b.ports {
            let mut group = |which: &str| -> u32 {
                let key = (proto.clone(), *port, which.to_string());
                if let Some(g) = self.port_groups.get(&key) {
                    return *g;
                }
                let g = self.spread.register(&self.nodes, kid);
                self.port_groups.insert(key, g);
                g
            };
            let any = group("*");
            let every = group("");
            if ip.is_empty() {
                member.extend([any, every]);
                anti.push(any);
            } else {
                let one = group(ip);
                member.extend([any, one]);
                anti.extend([every, one]);
            }
        }
        (member, anti)
    }

    /// The groups a pod of `ns` with `labels` counts toward: those that
    /// select it, and the terms it carries.
    fn member_of(&self, ns: &str, labels: &BTreeMap<String, String>, carried: &[u32]) -> Vec<u32> {
        let mut m: Vec<u32> = self
            .groups
            .iter()
            .filter(|g| g.namespaces.iter().any(|n| n == ns) && g.sel.matches(labels))
            .map(|g| g.group)
            .chain(carried.iter().copied())
            .collect();
        m.sort_unstable();
        m.dedup();
        m
    }

    /// Each group with the domain a pod on `slot` is in for it.
    fn domains(&self, slot: u32, groups: Vec<u32>) -> Vec<(u32, u32)> {
        groups
            .into_iter()
            .map(|g| {
                let key = self.spread.group(g).key;
                (g, self.nodes.topology(key).domain_of[slot as usize])
            })
            .filter(|&(_, d)| d != NO_DOMAIN)
            .collect()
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
        // Higher priority first, as upstream's queue: the scheduler is
        // run on one rank at a time below, so a pod is not beaten to the
        // last place by one of lower rank that another thread happened
        // to reach first.
        keys.sort_by(|a, b| {
            let rank = |k: &PodKey| std::cmp::Reverse(self.pending[k].priority);
            rank(a).cmp(&rank(b)).then_with(|| a.cmp(b))
        });
        // What the pods ask of each other, first: every group and term a
        // pod of this cycle names is registered before any membership is
        // worked out, so a pod counts toward a group another pod of the
        // same cycle brought.
        let between: Vec<Arc<Between>> = keys
            .iter()
            .map(|k| self.pending[k].between.clone())
            .collect();
        // Per pod: its constraints against registered groups, or why it
        // cannot be placed at all.
        type Asked = (Vec<SpreadConstraint>, Vec<AffinityTerm>, Vec<u32>);
        let mut asked: Vec<Result<Asked, String>> = Vec::with_capacity(keys.len());
        for (k, b) in keys.iter().zip(&between) {
            if let Some(what) = &b.unsupported {
                asked.push(Err(format!("{what} is not supported by this scheduler")));
                continue;
            }
            let own_ns = vec![k.0.to_string()];
            let mut spread = Vec::new();
            let mut affinity = Vec::new();
            let mut carried = Vec::new();
            let mut cannot = None;
            for c in &b.spread {
                match self.group_for(&own_ns, &c.sel, &c.key) {
                    Some(group) => spread.push(SpreadConstraint {
                        group,
                        max_skew: c.max_skew,
                        hard: c.hard,
                        min_domains: c.min_domains,
                    }),
                    // Upstream filters out every node without the key.
                    None if c.hard => {
                        cannot = Some(format!("no node has the topology key {}", c.key))
                    }
                    None => {}
                }
            }
            for t in &b.terms {
                let t = &self.resolve(t);
                match self.group_for(&t.namespaces, &t.sel, &t.key) {
                    Some(group) => {
                        affinity.push(AffinityTerm {
                            group,
                            anti: t.anti,
                            weight: t.weight,
                            self_match: t.namespaces.iter().any(|n| **n == *k.0)
                                && t.sel.matches(&b.labels),
                        });
                        carried.extend(self.term_for(t));
                    }
                    // Required affinity to pods in a domain no node has.
                    None if !t.anti && t.weight.is_none() => {
                        cannot = Some(format!("no node has the topology key {}", t.key))
                    }
                    None => {}
                }
            }
            let (holds, needs_free) = self.ports(b);
            carried.extend(holds);
            affinity.extend(needs_free.into_iter().map(|group| AffinityTerm {
                group,
                anti: true,
                weight: None,
                self_match: false,
            }));
            asked.push(match cannot {
                Some(why) => Err(why),
                None => Ok((spread, affinity, carried)),
            });
        }
        // Node affinity beyond one pair per key: the nodes it leaves,
        // worked out once per distinct affinity in the cycle (a
        // Deployment's pods all carry the same one).
        let mut eligible_for: FxHashMap<Arc<Vec<Vec<NodeExpr>>>, Arc<roaring::RoaringBitmap>> =
            FxHashMap::default();
        for k in &keys {
            let terms = &self.pending[k].node_terms;
            if !terms.is_empty() && !eligible_for.contains_key(terms) {
                eligible_for.insert(terms.clone(), Arc::new(eligible(&self.nodes, terms)));
            }
        }
        // And the nodes that have, free, what a pod asks of the
        // resources without a column: as the books stand now. The
        // binder checks again, under its lock, before each write.
        let mut room_for: FxHashMap<Extra, Arc<roaring::RoaringBitmap>> = FxHashMap::default();
        {
            let book = self.book.lock().unwrap();
            let live = self.nodes.live_slots();
            for k in &keys {
                let extra = &self.pending[k].extra;
                if !extra.is_empty() && !room_for.contains_key(extra) {
                    let fits: roaring::RoaringBitmap =
                        live.iter().filter(|slot| book.fits(*slot, extra)).collect();
                    room_for.insert(extra.clone(), Arc::new(fits));
                }
            }
        }
        let reqs: Vec<PodRequest> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let p = &self.pending[k];
                let mut required: Vec<Vec<u32>> = p
                    .required
                    .iter()
                    .map(|term| {
                        term.iter()
                            .filter_map(|kv| self.nodes.label_kv.lookup(kv))
                            .collect()
                    })
                    .collect();
                let (spread, affinity, carried) = match &asked[i] {
                    Ok(a) => a.clone(),
                    Err(_) => {
                        // An empty OR: no node satisfies it.
                        required.push(Vec::new());
                        Default::default()
                    }
                };
                let b = &between[i];
                PodRequest {
                    id: i as u32,
                    req: p.req,
                    required,
                    eligible: match (eligible_for.get(&p.node_terms), room_for.get(&p.extra)) {
                        (Some(a), Some(b)) => Some(Arc::new(&**a & &**b)),
                        (a, b) => a.or(b).cloned(),
                    },
                    preferred: p
                        .preferred
                        .iter()
                        .filter_map(|(kv, w)| Some((self.nodes.label_kv.lookup(kv)?, *w)))
                        .collect(),
                    toleration_set: p.toleration_set,
                    spread,
                    member_of: self.member_of(&k.0, &b.labels, &carried),
                    affinity,
                    // Terms that bound pods carry and that select this one.
                    sym: self
                        .terms
                        .iter()
                        .filter(|t| {
                            t.spec.namespaces.iter().any(|n| **n == *k.0)
                                && t.spec.sel.matches(&b.labels)
                        })
                        .map(|t| SymTerm {
                            group: t.carrier,
                            anti: t.spec.anti,
                            weight: t.spec.weight,
                        })
                        .collect(),
                }
            })
            .collect();
        let binder = StoreBinder {
            store: &self.store,
            nodes: &self.nodes,
            spread: &self.spread,
            keys: &keys,
            rvs: keys.iter().map(|k| self.pending[k].rv).collect(),
            extras: keys.iter().map(|k| self.pending[k].extra.clone()).collect(),
            book: &self.book,
            lock: Mutex::new(()),
            outcome: Mutex::new(vec![None; keys.len()]),
            stats: &self.stats,
        };
        let sched = Scheduler::new(&self.nodes, &self.pods, &self.spread, self.opts.cfg.clone());
        let mut rs = karavel_core::sched::RunStats::default();
        let mut from = 0;
        while from < reqs.len() {
            let rank = self.pending[&keys[from]].priority;
            let to = from
                + keys[from..]
                    .iter()
                    .take_while(|k| self.pending[*k].priority == rank)
                    .count();
            let tier = sched.run(&reqs[from..to], &binder);
            rs.scheduled += tier.scheduled;
            rs.rejected += tier.rejected;
            rs.unschedulable += tier.unschedulable;
            rs.dropped += tier.dropped;
            rs.attempt_ns.extend(tier.attempt_ns);
            from = to;
        }
        let outcome = binder.outcome.into_inner().unwrap();
        let mut unschedulable = 0u64;
        // Pods found unschedulable on their first attempt get the
        // PodScheduled=False condition upstream's scheduler sets, once.
        let mut marks: Vec<(PodKey, u64, Option<String>)> = Vec::new();
        // Pods of this cycle that fit nowhere and may preempt.
        let mut wanting: Vec<usize> = Vec::new();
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
                    // The binder counted it into its groups as it bound it.
                    let counted = self.domains(slot, reqs[i].member_of.clone());
                    let gen = self.slot_gen[slot as usize];
                    self.on_slot.entry(slot).or_default().push(k.clone());
                    self.bound.insert(
                        k.clone(),
                        Bound {
                            slot,
                            gen,
                            req: p.req,
                            counted,
                            priority: p.priority,
                            // The binder took these from the book.
                            extra: p.extra,
                        },
                    );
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
                    // It may make room for itself, if what it lacks is
                    // room: not where it asks something of other pods,
                    // which removing pods by size does not answer.
                    let r = &reqs[i];
                    if asked[i].is_ok()
                        && p.preempt
                        && p.preempted_at.is_none_or(|t| t.elapsed() >= PREEMPT_AGAIN)
                        && r.spread.iter().all(|c| !c.hard)
                        && r.affinity.iter().all(|t| t.weight.is_some())
                        && r.sym.iter().all(|t| !t.anti || t.weight.is_some())
                    {
                        wanting.push(i);
                    }
                    if p.attempts == 1 {
                        marks.push((k.clone(), p.rv, asked[i].as_ref().err().cloned()));
                    }
                }
            }
        }
        // One write per distinct reason: nearly always the one.
        let n = self.nodes.len();
        let mut by_reason: BTreeMap<String, Vec<(PodKey, u64)>> = BTreeMap::new();
        for (k, rv, why) in marks {
            let message = match why {
                Some(why) => format!("0/{n} nodes are available: {why}."),
                None => {
                    format!("0/{n} nodes are available: no node fits the pod's constraints.")
                }
            };
            by_reason.entry(message).or_default().push((k, rv));
        }
        for (message, marks) in &by_reason {
            let results = self.store.mark_unschedulable(marks, message);
            for ((k, _), r) in marks.iter().zip(results) {
                // The pod moved on under us; the next intake refines it.
                if let (Ok(rv), Some(p)) = (r, self.pending.get_mut(k)) {
                    p.rv = rv;
                }
            }
            if self.opts.events {
                for (k, _) in marks {
                    let uid = self
                        .pending
                        .get(k)
                        .map(|p| p.uid.clone())
                        .unwrap_or_default();
                    self.event(k, &uid, "Warning", "FailedScheduling", message);
                }
            }
        }
        for (k, uid, node) in &scheduled {
            let message = format!("Successfully assigned {}/{} to {node}", k.0, k.1);
            self.event(k, uid, "Normal", "Scheduled", &message);
        }
        // Preemption, highest rank first (the order of `keys`). Pods
        // chosen for one pod are gone from the books for the next.
        let mut taken: Vec<PodKey> = Vec::new();
        for i in wanting {
            self.preempt(&keys[i], &reqs[i], &mut taken);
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

impl Live {
    /// Make room for pending pod `k` (which fit nowhere) among bound
    /// pods of lower priority: upstream's DefaultPreemption, reduced to
    /// what it decides on. On each node the pod could go to but for
    /// room (its taints tolerated, its node affinity met), the pods of
    /// lower priority are taken lowest first until the pod fits; the
    /// node chosen is the one whose highest victim ranks lowest, then
    /// the one with the fewest. The victims are deleted with their
    /// grace period and told why (a `Preempted` event), the pod is given
    /// `status.nominatedNodeName`, and it is tried again when they have
    /// gone. PodDisruptionBudgets are not consulted.
    fn preempt(&mut self, k: &PodKey, r: &PodRequest, taken: &mut Vec<PodKey>) {
        let Some(p) = self.pending.get(k) else { return };
        let (rank, need, uid) = (p.priority, p.req, p.uid.clone());
        let need_extra = p.extra.clone();
        let book = self.book.lock().unwrap();
        let tolerations = self.pods.toleration_sets.get(p.toleration_set).clone();
        // The nodes its selector and affinity leave (not `r.eligible`,
        // which also leaves out the nodes without room for what it asks
        // of the resources without a column: room is what this makes).
        let mut nodes = if p.node_terms.is_empty() {
            self.nodes.live_slots()
        } else {
            eligible(&self.nodes, &p.node_terms)
        };
        for term in &r.required {
            let mut any = roaring::RoaringBitmap::new();
            for kv in term {
                if let Some(bm) = self.nodes.nodes_with_label(*kv) {
                    any |= bm;
                }
            }
            nodes &= any;
        }
        // (highest victim rank, how many), the node, the victims.
        let mut best: Option<((i32, usize), u32, Vec<PodKey>)> = None;
        let mut looked = 0;
        for slot in nodes.iter() {
            let Some(there) = self.on_slot.get(&slot) else {
                continue;
            };
            if self.nodes.flags(slot) != 0
                || !tolerates_all(
                    &tolerations,
                    self.nodes.taint_sets.get(self.nodes.taint_set_id(slot)),
                )
            {
                continue;
            }
            let mut lower: Vec<(i32, &PodKey, Resources, &Extra)> = there
                .iter()
                .filter(|v| !taken.contains(v))
                .filter_map(|v| {
                    let b = self.bound.get(v)?;
                    (b.priority < rank).then_some((b.priority, v, b.req, &b.extra))
                })
                .collect();
            if lower.is_empty() {
                continue;
            }
            looked += 1;
            // Lowest rank first; among equals the largest, so fewer go.
            lower.sort_by_key(|(prio, key, req, _)| {
                (*prio, std::cmp::Reverse(req.cpu_milli), (*key).clone())
            });
            let mut free = self.nodes.free(slot);
            // What is still short of the resources without a column.
            let mut short: Extra = need_extra
                .iter()
                .map(|(r, q)| (*r, q - book.free(slot, *r)))
                .filter(|(_, q)| *q > 0)
                .collect();
            let mut victims = Vec::new();
            let mut highest = i32::MIN;
            for (prio, key, req, extra) in lower {
                let room = need.fits(&free);
                if room && short.is_empty() {
                    break;
                }
                // With room enough, only a pod holding what is short
                // is worth removing.
                if room && short.iter().all(|(r, _)| extra_of(extra, *r) == 0) {
                    continue;
                }
                free = free.add(&req);
                for (r, q) in short.iter_mut() {
                    *q -= extra_of(extra, *r);
                }
                short.retain(|(_, q)| *q > 0);
                highest = highest.max(prio);
                victims.push(key.clone());
            }
            if need.fits(&free) && short.is_empty() && !victims.is_empty() {
                let score = (highest, victims.len());
                if best.as_ref().is_none_or(|(s, _, _)| score < *s) {
                    best = Some((score, slot, victims));
                }
            }
            if looked >= PREEMPT_CANDIDATES {
                break;
            }
        }
        drop(book);
        let Some((_, slot, victims)) = best else {
            return;
        };
        let node = self.nodes.name(slot).to_string();
        self.stats.preemptions.fetch_add(1, Relaxed);
        self.stats.victims.fetch_add(victims.len() as u64, Relaxed);
        for v in &victims {
            if self.opts.events {
                let message = format!("Preempted by pod {uid} on node {node}");
                // The victim's uid, read now: it is not kept for every
                // bound pod for the sake of the few that are preempted.
                let vuid = self
                    .store
                    .get(POD, &v.0, &v.1)
                    .and_then(|o| serde_json::from_slice::<serde_json::Value>(&o.json()).ok())
                    .and_then(|o| o["metadata"]["uid"].as_str().map(str::to_string))
                    .unwrap_or_default();
                self.event(v, &vuid, "Normal", "Preempted", &message);
            }
            // Told the way upstream tells it, before it is deleted: the
            // DisruptionTarget condition, added to those it has.
            if let Some(o) = self.store.get(POD, &v.0, &v.1) {
                if let Ok(pod) = serde_json::from_slice::<serde_json::Value>(&o.json()) {
                    let mut conditions = pod["status"]["conditions"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default();
                    conditions.retain(|c| c["type"] != "DisruptionTarget");
                    let now = SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .unwrap_or_default();
                    conditions.push(json!({
                        "type": "DisruptionTarget", "status": "True",
                        "reason": "PreemptionByScheduler",
                        "message": "default-scheduler: preempting to accommodate a higher priority pod",
                        "lastTransitionTime": crate::proto::rfc3339(now.as_secs() as i64, 0, 0),
                    }));
                    let body = json!({"status": {"conditions": conditions}}).to_string();
                    let store = self.store.clone();
                    let _ = self.rt.block_on(store.patch(
                        POD,
                        &v.0,
                        &v.1,
                        "application/merge-patch+json",
                        body.as_bytes(),
                        true,
                    ));
                }
            }
            let store = self.store.clone();
            let _ = self.rt.block_on(store.delete(POD, &v.0, &v.1, None));
        }
        taken.extend(victims);
        let body = json!({"status": {"nominatedNodeName": node}}).to_string();
        let store = self.store.clone();
        let _ = self.rt.block_on(store.patch(
            POD,
            &k.0,
            &k.1,
            "application/merge-patch+json",
            body.as_bytes(),
            true,
        ));
        if let Some(p) = self.pending.get_mut(k) {
            p.preempted_at = Some(Instant::now());
        }
    }
}

/// The apply side: capacity and the hard constraints between pods under
/// one lock, then the conditional write.
struct StoreBinder<'a> {
    store: &'a Store,
    nodes: &'a NodeTable,
    spread: &'a SpreadIndex,
    keys: &'a [PodKey],
    rvs: Vec<u64>,
    /// Per pod: what it asks of the resources without a column.
    extras: Vec<Extra>,
    book: &'a Mutex<ExtraBook>,
    lock: Mutex<()>,
    /// Per pod: bound to slot, or conflicted.
    outcome: Mutex<Vec<Option<Result<u32, ()>>>>,
    stats: &'a LiveStats,
}

impl StoreBinder<'_> {
    fn domain(&self, group: u32, node: u32) -> u32 {
        let key = self.spread.group(group).key;
        self.nodes.topology(key).domain_of[node as usize]
    }

    /// What the scheduler threads filtered on, against the counters as
    /// they are now, with every earlier binding of this cycle in them:
    /// the skew of each DoNotSchedule constraint, and no member of an
    /// anti-affinity group in the node's domain. Under the lock.
    fn between_ok(&self, b: &Binding) -> bool {
        b.hard_spread.iter().all(|c| {
            let d = self.domain(c.group, b.node);
            d != NO_DOMAIN
                && self.spread.count(c.group, d) < self.spread.floor(self.nodes, c) + c.max_skew
        }) && b.anti_groups.iter().all(|&g| {
            let d = self.domain(g, b.node);
            d == NO_DOMAIN || self.spread.count(g, d) == 0
        })
    }

    fn count(&self, b: &Binding, bind: bool) {
        for &g in &b.member_of {
            let d = self.domain(g, b.node);
            if bind {
                self.spread.on_bind(g, d);
            } else {
                self.spread.on_unbind(g, d);
            }
        }
    }
}

impl Binder for StoreBinder<'_> {
    fn bind(&self, batch: &[Binding], out: &mut Vec<Verdict>) {
        let mut reserved: Vec<bool> = Vec::with_capacity(batch.len());
        {
            let _g = self.lock.lock().unwrap();
            let mut book = self.book.lock().unwrap();
            for b in batch {
                let extra = &self.extras[b.pod as usize];
                let ok = self.between_ok(b)
                    && book.fits(b.node, extra)
                    && self.nodes.reserve(b.node, &b.req);
                if ok {
                    // Counted now, so the next binding sees it; given
                    // back below if the write does not go through.
                    self.count(b, true);
                    book.take(b.node, extra);
                }
                reserved.push(ok);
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
                    let _g = self.lock.lock().unwrap();
                    self.count(b, false);
                    self.book
                        .lock()
                        .unwrap()
                        .give(b.node, &self.extras[b.pod as usize]);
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
        // The counter is the last cycle's, and a cycle takes the pods
        // whose back-off has run out, which may be one of the two: the
        // most seen is what is checked, not the latest.
        let t0 = Instant::now();
        let mut most = 0;
        while most < 2 && t0.elapsed() < Duration::from_secs(5) {
            most = most.max(sched.stats.unschedulable.load(Relaxed));
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(bound("notol"), "", "untolerated taint");
        assert_eq!(bound("huge"), "", "does not fit");
        assert_eq!(most, 2);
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

    // ---- Constraints between pods, fed from the pods that exist ----------

    fn znode(name: &str, zone: &str, cpu: &str) -> Value {
        json!({
            "metadata": {"name": name, "labels": {"zone": zone, "host": name}},
            "status": {
                "allocatable": {"cpu": cpu, "memory": "64Gi", "pods": "100"},
                "conditions": [{"type": "Ready", "status": "True"}],
            },
        })
    }

    fn lpod(name: &str, app: &str) -> Value {
        json!({
            "metadata": {"name": name, "labels": {"app": app}},
            "spec": {"containers": [{"name": "c", "image": "x",
                "resources": {"requests": {"cpu": "100m", "memory": "10Mi"}}}]},
        })
    }

    fn node_of(store: &Store, name: &str) -> String {
        store
            .get(POD, "default", name)
            .map(|o| o.meta.node_name.clone())
            .unwrap_or_default()
    }

    fn unschedulable(store: &Store, name: &str) -> bool {
        store.get(POD, "default", name).is_some_and(|o| {
            let v: Value = serde_json::from_slice(&o.json()).unwrap();
            o.meta.node_name.is_empty()
                && v["status"]["conditions"].as_array().is_some_and(|c| {
                    c.iter()
                        .any(|c| c["type"] == "PodScheduled" && c["status"] == "False")
                })
        })
    }

    /// `topologySpreadConstraints`, DoNotSchedule: nine pods over three
    /// zones go three to a zone, though one zone's node is sixteen times
    /// the size of the others and would otherwise take them all. A pod
    /// bound by someone else counts; a deleted one stops counting.
    #[test]
    fn spreads_over_zones() {
        let store = Arc::new(Store::new());
        store.create(NODE, "", znode("a1", "a", "64")).unwrap();
        store.create(NODE, "", znode("b1", "b", "4")).unwrap();
        store.create(NODE, "", znode("c1", "c", "4")).unwrap();
        let spread = |name: &str| {
            let mut p = lpod(name, "s");
            p["spec"]["topologySpreadConstraints"] = json!([{
                "maxSkew": 1, "topologyKey": "zone", "whenUnsatisfiable": "DoNotSchedule",
                "labelSelector": {"matchLabels": {"app": "s"}},
            }]);
            p
        };
        // One already there, put on zone a by hand.
        let mut pre = lpod("pre", "s");
        pre["spec"]["nodeName"] = json!("a1");
        store.create(POD, "default", pre).unwrap();
        let sched = LiveScheduler::spawn(store.clone(), LiveOpts::default());
        for i in 0..8 {
            store
                .create(POD, "default", spread(&format!("s{i}")))
                .unwrap();
        }
        wait(&store, || {
            (0..8).all(|i| !node_of(&store, &format!("s{i}")).is_empty())
        });
        let per_zone = |store: &Store| {
            let mut z = std::collections::BTreeMap::<String, u32>::new();
            let (_, pods) = store.list(POD, Some("default"), &Filter::default());
            for p in pods.iter().filter(|p| !p.meta.node_name.is_empty()) {
                *z.entry(p.meta.node_name[..1].to_string()).or_default() += 1;
            }
            z.into_values().collect::<Vec<u32>>()
        };
        assert_eq!(per_zone(&store), vec![3, 3, 3]);
        // Zone c loses one: the next pod can only go there (anywhere else
        // would make the skew 2).
        let gone = (0..8)
            .map(|i| format!("s{i}"))
            .find(|n| node_of(&store, n) == "c1")
            .unwrap();
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(store.delete(POD, "default", &gone, Some(0)))
            .unwrap();
        wait(&store, || store.get(POD, "default", &gone).is_none());
        store.create(POD, "default", spread("late")).unwrap();
        wait(&store, || !node_of(&store, "late").is_empty());
        assert_eq!(node_of(&store, "late"), "c1");
        sched.stop();
    }

    /// Required `podAntiAffinity` against the pod's own label, by host:
    /// one to a node, the fourth of three waits and is marked
    /// unschedulable, and takes the node a deleted one leaves.
    #[test]
    fn anti_affinity_puts_one_on_a_node() {
        let store = Arc::new(Store::new());
        for n in ["n1", "n2", "n3"] {
            store.create(NODE, "", znode(n, "z", "8")).unwrap();
        }
        let sched = LiveScheduler::spawn(store.clone(), LiveOpts::default());
        for i in 0..4 {
            let mut p = lpod(&format!("x{i}"), "x");
            p["spec"]["affinity"] = json!({"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
                "labelSelector": {"matchExpressions": [{"key": "app", "operator": "In", "values": ["x", "y"]}]},
                "topologyKey": "host",
            }]}});
            store.create(POD, "default", p).unwrap();
        }
        let placed = |store: &Store| -> Vec<String> {
            let mut v: Vec<String> = (0..4)
                .map(|i| node_of(store, &format!("x{i}")))
                .filter(|n| !n.is_empty())
                .collect();
            v.sort();
            v
        };
        wait(&store, || placed(&store).len() == 3);
        wait(&store, || {
            (0..4).any(|i| unschedulable(&store, &format!("x{i}")))
        });
        assert_eq!(placed(&store), vec!["n1", "n2", "n3"]);
        let waiting = (0..4)
            .map(|i| format!("x{i}"))
            .find(|n| node_of(&store, n).is_empty())
            .unwrap();
        let victim = (0..4)
            .map(|i| format!("x{i}"))
            .find(|n| node_of(&store, n) == "n2")
            .unwrap();
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(store.delete(POD, "default", &victim, Some(0)))
            .unwrap();
        wait(&store, || node_of(&store, &waiting) == "n2");
        sched.stop();
    }

    /// Required `podAffinity` follows the pods it names to their zone; a
    /// pod that an existing pod's anti-affinity names stays off that
    /// pod's node, though it carries no constraint itself; and affinity
    /// to pods that do not exist is not satisfied by any node.
    #[test]
    fn affinity_follows_and_is_symmetric() {
        let store = Arc::new(Store::new());
        store.create(NODE, "", znode("a1", "a", "4")).unwrap();
        store.create(NODE, "", znode("b1", "b", "64")).unwrap();
        store.create(NODE, "", znode("b2", "b", "64")).unwrap();
        // The database, on the small node in zone a, wants no noisy pod
        // beside it.
        let mut db = lpod("db", "db");
        db["spec"]["nodeName"] = json!("a1");
        db["spec"]["affinity"] = json!({"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
            "labelSelector": {"matchLabels": {"app": "noisy"}}, "topologyKey": "host",
        }]}});
        store.create(POD, "default", db).unwrap();
        let sched = LiveScheduler::spawn(store.clone(), LiveOpts::default());
        let near = |name: &str, app: &str, to: &str| {
            let mut p = lpod(name, app);
            p["spec"]["affinity"] = json!({"podAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
                "labelSelector": {"matchLabels": {"app": to}}, "topologyKey": "zone",
            }]}});
            p
        };
        for i in 0..3 {
            store
                .create(POD, "default", near(&format!("web{i}"), "web", "db"))
                .unwrap();
        }
        // Many noisy pods: enough that the big empty nodes would not be
        // the only place the scorer ever looks.
        for i in 0..6 {
            store
                .create(POD, "default", lpod(&format!("noisy{i}"), "noisy"))
                .unwrap();
        }
        store
            .create(POD, "default", near("lonely", "lonely", "nobody"))
            .unwrap();
        wait(&store, || {
            (0..3).all(|i| !node_of(&store, &format!("web{i}")).is_empty())
                && (0..6).all(|i| !node_of(&store, &format!("noisy{i}")).is_empty())
                && unschedulable(&store, "lonely")
        });
        for i in 0..3 {
            assert_eq!(
                node_of(&store, &format!("web{i}")),
                "a1",
                "web{i} is not with the database"
            );
        }
        for i in 0..6 {
            assert_ne!(
                node_of(&store, &format!("noisy{i}")),
                "a1",
                "noisy{i} is beside the database"
            );
        }
        sched.stop();
    }

    /// A selector as pods write them: every operator, in one canonical
    /// form whatever order it was written in; `matchLabelKeys` narrows
    /// it to the pod's own value.
    #[test]
    fn selectors() {
        // (matchLabels, matchExpressions as key, operator, values)
        let sel = |eq: &[(&str, &str)], exprs: &[(&str, &str, &[&str])]| -> Sel {
            let ls = metav1::LabelSelector {
                match_labels: eq
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                match_expressions: exprs
                    .iter()
                    .map(|(k, op, vals)| metav1::LabelSelectorRequirement {
                        key: Some(k.to_string()),
                        operator: Some(op.to_string()),
                        values: vals.iter().map(|v| v.to_string()).collect(),
                    })
                    .collect(),
            };
            Sel::of(Some(&ls)).unwrap().unwrap()
        };
        let labels = |kv: &[(&str, &str)]| -> BTreeMap<String, String> {
            kv.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let s = sel(
            &[("app", "web")],
            &[
                ("tier", "NotIn", &["canary", "debug"]),
                ("team", "Exists", &[]),
                ("legacy", "DoesNotExist", &[]),
            ],
        );
        assert!(s.matches(&labels(&[("app", "web"), ("team", "a")])));
        assert!(s.matches(&labels(&[("app", "web"), ("team", "a"), ("tier", "prod")])));
        assert!(!s.matches(&labels(&[("app", "web"), ("team", "a"), ("tier", "debug")])));
        assert!(!s.matches(&labels(&[("app", "web")])));
        assert!(!s.matches(&labels(&[("app", "web"), ("team", "a"), ("legacy", "")])));
        assert!(!s.matches(&labels(&[("app", "db"), ("team", "a")])));
        // The same pods, written another way, are the same group.
        let t = sel(
            &[],
            &[
                ("legacy", "DoesNotExist", &[]),
                ("team", "Exists", &[]),
                ("tier", "NotIn", &["debug", "canary", "debug"]),
                ("app", "In", &["web"]),
            ],
        );
        assert_eq!(s, t);
        // An empty selector selects every pod; a missing one, none.
        assert!(sel(&[], &[]).matches(&labels(&[])));
        assert_eq!(Sel::of(None), Ok(None));
        let mut narrowed = sel(&[("app", "web")], &[]);
        narrowed.and("pod-template-hash", "abc", true);
        assert!(narrowed.matches(&labels(&[("app", "web"), ("pod-template-hash", "abc")])));
        assert!(!narrowed.matches(&labels(&[("app", "web"), ("pod-template-hash", "old")])));
    }

    /// A constraint this scheduler does not implement keeps the pod
    /// Pending, with the reason in its condition, rather than placing it
    /// as if it had not asked.
    #[test]
    fn an_unsupported_constraint_is_said_not_ignored() {
        let store = Arc::new(Store::new());
        store.create(NODE, "", znode("n1", "a", "8")).unwrap();
        let sched = LiveScheduler::spawn(store.clone(), LiveOpts::default());
        let mut p = lpod("picky", "x");
        p["spec"]["affinity"] = json!({"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
            "labelSelector": {"matchExpressions": [{"key": "app", "operator": "Near", "values": ["y"]}]},
            "topologyKey": "host",
        }]}});
        store.create(POD, "default", p).unwrap();
        store.create(POD, "default", lpod("plain", "x")).unwrap();
        wait(&store, || {
            unschedulable(&store, "picky") && !node_of(&store, "plain").is_empty()
        });
        let v: Value =
            serde_json::from_slice(&store.get(POD, "default", "picky").unwrap().json()).unwrap();
        let msg = v["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["type"] == "PodScheduled")
            .unwrap()["message"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            msg.contains("Near") && msg.contains("is not supported"),
            "{msg}"
        );
        sched.stop();
    }

    /// Required node affinity as upstream reads it: the terms are
    /// alternatives, a term is every one of its expressions, and an
    /// expression is any of the six operators, on labels or on the
    /// node's name.
    #[test]
    fn node_affinity_in_full() {
        let store = Arc::new(Store::new());
        let n = |name: &str, labels: Value| {
            let mut v = znode(name, "z", "8");
            v["metadata"]["labels"] = labels;
            store.create(NODE, "", v).unwrap();
        };
        n("n1", json!({"zone": "a", "disk": "ssd", "gen": "3"}));
        n("n2", json!({"zone": "b", "disk": "hdd", "gen": "5"}));
        n("n3", json!({"zone": "c", "gen": "7"}));
        let sched = LiveScheduler::spawn(store.clone(), LiveOpts::default());
        let e = |key: &str, op: &str, values: &[&str]| json!({"key": key, "operator": op, "values": values});
        let p = |name: &str, terms: Value| {
            let mut v = lpod(name, name);
            v["spec"]["affinity"] = json!({"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
                "nodeSelectorTerms": terms}}});
            store.create(POD, "default", v).unwrap();
        };
        let exprs = |x: Vec<Value>| json!({"matchExpressions": x});
        // The second term is as good as the first.
        p(
            "or",
            json!([
                exprs(vec![e("zone", "In", &["nowhere"])]),
                exprs(vec![e("zone", "In", &["b"])])
            ]),
        );
        p(
            "notin",
            json!([exprs(vec![
                e("disk", "NotIn", &["ssd"]),
                e("zone", "In", &["a", "b"])
            ])]),
        );
        p(
            "exists",
            json!([exprs(vec![
                e("disk", "Exists", &[]),
                e("zone", "NotIn", &["a"])
            ])]),
        );
        p(
            "absent",
            json!([exprs(vec![e("disk", "DoesNotExist", &[])])]),
        );
        p("gt", json!([exprs(vec![e("gen", "Gt", &["5"])])]));
        p("lt", json!([exprs(vec![e("gen", "Lt", &["5"])])]));
        p(
            "fields",
            json!([{"matchFields": [e("metadata.name", "NotIn", &["n1", "n2"])]}]),
        );
        p(
            "none",
            json!([
                exprs(vec![e("zone", "In", &["nowhere"])]),
                exprs(vec![e("disk", "In", &["tape"])])
            ]),
        );
        // A node selector and an affinity both hold.
        let mut both = lpod("both", "both");
        both["spec"]["nodeSelector"] = json!({"disk": "hdd"});
        both["spec"]["affinity"] = json!({"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
            "nodeSelectorTerms": [exprs(vec![e("gen", "Gt", &["1"])])]}}});
        store.create(POD, "default", both).unwrap();
        let want = [
            ("or", "n2"),
            ("notin", "n2"),
            ("exists", "n2"),
            ("absent", "n3"),
            ("gt", "n3"),
            ("lt", "n1"),
            ("fields", "n3"),
            ("both", "n2"),
        ];
        wait(&store, || {
            want.iter().all(|(p, _)| !node_of(&store, p).is_empty())
                && unschedulable(&store, "none")
        });
        for (p, node) in want {
            assert_eq!(node_of(&store, p), node, "{p}");
        }
        sched.stop();
    }

    /// `minDomains`: with fewer zones than it asks for, the emptiest
    /// zone is taken to hold nothing, so a zone takes `maxSkew` pods and
    /// no more until there are zones enough.
    #[test]
    fn min_domains_holds_pods_back() {
        let store = Arc::new(Store::new());
        store.create(NODE, "", znode("a1", "a", "8")).unwrap();
        store.create(NODE, "", znode("b1", "b", "8")).unwrap();
        let sched = LiveScheduler::spawn(store.clone(), LiveOpts::default());
        for i in 0..4 {
            let mut p = lpod(&format!("m{i}"), "m");
            p["spec"]["topologySpreadConstraints"] = json!([{
                "maxSkew": 1, "minDomains": 3, "topologyKey": "zone", "whenUnsatisfiable": "DoNotSchedule",
                "labelSelector": {"matchLabels": {"app": "m"}},
            }]);
            store.create(POD, "default", p).unwrap();
        }
        let bound = |store: &Store| {
            (0..4)
                .filter(|i| !node_of(store, &format!("m{i}")).is_empty())
                .count()
        };
        wait(&store, || {
            bound(&store) == 2
                && (0..4)
                    .filter(|i| unschedulable(&store, &format!("m{i}")))
                    .count()
                    == 2
        });
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(
            bound(&store),
            2,
            "one to a zone while there are two zones of three"
        );
        // A third zone: one more pod, there.
        store.create(NODE, "", znode("c1", "c", "8")).unwrap();
        wait(&store, || bound(&store) >= 3);
        // And with three zones the minimum counts again: the fourth
        // follows (1,1,1 then any zone to 2).
        wait(&store, || bound(&store) == 4);
        sched.stop();
    }

    /// `namespaceSelector` on an affinity term: the pods it names are
    /// those of the namespaces it selects (all of them when it is
    /// empty), not of the pod's own.
    #[test]
    fn affinity_across_namespaces() {
        let store = Arc::new(Store::new());
        for (ns, team) in [("default", ""), ("team-a", "a"), ("team-b", "b")] {
            let mut v = json!({"metadata": {"name": ns}});
            if !team.is_empty() {
                v["metadata"]["labels"] = json!({"team": team});
            }
            store.create(NAMESPACE, "", v).unwrap();
        }
        store.create(NODE, "", znode("n1", "z", "8")).unwrap();
        store.create(NODE, "", znode("n2", "z", "8")).unwrap();
        // A database in each team's namespace, on a node each.
        for (ns, node) in [("team-a", "n1"), ("team-b", "n2")] {
            let mut db = lpod("db", "db");
            db["spec"]["nodeName"] = json!(node);
            store.create(POD, ns, db).unwrap();
        }
        let sched = LiveScheduler::spawn(store.clone(), LiveOpts::default());
        let away_from = |name: &str, ns_sel: Value| {
            let mut p = lpod(name, name);
            p["spec"]["affinity"] = json!({"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
                "labelSelector": {"matchLabels": {"app": "db"}}, "topologyKey": "host",
                "namespaceSelector": ns_sel,
            }]}});
            store.create(POD, "default", p).unwrap();
        };
        // Away from team a's database only: n2, beside team b's.
        away_from("not-a", json!({"matchLabels": {"team": "a"}}));
        // Away from every namespace's: nowhere.
        away_from("not-any", json!({}));
        // Its own namespace has no database: anywhere (no selector).
        let mut own = lpod("own", "own");
        own["spec"]["affinity"] = json!({"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
            "labelSelector": {"matchLabels": {"app": "db"}}, "topologyKey": "host",
        }]}});
        store.create(POD, "default", own).unwrap();
        wait(&store, || {
            !node_of(&store, "not-a").is_empty()
                && !node_of(&store, "own").is_empty()
                && unschedulable(&store, "not-any")
        });
        assert_eq!(node_of(&store, "not-a"), "n2");
        sched.stop();
    }

    /// Preferred node affinity tips the choice among nodes that all fit.
    #[test]
    fn preferred_node_affinity_is_scored() {
        let store = Arc::new(Store::new());
        for (n, zone) in [("a1", "a"), ("b1", "b"), ("c1", "c")] {
            store.create(NODE, "", znode(n, zone, "64")).unwrap();
        }
        let sched = LiveScheduler::spawn(store.clone(), LiveOpts::default());
        for i in 0..6 {
            let mut p = lpod(&format!("f{i}"), "f");
            p["spec"]["affinity"] = json!({"nodeAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": [
                {"weight": 100, "preference": {"matchExpressions": [{"key": "zone", "operator": "In", "values": ["b"]}]}},
            ]}});
            store.create(POD, "default", p).unwrap();
        }
        wait(&store, || {
            (0..6).all(|i| !node_of(&store, &format!("f{i}")).is_empty())
        });
        for i in 0..6 {
            assert_eq!(node_of(&store, &format!("f{i}")), "b1", "f{i}");
        }
        sched.stop();
    }

    /// A cordoned node and a node that is not ready are closed by a
    /// taint, as upstream closes them, not by a flag: a pod that
    /// tolerates the taint is placed there (a DaemonSet's pods tolerate
    /// `unschedulable`; an add-on that tolerates everything goes to a
    /// node before it is ready), and a pod that does not waits.
    #[test]
    fn cordoned_and_not_ready_are_taints() {
        let store = Arc::new(Store::new());
        let mut cordoned = znode("cordoned", "a", "8");
        cordoned["spec"] = json!({"unschedulable": true});
        store.create(NODE, "", cordoned).unwrap();
        let mut unready = znode("unready", "b", "8");
        unready["status"]["conditions"] = json!([{"type": "Ready", "status": "False"}]);
        store.create(NODE, "", unready).unwrap();
        let sched = LiveScheduler::spawn(store.clone(), LiveOpts::default());
        let on = |name: &str, node: &str, tolerations: Value| {
            let mut p = lpod(name, name);
            p["spec"]["nodeSelector"] = json!({"host": node});
            p["spec"]["tolerations"] = tolerations;
            store.create(POD, "default", p).unwrap();
        };
        on("plain-c", "cordoned", json!([]));
        on("plain-u", "unready", json!([]));
        on(
            "daemon",
            "cordoned",
            json!([{"key": "node.kubernetes.io/unschedulable", "operator": "Exists", "effect": "NoSchedule"}]),
        );
        on("addon", "unready", json!([{"operator": "Exists"}]));
        // Tolerating the wrong one does not help.
        on(
            "wrong",
            "cordoned",
            json!([{"key": "node.kubernetes.io/not-ready", "operator": "Exists", "effect": "NoSchedule"}]),
        );
        wait(&store, || {
            node_of(&store, "daemon") == "cordoned"
                && node_of(&store, "addon") == "unready"
                && ["plain-c", "plain-u", "wrong"]
                    .iter()
                    .all(|p| unschedulable(&store, p))
        });
        // Uncordoned, the plain pod follows.
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(store.patch(
            NODE,
            "",
            "cordoned",
            "application/merge-patch+json",
            br#"{"spec": {"unschedulable": false}}"#,
            false,
        ))
        .unwrap();
        wait(&store, || node_of(&store, "plain-c") == "cordoned");
        sched.stop();
    }

    /// `hostPort`: a node gives a port on an address once. Two pods
    /// asking for the same port and protocol do not share a node unless
    /// they ask for it on different addresses; a pod bound by someone
    /// else holds its ports too; a deleted pod gives them back.
    #[test]
    fn host_ports_are_given_once_per_node() {
        let store = Arc::new(Store::new());
        store.create(NODE, "", znode("n1", "z", "8")).unwrap();
        store.create(NODE, "", znode("n2", "z", "8")).unwrap();
        let port = |name: &str, ports: Value| {
            let mut p = lpod(name, name);
            p["spec"]["containers"][0]["ports"] = ports;
            p
        };
        // Already there, placed by hand: 8080/TCP on every address of n1.
        let mut pre = port("pre", json!([{"containerPort": 80, "hostPort": 8080}]));
        pre["spec"]["nodeName"] = json!("n1");
        store.create(POD, "default", pre).unwrap();
        let sched = LiveScheduler::spawn(store.clone(), LiveOpts::default());
        // The same port: n2 is the only place. Then nowhere.
        store
            .create(
                POD,
                "default",
                port("second", json!([{"containerPort": 80, "hostPort": 8080}])),
            )
            .unwrap();
        wait(&store, || node_of(&store, "second") == "n2");
        store
            .create(
                POD,
                "default",
                port(
                    "third",
                    json!([{"containerPort": 80, "hostPort": 8080, "protocol": "TCP"}]),
                ),
            )
            .unwrap();
        wait(&store, || unschedulable(&store, "third"));
        // Another protocol, or another port, is another thing.
        store
            .create(
                POD,
                "default",
                port(
                    "udp",
                    json!([{"containerPort": 80, "hostPort": 8080, "protocol": "UDP"}]),
                ),
            )
            .unwrap();
        store
            .create(
                POD,
                "default",
                port("other", json!([{"containerPort": 80, "hostPort": 8081}])),
            )
            .unwrap();
        wait(&store, || {
            !node_of(&store, "udp").is_empty() && !node_of(&store, "other").is_empty()
        });
        // One address: free where nobody has 9090 on it or on all.
        let on = |ip: &str| json!([{"containerPort": 90, "hostPort": 9090, "hostIP": ip}]);
        store
            .create(POD, "default", port("ip-a1", on("10.0.0.1")))
            .unwrap();
        store
            .create(POD, "default", port("ip-a2", on("10.0.0.1")))
            .unwrap();
        wait(&store, || {
            !node_of(&store, "ip-a1").is_empty() && !node_of(&store, "ip-a2").is_empty()
        });
        assert_ne!(node_of(&store, "ip-a1"), node_of(&store, "ip-a2"));
        // Another address shares the node; every address does not.
        store
            .create(POD, "default", port("ip-b", on("10.0.0.2")))
            .unwrap();
        wait(&store, || !node_of(&store, "ip-b").is_empty());
        store
            .create(
                POD,
                "default",
                port("ip-all", json!([{"containerPort": 90, "hostPort": 9090}])),
            )
            .unwrap();
        wait(&store, || unschedulable(&store, "ip-all"));
        // The first one goes: the pod that was waiting for 8080 takes n1.
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(store.delete(POD, "default", "pre", Some(0)))
            .unwrap();
        wait(&store, || node_of(&store, "third") == "n1");
        sched.stop();
    }

    /// A pod with a PersistentVolumeClaim is not placed as if it had
    /// none: it waits, and says who should place it.
    #[test]
    fn a_pod_with_a_claim_is_not_placed_blindly() {
        let store = Arc::new(Store::new());
        store.create(NODE, "", znode("n1", "a", "8")).unwrap();
        let sched = LiveScheduler::spawn(store.clone(), LiveOpts::default());
        let mut p = lpod("db", "db");
        p["spec"]["volumes"] =
            json!([{"name": "d", "persistentVolumeClaim": {"claimName": "data"}}]);
        store.create(POD, "default", p).unwrap();
        let mut q = lpod("scratch", "s");
        q["spec"]["volumes"] = json!([{"name": "d", "emptyDir": {}}]);
        store.create(POD, "default", q).unwrap();
        wait(&store, || {
            unschedulable(&store, "db") && node_of(&store, "scratch") == "n1"
        });
        let v: Value =
            serde_json::from_slice(&store.get(POD, "default", "db").unwrap().json()).unwrap();
        let msg = v["status"]["conditions"][0]["message"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        assert!(
            msg.contains("PersistentVolumeClaim") && msg.contains("not supported"),
            "{msg}"
        );
        sched.stop();
    }

    // ---- Priority and preemption ------------------------------------------

    fn ppod(name: &str, cpu: &str, priority: i32) -> Value {
        json!({
            "metadata": {"name": name, "labels": {"app": name}},
            "spec": {"priority": priority, "containers": [{"name": "c", "image": "x",
                "resources": {"requests": {"cpu": cpu, "memory": "10Mi"}}}]},
        })
    }

    /// What a kubelet does with a pod told to go: sees the deletion
    /// timestamp and confirms. Without one a preempted pod would hold
    /// its node for ever.
    fn reaper(store: Arc<Store>, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            while !stop.load(Relaxed) {
                let (_, pods) = store.list(POD, Some("default"), &Filter::default());
                for p in pods {
                    let v: Value = serde_json::from_slice(&p.json()).unwrap();
                    if !v["metadata"]["deletionTimestamp"].is_null() {
                        let _ = rt.block_on(store.delete(POD, "default", &p.meta.name, Some(0)));
                    }
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        })
    }

    fn gone(store: &Store, name: &str) -> bool {
        store.get(POD, "default", name).is_none()
    }

    /// A pod that fits nowhere makes room for itself among pods of lower
    /// priority: as few as it takes, the lowest first, and none of its
    /// own rank or above. The pods it removes are told why.
    #[test]
    fn preempts_the_lowest_priority_that_makes_room() {
        let store = Arc::new(Store::new());
        store.create(NODE, "", znode("n1", "a", "4")).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let kubelet = reaper(store.clone(), stop.clone());
        let o = LiveOpts {
            retry_after: Duration::from_millis(50),
            ..Default::default()
        };
        let sched = LiveScheduler::spawn(store.clone(), o);
        for (name, prio) in [("l0", 0), ("l1", 0), ("m0", 10), ("m1", 10)] {
            store.create(POD, "default", ppod(name, "1", prio)).unwrap();
        }
        wait(&store, || {
            ["l0", "l1", "m0", "m1"]
                .iter()
                .all(|p| node_of(&store, p) == "n1")
        });
        // Two CPUs wanted, none free: the two lowest go, the others stay.
        store
            .create(POD, "default", ppod("high", "2", 1000))
            .unwrap();
        wait(&store, || node_of(&store, "high") == "n1");
        assert!(gone(&store, "l0") && gone(&store, "l1"));
        assert_eq!(node_of(&store, "m0"), "n1");
        assert_eq!(node_of(&store, "m1"), "n1");
        let (_, events) = store.list(EVENT, Some("default"), &Filter::default());
        let preempted: Vec<String> = events
            .iter()
            .map(|e| serde_json::from_slice::<Value>(&e.json()).unwrap())
            .filter(|e| e["reason"] == "Preempted")
            .map(|e| e["involvedObject"]["name"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(preempted.len(), 2, "{preempted:?}");
        // One more CPU, from a pod of rank 10: one of those, not both.
        store
            .create(POD, "default", ppod("next", "1", 500))
            .unwrap();
        wait(&store, || node_of(&store, "next") == "n1");
        assert_eq!(
            ["m0", "m1"].iter().filter(|p| gone(&store, p)).count(),
            1,
            "one victim is enough"
        );
        stop.store(true, Relaxed);
        kubelet.join().unwrap();
        sched.stop();
    }

    /// Preemption is for pods of lower priority only, and a pod whose
    /// `preemptionPolicy` is `Never` waits its turn.
    #[test]
    fn preemption_respects_rank_and_policy() {
        let store = Arc::new(Store::new());
        store.create(NODE, "", znode("n1", "a", "2")).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let kubelet = reaper(store.clone(), stop.clone());
        let o = LiveOpts {
            retry_after: Duration::from_millis(50),
            ..Default::default()
        };
        let sched = LiveScheduler::spawn(store.clone(), o);
        store
            .create(POD, "default", ppod("holder", "2", 100))
            .unwrap();
        wait(&store, || node_of(&store, "holder") == "n1");
        // Its equal, and a higher pod that may not preempt: both wait.
        store
            .create(POD, "default", ppod("equal", "1", 100))
            .unwrap();
        let mut polite = ppod("polite", "1", 500);
        polite["spec"]["preemptionPolicy"] = json!("Never");
        store.create(POD, "default", polite).unwrap();
        wait(&store, || {
            unschedulable(&store, "equal") && unschedulable(&store, "polite")
        });
        std::thread::sleep(Duration::from_millis(400));
        assert_eq!(node_of(&store, "holder"), "n1");
        // A higher pod that may: the holder goes, and of the three now
        // waiting the highest are placed first.
        store
            .create(POD, "default", ppod("boss", "1", 500))
            .unwrap();
        wait(&store, || {
            node_of(&store, "boss") == "n1" && node_of(&store, "polite") == "n1"
        });
        assert!(gone(&store, "holder"));
        assert_eq!(
            node_of(&store, "equal"),
            "",
            "two CPUs, two pods of rank 500"
        );
        stop.store(true, Relaxed);
        kubelet.join().unwrap();
        sched.stop();
    }

    // ---- Resources beyond CPU, memory and pods -----------------------------

    fn gnode(name: &str, gpus: Option<&str>) -> Value {
        let mut v = znode(name, "z", "64");
        if let Some(g) = gpus {
            v["status"]["allocatable"]["example.com/gpu"] = json!(g);
            v["status"]["allocatable"]["ephemeral-storage"] = json!("100Gi");
        }
        v
    }

    fn gpod(name: &str, gpus: &str, priority: i32) -> Value {
        let mut v = ppod(name, "100m", priority);
        v["spec"]["containers"][0]["resources"]["limits"] = json!({"example.com/gpu": gpus});
        v["spec"]["containers"][0]["resources"]["requests"]["example.com/gpu"] = json!(gpus);
        v
    }

    /// A node has as much of an extended resource (a GPU, say) as it
    /// reports, and that much is handed out and no more, like CPU: a pod
    /// asking for one goes where one is free, waits when none is, and is
    /// placed when one is given back. Storage a pod asks for is counted
    /// the same way.
    #[test]
    fn extended_resources_are_counted() {
        let store = Arc::new(Store::new());
        store.create(NODE, "", gnode("gpu", Some("2"))).unwrap();
        store.create(NODE, "", gnode("plain", None)).unwrap();
        // One held already, by a pod placed by hand.
        let mut pre = gpod("pre", "1", 0);
        pre["spec"]["nodeName"] = json!("gpu");
        store.create(POD, "default", pre).unwrap();
        let o = LiveOpts {
            retry_after: Duration::from_millis(50),
            ..Default::default()
        };
        let sched = LiveScheduler::spawn(store.clone(), o);
        store.create(POD, "default", gpod("g1", "1", 0)).unwrap();
        wait(&store, || node_of(&store, "g1") == "gpu");
        // None left: the big empty node beside it has no GPU at all.
        store.create(POD, "default", gpod("g2", "1", 0)).unwrap();
        store
            .create(POD, "default", gpod("greedy", "3", 0))
            .unwrap();
        wait(&store, || {
            unschedulable(&store, "g2") && unschedulable(&store, "greedy")
        });
        // A pod that asks for none is not held up, on either node.
        store
            .create(POD, "default", ppod("no-gpu", "100m", 0))
            .unwrap();
        wait(&store, || !node_of(&store, "no-gpu").is_empty());
        // More scratch space than the node has: nowhere.
        let mut big = ppod("big-disk", "100m", 0);
        big["spec"]["containers"][0]["resources"]["requests"]["ephemeral-storage"] = json!("500Gi");
        big["spec"]["nodeSelector"] = json!({"host": "gpu"});
        store.create(POD, "default", big).unwrap();
        let mut small = ppod("small-disk", "100m", 0);
        small["spec"]["containers"][0]["resources"]["requests"]["ephemeral-storage"] =
            json!("60Gi");
        small["spec"]["nodeSelector"] = json!({"host": "gpu"});
        store.create(POD, "default", small).unwrap();
        wait(&store, || {
            unschedulable(&store, "big-disk") && node_of(&store, "small-disk") == "gpu"
        });
        // One given back: the pod that was waiting for one gets it.
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(store.delete(POD, "default", "pre", Some(0)))
            .unwrap();
        wait(&store, || node_of(&store, "g2") == "gpu");
        assert_eq!(node_of(&store, "greedy"), "");
        sched.stop();
    }

    /// Preemption counts them too, and the pod removed is told so the
    /// way upstream tells it: the `DisruptionTarget` condition, reason
    /// `PreemptionByScheduler`, before it is deleted.
    #[test]
    fn preemption_for_an_extended_resource_marks_its_victim() {
        let store = Arc::new(Store::new());
        store.create(NODE, "", gnode("gpu", Some("1"))).unwrap();
        let o = LiveOpts {
            retry_after: Duration::from_millis(50),
            ..Default::default()
        };
        let sched = LiveScheduler::spawn(store.clone(), o);
        // The holder keeps a finalizer, so it stays to be looked at.
        let mut low = gpod("low", "1", 0);
        low["metadata"]["finalizers"] = json!(["example.com/hold"]);
        store.create(POD, "default", low).unwrap();
        wait(&store, || node_of(&store, "low") == "gpu");
        store
            .create(POD, "default", gpod("high", "1", 1000))
            .unwrap();
        let victim = || -> Value {
            serde_json::from_slice(&store.get(POD, "default", "low").unwrap().json()).unwrap()
        };
        wait(&store, || {
            !victim()["metadata"]["deletionTimestamp"].is_null()
        });
        let v = victim();
        let c = v["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["type"] == "DisruptionTarget")
            .unwrap_or_else(|| panic!("no DisruptionTarget condition: {}", v["status"]));
        assert_eq!(c["status"], "True");
        assert_eq!(c["reason"], "PreemptionByScheduler");
        // What it had (PodScheduled) is still there.
        assert!(v["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["type"] == "PodScheduled" && c["status"] == "True"));
        sched.stop();
    }
}
