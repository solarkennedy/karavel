//! Node lifecycle in the gateway's process (ARCHITECTURE.md §4
//! "Heartbeats are soft state", §6a tier C): liveness is read from Lease
//! renewals, which never touch the log; what the controller *does* about
//! it is a transition and does. A node that stops renewing for the grace
//! period gets its `Ready` condition set to `Unknown` and the
//! `node.kubernetes.io/unreachable` taints added; when it renews again
//! and reports `Ready=True` itself (kubelet and kwok both do), the taints
//! are removed; pods on an unreachable node are evicted (graceful delete)
//! once their `NoExecute` toleration runs out, 300 s by default
//! (`defaults::pod` adds the two tolerations the DefaultTolerationSeconds
//! admission plugin would).
//!
//! After a gateway restart every recovered Lease counts as renewed at
//! recovery, so every node gets a fresh grace period: no node goes
//! Unknown because the gateway was away (§4 "on leader change the new
//! leader starts a fresh grace period for every node").
//!
//! The `node.kubernetes.io/not-ready` taints follow the node's own
//! `Ready` report, event-driven from a node watch (2026-11-08): the
//! apiserver's TaintNodesByCondition admission plugin puts one on every
//! new node and upstream's controller removes it at the first `Ready=True`;
//! `Ready=False` adds them back. Without this nothing created through the
//! north door would ever schedule.
//!
//! Evictions are paced and can be held, as upstream's are (2026-11-11).
//! A quiet node is marked and closed to new pods at once, but the
//! NoExecute taint that starts the clock on its pods is given to one
//! node at a time per zone, at the eviction rate; in a zone where most
//! nodes are quiet it is given at the secondary rate, or not at all in
//! a small cluster; and when every node of every zone is quiet it is
//! given to none and taken back from those that have it, because then
//! it is the control plane that cannot hear, and deleting every pod in
//! the cluster would be the wrong thing to do about that. The pods of a
//! node whose object is deleted are removed outright after a while, as
//! upstream's pod garbage collector removes them: nobody is left to
//! confirm their end. See COMPATIBILITY.md §3.

use crate::selector::FieldSelector;
use crate::store::{
    rfc3339_now, EventType, Filter, Obj, Store, WatchErr, WatchRx, EVENT, NODE, POD,
};
use futures_util::future::join_all;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub const TAINT_UNREACHABLE: &str = "node.kubernetes.io/unreachable";
pub const TAINT_NOT_READY: &str = "node.kubernetes.io/not-ready";

#[derive(Clone, Debug)]
pub struct LifecycleOpts {
    /// How long a node may go without a Lease renewal before it is marked
    /// Unknown (`--node-monitor-grace-period`, upstream default 50 s).
    pub grace: Duration,
    /// Sweep interval (`--node-monitor-period`, upstream default 5 s).
    pub period: Duration,
    /// How long an Event lives after it was last written (the apiserver's
    /// `--event-ttl`, default 1 h, which etcd enforces with a lease).
    /// Events from either door are expired by this, once a minute.
    pub event_ttl: Duration,
    /// Nodes per second given the NoExecute taint in a zone that is
    /// otherwise healthy (`--node-eviction-rate`, upstream default 0.1:
    /// one node every ten seconds), one at a time.
    pub eviction_rate: f64,
    /// The same in a zone where `unhealthy_threshold` of the nodes or
    /// more are quiet, if the zone has more than `large_cluster` nodes
    /// (`--secondary-node-eviction-rate`, 0.01); a smaller zone in that
    /// state is given none.
    pub secondary_rate: f64,
    /// `--unhealthy-zone-threshold`, 0.55.
    pub unhealthy_threshold: f64,
    /// `--large-cluster-size-threshold`, 50.
    pub large_cluster: usize,
    /// How long after a node object is deleted the pods still bound to
    /// it are removed (upstream's pod garbage collector waits 40 s).
    pub orphan_after: Duration,
}

impl Default for LifecycleOpts {
    fn default() -> Self {
        LifecycleOpts {
            grace: Duration::from_secs(50),
            period: Duration::from_secs(5),
            event_ttl: Duration::from_secs(3600),
            eviction_rate: 0.1,
            secondary_rate: 0.01,
            unhealthy_threshold: 0.55,
            large_cluster: 50,
            orphan_after: Duration::from_secs(40),
        }
    }
}

#[derive(Default, Debug)]
pub struct LifecycleStats {
    pub sweeps: AtomicU64,
    /// Nodes marked Unknown (cumulative).
    pub marked_unknown: AtomicU64,
    /// Nodes whose taints were removed after they came back (cumulative).
    pub restored: AtomicU64,
    /// Pods evicted from unreachable nodes (cumulative).
    pub evicted: AtomicU64,
    /// Nodes currently Unknown.
    pub unknown_now: AtomicU64,
    /// Nanoseconds spent in the last sweep.
    pub sweep_ns_last: AtomicU64,
    /// `not-ready` taints removed at `Ready=True` and added at `Ready=False`.
    pub not_ready_removed: AtomicU64,
    pub not_ready_added: AtomicU64,
    /// Events deleted for age (cumulative).
    pub events_expired: AtomicU64,
    /// Nodes given the NoExecute taint (cumulative), and whether
    /// evictions are held because every node is quiet (0 or 1).
    pub evicting: AtomicU64,
    pub held: AtomicU64,
    /// Pods removed because their node object was deleted (cumulative).
    pub orphans_deleted: AtomicU64,
}

pub struct Lifecycle {
    pub stats: Arc<LifecycleStats>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Lifecycle {
    pub fn spawn(store: Arc<Store>, opts: LifecycleOpts) -> Lifecycle {
        let stats = Arc::new(LifecycleStats::default());
        let stop = Arc::new(AtomicBool::new(false));
        let (st, sp) = (stats.clone(), stop.clone());
        let handle = std::thread::Builder::new()
            .name("lifecycle".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("lifecycle runtime");
                let mut state = State::recover(&store);
                let mut rx = rt.block_on(node_events(&store, &st));
                let mut last_event_sweep = Instant::now();
                while !sp.load(Relaxed) {
                    let t0 = Instant::now();
                    rt.block_on(sweep(&store, &opts, &mut state, &st, &sp));
                    st.sweep_ns_last
                        .store(t0.elapsed().as_nanos() as u64, Relaxed);
                    st.sweeps.fetch_add(1, Relaxed);
                    if t0.duration_since(last_event_sweep) >= Duration::from_secs(60) {
                        last_event_sweep = t0;
                        rt.block_on(sweep_events(&store, opts.event_ttl, &st, &sp));
                    }
                    // Between sweeps: the node watch, for the not-ready taints.
                    let deadline = Instant::now() + opts.period;
                    while !sp.load(Relaxed) {
                        let now = Instant::now();
                        if now >= deadline {
                            break;
                        }
                        let step = Duration::from_millis(100).min(deadline - now);
                        let got = rt.block_on(async {
                            tokio::select! {
                                r = rx.recv() => Some(r),
                                _ = tokio::time::sleep(step) => None,
                            }
                        });
                        match got {
                            Some(Ok(ev)) => {
                                if ev.ty != EventType::Deleted {
                                    rt.block_on(sync_not_ready(&store, &ev.obj, &st));
                                } else {
                                    state.node_deleted(&ev.obj.meta.name);
                                }
                            }
                            Some(Err(WatchErr::Lagged)) => {
                                rx = rt.block_on(node_events(&store, &st));
                            }
                            Some(Err(WatchErr::Closed)) => return,
                            None => {}
                        }
                    }
                }
            })
            .expect("lifecycle thread");
        Lifecycle {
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

/// What the controller remembers between sweeps: the nodes it has marked
/// Unknown. Rebuilt at start from the nodes carrying the unreachable
/// taint, so a restart does not forget evictions in progress.
#[derive(Default)]
pub struct State {
    marked: HashSet<String>,
    /// Per zone: tokens for giving a node the NoExecute taint (at most
    /// one saved up), and when they were last counted.
    pace: std::collections::HashMap<String, (f64, Instant)>,
    /// Node objects deleted, and when: their pods are collected later.
    deleted: Vec<(String, Instant)>,
}

impl State {
    pub fn recover(store: &Store) -> State {
        let mut s = State::default();
        let (_, nodes) = store.list(NODE, None, &Filter::default());
        for n in &nodes {
            if n.meta.ready {
                continue;
            }
            let v: Value = serde_json::from_slice(&n.json()).unwrap_or_default();
            if has_taint(&v, TAINT_UNREACHABLE) {
                s.marked.insert(n.meta.name.clone());
            }
        }
        s
    }

    /// A node object was deleted: whatever is still bound to it is
    /// removed once `LifecycleOpts::orphan_after` has passed.
    pub fn node_deleted(&mut self, name: &str) {
        self.deleted.push((name.to_string(), Instant::now()));
    }
}

/// The failure domain a node's evictions are paced within: its region
/// and zone labels, as upstream; nodes with neither are one zone.
fn zone_of(labels: &std::collections::BTreeMap<String, String>) -> String {
    let get = |k: &str| labels.get(k).map(String::as_str).unwrap_or("");
    format!(
        "{}/{}",
        get("topology.kubernetes.io/region"),
        get("topology.kubernetes.io/zone")
    )
}

fn ready_status(v: &Value) -> &str {
    v["status"]["conditions"]
        .as_array()
        .and_then(|cs| cs.iter().find(|c| c["type"] == "Ready"))
        .and_then(|c| c["status"].as_str())
        .unwrap_or("")
}

/// `timeAdded` of the NoExecute taint with this key, if present.
fn taint_added(v: &Value, key: &str) -> Option<String> {
    v["spec"]["taints"]
        .as_array()?
        .iter()
        .find(|t| t["key"] == key && t["effect"] == "NoExecute")
        .map(|t| t["timeAdded"].as_str().unwrap_or("").to_string())
}

/// A node that stopped renewing: everything its kubelet last reported
/// is unknown (its readiness, and its pressures, as upstream), and it is
/// closed to new pods. The NoExecute taint, which starts the clock on
/// the pods it has, is not given here: `add_no_execute`, paced.
fn mark_unknown(mut v: Value) -> Result<Value, crate::store::ApiError> {
    let now = rfc3339_now();
    if !v["status"]["conditions"].is_array() {
        v["status"]["conditions"] = json!([]);
    }
    let conds = v["status"]["conditions"].as_array_mut().unwrap();
    for ty in ["Ready", "MemoryPressure", "DiskPressure", "PIDPressure"] {
        match conds.iter_mut().find(|c| c["type"] == ty) {
            Some(c) => {
                if c["status"] != "Unknown" {
                    c["lastTransitionTime"] = json!(now);
                }
                c["status"] = json!("Unknown");
                c["reason"] = json!("NodeStatusUnknown");
                c["message"] = json!("Kubelet stopped posting node status.");
            }
            None => conds.push(json!({
                "type": ty, "status": "Unknown", "reason": "NodeStatusUnknown",
                "message": "Kubelet stopped posting node status.",
                "lastHeartbeatTime": now, "lastTransitionTime": now,
            })),
        }
    }
    if !v["spec"]["taints"].is_array() {
        v["spec"]["taints"] = json!([]);
    }
    let taints = v["spec"]["taints"].as_array_mut().unwrap();
    if !taints
        .iter()
        .any(|t| t["key"] == TAINT_UNREACHABLE && t["effect"] == "NoSchedule")
    {
        taints.push(json!({"key": TAINT_UNREACHABLE, "effect": "NoSchedule", "timeAdded": now}));
    }
    Ok(v)
}

/// Start the clock on the pods of an unreachable node.
fn add_no_execute(mut v: Value) -> Result<Value, crate::store::ApiError> {
    if !v["spec"]["taints"].is_array() {
        v["spec"]["taints"] = json!([]);
    }
    let taints = v["spec"]["taints"].as_array_mut().unwrap();
    if !taints
        .iter()
        .any(|t| t["key"] == TAINT_UNREACHABLE && t["effect"] == "NoExecute")
    {
        taints.push(
            json!({"key": TAINT_UNREACHABLE, "effect": "NoExecute", "timeAdded": rfc3339_now()}),
        );
    }
    Ok(v)
}

/// Stop it again: evictions are held.
fn drop_no_execute(mut v: Value) -> Result<Value, crate::store::ApiError> {
    if let Some(taints) = v["spec"]["taints"].as_array_mut() {
        taints.retain(|t| !(t["key"] == TAINT_UNREACHABLE && t["effect"] == "NoExecute"));
    }
    Ok(v)
}

fn has_taint(v: &Value, key: &str) -> bool {
    v["spec"]["taints"]
        .as_array()
        .is_some_and(|ts| ts.iter().any(|t| t["key"] == key))
}

/// Add (both effects; `timeAdded` on NoExecute only, as upstream
/// validates) or remove every `not-ready` taint.
fn set_not_ready(mut v: Value, add: bool) -> Result<Value, crate::store::ApiError> {
    if add {
        let now = rfc3339_now();
        if !v["spec"]["taints"].is_array() {
            v["spec"]["taints"] = json!([]);
        }
        let taints = v["spec"]["taints"].as_array_mut().unwrap();
        for effect in ["NoSchedule", "NoExecute"] {
            if !taints
                .iter()
                .any(|t| t["key"] == TAINT_NOT_READY && t["effect"] == effect)
            {
                let mut t = json!({"key": TAINT_NOT_READY, "effect": effect});
                if effect == "NoExecute" {
                    t["timeAdded"] = json!(now);
                }
                taints.push(t);
            }
        }
    } else if let Some(taints) = v["spec"]["taints"].as_array_mut() {
        taints.retain(|t| t["key"] != TAINT_NOT_READY);
        if taints.is_empty() {
            v["spec"].as_object_mut().unwrap().remove("taints");
        }
    }
    Ok(v)
}

/// A node watch from now with the current nodes replayed, each brought in
/// line with its own Ready report.
async fn node_events(store: &Arc<Store>, stats: &LifecycleStats) -> WatchRx {
    let (replay, rx) = store
        .watch(NODE, None, &Filter::default(), 0)
        .expect("node watch");
    for ev in &replay {
        sync_not_ready(store, &ev.obj, stats).await;
    }
    rx
}

/// Make the `not-ready` taints agree with the node's `Ready` condition:
/// `True` removes them, `False` adds them, anything else is the sweep's.
async fn sync_not_ready(store: &Store, obj: &Obj, stats: &LifecycleStats) {
    let Ok(v) = serde_json::from_slice::<Value>(&obj.json()) else {
        return;
    };
    let add = match ready_status(&v) {
        "True" if has_taint(&v, TAINT_NOT_READY) => false,
        "False" if !has_taint(&v, TAINT_NOT_READY) => true,
        _ => return,
    };
    match store
        .modify(NODE, "", &obj.meta.name, None, |v| set_not_ready(v, add))
        .await
    {
        Ok(_) => {
            if add {
                stats.not_ready_added.fetch_add(1, Relaxed);
            } else {
                stats.not_ready_removed.fetch_add(1, Relaxed);
            }
        }
        Err(e) if e.code == 404 => {}
        Err(e) => eprintln!(
            "lifecycle: not-ready taint on {}: {}",
            obj.meta.name, e.message
        ),
    }
}

fn clear_unreachable(mut v: Value) -> Result<Value, crate::store::ApiError> {
    if let Some(taints) = v["spec"]["taints"].as_array_mut() {
        taints.retain(|t| t["key"] != TAINT_UNREACHABLE);
        if taints.is_empty() {
            v["spec"].as_object_mut().unwrap().remove("taints");
        }
    }
    Ok(v)
}

/// Seconds the pod tolerates the unreachable NoExecute taint: `None` =
/// forever, `Some(0)` = not at all.
fn tolerates_unreachable_for(pod: &Value) -> Option<i64> {
    let tols = pod["spec"]["tolerations"].as_array()?;
    let mut best: Option<Option<i64>> = None;
    for t in tols {
        let effect = t["effect"].as_str().unwrap_or("");
        if !(effect.is_empty() || effect == "NoExecute") {
            continue;
        }
        let key = t["key"].as_str().unwrap_or("");
        let op = t["operator"].as_str().unwrap_or("Equal");
        let matches = if key.is_empty() {
            op == "Exists"
        } else {
            key == TAINT_UNREACHABLE
        };
        if !matches {
            continue;
        }
        let secs = t["tolerationSeconds"].as_i64();
        best = match (best, secs) {
            (_, None) => Some(None),
            (Some(None), _) => Some(None),
            (Some(Some(a)), Some(b)) => Some(Some(a.max(b))),
            (None, Some(b)) => Some(Some(b)),
        };
    }
    match best {
        None => Some(0),
        Some(None) => None,
        Some(Some(s)) => Some(s),
    }
}

fn epoch_secs(ts: &str) -> i64 {
    crate::proto::parse_rfc3339(ts).map(|(s, _)| s).unwrap_or(0)
}

/// The time an Event was last written, by the newest timestamp it
/// carries (an update refreshes etcd's lease on it, so the TTL runs from
/// the last write, not the first).
fn event_written_at(v: &Value) -> i64 {
    [
        &v["metadata"]["creationTimestamp"],
        &v["firstTimestamp"],
        &v["lastTimestamp"],
        &v["eventTime"],
        &v["series"]["lastObservedTime"],
    ]
    .into_iter()
    .filter_map(|t| t.as_str())
    .map(epoch_secs)
    .max()
    .unwrap_or(0)
}

/// Delete every Event last written more than `ttl` ago, the way etcd's
/// lease on the apiserver's Events does; the south door's Events have
/// nothing else. Public so a harness can drive it.
pub async fn sweep_events(store: &Store, ttl: Duration, stats: &LifecycleStats, stop: &AtomicBool) {
    let cutoff = now_secs() - ttl.as_secs() as i64;
    let (_, events) = store.list(EVENT, None, &Filter::default());
    let expired: Vec<&Obj> = events
        .iter()
        .filter(|e| {
            serde_json::from_slice::<Value>(&e.json())
                .map(|v| {
                    let t = event_written_at(&v);
                    t > 0 && t < cutoff
                })
                .unwrap_or(false)
        })
        .map(|e| &**e)
        .collect();
    for batch in expired.chunks(256) {
        if stop.load(Relaxed) {
            return;
        }
        let n = join_all(
            batch
                .iter()
                .map(|e| store.delete(EVENT, &e.meta.namespace, &e.meta.name, None)),
        )
        .await
        .into_iter()
        .filter(|r| r.is_ok())
        .count();
        stats.events_expired.fetch_add(n as u64, Relaxed);
    }
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// One sweep. Public so a harness can drive it without the thread.
/// Writes are issued in concurrent batches so the applier takes them as
/// a few log frames (one fsync each) rather than one fsync per node or
/// pod, and `stop` is checked between batches so a shutdown never waits
/// out a sweep.
pub async fn sweep(
    store: &Store,
    opts: &LifecycleOpts,
    state: &mut State,
    stats: &LifecycleStats,
    stop: &AtomicBool,
) {
    const BATCH: usize = 512;
    // Lease ages, without allocating for the fresh ones.
    let mut stale: Vec<String> = Vec::new();
    let mut fresh_marked: Vec<String> = Vec::new();
    let mut with_lease = 0usize;
    store.for_each_node_lease(|name, age| {
        with_lease += 1;
        if age > opts.grace {
            stale.push(name.to_string());
        } else if state.marked.contains(name) {
            fresh_marked.push(name.to_string());
        }
    });
    // Nodes with no Lease at all count as stale once older than the grace
    // period (a node object someone created and no kubelet ever claimed).
    if store.count(NODE) > with_lease {
        let have: HashSet<String> = {
            let mut h = HashSet::new();
            store.for_each_node_lease(|name, _| {
                h.insert(name.to_string());
            });
            h
        };
        let (_, nodes) = store.list(NODE, None, &Filter::default());
        for n in &nodes {
            if !have.contains(&n.meta.name) && n.created.elapsed() > opts.grace {
                stale.push(n.meta.name.clone());
            }
        }
    }
    // Mark. A node already marked but reporting Ready=True again with a
    // stale Lease (its status loop lives, its lease loop does not) is
    // re-marked, as upstream does.
    let mut to_mark: Vec<String> = Vec::new();
    for name in &stale {
        match store.get(NODE, "", name) {
            None => {
                state.marked.remove(name);
            }
            Some(n) if n.meta.ready || !state.marked.contains(name) => to_mark.push(name.clone()),
            Some(_) => {}
        }
    }
    for chunk in to_mark.chunks(BATCH) {
        if stop.load(Relaxed) {
            return;
        }
        let results = join_all(
            chunk
                .iter()
                .map(|name| store.modify(NODE, "", name, None, mark_unknown)),
        )
        .await;
        for (name, r) in chunk.iter().zip(results) {
            match r {
                Ok(_) => {
                    if state.marked.insert(name.clone()) {
                        stats.marked_unknown.fetch_add(1, Relaxed);
                    }
                }
                Err(e) if e.code == 404 => {
                    state.marked.remove(name);
                }
                Err(e) => eprintln!("lifecycle: mark {name} Unknown: {}", e.message),
            }
        }
    }
    // Restore: renewing again and Ready=True by its own report.
    let mut to_clear: Vec<String> = Vec::new();
    for name in &fresh_marked {
        match store.get(NODE, "", name) {
            None => {
                state.marked.remove(name);
            }
            Some(n) if n.meta.ready => to_clear.push(name.clone()),
            Some(_) => {} // Unknown until the node reports its status
        }
    }
    for chunk in to_clear.chunks(BATCH) {
        if stop.load(Relaxed) {
            return;
        }
        let _ = join_all(
            chunk
                .iter()
                .map(|name| store.modify(NODE, "", name, None, clear_unreachable)),
        )
        .await;
        for name in chunk {
            state.marked.remove(name);
            stats.restored.fetch_add(1, Relaxed);
        }
    }
    // Which of the quiet nodes have their pods' clocks started. All the
    // nodes are read for this, so only while some are marked.
    if !state.marked.is_empty() {
        // zone -> (nodes, quiet nodes not yet given the NoExecute taint,
        // quiet nodes that have it)
        type Zone = (usize, Vec<String>, Vec<String>);
        let mut zones: std::collections::BTreeMap<String, Zone> = Default::default();
        let (_, nodes) = store.list(NODE, None, &Filter::default());
        for n in &nodes {
            let z = zones.entry(zone_of(&n.meta.labels)).or_default();
            z.0 += 1;
            if state.marked.contains(&n.meta.name) {
                let v: Value = serde_json::from_slice(&n.json()).unwrap_or_default();
                if taint_added(&v, TAINT_UNREACHABLE).is_some() {
                    z.2.push(n.meta.name.clone());
                } else {
                    z.1.push(n.meta.name.clone());
                }
            }
        }
        let quiet = |z: &Zone| z.1.len() + z.2.len();
        let all_quiet = zones.values().all(|z| quiet(z) == z.0);
        stats.held.store(all_quiet as u64, Relaxed);
        if all_quiet {
            // Nobody answers: that is this side's trouble. Whatever
            // clocks were started are stopped.
            let started: Vec<&String> = zones.values().flat_map(|z| &z.2).collect();
            for chunk in started.chunks(BATCH) {
                let _ = join_all(
                    chunk
                        .iter()
                        .map(|name| store.modify(NODE, "", name, None, drop_no_execute)),
                )
                .await;
            }
            stats.unknown_now.store(state.marked.len() as u64, Relaxed);
            return;
        }
        let now = Instant::now();
        for (zone, z) in &mut zones {
            let (total, waiting) = (z.0, &mut z.1);
            let n_quiet = waiting.len() + z.2.len();
            let most = n_quiet > 2 && n_quiet as f64 / total as f64 >= opts.unhealthy_threshold;
            let rate = match (n_quiet == total, most) {
                // A dead zone beside live ones, or a few quiet nodes.
                (true, _) | (_, false) => opts.eviction_rate,
                (false, true) if total > opts.large_cluster => opts.secondary_rate,
                (false, true) => 0.0,
            };
            let (tokens, at) = state.pace.entry(zone.clone()).or_insert((1.0, now));
            *tokens = (*tokens + rate * now.duration_since(*at).as_secs_f64()).min(1.0);
            *at = now;
            waiting.sort();
            for name in waiting.iter() {
                if rate == 0.0 || *tokens < 1.0 || stop.load(Relaxed) {
                    break;
                }
                *tokens -= 1.0;
                if store
                    .modify(NODE, "", name, None, add_no_execute)
                    .await
                    .is_ok()
                {
                    stats.evicting.fetch_add(1, Relaxed);
                }
            }
        }
    }
    // The pods of nodes whose object is gone.
    let due = Instant::now();
    let (collect, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut state.deleted)
        .into_iter()
        .partition(|(_, at)| due.duration_since(*at) >= opts.orphan_after);
    state.deleted = keep;
    for (name, _) in collect {
        // Created again under the same name: its pods are its own.
        if store.get(NODE, "", &name).is_some() {
            continue;
        }
        let f = Filter {
            fields: Some(FieldSelector::parse(&format!("spec.nodeName={name}")).expect("selector")),
            ..Filter::default()
        };
        let (_, pods) = store.list(POD, None, &f);
        for chunk in pods.chunks(BATCH) {
            if stop.load(Relaxed) {
                return;
            }
            let n = join_all(
                chunk
                    .iter()
                    .map(|p| store.delete(POD, &p.meta.namespace, &p.meta.name, Some(0))),
            )
            .await
            .into_iter()
            .filter(|r| r.is_ok())
            .count();
            stats.orphans_deleted.fetch_add(n as u64, Relaxed);
        }
    }
    // Evict from nodes that stay unreachable.
    let now = now_secs();
    let marked: Vec<String> = state.marked.iter().cloned().collect();
    let mut to_evict: Vec<(String, String)> = Vec::new();
    for name in &marked {
        let Some(node) = store.get(NODE, "", name) else {
            continue;
        };
        let nv: Value = serde_json::from_slice(&node.json()).unwrap_or_default();
        let Some(added) = taint_added(&nv, TAINT_UNREACHABLE) else {
            continue;
        };
        let since = now - epoch_secs(&added);
        let sel = FieldSelector::parse(&format!("spec.nodeName={name}")).expect("selector");
        let f = Filter {
            fields: Some(sel),
            ..Filter::default()
        };
        let (_, pods) = store.list(POD, None, &f);
        for p in &pods {
            let pv: Value = serde_json::from_slice(&p.json()).unwrap_or_default();
            if !pv["metadata"]["deletionTimestamp"].is_null() {
                continue;
            }
            let evict = match tolerates_unreachable_for(&pv) {
                None => false,
                Some(secs) => since >= secs,
            };
            if evict {
                to_evict.push((p.meta.namespace.clone(), p.meta.name.clone()));
            }
        }
    }
    for chunk in to_evict.chunks(BATCH) {
        if stop.load(Relaxed) {
            return;
        }
        let results = join_all(
            chunk
                .iter()
                .map(|(ns, name)| store.delete(POD, ns, name, None)),
        )
        .await;
        let ok = results.iter().filter(|r| r.is_ok()).count() as u64;
        stats.evicted.fetch_add(ok, Relaxed);
    }
    stats.unknown_now.store(state.marked.len() as u64, Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::LEASE;

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    fn node_json(name: &str) -> Value {
        json!({"metadata": {"name": name},
            "status": {"allocatable": {"cpu": "4", "memory": "8Gi", "pods": "110"},
                "conditions": [{"type": "Ready", "status": "True", "reason": "KubeletReady"}]}})
    }

    #[test]
    fn marks_evicts_and_restores() {
        let s = Arc::new(Store::new());
        s.create(NODE, "", node_json("n1")).unwrap();
        s.create(NODE, "", node_json("n2")).unwrap();
        for n in ["n1", "n2"] {
            s.create(
                LEASE,
                "kube-node-lease",
                json!({"metadata": {"name": n}, "spec": {"holderIdentity": n, "leaseDurationSeconds": 40}}),
            )
            .unwrap();
        }
        let pod = |name: &str, node: &str, tol: Value| {
            json!({"metadata": {"name": name, "namespace": "default"},
                "spec": {"nodeName": node, "containers": [{"name": "c", "image": "x"}], "tolerations": tol}})
        };
        // p-now: tolerates unreachable for 0 s, evicted at once. p-later: 3600 s. p-default:
        // the admission defaults (300 s). p-other: on the live node.
        s.create(
            POD,
            "default",
            pod(
                "p-now",
                "n1",
                json!([{"key": TAINT_UNREACHABLE, "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 0}]),
            ),
        )
        .unwrap();
        s.create(POD, "default", pod("p-later", "n1", json!([{"key": TAINT_UNREACHABLE, "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 3600}]))).unwrap();
        s.create(
            POD,
            "default",
            json!({"metadata": {"name": "p-default", "namespace": "default"},
            "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "x"}]}}),
        )
        .unwrap();
        s.create(POD, "default", pod("p-other", "n2", json!([])))
            .unwrap();
        let pd: Value =
            serde_json::from_slice(&s.get(POD, "default", "p-default").unwrap().json()).unwrap();
        assert_eq!(
            tolerates_unreachable_for(&pd),
            Some(300),
            "admission defaults"
        );

        let stats = LifecycleStats::default();
        let never = AtomicBool::new(false);
        let mut state = State::default();
        let rt = rt();
        // Nothing stale: nothing happens.
        let opts = LifecycleOpts {
            grace: Duration::from_secs(3600),
            period: Duration::from_secs(1),
            ..LifecycleOpts::default()
        };
        rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
        assert_eq!(stats.marked_unknown.load(Relaxed), 0);

        // n1 stops renewing (n2 renews): grace of zero makes both stale,
        // so renew n2 first and use a tiny grace.
        std::thread::sleep(Duration::from_millis(30));
        let l2: Value =
            serde_json::from_slice(&s.get(LEASE, "kube-node-lease", "n2").unwrap().json()).unwrap();
        s.renew_lease("kube-node-lease", "n2", &serde_json::to_vec(&l2).unwrap())
            .unwrap()
            .unwrap();
        let opts = LifecycleOpts {
            grace: Duration::from_millis(20),
            period: Duration::from_secs(1),
            ..LifecycleOpts::default()
        };
        rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
        assert_eq!(stats.marked_unknown.load(Relaxed), 1);
        assert_eq!(stats.unknown_now.load(Relaxed), 1);
        let n1 = s.get(NODE, "", "n1").unwrap();
        assert!(!n1.meta.ready);
        let nv: Value = serde_json::from_slice(&n1.json()).unwrap();
        assert_eq!(ready_status(&nv), "Unknown");
        assert_eq!(nv["spec"]["taints"].as_array().unwrap().len(), 2);
        assert!(s.get(NODE, "", "n2").unwrap().meta.ready);
        // p-now evicted, the others not.
        assert_eq!(stats.evicted.load(Relaxed), 1);
        let pn: Value =
            serde_json::from_slice(&s.get(POD, "default", "p-now").unwrap().json()).unwrap();
        assert!(!pn["metadata"]["deletionTimestamp"].is_null());
        for p in ["p-later", "p-default", "p-other"] {
            let v: Value =
                serde_json::from_slice(&s.get(POD, "default", p).unwrap().json()).unwrap();
            assert!(
                v["metadata"]["deletionTimestamp"].is_null(),
                "{p} must stay"
            );
        }
        // Idempotent (n2 keeps renewing).
        let l2: Value =
            serde_json::from_slice(&s.get(LEASE, "kube-node-lease", "n2").unwrap().json()).unwrap();
        s.renew_lease("kube-node-lease", "n2", &serde_json::to_vec(&l2).unwrap())
            .unwrap()
            .unwrap();
        rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
        assert_eq!(stats.marked_unknown.load(Relaxed), 1);
        assert_eq!(stats.evicted.load(Relaxed), 1);

        // n1 comes back: renews and reports Ready=True (as kubelet does).
        let l1: Value =
            serde_json::from_slice(&s.get(LEASE, "kube-node-lease", "n1").unwrap().json()).unwrap();
        s.renew_lease("kube-node-lease", "n1", &serde_json::to_vec(&l1).unwrap())
            .unwrap()
            .unwrap();
        rt.block_on(s.patch(NODE, "", "n1", "application/merge-patch+json",
            br#"{"status":{"conditions":[{"type":"Ready","status":"True","reason":"KubeletReady"}]}}"#, true)).unwrap();
        let opts = LifecycleOpts {
            grace: Duration::from_secs(3600),
            period: Duration::from_secs(1),
            ..LifecycleOpts::default()
        };
        rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
        assert_eq!(stats.restored.load(Relaxed), 1);
        assert_eq!(stats.unknown_now.load(Relaxed), 0);
        let nv: Value = serde_json::from_slice(&s.get(NODE, "", "n1").unwrap().json()).unwrap();
        assert!(nv["spec"]["taints"].is_null(), "taints removed: {nv}");
        // State recovery finds nothing marked once restored; mark again and
        // it finds the node.
        assert!(State::recover(&s).marked.is_empty());
        let opts = LifecycleOpts {
            grace: Duration::ZERO,
            period: Duration::from_secs(1),
            ..LifecycleOpts::default()
        };
        let mut fresh = State::default();
        rt.block_on(sweep(&s, &opts, &mut fresh, &stats, &never));
        assert_eq!(State::recover(&s).marked.len(), 2);
    }

    /// Nodes in `zone`, each with a Lease and one pod that tolerates
    /// being on an unreachable node for no time at all.
    fn zone(s: &Store, zone: &str, names: &[&str]) {
        for n in names {
            let mut v = node_json(n);
            v["metadata"]["labels"] = json!({"topology.kubernetes.io/zone": zone});
            v["status"]["conditions"] = json!([
                {"type": "Ready", "status": "True", "reason": "KubeletReady"},
                {"type": "MemoryPressure", "status": "False", "reason": "KubeletHasSufficientMemory"},
            ]);
            s.create(NODE, "", v).unwrap();
            s.create(
                LEASE,
                "kube-node-lease",
                json!({"metadata": {"name": n}, "spec": {"holderIdentity": n}}),
            )
            .unwrap();
            s.create(POD, "default", json!({"metadata": {"name": format!("p-{n}")},
                "spec": {"nodeName": n, "containers": [{"name": "c", "image": "x"}],
                    "tolerations": [{"key": TAINT_UNREACHABLE, "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 0}]}})).unwrap();
        }
    }

    fn renew(s: &Store, names: &[&str]) {
        for n in names {
            let l: Value =
                serde_json::from_slice(&s.get(LEASE, "kube-node-lease", n).unwrap().json())
                    .unwrap();
            s.renew_lease("kube-node-lease", n, &serde_json::to_vec(&l).unwrap())
                .unwrap()
                .unwrap();
        }
    }

    fn node(s: &Store, name: &str) -> Value {
        serde_json::from_slice(&s.get(NODE, "", name).unwrap().json()).unwrap()
    }

    fn evicting(s: &Store, names: &[&str]) -> Vec<String> {
        names
            .iter()
            .filter(|n| taint_added(&node(s, n), TAINT_UNREACHABLE).is_some())
            .map(|n| n.to_string())
            .collect()
    }

    fn terminating(s: &Store, name: &str) -> bool {
        let v: Value =
            serde_json::from_slice(&s.get(POD, "default", &format!("p-{name}")).unwrap().json())
                .unwrap();
        !v["metadata"]["deletionTimestamp"].is_null()
    }

    /// Every node going quiet at once is the control plane's trouble,
    /// not the nodes': they are marked Unknown and closed to new pods,
    /// and nothing is evicted, however little their pods tolerate. Nor
    /// while most of a small cluster is still quiet.
    #[test]
    fn a_cluster_gone_quiet_keeps_its_pods() {
        let s = Arc::new(Store::new());
        let all = ["a1", "a2", "a3", "a4"];
        zone(&s, "a", &all);
        let (stats, never, rt) = (LifecycleStats::default(), AtomicBool::new(false), rt());
        let mut state = State::default();
        std::thread::sleep(Duration::from_millis(30));
        let opts = LifecycleOpts {
            grace: Duration::from_millis(20),
            ..LifecycleOpts::default()
        };
        for _ in 0..3 {
            rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
        }
        assert_eq!(stats.marked_unknown.load(Relaxed), 4);
        for n in all {
            let v = node(&s, n);
            assert_eq!(ready_status(&v), "Unknown");
            assert!(has_taint(&v, TAINT_UNREACHABLE), "closed to new pods");
            // What the kubelet last said of its pressures is unknown too.
            let mem = v["status"]["conditions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["type"] == "MemoryPressure")
                .unwrap();
            assert_eq!(mem["status"], "Unknown", "{mem}");
            assert!(!terminating(&s, n), "p-{n} was evicted");
        }
        assert_eq!(evicting(&s, &all), Vec::<String>::new());
        assert_eq!(stats.evicted.load(Relaxed), 0);
        // One comes back (three of four still quiet: most of the zone).
        renew(&s, &["a1"]);
        rt.block_on(s.patch(NODE, "", "a1", "application/merge-patch+json",
            br#"{"status":{"conditions":[{"type":"Ready","status":"True","reason":"KubeletReady"}]}}"#, true)).unwrap();
        for _ in 0..3 {
            renew(&s, &["a1"]);
            rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
        }
        assert_eq!(evicting(&s, &all), Vec::<String>::new());
        assert_eq!(stats.evicted.load(Relaxed), 0);
        // The marks survive a restart of the controller.
        assert_eq!(State::recover(&s).marked.len(), 3);
    }

    /// A few nodes quiet in a healthy zone are taken one at a time, at
    /// the eviction rate, not all at once.
    #[test]
    fn evictions_are_paced() {
        let s = Arc::new(Store::new());
        let all = ["b0", "b1", "b2", "b3", "b4", "b5", "b6", "b7", "b8", "b9"];
        zone(&s, "b", &all);
        let (stats, never, rt) = (LifecycleStats::default(), AtomicBool::new(false), rt());
        let mut state = State::default();
        std::thread::sleep(Duration::from_millis(30));
        let quiet = ["b0", "b1", "b2"];
        renew(&s, &all[3..]);
        // One node every 200 ms.
        let opts = LifecycleOpts {
            grace: Duration::from_millis(20),
            eviction_rate: 5.0,
            ..LifecycleOpts::default()
        };
        rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
        assert_eq!(
            stats.marked_unknown.load(Relaxed),
            3,
            "all three are marked at once"
        );
        assert_eq!(evicting(&s, &quiet).len(), 1, "one is taken");
        renew(&s, &all[3..]);
        rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
        assert_eq!(
            evicting(&s, &quiet).len(),
            1,
            "and no second before its time"
        );
        for _ in 0..2 {
            std::thread::sleep(Duration::from_millis(220));
            renew(&s, &all[3..]);
            rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
        }
        assert_eq!(evicting(&s, &quiet).len(), 3);
        assert_eq!(quiet.iter().filter(|n| terminating(&s, n)).count(), 3);
        assert_eq!(all[3..].iter().filter(|n| terminating(&s, n)).count(), 0);
    }

    /// A whole zone quiet while another answers is that zone's failure:
    /// its pods are moved, at the normal rate.
    #[test]
    fn a_dead_zone_is_evicted_while_another_lives() {
        let s = Arc::new(Store::new());
        let (dead, live) = (["c1", "c2", "c3"], ["d1", "d2", "d3"]);
        zone(&s, "c", &dead);
        zone(&s, "d", &live);
        let (stats, never, rt) = (LifecycleStats::default(), AtomicBool::new(false), rt());
        let mut state = State::default();
        std::thread::sleep(Duration::from_millis(30));
        let opts = LifecycleOpts {
            grace: Duration::from_millis(20),
            eviction_rate: 1000.0,
            ..LifecycleOpts::default()
        };
        for _ in 0..4 {
            renew(&s, &live);
            rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(evicting(&s, &dead).len(), 3);
        assert_eq!(dead.iter().filter(|n| terminating(&s, n)).count(), 3);
        assert_eq!(evicting(&s, &live), Vec::<String>::new());
    }

    /// A node object deleted with pods still bound to it: nobody is left
    /// to confirm their end, so after a while they are removed outright.
    #[test]
    fn pods_of_a_deleted_node_are_collected() {
        let s = Arc::new(Store::new());
        zone(&s, "e", &["e1", "e2"]);
        let (stats, never, rt) = (LifecycleStats::default(), AtomicBool::new(false), rt());
        let mut state = State::default();
        let opts = LifecycleOpts {
            grace: Duration::from_secs(3600),
            orphan_after: Duration::from_millis(20),
            ..LifecycleOpts::default()
        };
        rt.block_on(s.delete(NODE, "", "e1", None)).unwrap();
        state.node_deleted("e1");
        rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
        assert!(
            s.get(POD, "default", "p-e1").is_some(),
            "not before its time"
        );
        std::thread::sleep(Duration::from_millis(30));
        rt.block_on(sweep(&s, &opts, &mut state, &stats, &never));
        assert!(s.get(POD, "default", "p-e1").is_none());
        assert!(s.get(POD, "default", "p-e2").is_some());
        assert_eq!(stats.orphans_deleted.load(Relaxed), 1);
    }

    #[test]
    fn events_expire_by_age() {
        let s = Store::new();
        let stats = LifecycleStats::default();
        let never = AtomicBool::new(false);
        let rt = rt();
        s.create(
            EVENT,
            "default",
            json!({"metadata": {"name": "old", "namespace": "default", "creationTimestamp": "2020-01-01T00:00:00Z"},
                   "lastTimestamp": "2020-01-01T00:10:00Z", "involvedObject": {"kind": "Pod", "name": "p"},
                   "reason": "Old", "type": "Normal"}),
        )
        .unwrap();
        s.create(
            EVENT,
            "default",
            json!({"metadata": {"name": "fresh", "namespace": "default"},
                   "involvedObject": {"kind": "Pod", "name": "p"}, "reason": "Fresh", "type": "Normal"}),
        )
        .unwrap();
        rt.block_on(sweep_events(&s, Duration::from_secs(3600), &stats, &never));
        assert_eq!(stats.events_expired.load(Relaxed), 1);
        assert!(s.get(EVENT, "default", "old").is_none());
        assert!(s.get(EVENT, "default", "fresh").is_some());
    }
}
