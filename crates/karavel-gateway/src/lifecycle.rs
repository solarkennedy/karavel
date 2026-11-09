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
//! Not upstream's node lifecycle controller: no eviction rate limit, no
//! zone-wide partial-disruption mode, the pressure conditions are left
//! alone. See COMPATIBILITY.md §3.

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
}

impl Default for LifecycleOpts {
    fn default() -> Self {
        LifecycleOpts {
            grace: Duration::from_secs(50),
            period: Duration::from_secs(5),
            event_ttl: Duration::from_secs(3600),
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
            if taint_added(&v, TAINT_UNREACHABLE).is_some() {
                s.marked.insert(n.meta.name.clone());
            }
        }
        s
    }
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

fn mark_unknown(mut v: Value) -> Result<Value, crate::store::ApiError> {
    let now = rfc3339_now();
    if !v["status"]["conditions"].is_array() {
        v["status"]["conditions"] = json!([]);
    }
    let conds = v["status"]["conditions"].as_array_mut().unwrap();
    match conds.iter_mut().find(|c| c["type"] == "Ready") {
        Some(c) => {
            if c["status"] != "Unknown" {
                c["lastTransitionTime"] = json!(now);
            }
            c["status"] = json!("Unknown");
            c["reason"] = json!("NodeStatusUnknown");
            c["message"] = json!("Kubelet stopped posting node status.");
        }
        None => conds.push(json!({
            "type": "Ready", "status": "Unknown", "reason": "NodeStatusUnknown",
            "message": "Kubelet stopped posting node status.",
            "lastHeartbeatTime": now, "lastTransitionTime": now,
        })),
    }
    if !v["spec"]["taints"].is_array() {
        v["spec"]["taints"] = json!([]);
    }
    let taints = v["spec"]["taints"].as_array_mut().unwrap();
    for effect in ["NoSchedule", "NoExecute"] {
        if !taints
            .iter()
            .any(|t| t["key"] == TAINT_UNREACHABLE && t["effect"] == effect)
        {
            taints.push(json!({"key": TAINT_UNREACHABLE, "effect": effect, "timeAdded": now}));
        }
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
