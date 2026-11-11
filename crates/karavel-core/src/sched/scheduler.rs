use super::binder::{Binder, Binding, Verdict};
use super::node::{NodeTable, Resources};
use super::pod::{tolerates_all, untolerated_prefer_no_schedule, PodRequest, PodTable};
use super::spread::{SpreadIndex, NO_DOMAIN};
use roaring::RoaringBitmap;
use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::time::Instant;

/// Upstream `KubeSchedulerConfiguration` knobs with upstream defaults, plus
/// Karavel's thread and batch settings.
#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    /// 0 means adaptive, exactly as upstream: `50 - nodes/125`, floor 5.
    pub percentage_of_nodes_to_score: u8,
    pub min_feasible_nodes_to_find: u32,
    pub threads: usize,
    /// Bindings per submission to the applier.
    pub batch: usize,
    /// Apply-time rejections before a pod is reported unschedulable.
    pub max_attempts: u32,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            percentage_of_nodes_to_score: 0,
            min_feasible_nodes_to_find: 100,
            threads: std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1),
            batch: 256,
            max_attempts: 10,
        }
    }
}

/// Verbatim port of upstream `Scheduler.numFeasibleNodesToFind`.
pub fn num_feasible_nodes_to_find(num_all_nodes: u32, percentage: u8, min_feasible: u32) -> u32 {
    if num_all_nodes < min_feasible {
        return num_all_nodes;
    }
    let mut pct = percentage as i64;
    if pct == 0 {
        pct = 50 - num_all_nodes as i64 / 125;
        if pct < 5 {
            pct = 5;
        }
    }
    if pct >= 100 {
        return num_all_nodes;
    }
    let n = (num_all_nodes as i64 * pct / 100) as u32;
    if n < min_feasible {
        min_feasible
    } else {
        n
    }
}

// Default plugin weights (upstream `defaultPluginsV1`).
const W_FIT: i64 = 1;
const W_BALANCED: i64 = 1;
const W_NODE_AFFINITY: i64 = 2;
const W_TAINT: i64 = 3;
const W_SPREAD: i64 = 2;
const W_INTERPOD: i64 = 2;
const MAX_NODE_SCORE: i64 = 100;

#[derive(Debug, Default, Clone)]
pub struct RunStats {
    pub scheduled: u64,
    /// Apply-time rejections (each one is a retry).
    pub rejected: u64,
    pub unschedulable: u64,
    pub dropped: u64,
    /// Nanoseconds spent in filter+score per scheduling attempt.
    pub attempt_ns: Vec<u32>,
    pub elapsed: std::time::Duration,
}

pub struct Scheduler<'a> {
    pub nodes: &'a NodeTable,
    pub pods: &'a PodTable,
    pub spread: &'a SpreadIndex,
    pub cfg: SchedulerConfig,
}

struct Worker<'a> {
    nodes: &'a NodeTable,
    pods: &'a PodTable,
    spread: &'a SpreadIndex,
    num_to_find: usize,
    cursor: usize,
    /// Reservations proposed in the current batch, not yet applied. The
    /// bitset says whether a slot has any; the map is consulted only then.
    pending: FxHashMap<u32, Resources>,
    pending_bits: Vec<u64>,
    /// Per taint-set id, for the toleration set of the pod being scheduled:
    /// (passes filter, untolerated PreferNoSchedule count).
    tol_cache: Vec<Option<(bool, u32)>>,
    tol_cache_for: u32,
    /// Last required-terms bitmap, reused across a run of pods with the same terms.
    last_required: Option<(Vec<Vec<u32>>, RoaringBitmap)>,
    /// The `eligible` set `last_required` was computed with.
    last_eligible: Option<std::sync::Arc<RoaringBitmap>>,
    rng: fastrand::Rng,
    /// Feasible slots with the free vector observed during filtering.
    feasible: Vec<(u32, Resources)>,
    /// Spread increments proposed in the current batch, not yet applied:
    /// (group, domain) → count.
    pending_spread: FxHashMap<(u32, u32), u32>,
    /// Per-pod scratch: min count per constraint.
    spread_min: Vec<u32>,
    /// Per-pod scratch: raw spread score per feasible node, for normalization.
    spread_raw: Vec<u32>,
    affinity_raw_buf: Vec<i64>,
}

impl<'a> Worker<'a> {
    fn new(s: &Scheduler<'a>, idx: usize) -> Self {
        let n = s.nodes.len();
        Worker {
            nodes: s.nodes,
            pods: s.pods,
            spread: s.spread,
            num_to_find: num_feasible_nodes_to_find(
                n as u32,
                s.cfg.percentage_of_nodes_to_score,
                s.cfg.min_feasible_nodes_to_find,
            ) as usize,
            cursor: if n == 0 {
                0
            } else {
                idx * n / s.cfg.threads.max(1)
            },
            pending: FxHashMap::default(),
            pending_bits: vec![0u64; n.div_ceil(64)],
            tol_cache: Vec::new(),
            tol_cache_for: u32::MAX,
            last_required: None,
            last_eligible: None,
            rng: fastrand::Rng::with_seed(0x5eed ^ idx as u64),
            feasible: Vec::new(),
            pending_spread: FxHashMap::default(),
            spread_min: Vec::new(),
            spread_raw: Vec::new(),
            affinity_raw_buf: Vec::new(),
        }
    }

    #[inline]
    fn taints(&mut self, pod: &PodRequest, slot: u32) -> (bool, u32) {
        if self.tol_cache_for != pod.toleration_set {
            self.tol_cache.clear();
            self.tol_cache_for = pod.toleration_set;
        }
        let ts = self.nodes.taint_set_id(slot) as usize;
        if ts >= self.tol_cache.len() {
            self.tol_cache.resize(ts + 1, None);
        }
        if let Some(v) = self.tol_cache[ts] {
            return v;
        }
        let tols = self.pods.toleration_sets.get(pod.toleration_set);
        let taints = self.nodes.taint_sets.get(ts as u32);
        let v = (
            tolerates_all(tols, taints),
            untolerated_prefer_no_schedule(tols, taints),
        );
        self.tol_cache[ts] = Some(v);
        v
    }

    #[inline]
    fn effective_free(&self, slot: u32) -> Resources {
        let free = self.nodes.free(slot);
        if self.pending_bits[(slot >> 6) as usize] & (1u64 << (slot & 63)) == 0 {
            return free;
        }
        match self.pending.get(&slot) {
            Some(p) => free.sub(p),
            None => free,
        }
    }

    fn add_pending(&mut self, slot: u32, req: &Resources) {
        self.pending_bits[(slot >> 6) as usize] |= 1u64 << (slot & 63);
        let e = self.pending.entry(slot).or_default();
        *e = e.add(req);
    }

    fn clear_pending(&mut self) {
        for slot in self.pending.keys() {
            self.pending_bits[(*slot >> 6) as usize] = 0;
        }
        self.pending.clear();
        self.pending_spread.clear();
    }

    /// (domain, count) of matching pods in the node's domain for a group,
    /// including this batch's not-yet-applied proposals.
    #[inline]
    fn spread_count(&self, group: u32, slot: u32) -> (u32, u32) {
        let key = self.spread.group(group).key;
        let d = self.nodes.topology(key).domain_of[slot as usize];
        if d == NO_DOMAIN {
            return (NO_DOMAIN, 0);
        }
        let mut c = self.spread.count(group, d);
        if !self.pending_spread.is_empty() {
            if let Some(p) = self.pending_spread.get(&(group, d)) {
                c += *p;
            }
        }
        (d, c)
    }

    /// Minimum domain count for a group including this batch's pending
    /// proposals. Cheap when some domain is still empty; otherwise a scan.
    fn spread_min_with_pending(&self, group: u32) -> u32 {
        let grp = self.spread.group(group);
        let domains = self.nodes.topology(grp.key).domains;
        let committed_min = self.spread.min(group);
        let pending_in_group = self
            .pending_spread
            .keys()
            .filter(|(g, _)| *g == group)
            .count() as u32;
        if pending_in_group == 0 {
            return committed_min;
        }
        // Pending proposals can only raise the minimum if they touch every
        // domain currently at it.
        if self.spread.domains_at_min(group) > pending_in_group {
            return committed_min;
        }
        (0..domains)
            .map(|d| {
                self.spread.count(group, d)
                    + self.pending_spread.get(&(group, d)).copied().unwrap_or(0)
            })
            .min()
            .unwrap_or(0)
    }

    /// Upstream InterPodAffinity Filter. Own required affinity: a matching
    /// pod exists in the node's domain (or the pod matches itself and no
    /// matching pod exists anywhere). Own required anti-affinity: none
    /// exists. Symmetric: no pod carrying a required anti-affinity term the
    /// incoming pod matches sits in the domain.
    #[inline]
    fn affinity_filter(&self, pod: &PodRequest, slot: u32) -> bool {
        for t in &pod.affinity {
            if t.weight.is_some() {
                continue;
            }
            let (d, cnt) = self.spread_count(t.group, slot);
            if d == NO_DOMAIN {
                return false;
            }
            if t.anti {
                if cnt > 0 {
                    return false;
                }
            } else if cnt == 0 {
                let none_anywhere = self.spread.total(t.group) == 0
                    && !self.pending_spread.keys().any(|(g, _)| *g == t.group);
                if !(t.self_match && none_anywhere) {
                    return false;
                }
            }
        }
        for t in &pod.sym {
            if t.weight.is_some() || !t.anti {
                continue;
            }
            let (d, cnt) = self.spread_count(t.group, slot);
            if d != NO_DOMAIN && cnt > 0 {
                return false;
            }
        }
        true
    }

    /// Upstream InterPodAffinity Score, before normalization: sum of
    /// weight × matching-pod count over the node's domain, negative for
    /// anti-affinity, over own preferred terms and symmetric preferred terms.
    #[inline]
    fn affinity_raw(&self, pod: &PodRequest, slot: u32) -> i64 {
        let mut raw = 0i64;
        for t in pod
            .affinity
            .iter()
            .map(|t| (t.group, t.anti, t.weight))
            .chain(pod.sym.iter().map(|t| (t.group, t.anti, t.weight)))
        {
            if let (g, anti, Some(w)) = t {
                let c = self.spread_count(g, slot).1 as i64;
                raw += if anti { -(w as i64) * c } else { w as i64 * c };
            }
        }
        raw
    }

    /// Upstream PodTopologySpread Filter: for each DoNotSchedule constraint,
    /// `count[domain] + 1 - min > maxSkew` fails; a node without the key fails.
    #[inline]
    fn spread_filter(&self, pod: &PodRequest, slot: u32) -> bool {
        for (i, c) in pod.spread.iter().enumerate() {
            if !c.hard {
                continue;
            }
            let (d, cnt) = self.spread_count(c.group, slot);
            if d == NO_DOMAIN {
                return false;
            }
            if cnt + 1 > self.spread_min[i] + c.max_skew {
                return false;
            }
        }
        true
    }

    /// Returns the free vector if the node passes every filter.
    #[inline]
    fn filter(&mut self, pod: &PodRequest, req: &Resources, slot: u32) -> Option<Resources> {
        if self.nodes.flags(slot) != 0 {
            return None;
        }
        let free = self.effective_free(slot);
        if !req.fits(&free) {
            return None;
        }
        if !self.taints(pod, slot).0 {
            return None;
        }
        if !pod.spread.is_empty() && !self.spread_filter(pod, slot) {
            return None;
        }
        if (!pod.affinity.is_empty() || !pod.sym.is_empty()) && !self.affinity_filter(pod, slot) {
            return None;
        }
        Some(free)
    }

    fn score(&mut self, pod: &PodRequest, slot: u32, free: Resources) -> i64 {
        let alloc = self.nodes.allocatable(slot);
        let after = alloc.sub(&free).add(&pod.req);

        // NodeResourcesFit, LeastAllocated strategy, cpu and memory weight 1.
        let least = |cap: i64, req: i64| {
            if cap <= 0 {
                0
            } else {
                ((cap - req).max(0) * MAX_NODE_SCORE) / cap
            }
        };
        let fit =
            (least(alloc.cpu_milli, after.cpu_milli) + least(alloc.mem_bytes, after.mem_bytes)) / 2;

        // NodeResourcesBalancedAllocation.
        let frac = |cap: i64, req: i64| {
            if cap <= 0 {
                0.0
            } else {
                (req as f64 / cap as f64).clamp(0.0, 1.0)
            }
        };
        // With two resources the population std-dev is exactly |fc - fm| / 2.
        let fc = frac(alloc.cpu_milli, after.cpu_milli);
        let fm = frac(alloc.mem_bytes, after.mem_bytes);
        let std = (fc - fm).abs() / 2.0;
        let balanced = ((1.0 - std) * MAX_NODE_SCORE as f64) as i64;

        // NodeAffinity, preferred terms.
        let affinity = if pod.preferred.is_empty() {
            0
        } else {
            let labels = self.nodes.labels(slot);
            let (mut got, mut max) = (0i64, 0i64);
            for (kv, w) in &pod.preferred {
                max += *w as i64;
                if labels.binary_search(kv).is_ok() {
                    got += *w as i64;
                }
            }
            if max == 0 {
                0
            } else {
                got * MAX_NODE_SCORE / max
            }
        };

        // TaintToleration: fewer untolerated PreferNoSchedule taints is better.
        let taint = MAX_NODE_SCORE - (self.taints(pod, slot).1 as i64).min(MAX_NODE_SCORE);

        fit * W_FIT + balanced * W_BALANCED + affinity * W_NODE_AFFINITY + taint * W_TAINT
    }

    fn required_bitmap(&mut self, pod: &PodRequest) -> Option<&RoaringBitmap> {
        if pod.required.is_empty() && pod.eligible.is_none() {
            return None;
        }
        let same_eligible = match (&self.last_eligible, &pod.eligible) {
            (None, None) => true,
            (Some(a), Some(b)) => std::sync::Arc::ptr_eq(a, b),
            _ => false,
        };
        let stale = match &self.last_required {
            Some((terms, _)) => *terms != pod.required || !same_eligible,
            None => true,
        };
        if stale {
            self.last_eligible = pod.eligible.clone();
            let mut acc: Option<RoaringBitmap> = pod.eligible.as_deref().cloned();
            for term in &pod.required {
                let mut or = RoaringBitmap::new();
                for kv in term {
                    if let Some(bm) = self.nodes.nodes_with_label(*kv) {
                        or |= bm;
                    }
                }
                acc = Some(match acc {
                    None => or,
                    Some(a) => a & or,
                });
            }
            self.last_required = Some((pod.required.clone(), acc.unwrap_or_default()));
        }
        self.last_required.as_ref().map(|(_, bm)| bm)
    }

    /// Filter from the rotating cursor until `num_to_find` feasible nodes are
    /// found, score them, pick the best with random tie-break. Returns the
    /// chosen slot or `None` if nothing fits.
    fn schedule_one(&mut self, pod: &PodRequest) -> Option<u32> {
        let n = self.nodes.len();
        if n == 0 {
            return None;
        }
        self.feasible.clear();
        // Round to the table's units so the filter agrees with the applier's check.
        let req = Resources::new(
            pod.req.cpu_milli,
            (pod.req.mem_bytes + 1023) / 1024 * 1024,
            pod.req.pods,
        );
        self.spread_min.clear();
        for c in &pod.spread {
            let key = self.spread.group(c.group).key;
            let m = if self.nodes.topology(key).domains < c.min_domains {
                0
            } else {
                self.spread_min_with_pending(c.group)
            };
            self.spread_min.push(m);
        }
        let want = self.num_to_find;
        let start = self.cursor;
        let mut processed = 0usize;

        if self.required_bitmap(pod).is_some() {
            // Own the bitmap during the scan without holding a borrow on self.
            let bm = self.last_required.take().unwrap();
            let s = start as u32;
            for slot in bm.1.range(s..).chain(bm.1.range(..s)) {
                processed += 1;
                if let Some(free) = self.filter(pod, &req, slot) {
                    self.feasible.push((slot, free));
                    if self.feasible.len() >= want {
                        break;
                    }
                }
            }
            self.last_required = Some(bm);
        } else {
            for slot in (start..n).chain(0..start) {
                processed += 1;
                if let Some(free) = self.filter(pod, &req, slot as u32) {
                    self.feasible.push((slot as u32, free));
                    if self.feasible.len() >= want {
                        break;
                    }
                }
            }
        }
        // Upstream advances by nodes *processed*, so the next pod starts where this scan stopped.
        self.cursor = (start + processed) % n;

        if self.feasible.is_empty() {
            return None;
        }
        let feasible = std::mem::take(&mut self.feasible);
        // PodTopologySpread Score: raw = sum over constraints of the domain
        // count; normalized so the least-loaded node gets MaxNodeScore.
        let (mut spread_lo, mut spread_hi) = (u32::MAX, 0u32);
        if !pod.spread.is_empty() {
            self.spread_raw.clear();
            for &(slot, _) in &feasible {
                let mut raw = 0u32;
                for c in &pod.spread {
                    raw += self.spread_count(c.group, slot).1;
                }
                spread_lo = spread_lo.min(raw);
                spread_hi = spread_hi.max(raw);
                self.spread_raw.push(raw);
            }
        }
        let scored_affinity = pod.affinity.iter().any(|t| t.weight.is_some())
            || pod.sym.iter().any(|t| t.weight.is_some());
        let (mut aff_lo, mut aff_hi) = (i64::MAX, i64::MIN);
        if scored_affinity {
            self.affinity_raw_buf.clear();
            for &(slot, _) in &feasible {
                let r = self.affinity_raw(pod, slot);
                aff_lo = aff_lo.min(r);
                aff_hi = aff_hi.max(r);
                self.affinity_raw_buf.push(r);
            }
        }
        let mut best = feasible[0].0;
        let mut best_score = i64::MIN;
        let mut ties = 0u32;
        for (k, &(slot, free)) in feasible.iter().enumerate() {
            let mut sc = self.score(pod, slot, free);
            if scored_affinity {
                let r = self.affinity_raw_buf[k];
                let norm = if aff_hi == aff_lo {
                    MAX_NODE_SCORE
                } else {
                    (r - aff_lo) * MAX_NODE_SCORE / (aff_hi - aff_lo)
                };
                sc += norm * W_INTERPOD;
            }
            if !pod.spread.is_empty() {
                let raw = self.spread_raw[k];
                let norm = if spread_hi == spread_lo {
                    MAX_NODE_SCORE
                } else {
                    (spread_hi - raw) as i64 * MAX_NODE_SCORE / (spread_hi - spread_lo) as i64
                };
                sc += norm * W_SPREAD;
            }
            if sc > best_score {
                best_score = sc;
                best = slot;
                ties = 1;
            } else if sc == best_score {
                ties += 1;
                if self.rng.u32(0..ties) == 0 {
                    best = slot;
                }
            }
        }
        self.feasible = feasible;
        self.add_pending(best, &pod.req);
        for &g in &pod.member_of {
            let key = self.spread.group(g).key;
            let d = self.nodes.topology(key).domain_of[best as usize];
            if d != NO_DOMAIN {
                *self.pending_spread.entry((g, d)).or_default() += 1;
            }
        }
        Some(best)
    }
}

impl<'a> Scheduler<'a> {
    pub fn new(
        nodes: &'a NodeTable,
        pods: &'a PodTable,
        spread: &'a SpreadIndex,
        cfg: SchedulerConfig,
    ) -> Self {
        Self {
            nodes,
            pods,
            spread,
            cfg,
        }
    }

    /// Schedule every pod, sharding round-robin across threads. Returns when
    /// every pod is bound or reported unschedulable.
    pub fn run(&self, pods: &[PodRequest], binder: &dyn Binder) -> RunStats {
        let t0 = Instant::now();
        let threads = self.cfg.threads.max(1);
        let batch = self.cfg.batch.max(1);
        let max_attempts = self.cfg.max_attempts.max(1);

        let per_thread: Vec<RunStats> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|t| {
                    scope.spawn(move || {
                        let mut w = Worker::new(self, t);
                        let mut stats = RunStats::default();
                        let mut queue: VecDeque<(usize, u32)> = (t..pods.len())
                            .step_by(threads)
                            .map(|i| (i, 0u32))
                            .collect();
                        let mut bindings: Vec<Binding> = Vec::with_capacity(batch);
                        let mut owners: Vec<(usize, u32)> = Vec::with_capacity(batch);
                        let mut verdicts: Vec<Verdict> = Vec::with_capacity(batch);
                        let mut retry: Vec<(usize, u32)> = Vec::new();

                        while !queue.is_empty() {
                            bindings.clear();
                            owners.clear();
                            verdicts.clear();
                            for _ in 0..batch {
                                let Some((i, attempts)) = queue.pop_front() else {
                                    break;
                                };
                                let pod = &pods[i];
                                let a0 = Instant::now();
                                let chosen = w.schedule_one(pod);
                                stats
                                    .attempt_ns
                                    .push(a0.elapsed().as_nanos().min(u32::MAX as u128) as u32);
                                match chosen {
                                    Some(node) => {
                                        bindings.push(Binding {
                                            pod: pod.id,
                                            node,
                                            req: pod.req,
                                            member_of: pod.member_of.clone(),

                                            hard_spread: pod
                                                .spread
                                                .iter()
                                                .copied()
                                                .filter(|c| c.hard)
                                                .collect(),
                                            anti_groups: pod
                                                .affinity
                                                .iter()
                                                .filter(|t| t.anti && t.weight.is_none())
                                                .map(|t| t.group)
                                                .chain(
                                                    pod.sym
                                                        .iter()
                                                        .filter(|t| t.anti && t.weight.is_none())
                                                        .map(|t| t.group),
                                                )
                                                .collect(),
                                        });
                                        owners.push((i, attempts));
                                    }
                                    // No feasible node. Upstream parks the pod
                                    // until a relevant event; a spread-constrained
                                    // pod may become feasible once this batch
                                    // applies, so retry it a bounded number of times.
                                    None if (!pod.spread.is_empty()
                                        || !pod.affinity.is_empty()
                                        || !pod.sym.is_empty())
                                        && attempts + 1 < max_attempts =>
                                    {
                                        retry.push((i, attempts + 1));
                                    }
                                    None => stats.unschedulable += 1,
                                }
                            }
                            if !bindings.is_empty() {
                                binder.bind(&bindings, &mut verdicts);
                            }
                            w.clear_pending();
                            queue.extend(retry.drain(..));
                            for (k, v) in verdicts.iter().enumerate() {
                                match v {
                                    Verdict::Bound => stats.scheduled += 1,
                                    Verdict::Dropped => stats.dropped += 1,
                                    Verdict::Rejected => {
                                        stats.rejected += 1;
                                        let (i, attempts) = owners[k];
                                        if attempts + 1 >= max_attempts {
                                            stats.unschedulable += 1;
                                        } else {
                                            queue.push_back((i, attempts + 1));
                                        }
                                    }
                                }
                            }
                        }
                        stats
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        let mut total = RunStats::default();
        for s in per_thread {
            total.scheduled += s.scheduled;
            total.rejected += s.rejected;
            total.unschedulable += s.unschedulable;
            total.dropped += s.dropped;
            total.attempt_ns.extend(s.attempt_ns);
        }
        total.elapsed = t0.elapsed();
        total
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sched::{
        AffinityTerm, Effect, MemBinder, NodeSpec, SpreadConstraint, SpreadIndex, SymTerm, Taint,
        Toleration,
    };

    #[test]
    fn num_feasible_matches_upstream() {
        assert_eq!(num_feasible_nodes_to_find(50, 0, 100), 50);
        assert_eq!(num_feasible_nodes_to_find(5000, 0, 100), 500); // 50 - 40 = 10%
        assert_eq!(num_feasible_nodes_to_find(1_000_000, 0, 100), 50_000); // floor 5%
        assert_eq!(num_feasible_nodes_to_find(1000, 0, 100), 420); // 50 - 8 = 42%
        assert_eq!(num_feasible_nodes_to_find(1000, 5, 100), 100); // below min → min
        assert_eq!(num_feasible_nodes_to_find(1000, 100, 100), 1000);
    }

    fn nodes(n: usize, taint: bool) -> NodeTable {
        NodeTable::build(
            (0..n)
                .map(|i| NodeSpec {
                    name: format!("n{i}"),
                    allocatable: Resources::new(4000, 32 << 30, 110),
                    labels: vec![("zone".into(), format!("z{}", i % 3))],
                    taints: if taint {
                        vec![Taint {
                            key: "k".into(),
                            value: "v".into(),
                            effect: Effect::NoSchedule,
                        }]
                    } else {
                        vec![]
                    },
                    unschedulable: false,
                    not_ready: false,
                })
                .collect(),
        )
    }

    #[test]
    fn schedules_until_full_then_unschedulable() {
        let nt = nodes(10, false);
        let mut pt = PodTable::new();
        let tol = pt.intern_tolerations(vec![]);
        // 10 nodes × 40 pods of 100m = 400 fit; 50 more do not.
        let pods: Vec<PodRequest> = (0..450)
            .map(|i| PodRequest {
                id: i,
                req: Resources::new(100, 500 << 20, 1),
                required: vec![],
                eligible: None,
                preferred: vec![],
                toleration_set: tol,
                spread: vec![],
                member_of: vec![],
                affinity: vec![],
                sym: vec![],
            })
            .collect();
        let sp = SpreadIndex::new();
        let binder = MemBinder::new(&nt, &sp, pods.len());
        let cfg = SchedulerConfig {
            threads: 4,
            batch: 16,
            ..Default::default()
        };
        let stats = Scheduler::new(&nt, &pt, &sp, cfg).run(&pods, &binder);
        assert_eq!(stats.scheduled, 400);
        assert_eq!(stats.unschedulable, 50);
        nt.verify_no_overcommit().unwrap();
        for slot in 0..10 {
            assert_eq!(nt.free(slot).cpu_milli, 0);
        }
    }

    #[test]
    fn taints_and_selectors_are_honoured() {
        let nt = nodes(9, true);
        let mut pt = PodTable::new();
        let none = pt.intern_tolerations(vec![]);
        let all = pt.intern_tolerations(vec![Toleration {
            key: Some("k".into()),
            value: None,
            effect: None,
        }]);
        let z1 = nt.label_kv.lookup(&("zone".into(), "z1".into())).unwrap();
        let req = Resources::new(100, 1 << 20, 1);
        let pods = vec![
            PodRequest {
                id: 0,
                req,
                required: vec![],
                eligible: None,
                preferred: vec![],
                toleration_set: none,
                spread: vec![],
                member_of: vec![],
                affinity: vec![],
                sym: vec![],
            },
            PodRequest {
                id: 1,
                req,
                required: vec![vec![z1]],
                eligible: None,
                preferred: vec![],
                toleration_set: all,
                spread: vec![],
                member_of: vec![],
                affinity: vec![],
                sym: vec![],
            },
        ];
        let sp = SpreadIndex::new();
        let binder = MemBinder::new(&nt, &sp, pods.len());
        let cfg = SchedulerConfig {
            threads: 1,
            ..Default::default()
        };
        let stats = Scheduler::new(&nt, &pt, &sp, cfg).run(&pods, &binder);
        assert_eq!(stats.unschedulable, 1, "untolerated taint must be rejected");
        assert_eq!(stats.scheduled, 1);
        let slot = binder.assignment(1).unwrap();
        assert_eq!(slot % 3, 1, "selector zone=z1 must be honoured");
    }

    #[test]
    fn topology_spread_hard_constraint_bounds_skew() {
        // 9 nodes in 3 zones; maxSkew 1 on zone, DoNotSchedule. 30 pods must
        // land 10 per zone, whatever order threads bind them in.
        let nt = nodes(9, false);
        let mut pt = PodTable::new();
        let tol = pt.intern_tolerations(vec![]);
        let mut sp = SpreadIndex::new();
        let zone = nt.topology_key("zone").unwrap();
        let g = sp.register(&nt, zone);
        let req = Resources::new(100, 1 << 20, 1);
        let pods: Vec<PodRequest> = (0..30)
            .map(|i| PodRequest {
                id: i,
                req,
                required: vec![],
                eligible: None,
                preferred: vec![],
                toleration_set: tol,
                spread: vec![SpreadConstraint {
                    group: g,
                    max_skew: 1,
                    hard: true,
                    min_domains: 0,
                }],
                member_of: vec![g],
                affinity: vec![],
                sym: vec![],
            })
            .collect();
        let binder = MemBinder::new(&nt, &sp, pods.len());
        let cfg = SchedulerConfig {
            threads: 3,
            batch: 4,
            ..Default::default()
        };
        let stats = Scheduler::new(&nt, &pt, &sp, cfg).run(&pods, &binder);
        assert_eq!(stats.scheduled, 30);
        let mut per_zone = [0u32; 3];
        for p in 0..30 {
            per_zone[(binder.assignment(p).unwrap() % 3) as usize] += 1;
        }
        let (lo, hi) = (
            *per_zone.iter().min().unwrap(),
            *per_zone.iter().max().unwrap(),
        );
        assert!(hi - lo <= 1, "skew {} exceeds 1: {:?}", hi - lo, per_zone);
        let counts: Vec<u32> = (0..3).map(|d| sp.count(g, d)).collect();
        assert_eq!(counts.iter().sum::<u32>(), 30);
    }

    #[test]
    fn required_anti_affinity_spreads_and_then_blocks() {
        // 3 nodes in 3 zones; pods carry anti-affinity against their own
        // label on zone. Three schedule, the fourth is unschedulable, across
        // threads and batches.
        let nt = nodes(3, false);
        let mut pt = PodTable::new();
        let tol = pt.intern_tolerations(vec![]);
        let mut sp = SpreadIndex::new();
        let zone = nt.topology_key("zone").unwrap();
        let matching = sp.register(&nt, zone);
        let carriers = sp.register(&nt, zone);
        let req = Resources::new(100, 1 << 20, 1);
        let pods: Vec<PodRequest> = (0..4)
            .map(|i| PodRequest {
                id: i,
                req,
                required: vec![],
                eligible: None,
                preferred: vec![],
                toleration_set: tol,
                spread: vec![],
                member_of: vec![matching, carriers],
                affinity: vec![AffinityTerm {
                    group: matching,
                    anti: true,
                    weight: None,
                    self_match: true,
                }],
                sym: vec![SymTerm {
                    group: carriers,
                    anti: true,
                    weight: None,
                }],
            })
            .collect();
        let binder = MemBinder::new(&nt, &sp, pods.len());
        let cfg = SchedulerConfig {
            threads: 2,
            batch: 2,
            max_attempts: 3,
            ..Default::default()
        };
        let stats = Scheduler::new(&nt, &pt, &sp, cfg).run(&pods, &binder);
        assert_eq!(stats.scheduled, 3);
        assert_eq!(stats.unschedulable, 1);
        let mut per: Vec<u32> = (0..4)
            .filter_map(|p| binder.assignment(p))
            .map(|n| n % 3)
            .collect();
        per.sort();
        assert_eq!(per, vec![0, 1, 2]);
    }

    #[test]
    fn required_affinity_self_match_then_co_locates() {
        // 9 nodes in 3 zones. Pod 0 has affinity to color=blue on zone and is
        // blue itself: nothing matches yet, so it may go anywhere. Pods 1..5
        // must land in pod 0's zone.
        let nt = nodes(9, false);
        let mut pt = PodTable::new();
        let tol = pt.intern_tolerations(vec![]);
        let mut sp = SpreadIndex::new();
        let zone = nt.topology_key("zone").unwrap();
        let blue = sp.register(&nt, zone);
        let req = Resources::new(100, 1 << 20, 1);
        let pods: Vec<PodRequest> = (0..6)
            .map(|i| PodRequest {
                id: i,
                req,
                required: vec![],
                eligible: None,
                preferred: vec![],
                toleration_set: tol,
                spread: vec![],
                member_of: vec![blue],
                affinity: vec![AffinityTerm {
                    group: blue,
                    anti: false,
                    weight: None,
                    self_match: true,
                }],
                sym: vec![],
            })
            .collect();
        let binder = MemBinder::new(&nt, &sp, pods.len());
        let cfg = SchedulerConfig {
            threads: 1,
            batch: 2,
            ..Default::default()
        };
        let stats = Scheduler::new(&nt, &pt, &sp, cfg).run(&pods, &binder);
        assert_eq!(stats.scheduled, 6, "unschedulable={}", stats.unschedulable);
        let z0 = binder.assignment(0).unwrap() % 3;
        for p in 1..6 {
            assert_eq!(binder.assignment(p).unwrap() % 3, z0);
        }
    }
}
