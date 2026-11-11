use super::node::{NodeTable, Resources};
use super::spread::{SpreadConstraint, SpreadIndex, NO_DOMAIN};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

/// A proposed binding: pod → node, with everything the applier checks at
/// apply time (the "capacity assertion" of ARCHITECTURE.md §4): the request
/// vector against the node's free columns, and the hard topology spread
/// constraints against the live counters.
#[derive(Debug, Clone)]
pub struct Binding {
    pub pod: u32,
    pub node: u32,
    pub req: Resources,
    /// Spread groups to increment on success.
    pub member_of: Vec<u32>,
    /// DoNotSchedule constraints the applier re-checks.
    pub hard_spread: Vec<SpreadConstraint>,
    /// Groups that must have no member in the node's domain: required
    /// anti-affinity, own and symmetric. Re-checked at apply.
    pub anti_groups: Vec<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Bound,
    /// Capacity or a hard constraint failed at apply time: retry.
    Rejected,
    /// The pod is no longer there to bind (deleted, or changed under
    /// us); not retried. Its next version arrives through intake.
    Dropped,
}

/// The apply side. In core this is the single applier thread consuming the
/// staging ring; here it is a trait so the benchmark can stand in for it.
pub trait Binder: Sync {
    fn bind(&self, batch: &[Binding], out: &mut Vec<Verdict>);
}

/// In-memory applier: serializes batches through one lock (standing in for
/// the single applier thread), checks capacity and hard spread constraints
/// at apply time, and counts applied bindings for the throughput sampler.
pub struct MemBinder<'a> {
    nodes: &'a NodeTable,
    spread: &'a SpreadIndex,
    applier: Mutex<()>,
    applied: Arc<AtomicU64>,
    rejected: AtomicU64,
    assignment: Vec<AtomicU32>,
}

impl<'a> MemBinder<'a> {
    pub fn new(nodes: &'a NodeTable, spread: &'a SpreadIndex, pods: usize) -> Self {
        Self {
            nodes,
            spread,
            applier: Mutex::new(()),
            applied: Arc::new(AtomicU64::new(0)),
            rejected: AtomicU64::new(0),
            assignment: (0..pods).map(|_| AtomicU32::new(u32::MAX)).collect(),
        }
    }

    pub fn applied(&self) -> u64 {
        self.applied.load(Relaxed)
    }

    /// Shared handle to the applied counter, for a sampler thread.
    pub fn applied_counter(&self) -> Arc<AtomicU64> {
        self.applied.clone()
    }

    pub fn rejected(&self) -> u64 {
        self.rejected.load(Relaxed)
    }

    pub fn assignment(&self, pod: u32) -> Option<u32> {
        match self.assignment[pod as usize].load(Relaxed) {
            u32::MAX => None,
            n => Some(n),
        }
    }

    /// Upstream's PodTopologySpread filter condition, evaluated against the
    /// committed counters under the applier lock. This is what makes the
    /// invariant hold with many proposers.
    fn spread_ok(&self, b: &Binding) -> bool {
        for c in &b.hard_spread {
            let key = self.spread.group(c.group).key;
            let d = self.nodes.topology(key).domain_of[b.node as usize];
            if d == NO_DOMAIN {
                return false;
            }
            if self.spread.count(c.group, d) + 1 > self.spread.floor(self.nodes, c) + c.max_skew {
                return false;
            }
        }
        for &g in &b.anti_groups {
            let key = self.spread.group(g).key;
            let d = self.nodes.topology(key).domain_of[b.node as usize];
            if d != NO_DOMAIN && self.spread.count(g, d) > 0 {
                return false;
            }
        }
        true
    }
}

impl Binder for MemBinder<'_> {
    fn bind(&self, batch: &[Binding], out: &mut Vec<Verdict>) {
        let _g = self.applier.lock().unwrap();
        let mut ok = 0u64;
        for b in batch {
            if self.spread_ok(b) && self.nodes.reserve(b.node, &b.req) {
                self.assignment[b.pod as usize].store(b.node, Relaxed);
                for &g in &b.member_of {
                    let key = self.spread.group(g).key;
                    self.spread
                        .on_bind(g, self.nodes.topology(key).domain_of[b.node as usize]);
                }
                out.push(Verdict::Bound);
                ok += 1;
            } else {
                out.push(Verdict::Rejected);
            }
        }
        self.applied.fetch_add(ok, Relaxed);
        self.rejected.fetch_add(batch.len() as u64 - ok, Relaxed);
    }
}
