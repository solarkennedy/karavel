use super::node::{NodeTable, Resources};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

/// A proposed binding: pod → node, with the request vector the applier checks
/// against the node's free columns (the "capacity assertion" of
/// ARCHITECTURE.md §4).
#[derive(Debug, Clone, Copy)]
pub struct Binding {
    pub pod: u32,
    pub node: u32,
    pub req: Resources,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Bound,
    Rejected,
}

/// The apply side. In core this is the single applier thread consuming the
/// staging ring; here it is a trait so the benchmark can stand in for it.
pub trait Binder: Sync {
    fn bind(&self, batch: &[Binding], out: &mut Vec<Verdict>);
}

/// In-memory applier: serializes batches through one lock (standing in for
/// the single applier thread), checks capacity at apply time, and counts
/// applied bindings for the throughput sampler.
pub struct MemBinder<'a> {
    nodes: &'a NodeTable,
    applier: Mutex<()>,
    applied: Arc<AtomicU64>,
    rejected: AtomicU64,
    assignment: Vec<std::sync::atomic::AtomicU32>,
}

impl<'a> MemBinder<'a> {
    pub fn new(nodes: &'a NodeTable, pods: usize) -> Self {
        Self {
            nodes,
            applier: Mutex::new(()),
            applied: Arc::new(AtomicU64::new(0)),
            rejected: AtomicU64::new(0),
            assignment: (0..pods)
                .map(|_| std::sync::atomic::AtomicU32::new(u32::MAX))
                .collect(),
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
}

impl Binder for MemBinder<'_> {
    fn bind(&self, batch: &[Binding], out: &mut Vec<Verdict>) {
        let _g = self.applier.lock().unwrap();
        let mut ok = 0u64;
        for b in batch {
            if self.nodes.reserve(b.node, &b.req) {
                self.assignment[b.pod as usize].store(b.node, Relaxed);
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
