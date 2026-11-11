//! In-process scheduler over a columnar node table (ARCHITECTURE.md §5, §6).
//!
//! Shape:
//! - [`NodeTable`]: struct-of-arrays, one slot per node. Free resources are
//!   atomics written by the single applier and read relaxed by scheduler
//!   threads. Label values and taint sets are interned; label → node
//!   membership is a roaring bitmap per `key=value`.
//! - [`Scheduler`]: N proposer threads. Each scans from its own rotating
//!   cursor, so a thread's first candidates come from its own region of the
//!   table, finds `numFeasibleNodesToFind` nodes with upstream's exact
//!   sampling rule, scores them with the default plugin weights, and submits
//!   bindings in batches.
//! - [`Binder`]: the apply side. Checks capacity at apply time and rejects
//!   on overcommit; rejected bindings return to the proposer with backoff.

mod binder;
mod intern;
mod node;
mod pod;
pub mod quantity;
mod scheduler;
mod spread;

pub use binder::{Binder, Binding, MemBinder, Verdict};
pub use intern::Interner;
pub use node::Topology;
pub use node::{
    Effect, NodeSpec, NodeTable, Resources, Taint, FLAG_NOT_READY, FLAG_REMOVED, FLAG_UNSCHEDULABLE,
};
pub use pod::{tolerates_all, AffinityTerm, PodRequest, PodTable, SymTerm, Toleration};
pub use scheduler::{num_feasible_nodes_to_find, RunStats, Scheduler, SchedulerConfig};
pub use spread::{SpreadConstraint, SpreadIndex, NO_DOMAIN};
