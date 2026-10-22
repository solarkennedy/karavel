//! The monolith: replicated log, object arena, indexes, scheduler, node
//! liveness. See `docs/ARCHITECTURE.md` §3–§6.
//!
//! Phase 0 (ARCHITECTURE.md §11) starts with [`sched`]: the columnar node
//! table and the in-process scheduler, measurable with nothing else built.

pub mod sched;
pub mod state;
