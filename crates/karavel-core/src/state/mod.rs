//! The state machine (ARCHITECTURE.md §4): arena, indexes, watch ring, and
//! the single applier. Phase 0 measurement 2 lives here.

pub mod arena;
pub mod index;
pub mod machine;
pub mod partial;
pub mod ring;

pub use arena::{ArenaOpts, ArenaShared, ArenaWriter};
pub use index::{Entry, Key, Maps};
pub use machine::{ApplyError, Machine, MachineOpts, Op, Reader, KIND_NODE, KIND_OTHER, KIND_POD};
pub use ring::{Record, Ring, OP_DELETE, OP_PUT};
