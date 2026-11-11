//! The state machine (ARCHITECTURE.md §4): arena, indexes, watch ring, and
//! the single applier. Phase 0 measurement 2 lives here.

pub mod arena;
pub mod cow;
pub mod index;
pub mod log;
pub mod machine;
pub mod partial;
pub mod ring;
pub mod sets;
pub mod table;

pub use arena::{ArenaOpts, ArenaShared, ArenaWriter, SharedFile};
/// The epoch pin `Reader::pin` returns; a retained snapshot keeps one.
pub use crossbeam_epoch::Guard as EpochGuard;
pub use index::{Entry, IKey, Key, Snap, View, SET_LABEL, SET_NODE};
pub use log::{
    recover, snapshot, Log, LogHandle, LogOpts, LogStats, RecoveryReport, SnapshotReport,
};
pub use machine::{
    object_digest, ApplyError, Machine, MachineOpts, Op, Reader, KIND_NODE, KIND_OPAQUE,
    KIND_OTHER, KIND_POD,
};
pub use ring::{
    Record, Ring, OP_DELETE, OP_PUT, RING_FIRST_AT, RING_HEADER, RING_HEAD_AT, RING_MAGIC,
};
