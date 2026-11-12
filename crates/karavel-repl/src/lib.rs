//! Replication (ARCHITECTURE.md §7, Phase 2): the state machine of
//! `karavel-core` driven by a Raft log, so that a write is acknowledged
//! only once it is durable on a quorum and every replica applies the same
//! batches in the same order.
//!
//! Consensus is bought, not built (§4): this crate is openraft with the
//! three things it asks an application for.
//!
//! - [`logstore`]: the Raft log, vote and committed index in RocksDB, the
//!   same database the snapshots live in. One fsync covers every append
//!   that arrived while the last one was running.
//! - [`sm`]: the state machine adapter. A committed entry is a batch of
//!   operations exactly as a proposer submitted it; applying it is
//!   `Machine::apply`, the same call the single-node applier makes. A
//!   snapshot is the live object set at a log index, written under an
//!   epoch pin while applying continues, and installing one resets the
//!   machine in place.
//! - [`net`]: the transport, TCP: length-prefixed frames, one connection
//!   per peer and purpose, a handshake that names the node being called.
//!   Besides Raft's own RPCs it carries a follower's batches to the
//!   leader, so every replica accepts writes.
//!
//! [`node::Node`] puts them together behind two calls a store needs:
//! `propose` a batch and get its results, and read from the local
//! machine's `Reader`.

pub mod faults;
pub mod logstore;
pub mod net;
pub mod node;
pub mod sm;
pub mod tls;
pub mod types;

pub use node::{MemberError, Members, Node, ProposeError, ReadError, ReplOpts, Status};
pub use sm::Divergence;
pub use tls::TlsOpts;
pub use types::{Applied, Batch, Check, Cmd, TypeConfig};
