//! What goes through the Raft log, and what comes back.

use karavel_core::state::log::{decode_ops, encode_ops};
use karavel_core::state::{ApplyError, Op};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::io;

/// A batch of operations as the proposer submitted it, encoded as the
/// durable log's frames encode them (`karavel_core::state::encode_ops`).
/// One batch is one log entry, so every replica applies the same batches
/// with the same boundaries (the index snapshot is published per batch).
#[derive(Clone, Serialize, Deserialize)]
pub struct Batch(#[serde(with = "serde_bytes")] pub Vec<u8>);

impl Batch {
    pub fn encode(ops: &[Op]) -> Batch {
        let mut buf = Vec::with_capacity(64 + ops.len() * 128);
        encode_ops(&mut buf, ops);
        Batch(buf)
    }

    pub fn decode(&self) -> io::Result<Vec<Op>> {
        decode_ops(&self.0)
    }
}

impl fmt::Debug for Batch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Batch({} bytes)", self.0.len())
    }
}

impl fmt::Display for Batch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Batch({} bytes)", self.0.len())
    }
}

/// The leader's state checksum at an earlier point of the log, for every
/// replica to compare with its own at that point.
///
/// Applying a `Check` entry does two things on every replica: it compares
/// the entry's checksum with the one this replica recorded when it
/// applied the entry at log index `at` (if it recorded one: a replica
/// that started or installed a snapshot since has nothing to compare and
/// skips), and it records its own checksum now, under this entry's log
/// index, for the next `Check` to refer to. Both sides of a comparison
/// are therefore taken at the same position of the same log, with no
/// clocks and no pauses, and the cost is one small entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Check {
    /// The log index of the `Check` entry the checksum was recorded at;
    /// 0 for a leader that has none recorded (nothing is compared).
    pub at: u64,
    /// The machine's operation index (resourceVersion) there.
    pub index: u64,
    /// `Machine::digest` there: every live object's key, version, bytes.
    pub digest: u128,
}

/// Objects put in place at the versions they already have, not written
/// as new: a single-node store's contents, taken over by the first
/// replica of a replicated one (`Node::start`, the import). The pairs
/// are an object set's keys and values
/// (`karavel_core::state::log::write_object_set`). The first chunk
/// empties the machine and moves it to the store's log index; each
/// chunk publishes what it loaded, so the state after any entry is a
/// state: a snapshot taken between two chunks, and the entries after it,
/// rebuild the same thing.
#[derive(Clone, Serialize, Deserialize)]
pub struct Load {
    /// On the first chunk: the operation index (resourceVersion) the
    /// store was at.
    pub reset: Option<u64>,
    pub objects: Vec<(serde_bytes::ByteBuf, serde_bytes::ByteBuf)>,
}

impl fmt::Debug for Load {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Load({} objects)", self.objects.len())
    }
}

/// A log entry's payload.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Cmd {
    Batch(Batch),
    Check(Check),
    Load(Load),
}

impl fmt::Display for Cmd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Cmd::Batch(b) => b.fmt(f),
            Cmd::Check(c) => write!(f, "Check(at {} rv {})", c.at, c.index),
            Cmd::Load(l) => write!(f, "{l:?}"),
        }
    }
}

/// The result of each operation of an applied batch, in order: a status
/// and the new version, or the current one on a conflict.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Applied {
    pub results: Vec<(u8, u64)>,
    /// The machine's operation index once this entry was applied. A
    /// replica that forwarded the batch waits for its own machine to
    /// reach it, so what it reads next is no older than what the leader
    /// answered from: its own writes are there, and after a conflict so
    /// is the write that beat it.
    pub index: u64,
}

const OK: u8 = 0;
const CONFLICT: u8 = 1;
const NOT_FOUND: u8 = 2;
const EXISTS: u8 = 3;
const DECODE: u8 = 4;
const CAPACITY: u8 = 5;

impl Applied {
    pub fn from_results(results: &[Result<u64, ApplyError>], index: u64) -> Applied {
        Applied {
            index,
            results: results
                .iter()
                .map(|r| match r {
                    Ok(rv) => (OK, *rv),
                    Err(ApplyError::Conflict { current }) => (CONFLICT, *current),
                    Err(ApplyError::NotFound) => (NOT_FOUND, 0),
                    Err(ApplyError::AlreadyExists { current }) => (EXISTS, *current),
                    Err(ApplyError::CapacityExceeded) => (CAPACITY, 0),
                    Err(ApplyError::Decode(_) | ApplyError::Unavailable(_)) => (DECODE, 0),
                })
                .collect(),
        }
    }

    pub fn into_results(self) -> Vec<Result<u64, ApplyError>> {
        self.results
            .into_iter()
            .map(|(st, v)| match st {
                OK => Ok(v),
                CONFLICT => Err(ApplyError::Conflict { current: v }),
                NOT_FOUND => Err(ApplyError::NotFound),
                EXISTS => Err(ApplyError::AlreadyExists { current: v }),
                CAPACITY => Err(ApplyError::CapacityExceeded),
                _ => Err(ApplyError::Decode("rejected by the applier")),
            })
            .collect()
    }
}

openraft::declare_raft_types!(
    /// Karavel's Raft: batches in, per-operation results out, nodes named
    /// by a number and reached at an address.
    pub TypeConfig:
        D = Cmd,
        R = Applied,
        Node = openraft::BasicNode,
);

pub type Raft = openraft::Raft<TypeConfig, crate::sm::StateMachine>;
pub type Entry = openraft::alias::EntryOf<TypeConfig>;
pub type LogId = openraft::alias::LogIdOf<TypeConfig>;
pub type Vote = openraft::alias::VoteOf<TypeConfig>;
pub type SnapshotMeta = openraft::alias::SnapshotMetaOf<TypeConfig>;
pub type StoredMembership = openraft::alias::StoredMembershipOf<TypeConfig>;
pub type Snapshot<SD> = openraft::alias::SnapshotOf<TypeConfig, SD>;

pub(crate) fn encode<T: Serialize>(v: &T) -> io::Result<Vec<u8>> {
    bincode::serialize(v).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
}

pub(crate) fn decode<T: for<'a> Deserialize<'a>>(b: &[u8]) -> io::Result<T> {
    bincode::deserialize(b).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
}
