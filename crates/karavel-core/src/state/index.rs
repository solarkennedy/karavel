//! Indexes over the arena (ARCHITECTURE.md §4 "Index"): the primary map
//! (kind, namespace, name) → (offset, seq, rv, id) as a copy-on-write paged
//! hash table ([`super::table`]), and dense-id secondary indexes
//! `spec.nodeName` → pod ids and `key=value` label → ids as persistent sets
//! ([`super::sets`]). Names of nodes and labels are interned to u32 by the
//! writer so the structures hold only integers.
//!
//! Publication is a snapshot swap: a snapshot is three numbers (two roots
//! and a log index). The writer mutates copy-on-write blocks that no
//! published snapshot reaches and publishes with one atomic store; readers
//! load the snapshot under an epoch pin and hold it as long as they like.
//! A long scan costs the memory of the blocks it keeps alive, never
//! applier time, and every reader sees a whole batch or none, as of a log
//! index.

use super::arena::ArenaShared;
use super::cow::Cow;
use super::sets::Sets;
use super::table::{Full, Table};
use arc_swap::ArcSwap;
use std::sync::Arc;
use std::time::Instant;

/// An object's key as the API sees it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Key {
    pub kind: u8,
    pub ns: Arc<str>,
    pub name: Arc<str>,
}

/// The same key with namespace and name interned; what the tables hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IKey {
    pub kind: u8,
    pub ns: u32,
    pub name: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub offset: u64,
    pub seq: u64,
    pub rv: u64,
    /// Dense id for the sets and the writer's derived table.
    pub id: u32,
}

/// Index keys derived from the object by the applier's partial decode,
/// as interned ids.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Derived {
    pub labels: Vec<u32>,
    pub node: Option<u32>,
}

/// Set kinds in the secondary index.
pub const SET_NODE: u8 = 1;
pub const SET_LABEL: u8 = 2;

/// Kind byte of the reverse table's keys: dense id → entry, so a set
/// member resolves to an object without a name lookup.
pub const KIND_REV: u8 = 0xFE;

#[inline]
fn rev_key(id: u32) -> IKey {
    IKey {
        kind: KIND_REV,
        ns: id,
        name: 0,
    }
}

/// One published snapshot of every index, as of a log index.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Snap {
    /// Root of the primary table.
    pub primary: u64,
    /// Root of the sets table.
    pub sets: u64,
    /// Root of the reverse (id → entry) table.
    pub rev: u64,
    /// Published log index this snapshot reflects.
    pub index: u64,
    /// Objects in the primary map.
    pub len: u64,
}

pub type Published = ArcSwap<Snap>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CapacityExceeded;

impl From<Full> for CapacityExceeded {
    fn from(_: Full) -> Self {
        CapacityExceeded
    }
}

/// The writer's side: the unpublished roots, the derived table (writer-only;
/// a replace needs the old object's keys to unlink, and only the writer
/// needs them), and the handle it publishes through.
pub struct Writer {
    pub table: Table,
    pub sets: Sets,
    pub rev: Table,
    primary: u64,
    sets_root: u64,
    rev_root: u64,
    len: u64,
    derived: Vec<Derived>,
    published: Arc<Published>,
    /// Nanoseconds in the primary table and in the sets, totals.
    pub primary_ns: u64,
    pub secondary_ns: u64,
}

impl Writer {
    pub fn new(cow: &mut Cow, capacity: usize) -> (Writer, Arc<Published>) {
        let table = Table::new(capacity);
        let sets = Sets::new(capacity);
        let rev = Table::new(capacity);
        let primary = table.empty(cow);
        let sets_root = sets.empty(cow);
        let rev_root = rev.empty(cow);
        let published = Arc::new(ArcSwap::from_pointee(Snap {
            primary,
            sets: sets_root,
            rev: rev_root,
            index: 0,
            len: 0,
        }));
        (
            Writer {
                table,
                sets,
                rev,
                primary,
                sets_root,
                rev_root,
                len: 0,
                derived: Vec::new(),
                published: published.clone(),
                primary_ns: 0,
                secondary_ns: 0,
            },
            published,
        )
    }

    #[inline]
    pub fn get(&self, a: &ArenaShared, key: IKey) -> Option<Entry> {
        self.table.get(a, self.primary, key)
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    /// Root of the working (unpublished) primary table.
    pub fn primary_root(&self) -> u64 {
        self.primary
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn unlink(&mut self, cow: &mut Cow, id: u32) {
        let d = std::mem::take(&mut self.derived[id as usize]);
        if let Some(n) = d.node {
            self.sets_root = self.sets.remove(cow, self.sets_root, SET_NODE, n, id);
        }
        for l in d.labels {
            self.sets_root = self.sets.remove(cow, self.sets_root, SET_LABEL, l, id);
        }
    }

    /// Move `id` from its old derived keys to `new`, touching only the
    /// sets that differ: most updates change neither node nor labels, and
    /// each set touched is several cold cache lines.
    fn relink(&mut self, cow: &mut Cow, id: u32, new: Derived) -> Result<(), Full> {
        let i = id as usize;
        if self.derived.len() <= i {
            self.derived.resize(i + 1, Derived::default());
        }
        let old = std::mem::take(&mut self.derived[i]);
        if old.node != new.node {
            if let Some(n) = old.node {
                self.sets_root = self.sets.remove(cow, self.sets_root, SET_NODE, n, id);
            }
            if let Some(n) = new.node {
                self.sets_root = self.sets.insert(cow, self.sets_root, SET_NODE, n, id)?;
            }
        }
        if old.labels != new.labels {
            for &l in &old.labels {
                if !new.labels.contains(&l) {
                    self.sets_root = self.sets.remove(cow, self.sets_root, SET_LABEL, l, id);
                }
            }
            for &l in &new.labels {
                if !old.labels.contains(&l) {
                    self.sets_root = self.sets.insert(cow, self.sets_root, SET_LABEL, l, id)?;
                }
            }
        }
        self.derived[i] = new;
        Ok(())
    }

    /// Insert or replace. `entry.id` is reused from the old entry on a
    /// replace, so its derived keys move rather than re-link.
    pub fn upsert(
        &mut self,
        cow: &mut Cow,
        key: IKey,
        entry: Entry,
        new: Derived,
    ) -> Result<(), CapacityExceeded> {
        let t0 = Instant::now();
        self.relink(cow, entry.id, new)?;
        let t1 = Instant::now();
        let (root, prev) = self.table.insert(cow, self.primary, key, entry)?;
        self.primary = root;
        let (root, _) = self
            .rev
            .insert(cow, self.rev_root, rev_key(entry.id), entry)?;
        self.rev_root = root;
        if prev.is_none() {
            self.len += 1;
        }
        self.secondary_ns += (t1 - t0).as_nanos() as u64;
        self.primary_ns += t1.elapsed().as_nanos() as u64;
        Ok(())
    }

    pub fn remove(&mut self, cow: &mut Cow, key: IKey, id: u32) {
        self.unlink(cow, id);
        let (root, prev) = self.table.remove(cow, self.primary, key);
        self.primary = root;
        let (root, _) = self.rev.remove(cow, self.rev_root, rev_key(id));
        self.rev_root = root;
        if prev.is_some() {
            self.len -= 1;
        }
    }

    /// Publish the working roots as of log index `index`.
    pub fn publish(&mut self, index: u64) -> Snap {
        let snap = Snap {
            primary: self.primary,
            sets: self.sets_root,
            rev: self.rev_root,
            index,
            len: self.len,
        };
        self.published.store(Arc::new(snap));
        snap
    }
}

/// Read-side helpers over a snapshot. The caller holds an epoch pin taken
/// before loading the snapshot.
#[derive(Clone, Copy)]
pub struct View<'a> {
    pub arena: &'a ArenaShared,
    pub table: Table,
    pub sets: Sets,
    pub rev: Table,
    pub snap: Snap,
}

impl View<'_> {
    #[inline]
    pub fn get(&self, key: IKey) -> Option<Entry> {
        self.table.get(self.arena, self.snap.primary, key)
    }

    /// The entry a dense id (a set member) currently refers to.
    #[inline]
    pub fn by_id(&self, id: u32) -> Option<Entry> {
        self.rev.get(self.arena, self.snap.rev, rev_key(id))
    }

    pub fn set_len(&self, kind: u8, set: u32) -> u64 {
        self.sets.len(self.arena, self.snap.sets, kind, set)
    }

    pub fn set_members(&self, kind: u8, set: u32) -> Vec<u32> {
        self.sets.to_vec(self.arena, self.snap.sets, kind, set)
    }

    pub fn for_each(&self, f: impl FnMut(IKey, Entry)) {
        self.table.for_each(self.arena, self.snap.primary, f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::arena::{ArenaOpts, ArenaWriter};

    fn key(name: u32) -> IKey {
        IKey {
            kind: 1,
            ns: 0,
            name,
        }
    }

    fn entry(rv: u64, id: u32) -> Entry {
        Entry {
            offset: rv * 100,
            seq: 1,
            rv,
            id,
        }
    }

    #[test]
    fn snapshots_are_isolated_from_later_batches() {
        let mut arena = ArenaWriter::new(ArenaOpts {
            chunk_size: 1 << 22,
            max_chunks: 16,
            hugepages: false,
            shared: false,
        });
        let mut retired = Vec::new();
        let mut cow = Cow {
            arena: &mut arena,
            batch: 0,
            retired: &mut retired,
        };
        let (mut w, p) = Writer::new(&mut cow, 1000);
        cow.batch = 1;
        w.upsert(
            &mut cow,
            key(1),
            entry(1, 0),
            Derived {
                labels: vec![7],
                node: Some(3),
            },
        )
        .unwrap();
        let s1 = w.publish(1);
        assert_eq!(**p.load(), s1);
        let a = cow.arena.shared.clone();
        let (table, sets, rev) = (w.table, w.sets, w.rev);
        let v = |snap: Snap| View {
            arena: &a,
            table,
            sets,
            rev,
            snap,
        };
        assert_eq!(v(s1).set_members(SET_NODE, 3), vec![0]);
        assert_eq!(v(s1).by_id(0).unwrap().rv, 1);

        cow.batch = 2;
        // Move 1 to another node and relabel; add 2 on the old node.
        w.upsert(
            &mut cow,
            key(1),
            entry(2, 0),
            Derived {
                labels: vec![8],
                node: Some(4),
            },
        )
        .unwrap();
        w.upsert(
            &mut cow,
            key(2),
            entry(3, 1),
            Derived {
                labels: vec![7],
                node: Some(3),
            },
        )
        .unwrap();
        let s2 = w.publish(3);

        // The old snapshot is untouched by the second batch.
        assert_eq!(s1.len, 1);
        assert_eq!(v(s1).get(key(1)).unwrap().rv, 1);
        assert_eq!(v(s1).set_members(SET_NODE, 3), vec![0]);
        assert_eq!(v(s1).set_members(SET_LABEL, 7), vec![0]);
        assert_eq!(v(s1).set_len(SET_LABEL, 8), 0);

        assert_eq!(s2.index, 3);
        assert_eq!(s2.len, 2);
        assert_eq!(v(s2).get(key(1)).unwrap().rv, 2);
        assert_eq!(v(s2).set_members(SET_NODE, 3), vec![1]);
        assert_eq!(v(s2).set_members(SET_NODE, 4), vec![0]);
        assert_eq!(v(s2).set_members(SET_LABEL, 7), vec![1]);
        assert_eq!(v(s2).set_members(SET_LABEL, 8), vec![0]);
        assert_eq!(v(s2).by_id(0).unwrap().rv, 2);
        assert_eq!(v(s2).by_id(1).unwrap().rv, 3);
        assert_eq!(v(s1).by_id(1), None);

        cow.batch = 3;
        w.remove(&mut cow, key(2), 1);
        let s3 = w.publish(4);
        assert_eq!(v(s3).set_len(SET_NODE, 3), 0);
        assert_eq!(v(s3).by_id(1), None);
        assert_eq!(v(s2).set_len(SET_NODE, 3), 1);
        assert_eq!(s3.len, 1);
        assert_eq!(w.len(), 1);
    }
}
