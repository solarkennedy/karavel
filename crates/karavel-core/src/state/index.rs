//! Indexes over the arena (ARCHITECTURE.md §4 "Index: left-right, flipped
//! per batch"): the primary map (kind, namespace, name) → (offset, seq, rv,
//! id), and dense-id secondary indexes: `spec.nodeName` → ids and
//! `key=value` label → ids as roaring bitmaps. Names of nodes and labels
//! are interned to u32 by the writer so an index op carries only integers
//! and the two absorbs (write copy, then the other copy) touch no strings.
//! The writer applies a batch to the write copy and publishes; readers
//! always see a whole batch or none, as of a log index.

use left_right::Absorb;
use roaring::RoaringBitmap;
use rustc_hash::FxHashMap;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Key {
    pub kind: u8,
    pub ns: Arc<str>,
    pub name: Arc<str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub offset: u64,
    pub seq: u64,
    pub rv: u64,
    /// Dense id for bitmaps and the derived table.
    pub id: u32,
}

/// Index keys derived from the object by the applier's partial decode,
/// as interned ids.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Derived {
    pub labels: Vec<u32>,
    pub node: Option<u32>,
}

#[derive(Clone, Default)]
pub struct Maps {
    pub primary: FxHashMap<Key, Entry>,
    /// Published log index this copy reflects.
    pub index: u64,
    /// Derived fields per dense id, so replacing an object needs no second
    /// decode of the old version.
    pub derived: Vec<Derived>,
    /// Node-name id → pod ids.
    pub by_node: FxHashMap<u32, RoaringBitmap>,
    /// Label `key=value` id → ids.
    pub labels: FxHashMap<u32, RoaringBitmap>,
}

#[derive(Clone, Debug)]
pub enum IndexOp {
    Upsert {
        key: Key,
        entry: Entry,
        new: Derived,
    },
    Remove {
        key: Key,
        id: u32,
    },
    Published(u64),
}

impl Maps {
    fn unlink(&mut self, id: u32) {
        let d = std::mem::take(&mut self.derived[id as usize]);
        if let Some(n) = d.node {
            if let Some(b) = self.by_node.get_mut(&n) {
                b.remove(id);
                if b.is_empty() {
                    self.by_node.remove(&n);
                }
            }
        }
        for l in d.labels {
            if let Some(b) = self.labels.get_mut(&l) {
                b.remove(id);
                if b.is_empty() {
                    self.labels.remove(&l);
                }
            }
        }
    }

    fn link(&mut self, id: u32, d: &Derived) {
        if let Some(n) = d.node {
            self.by_node.entry(n).or_default().insert(id);
        }
        for &l in &d.labels {
            self.labels.entry(l).or_default().insert(id);
        }
        let i = id as usize;
        if self.derived.len() <= i {
            self.derived.resize(i + 1, Derived::default());
        }
        self.derived[i] = d.clone();
    }

    fn apply(&mut self, op: &IndexOp) {
        match op {
            IndexOp::Upsert { key, entry, new } => {
                if (entry.id as usize) < self.derived.len() {
                    self.unlink(entry.id);
                }
                self.link(entry.id, new);
                self.primary.insert(key.clone(), *entry);
            }
            IndexOp::Remove { key, id } => {
                self.unlink(*id);
                self.primary.remove(key);
            }
            IndexOp::Published(i) => self.index = *i,
        }
    }

    /// Ids matching every label id in `selector` (AND).
    pub fn matching(&self, selector: &[u32]) -> Option<RoaringBitmap> {
        let mut it = selector.iter();
        let mut acc = self.labels.get(it.next()?)?.clone();
        for s in it {
            match self.labels.get(s) {
                Some(b) => acc &= b,
                None => return Some(RoaringBitmap::new()),
            }
        }
        Some(acc)
    }
}

impl Absorb<IndexOp> for Maps {
    fn absorb_first(&mut self, op: &mut IndexOp, _: &Self) {
        self.apply(op);
    }
    fn absorb_second(&mut self, op: IndexOp, _: &Self) {
        self.apply(&op);
    }
    fn sync_with(&mut self, first: &Self) {
        *self = first.clone();
    }
}
