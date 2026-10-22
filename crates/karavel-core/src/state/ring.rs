//! The watch ring (ARCHITECTURE.md §4 "Watch ring"): after apply, each
//! operation appends one 64-byte record that watch cursors read. The ring
//! is the truncation policy: a cursor behind `head - capacity` gets Gone.
//! Keys are interned ids resolved through [`Interner`].

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicU64, Ordering::*};
use std::sync::{Arc, RwLock};

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Record {
    /// Log index of the operation, also the object's new resourceVersion.
    pub index: u64,
    pub offset: u64,
    pub seq: u64,
    pub prev_rv: u64,
    pub ns_id: u32,
    pub name_id: u32,
    pub kind: u8,
    pub op: u8,
    pub _pad: [u8; 22],
}

const _: () = assert!(std::mem::size_of::<Record>() == 64);

pub const OP_PUT: u8 = 1;
pub const OP_DELETE: u8 = 2;

pub struct Ring {
    slots: Vec<UnsafeCell<Record>>,
    mask: u64,
    /// Next index to be written; records below it are readable while
    /// `index >= head - capacity`.
    head: AtomicU64,
}

unsafe impl Sync for Ring {}
unsafe impl Send for Ring {}

#[derive(Debug, PartialEq, Eq)]
pub struct Gone {
    pub oldest: u64,
}

impl Ring {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.next_power_of_two();
        Ring {
            slots: (0..cap)
                .map(|_| UnsafeCell::new(Record::default()))
                .collect(),
            mask: cap as u64 - 1,
            head: AtomicU64::new(0),
        }
    }

    pub fn capacity(&self) -> u64 {
        self.mask + 1
    }

    pub fn head(&self) -> u64 {
        self.head.load(Acquire)
    }

    /// Writer only. `pos` must be the current head.
    pub fn append(&self, rec: Record) {
        let pos = self.head.load(Relaxed);
        unsafe {
            *self.slots[(pos & self.mask) as usize].get() = rec;
        }
        self.head.store(pos + 1, Release);
    }

    /// Copy records from `from` (a ring position) up to `limit` of them.
    /// Returns the records and the next position.
    pub fn read(&self, from: u64, limit: usize, out: &mut Vec<Record>) -> Result<u64, Gone> {
        let head = self.head.load(Acquire);
        let oldest = head.saturating_sub(self.capacity());
        if from < oldest {
            return Err(Gone { oldest });
        }
        let end = head.min(from + limit as u64);
        for i in from..end {
            out.push(unsafe { *self.slots[(i & self.mask) as usize].get() });
        }
        // A writer may have lapped us during the copy; the records we read
        // are then not trustworthy.
        let head2 = self.head.load(Acquire);
        if from < head2.saturating_sub(self.capacity()) {
            out.truncate(out.len() - (end - from) as usize);
            return Err(Gone {
                oldest: head2 - self.capacity(),
            });
        }
        Ok(end)
    }
}

/// Append-only string interner shared between the writer (which interns)
/// and readers (which look up and resolve). Strings are never freed in
/// Phase 0. The string → id side is sharded so reader lookups do not all
/// bounce one lock's cache line.
pub struct Interner {
    by_str: Vec<RwLock<rustc_hash::FxHashMap<Arc<str>, u32>>>,
    by_id: RwLock<Vec<Arc<str>>>,
}

const SHARDS: usize = 64;

impl Default for Interner {
    fn default() -> Self {
        Interner {
            by_str: (0..SHARDS).map(|_| RwLock::default()).collect(),
            by_id: RwLock::default(),
        }
    }
}

impl Interner {
    #[inline]
    fn shard(&self, s: &str) -> &RwLock<rustc_hash::FxHashMap<Arc<str>, u32>> {
        use std::hash::{BuildHasher, Hasher};
        let mut h = rustc_hash::FxBuildHasher.build_hasher();
        h.write(s.as_bytes());
        &self.by_str[(h.finish() as usize) % SHARDS]
    }

    pub fn intern(&self, s: &Arc<str>) -> u32 {
        let shard = self.shard(s);
        if let Some(&id) = shard.read().unwrap().get(&**s) {
            return id;
        }
        let mut ids = self.by_id.write().unwrap();
        let mut m = shard.write().unwrap();
        if let Some(&id) = m.get(&**s) {
            return id;
        }
        let id = ids.len() as u32;
        ids.push(s.clone());
        m.insert(s.clone(), id);
        id
    }

    pub fn intern_str(&self, s: &str) -> u32 {
        if let Some(&id) = self.shard(s).read().unwrap().get(s) {
            return id;
        }
        self.intern(&Arc::from(s))
    }

    pub fn lookup(&self, s: &str) -> Option<u32> {
        self.shard(s).read().unwrap().get(s).copied()
    }

    pub fn resolve(&self, id: u32) -> Option<Arc<str>> {
        self.by_id.read().unwrap().get(id as usize).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_truncates() {
        let r = Ring::new(4);
        for i in 0..6u64 {
            r.append(Record {
                index: i,
                ..Default::default()
            });
        }
        let mut out = Vec::new();
        assert_eq!(r.read(0, 10, &mut out), Err(Gone { oldest: 2 }));
        assert_eq!(r.read(2, 10, &mut out), Ok(6));
        assert_eq!(
            out.iter().map(|x| x.index).collect::<Vec<_>>(),
            vec![2, 3, 4, 5]
        );
        let i = Interner::default();
        let a: Arc<str> = Arc::from("default");
        assert_eq!(i.intern(&a), 0);
        assert_eq!(i.intern(&a), 0);
        assert_eq!(i.resolve(0).as_deref(), Some("default"));
    }
}
