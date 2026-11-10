//! The persistent primary map: a fixed-capacity linear-probing hash table
//! whose slots are grouped into copy-on-write pages ([`super::cow`]). A
//! page is 12 slots of 40 bytes, one 512-byte arena class, and the unit of
//! copying: an update copies the page it lands in (8 cache lines) plus the
//! directory blocks above it, which a batch's earlier touches have mostly
//! already copied. Probing continues across page boundaries, so a page is
//! never "full"; only the table is. Lookups are two dependent cache misses
//! (directory chunk, page); the root block is small and hot.
//!
//! Capacity is declared up front (§4 "capacity assertion"): the slot count
//! is fixed at twice the declared object count, a mean load of one half.
//! Pages are allocated on first write, so an index sized for a million
//! objects holding a thousand costs a thousand pages.

use super::arena::ArenaShared;
use super::cow::{as_u64s, as_u64s_mut, Cow};
use super::index::{Entry, IKey};

pub const PAGE_SLOTS: usize = 12;
const SLOT_BYTES: usize = 40;
const PAGE_BYTES: usize = PAGE_SLOTS * SLOT_BYTES;
/// Page refs per directory chunk; the root holds chunk refs.
const CHUNK_PAGES: usize = 4096;
/// Refs are offset + 1 so a zeroed block means "absent".
const NONE: u64 = 0;

#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
struct Slot {
    ns: u32,
    name: u32,
    id: u32,
    kind: u8,
    used: u8,
    _pad: u16,
    offset: u64,
    seq: u64,
    rv: u64,
}

const _: () = assert!(std::mem::size_of::<Slot>() == SLOT_BYTES);
const _: () = assert!(PAGE_BYTES + super::arena::HEADER == 512);

#[inline]
fn slots(b: &[u8]) -> &[Slot] {
    debug_assert!(b.len() >= PAGE_BYTES);
    unsafe { std::slice::from_raw_parts(b.as_ptr() as *const Slot, PAGE_SLOTS) }
}

#[inline]
fn slots_mut(b: &mut [u8]) -> &mut [Slot] {
    debug_assert!(b.len() >= PAGE_BYTES);
    unsafe { std::slice::from_raw_parts_mut(b.as_mut_ptr() as *mut Slot, PAGE_SLOTS) }
}

impl Slot {
    #[inline]
    fn is(&self, k: IKey) -> bool {
        self.used != 0 && self.ns == k.ns && self.name == k.name && self.kind == k.kind
    }
    #[inline]
    fn key(&self) -> IKey {
        IKey {
            kind: self.kind,
            ns: self.ns,
            name: self.name,
        }
    }
    #[inline]
    fn entry(&self) -> Entry {
        Entry {
            offset: self.offset,
            seq: self.seq,
            rv: self.rv,
            id: self.id,
        }
    }
    #[inline]
    fn from(k: IKey, e: Entry) -> Slot {
        Slot {
            ns: k.ns,
            name: k.name,
            id: e.id,
            kind: k.kind,
            used: 1,
            _pad: 0,
            offset: e.offset,
            seq: e.seq,
            rv: e.rv,
        }
    }
}

/// 64-bit hash of a key with a full avalanche, so the top bits (page) and
/// the low bits (slot within the page) are both usable.
#[inline]
pub fn hash(k: IKey) -> u64 {
    let mut x = ((k.kind as u64) << 56) ^ ((k.ns as u64) << 28) ^ (k.name as u64);
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Full;

/// Shape of a table: page count. Copyable so readers carry it.
#[derive(Clone, Copy, Debug)]
pub struct Table {
    pages_log2: u32,
}

impl Table {
    pub fn new(capacity: usize) -> Table {
        let pages = (capacity * 2)
            .div_ceil(PAGE_SLOTS)
            .max(1)
            .next_power_of_two();
        Table {
            pages_log2: pages.trailing_zeros(),
        }
    }

    #[inline]
    pub fn pages(&self) -> usize {
        1 << self.pages_log2
    }

    #[inline]
    fn total(&self) -> usize {
        self.pages() * PAGE_SLOTS
    }

    #[inline]
    fn chunks(&self) -> usize {
        self.pages().div_ceil(CHUNK_PAGES)
    }

    /// A root with no pages.
    pub fn empty(&self, cow: &mut Cow) -> u64 {
        cow.alloc(self.chunks() * 8)
    }

    /// Home slot (global index) of a hash.
    #[inline]
    fn home(&self, h: u64) -> usize {
        let page = if self.pages_log2 == 0 {
            0
        } else {
            (h >> (64 - self.pages_log2)) as usize
        };
        page * PAGE_SLOTS + (h & 0xffff) as usize % PAGE_SLOTS
    }

    #[inline]
    fn page_ref(&self, a: &ArenaShared, root: u64, page: usize) -> Option<u64> {
        let c = as_u64s(a.bytes(root))[page / CHUNK_PAGES];
        if c == NONE {
            return None;
        }
        let p = as_u64s(a.bytes(c - 1))[page % CHUNK_PAGES];
        (p != NONE).then(|| p - 1)
    }

    /// Slot at global index `g`, or `None` if its page was never written
    /// (every slot of it is empty).
    #[inline]
    fn slot(&self, a: &ArenaShared, root: u64, g: usize) -> Option<Slot> {
        let p = self.page_ref(a, root, g / PAGE_SLOTS)?;
        Some(slots(a.bytes(p))[g % PAGE_SLOTS])
    }

    /// Probe from the key's home: `Ok(g)` where the key sits, `Err(g)` at
    /// the first empty slot, `Err(usize::MAX)` if the table is full.
    fn probe(&self, a: &ArenaShared, root: u64, key: IKey) -> Result<usize, usize> {
        let total = self.total();
        let mut g = self.home(hash(key));
        for _ in 0..total {
            match self.slot(a, root, g) {
                None => return Err(g),
                Some(s) if s.used == 0 => return Err(g),
                Some(s) if s.is(key) => return Ok(g),
                _ => g = if g + 1 == total { 0 } else { g + 1 },
            }
        }
        Err(usize::MAX)
    }

    pub fn get(&self, a: &ArenaShared, root: u64, key: IKey) -> Option<Entry> {
        match self.probe(a, root, key) {
            Ok(g) => self.slot(a, root, g).map(|s| s.entry()),
            Err(_) => None,
        }
    }

    /// Own the path to `page`, allocating directory blocks and the page as
    /// needed. Returns (new root, page offset).
    fn own_page(&self, cow: &mut Cow, root: u64, page: usize) -> (u64, u64) {
        let root = cow.own(root);
        let ci = page / CHUNK_PAGES;
        let cref = as_u64s(cow.bytes(root))[ci];
        let chunk = if cref == NONE {
            cow.alloc(CHUNK_PAGES * 8)
        } else {
            cow.own(cref - 1)
        };
        as_u64s_mut(cow.bytes_mut(root))[ci] = chunk + 1;
        let pi = page % CHUNK_PAGES;
        let pref = as_u64s(cow.bytes(chunk))[pi];
        let pg = if pref == NONE {
            cow.alloc(PAGE_BYTES)
        } else {
            cow.own(pref - 1)
        };
        as_u64s_mut(cow.bytes_mut(chunk))[pi] = pg + 1;
        (root, pg)
    }

    /// Insert or replace. Returns the new root and the previous entry.
    pub fn insert(
        &self,
        cow: &mut Cow,
        root: u64,
        key: IKey,
        e: Entry,
    ) -> Result<(u64, Option<Entry>), Full> {
        let (g, prev) = match self.probe(cow.shared(), root, key) {
            Ok(g) => (g, self.slot(cow.shared(), root, g).map(|s| s.entry())),
            Err(usize::MAX) => return Err(Full),
            Err(g) => (g, None),
        };
        let (root, pg) = self.own_page(cow, root, g / PAGE_SLOTS);
        slots_mut(cow.bytes_mut(pg))[g % PAGE_SLOTS] = Slot::from(key, e);
        Ok((root, prev))
    }

    /// Remove. Returns the new root and the removed entry, if any.
    pub fn remove(&self, cow: &mut Cow, root: u64, key: IKey) -> (u64, Option<Entry>) {
        let Ok(mut i) = self.probe(cow.shared(), root, key) else {
            return (root, None);
        };
        let total = self.total();
        let (mut root, mut pg_i) = self.own_page(cow, root, i / PAGE_SLOTS);
        let removed = slots(cow.bytes(pg_i))[i % PAGE_SLOTS].entry();
        slots_mut(cow.bytes_mut(pg_i))[i % PAGE_SLOTS].used = 0;
        // Backward-shift deletion over the circular slot space: pull up
        // any later entry of the probe run whose home is not between the
        // hole and its position.
        let mut j = i;
        loop {
            j = if j + 1 == total { 0 } else { j + 1 };
            let Some(sj) = self.slot(cow.shared(), root, j) else {
                break;
            };
            if sj.used == 0 {
                break;
            }
            let home = self.home(hash(sj.key()));
            let in_range = if i <= j {
                home > i && home <= j
            } else {
                home > i || home <= j
            };
            if !in_range {
                if j / PAGE_SLOTS != i / PAGE_SLOTS {
                    // Both pages must be owned; `pg_i` already is.
                    let (r, pg_j) = self.own_page(cow, root, j / PAGE_SLOTS);
                    root = r;
                    slots_mut(cow.bytes_mut(pg_i))[i % PAGE_SLOTS] = sj;
                    slots_mut(cow.bytes_mut(pg_j))[j % PAGE_SLOTS].used = 0;
                    pg_i = pg_j;
                } else {
                    let s = slots_mut(cow.bytes_mut(pg_i));
                    s[i % PAGE_SLOTS] = sj;
                    s[j % PAGE_SLOTS].used = 0;
                }
                i = j;
            }
        }
        (root, Some(removed))
    }

    /// Visit every entry, page by page.
    pub fn for_each(&self, a: &ArenaShared, root: u64, mut f: impl FnMut(IKey, Entry)) {
        let chunks = as_u64s(a.bytes(root));
        for &c in chunks.iter().take(self.chunks()) {
            if c == NONE {
                continue;
            }
            for &p in as_u64s(a.bytes(c - 1)) {
                if p == NONE {
                    continue;
                }
                for sl in slots(a.bytes(p - 1)) {
                    if sl.used != 0 {
                        f(sl.key(), sl.entry());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::arena::{ArenaOpts, ArenaWriter};

    fn key(n: u32) -> IKey {
        IKey {
            kind: 1,
            ns: 0,
            name: n,
        }
    }

    fn entry(n: u32) -> Entry {
        Entry {
            offset: n as u64 * 10,
            seq: 2,
            rv: n as u64,
            id: n,
        }
    }

    fn run(capacity: usize, n: u32) {
        let mut arena = ArenaWriter::new(ArenaOpts {
            chunk_size: 1 << 22,
            max_chunks: 16,
            hugepages: false,
            shared: false,
        });
        let mut retired = Vec::new();
        let t = Table::new(capacity);
        let mut cow = Cow {
            arena: &mut arena,
            batch: 1,
            retired: &mut retired,
        };
        let mut root = t.empty(&mut cow);
        for i in 0..n {
            let (r, prev) = t.insert(&mut cow, root, key(i), entry(i)).unwrap();
            assert!(prev.is_none());
            root = r;
        }
        let snap1 = root;
        let a = &cow.arena.shared.clone();
        for i in 0..n {
            assert_eq!(t.get(a, snap1, key(i)), Some(entry(i)));
        }
        assert_eq!(t.get(a, snap1, key(n)), None);

        // Batch 2: replace evens, remove odds. Snapshot 1 is unchanged.
        cow.batch = 2;
        for i in 0..n {
            if i % 2 == 0 {
                let (r, prev) = t
                    .insert(&mut cow, root, key(i), entry(i + 100_000))
                    .unwrap();
                assert_eq!(prev, Some(entry(i)));
                root = r;
            } else {
                let (r, prev) = t.remove(&mut cow, root, key(i));
                assert_eq!(prev, Some(entry(i)), "{i}");
                root = r;
            }
        }
        let (r, none) = t.remove(&mut cow, root, key(77_777));
        assert_eq!(none, None);
        root = r;
        let mut n1 = 0;
        t.for_each(a, snap1, |k, e| {
            assert_eq!(e, entry(k.name));
            n1 += 1;
        });
        assert_eq!(n1, n);
        let mut n2 = 0;
        t.for_each(a, root, |k, e| {
            assert_eq!(k.name % 2, 0);
            assert_eq!(e, entry(k.name + 100_000));
            n2 += 1;
        });
        assert_eq!(n2, n / 2);
        for i in 0..n {
            let got = t.get(a, root, key(i));
            if i % 2 == 0 {
                assert_eq!(got, Some(entry(i + 100_000)));
            } else {
                assert_eq!(got, None, "{i}");
            }
        }
        assert!(!retired.is_empty());
    }

    #[test]
    fn insert_get_remove_and_snapshots() {
        run(10_000, 10_000);
    }

    #[test]
    fn overfull_table_probes_across_pages() {
        // Capacity 100 → 24 pages × 12 = 288 slots; 250 keys is 87% load,
        // so runs cross pages constantly and deletion shifts across them.
        run(100, 250);
    }

    #[test]
    fn table_full() {
        let mut arena = ArenaWriter::new(ArenaOpts {
            chunk_size: 1 << 22,
            max_chunks: 4,
            hugepages: false,
            shared: false,
        });
        let mut retired = Vec::new();
        let t = Table::new(1);
        let mut cow = Cow {
            arena: &mut arena,
            batch: 1,
            retired: &mut retired,
        };
        let mut root = t.empty(&mut cow);
        for i in 0..t.total() as u32 {
            root = t.insert(&mut cow, root, key(i), entry(i)).unwrap().0;
        }
        assert_eq!(t.insert(&mut cow, root, key(999), entry(1)), Err(Full));
    }
}
