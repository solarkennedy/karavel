//! Persistent sets of dense ids, roaring-shaped, on copy-on-write blocks:
//! the secondary indexes `spec.nodeName` → pod ids and label `key=value` →
//! ids. A set is a directory block (sorted by the high 16 bits of the id)
//! of containers, each a sorted `u16` array or, past 4096 members, an
//! 8 KB bitmap. The directories live in a [`Table`] keyed by (set kind,
//! set id). An insert copies the directory and one container; a label
//! shared by a million objects costs 8 KB per touched container per
//! batch, never a copy of the whole set.

use super::arena::ArenaShared;
use super::cow::{as_u16s, as_u16s_mut, as_u64s, as_u64s_mut, Cow};
use super::index::{Entry, IKey};
use super::table::{Full, Table};

const ARRAY: u8 = 1;
const BITMAP: u8 = 2;
const ARRAY_MAX: usize = 4096;
const BITMAP_BYTES: usize = 8192;
const DIR_HEADER: usize = 8;
const ENT_BYTES: usize = 16;

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
struct Ent {
    hi: u16,
    kind: u8,
    _pad: u8,
    len: u32,
    off: u64,
}

const _: () = assert!(std::mem::size_of::<Ent>() == ENT_BYTES);

#[inline]
fn dir_n(b: &[u8]) -> usize {
    u32::from_le_bytes(b[0..4].try_into().unwrap()) as usize
}

#[inline]
fn set_dir_n(b: &mut [u8], n: usize) {
    b[0..4].copy_from_slice(&(n as u32).to_le_bytes());
}

#[inline]
fn ents(b: &[u8]) -> &[Ent] {
    let n = dir_n(b);
    unsafe { std::slice::from_raw_parts(b[DIR_HEADER..].as_ptr() as *const Ent, n) }
}

#[inline]
fn ents_mut(b: &mut [u8], n: usize) -> &mut [Ent] {
    debug_assert!(DIR_HEADER + n * ENT_BYTES <= b.len());
    unsafe { std::slice::from_raw_parts_mut(b[DIR_HEADER..].as_mut_ptr() as *mut Ent, n) }
}

#[inline]
fn find(es: &[Ent], hi: u16) -> Result<usize, usize> {
    es.binary_search_by_key(&hi, |e| e.hi)
}

fn container_has(a: &ArenaShared, e: &Ent, lo: u16) -> bool {
    let b = a.bytes(e.off);
    match e.kind {
        ARRAY => as_u16s(b)[..e.len as usize].binary_search(&lo).is_ok(),
        _ => as_u64s(b)[(lo >> 6) as usize] & (1u64 << (lo & 63)) != 0,
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Sets {
    pub table: Table,
}

impl Sets {
    pub fn new(capacity: usize) -> Sets {
        Sets {
            table: Table::new(capacity),
        }
    }

    pub fn empty(&self, cow: &mut Cow) -> u64 {
        self.table.empty(cow)
    }

    #[inline]
    fn key(kind: u8, set: u32) -> IKey {
        IKey {
            kind,
            ns: set,
            name: 0,
        }
    }

    pub fn len(&self, a: &ArenaShared, root: u64, kind: u8, set: u32) -> u64 {
        self.table
            .get(a, root, Self::key(kind, set))
            .map(|e| e.rv)
            .unwrap_or(0)
    }

    pub fn contains(&self, a: &ArenaShared, root: u64, kind: u8, set: u32, id: u32) -> bool {
        let Some(e) = self.table.get(a, root, Self::key(kind, set)) else {
            return false;
        };
        let d = a.bytes(e.offset);
        match find(ents(d), (id >> 16) as u16) {
            Ok(i) => container_has(a, &ents(d)[i], id as u16),
            Err(_) => false,
        }
    }

    /// Visit the set's members in ascending order.
    pub fn for_each(&self, a: &ArenaShared, root: u64, kind: u8, set: u32, mut f: impl FnMut(u32)) {
        let Some(e) = self.table.get(a, root, Self::key(kind, set)) else {
            return;
        };
        for en in ents(a.bytes(e.offset)) {
            let base = (en.hi as u32) << 16;
            let b = a.bytes(en.off);
            match en.kind {
                ARRAY => {
                    for &lo in &as_u16s(b)[..en.len as usize] {
                        f(base | lo as u32);
                    }
                }
                _ => {
                    for (w, &word) in as_u64s(b).iter().enumerate() {
                        let mut x = word;
                        while x != 0 {
                            let t = x.trailing_zeros();
                            f(base | ((w as u32) << 6) | t);
                            x &= x - 1;
                        }
                    }
                }
            }
        }
    }

    pub fn to_vec(&self, a: &ArenaShared, root: u64, kind: u8, set: u32) -> Vec<u32> {
        let mut v = Vec::with_capacity(self.len(a, root, kind, set) as usize);
        self.for_each(a, root, kind, set, |x| v.push(x));
        v
    }

    /// Add `id` to the set. Returns the new root.
    pub fn insert(
        &self,
        cow: &mut Cow,
        root: u64,
        kind: u8,
        set: u32,
        id: u32,
    ) -> Result<u64, Full> {
        let k = Self::key(kind, set);
        let (hi, lo) = ((id >> 16) as u16, id as u16);
        let cur = self.table.get(cow.shared(), root, k);
        if let Some(e) = cur {
            let d = cow.bytes(e.offset);
            if let Ok(i) = find(ents(d), hi) {
                if container_has(cow.shared(), &ents(d)[i], lo) {
                    return Ok(root);
                }
            }
        }
        let (mut dir, card) = match cur {
            Some(e) => (cow.own(e.offset), e.rv),
            None => (cow.alloc(DIR_HEADER + 4 * ENT_BYTES), 0),
        };
        let n = dir_n(cow.bytes(dir));
        match find(ents(cow.bytes(dir)), hi) {
            Ok(i) => {
                let mut en = ents(cow.bytes(dir))[i];
                let len = en.len as usize;
                match en.kind {
                    ARRAY if len < ARRAY_MAX => {
                        let need = (len + 1) * 2;
                        let c = if cow.bytes(en.off).len() >= need {
                            cow.own(en.off)
                        } else {
                            let cap = (len * 2).clamp(32, ARRAY_MAX) * 2;
                            cow.own_resized(en.off, cap)
                        };
                        let arr = as_u16s_mut(cow.bytes_mut(c));
                        let p = arr[..len].binary_search(&lo).unwrap_err();
                        arr.copy_within(p..len, p + 1);
                        arr[p] = lo;
                        en.off = c;
                    }
                    ARRAY => {
                        // Promote to a bitmap.
                        let members: Vec<u16> = as_u16s(cow.bytes(en.off))[..len].to_vec();
                        let bm = cow.alloc(BITMAP_BYTES);
                        let words = as_u64s_mut(cow.bytes_mut(bm));
                        for m in members.iter().chain(std::iter::once(&lo)) {
                            words[(m >> 6) as usize] |= 1u64 << (m & 63);
                        }
                        cow.free(en.off);
                        en.off = bm;
                        en.kind = BITMAP;
                    }
                    _ => {
                        let c = cow.own(en.off);
                        as_u64s_mut(cow.bytes_mut(c))[(lo >> 6) as usize] |= 1u64 << (lo & 63);
                        en.off = c;
                    }
                }
                en.len += 1;
                ents_mut(cow.bytes_mut(dir), n)[i] = en;
            }
            Err(i) => {
                let c = cow.alloc(64);
                as_u16s_mut(cow.bytes_mut(c))[0] = lo;
                if DIR_HEADER + (n + 1) * ENT_BYTES > cow.bytes(dir).len() {
                    dir = cow.own_resized(dir, DIR_HEADER + (n + 1) * 2 * ENT_BYTES);
                }
                let es = ents_mut(cow.bytes_mut(dir), n + 1);
                es.copy_within(i..n, i + 1);
                es[i] = Ent {
                    hi,
                    kind: ARRAY,
                    _pad: 0,
                    len: 1,
                    off: c,
                };
                set_dir_n(cow.bytes_mut(dir), n + 1);
            }
        }
        let (root, _) = self.table.insert(
            cow,
            root,
            k,
            Entry {
                offset: dir,
                seq: 0,
                rv: card + 1,
                id: 0,
            },
        )?;
        Ok(root)
    }

    /// Remove `id` from the set. Returns the new root.
    pub fn remove(&self, cow: &mut Cow, root: u64, kind: u8, set: u32, id: u32) -> u64 {
        let k = Self::key(kind, set);
        let (hi, lo) = ((id >> 16) as u16, id as u16);
        let Some(cur) = self.table.get(cow.shared(), root, k) else {
            return root;
        };
        let i = {
            let d = cow.bytes(cur.offset);
            match find(ents(d), hi) {
                Ok(i) if container_has(cow.shared(), &ents(d)[i], lo) => i,
                _ => return root,
            }
        };
        let dir = cow.own(cur.offset);
        let n = dir_n(cow.bytes(dir));
        let mut en = ents(cow.bytes(dir))[i];
        let len = en.len as usize;
        if len == 1 {
            cow.free(en.off);
            let es = ents_mut(cow.bytes_mut(dir), n);
            es.copy_within(i + 1..n, i);
            set_dir_n(cow.bytes_mut(dir), n - 1);
        } else {
            let c = cow.own(en.off);
            match en.kind {
                ARRAY => {
                    let arr = as_u16s_mut(cow.bytes_mut(c));
                    let p = arr[..len].binary_search(&lo).unwrap();
                    arr.copy_within(p + 1..len, p);
                }
                _ => {
                    as_u64s_mut(cow.bytes_mut(c))[(lo >> 6) as usize] &= !(1u64 << (lo & 63));
                }
            }
            en.off = c;
            en.len -= 1;
            ents_mut(cow.bytes_mut(dir), n)[i] = en;
        }
        if n == 1 && len == 1 {
            cow.free(dir);
            self.table.remove(cow, root, k).0
        } else {
            self.table
                .insert(
                    cow,
                    root,
                    k,
                    Entry {
                        offset: dir,
                        seq: 0,
                        rv: cur.rv - 1,
                        id: 0,
                    },
                )
                .expect("replacing an existing key needs no room")
                .0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::arena::{ArenaOpts, ArenaWriter};

    #[test]
    fn sets_grow_promote_shrink_and_snapshot() {
        let mut arena = ArenaWriter::new(ArenaOpts {
            chunk_size: 1 << 22,
            max_chunks: 16,
            hugepages: false,
            shared: false,
        });
        let mut retired = Vec::new();
        let s = Sets::new(1000);
        let mut cow = Cow {
            arena: &mut arena,
            batch: 1,
            retired: &mut retired,
        };
        let mut root = s.empty(&mut cow);
        // Set 7: ids across two containers, enough to promote the first.
        for id in 0..5000u32 {
            root = s.insert(&mut cow, root, 1, 7, id * 3).unwrap();
        }
        root = s.insert(&mut cow, root, 1, 7, 9).unwrap(); // duplicate
        root = s.insert(&mut cow, root, 2, 7, 1).unwrap(); // other kind, same id
        let a = cow.arena.shared.clone();
        assert_eq!(s.len(&a, root, 1, 7), 5000);
        assert_eq!(s.len(&a, root, 2, 7), 1);
        assert_eq!(s.len(&a, root, 1, 8), 0);
        let v = s.to_vec(&a, root, 1, 7);
        assert_eq!(v.len(), 5000);
        assert!(v.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(v[1234], 1234 * 3);
        assert!(s.contains(&a, root, 1, 7, 300));
        assert!(!s.contains(&a, root, 1, 7, 301));
        let snap = root;

        cow.batch = 2;
        for id in 0..5000u32 {
            if id % 2 == 0 {
                root = s.remove(&mut cow, root, 1, 7, id * 3);
            }
        }
        root = s.remove(&mut cow, root, 1, 7, 1); // absent
        root = s.remove(&mut cow, root, 2, 7, 1); // set becomes empty
        assert_eq!(s.len(&a, root, 1, 7), 2500);
        assert_eq!(s.len(&a, root, 2, 7), 0);
        assert_eq!(s.len(&a, snap, 1, 7), 5000);
        assert_eq!(s.len(&a, snap, 2, 7), 1);
        let v = s.to_vec(&a, root, 1, 7);
        assert!(v.iter().all(|x| (x / 3) % 2 == 1));
        assert_eq!(s.to_vec(&a, snap, 1, 7).len(), 5000);
        assert!(!retired.is_empty());
    }
}
