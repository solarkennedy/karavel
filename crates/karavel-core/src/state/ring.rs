//! The watch ring (ARCHITECTURE.md §4 "Watch ring"): after apply, each
//! operation appends one 64-byte record that watch cursors read. The ring
//! is the truncation policy: a cursor behind `head - capacity` gets Gone.
//! Keys are interned ids resolved through [`Interner`].

use super::arena::SharedFile;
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

/// Bytes before the first record: the header page.
pub const RING_HEADER: usize = 4096;
/// Where the log index of ring position 0 sits in the header.
pub const RING_FIRST_AT: usize = 16;
/// Where `head` sits in the header (a cache line of its own).
pub const RING_HEAD_AT: usize = 64;
/// `first` while the ring is being reset: every cursor is behind it.
const RESETTING: u64 = u64::MAX;
pub const RING_MAGIC: u64 = 0x4b52_564c_5249_4e47; // "KRVLRING"

/// One mapping: a header page (`magic`, `capacity`, at [`RING_FIRST_AT`]
/// the log index of position 0, and at [`RING_HEAD_AT`] the head)
/// followed by the records. Anonymous, or a
/// memfd when the machine is shared (§8), which another process maps
/// read-only and reads by the same protocol as [`Ring::read`].
pub struct Ring {
    base: *mut u8,
    map_len: usize,
    slots: *mut Record,
    mask: u64,
    /// Next index to be written; records below it are readable while
    /// `index >= head - capacity`.
    head: *const AtomicU64,
    file: Option<SharedFile>,
}

unsafe impl Sync for Ring {}
unsafe impl Send for Ring {}

#[derive(Debug, PartialEq, Eq)]
pub struct Gone {
    pub oldest: u64,
}

impl Drop for Ring {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.base as *mut libc::c_void, self.map_len);
        }
    }
}

impl Ring {
    pub fn new(capacity: usize) -> Self {
        Self::build(capacity, false)
    }

    /// A ring in a memfd; [`shared_file`](Self::shared_file) is the file.
    pub fn new_shared(capacity: usize) -> Self {
        Self::build(capacity, true)
    }

    fn build(capacity: usize, shared: bool) -> Self {
        let cap = capacity.next_power_of_two();
        let map_len = RING_HEADER + cap * std::mem::size_of::<Record>();
        let file = shared.then(|| SharedFile::create("karavel-ring", map_len));
        let base = unsafe {
            let p = match &file {
                Some(f) => libc::mmap(
                    std::ptr::null_mut(),
                    map_len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_NORESERVE,
                    f.fd(),
                    0,
                ),
                None => libc::mmap(
                    std::ptr::null_mut(),
                    map_len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                    -1,
                    0,
                ),
            };
            assert!(p != libc::MAP_FAILED, "mmap ring");
            p as *mut u8
        };
        unsafe {
            (base as *mut u64).write(RING_MAGIC);
            (base as *mut u64).add(1).write(cap as u64);
        }
        Ring {
            base,
            map_len,
            slots: unsafe { base.add(RING_HEADER) as *mut Record },
            mask: cap as u64 - 1,
            head: unsafe { base.add(RING_HEAD_AT) as *const AtomicU64 },
            file,
        }
    }

    pub fn shared_file(&self) -> Option<&SharedFile> {
        self.file.as_ref()
    }

    /// Bytes of the whole mapping, header page included: what a reader in
    /// another process maps.
    pub fn map_len(&self) -> usize {
        self.map_len
    }

    /// Wake readers in other processes that sleep on the head (a futex on
    /// its low word, which they wait on through their read-only mapping).
    /// The applier calls this once per batch; nothing when the ring is
    /// not shared.
    pub fn wake(&self) {
        if self.file.is_some() {
            unsafe {
                libc::syscall(
                    libc::SYS_futex,
                    self.head as *const u32,
                    libc::FUTEX_WAKE,
                    i32::MAX,
                    0usize,
                    0usize,
                    0u32,
                );
            }
        }
    }

    #[inline]
    fn head_cell(&self) -> &AtomicU64 {
        unsafe { &*self.head }
    }

    #[inline]
    fn first_cell(&self) -> &AtomicU64 {
        unsafe { &*(self.base.add(RING_FIRST_AT) as *const AtomicU64) }
    }

    /// Log index of ring position 0. `u64::MAX` for the instant a reset
    /// is in progress, which reads as "everything is gone".
    #[inline]
    pub fn first_index(&self) -> u64 {
        self.first_cell().load(Acquire)
    }

    /// Writer only: empty the ring and make position 0 the record of log
    /// index `first`. Every cursor from before is then behind the ring
    /// (it gets `Gone` and its owner lists again), which is what a
    /// machine restored from a snapshot wants: the history between a
    /// cursor and the snapshot was never in this ring. Readers racing
    /// the reset see the first index change and discard what they read.
    pub fn reset(&self, first: u64) {
        self.first_cell().store(RESETTING, Release);
        self.head_cell().store(0, Release);
        self.first_cell().store(first, Release);
        self.wake();
    }

    /// Records for log indexes above `after`, at most `limit`. Returns
    /// the last index read (or `after`); `Err(oldest)` with the oldest
    /// log index still held when the ring no longer has them.
    pub fn read_after(&self, after: u64, limit: usize, out: &mut Vec<Record>) -> Result<u64, u64> {
        let first = self.first_index();
        // Below the first index this ring holds (a restart or a restore
        // from a snapshot there) the history is gone.
        if first == RESETTING || after + 1 < first {
            return Err(first);
        }
        let n0 = out.len();
        let r = self.read(after + 1 - first, limit, out);
        if self.first_index() != first {
            out.truncate(n0);
            return Err(self.first_index());
        }
        match r {
            Ok(_) => Ok(after.max(out.last().map(|r| r.index).unwrap_or(after))),
            Err(g) => Err(g.oldest + first),
        }
    }

    pub fn capacity(&self) -> u64 {
        self.mask + 1
    }

    pub fn head(&self) -> u64 {
        self.head_cell().load(Acquire)
    }

    /// Writer only. `pos` must be the current head.
    pub fn append(&self, rec: Record) {
        let pos = self.head_cell().load(Relaxed);
        unsafe {
            self.slots.add((pos & self.mask) as usize).write(rec);
        }
        self.head_cell().store(pos + 1, Release);
    }

    /// Copy records from `from` (a ring position) up to `limit` of them.
    /// Returns the records and the next position.
    pub fn read(&self, from: u64, limit: usize, out: &mut Vec<Record>) -> Result<u64, Gone> {
        let head = self.head_cell().load(Acquire);
        let oldest = head.saturating_sub(self.capacity());
        if from < oldest {
            return Err(Gone { oldest });
        }
        let end = head.min(from + limit as u64);
        for i in from..end {
            out.push(unsafe { self.slots.add((i & self.mask) as usize).read() });
        }
        // A writer may have lapped us during the copy; the records we read
        // are then not trustworthy.
        let head2 = self.head_cell().load(Acquire);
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
