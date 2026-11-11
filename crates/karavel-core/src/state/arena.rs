//! The object arena (ARCHITECTURE.md §4 "Arena layout"): one virtual range
//! committed in large chunks on demand, size-classed slots with a seqlock
//! header, free lists owned by the applier thread, and epoch-deferred
//! reclamation that returns slots through a lock-free stack the applier
//! drains at the start of each batch.
//!
//! Memory is never unmapped while the arena lives: freed slots are recycled
//! within their size class, which is what makes stale pointers safe to
//! follow (a reader catches reuse on the sequence number).

use crossbeam_queue::SegQueue;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::*};
use std::sync::Arc;

/// Size classes (payload including header): four steps per doubling from
/// 256 B to 64 KB, so the worst-case slack is 25% rather than 100%.
pub const CLASSES: &[usize] = &[
    256, 320, 384, 448, 512, 640, 768, 896, 1024, 1280, 1536, 1792, 2048, 2560, 3072, 3584, 4096,
    5120, 6144, 7168, 8192, 10240, 12288, 14336, 16384, 20480, 24576, 28672, 32768, 40960, 49152,
    57344, 65536,
];
pub const HEADER: usize = 32;

#[repr(C)]
pub struct SlotHeader {
    /// Seqlock: odd while being written; incremented on every reuse, so an
    /// index entry carrying (offset, seq) detects a recycled slot.
    pub seq: AtomicU64,
    pub rv: AtomicU64,
    pub len: AtomicU64,
    pub class: AtomicU64,
}

const _: () = assert!(std::mem::size_of::<SlotHeader>() == HEADER);

struct Chunk {
    ptr: *mut u8,
    len: usize,
    base: *mut u8,
    base_len: usize,
}

/// A memfd the arena's chunks are carved from when the arena is shared
/// (ARCHITECTURE.md §8): chunk `n` is the file's bytes
/// `[n * chunk_size, (n + 1) * chunk_size)`, so an arena offset is a file
/// offset and another process maps the whole file once, read-only, at
/// whatever address it likes. The file is sized for every chunk up front
/// and sparse; a chunk costs memory when the writer first touches it.
pub struct SharedFile {
    fd: libc::c_int,
    len: usize,
}

impl SharedFile {
    pub fn create(name: &str, len: usize) -> SharedFile {
        let cname = std::ffi::CString::new(name).expect("memfd name");
        unsafe {
            let fd = libc::memfd_create(cname.as_ptr(), libc::MFD_CLOEXEC);
            assert!(fd >= 0, "memfd_create {name}");
            assert!(
                libc::ftruncate(fd, len as libc::off_t) == 0,
                "ftruncate {name}"
            );
            SharedFile { fd, len }
        }
    }

    /// A file whose size can no longer change, for a region a client
    /// writes and the owner reads (the SDK's staging region): the client
    /// holds a writable descriptor, and without the seals could truncate
    /// the file under the owner's mapping.
    pub fn create_sealed(name: &str, len: usize) -> SharedFile {
        let cname = std::ffi::CString::new(name).expect("memfd name");
        unsafe {
            let fd =
                libc::memfd_create(cname.as_ptr(), libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING);
            assert!(fd >= 0, "memfd_create {name}");
            assert!(
                libc::ftruncate(fd, len as libc::off_t) == 0,
                "ftruncate {name}"
            );
            let seals = libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;
            assert!(
                libc::fcntl(fd, libc::F_ADD_SEALS, seals) == 0,
                "seal {name}"
            );
            SharedFile { fd, len }
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The writable descriptor (the owner's).
    pub fn fd(&self) -> libc::c_int {
        self.fd
    }

    /// A second descriptor of the same file that can only be read and
    /// mapped read-only: what a reader in another process is handed.
    pub fn read_only(&self) -> std::io::Result<std::os::fd::OwnedFd> {
        use std::os::fd::FromRawFd;
        let path = std::ffi::CString::new(format!("/proc/self/fd/{}", self.fd)).unwrap();
        let fd = unsafe { libc::open(path.as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) })
    }
}

impl Drop for SharedFile {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.fd);
        }
    }
}

unsafe impl Send for Chunk {}
unsafe impl Sync for Chunk {}

impl Chunk {
    /// Map `len` bytes, 2 MiB aligned so transparent hugepages apply:
    /// anonymous memory, or with `file` that range of a shared file.
    fn map(len: usize, hugepages: bool, file: Option<(&SharedFile, usize)>) -> Chunk {
        const ALIGN: usize = 2 << 20;
        unsafe {
            let base_len = len + ALIGN;
            let p = libc::mmap(
                std::ptr::null_mut(),
                base_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                -1,
                0,
            );
            assert!(p != libc::MAP_FAILED, "mmap arena chunk");
            let base = p as *mut u8;
            let aligned = ((base as usize + ALIGN - 1) & !(ALIGN - 1)) as *mut u8;
            if let Some((f, at)) = file {
                assert!(at + len <= f.len, "chunk past the shared file");
                let q = libc::mmap(
                    aligned as *mut libc::c_void,
                    len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_FIXED | libc::MAP_NORESERVE,
                    f.fd,
                    at as libc::off_t,
                );
                assert!(q != libc::MAP_FAILED, "mmap shared arena chunk");
            }
            if hugepages {
                libc::madvise(aligned as *mut libc::c_void, len, libc::MADV_HUGEPAGE);
            }
            Chunk {
                ptr: aligned,
                len,
                base,
                base_len,
            }
        }
    }
}

impl Drop for Chunk {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.base as *mut libc::c_void, self.base_len);
        }
    }
}

#[derive(Default)]
pub struct ArenaStats {
    pub allocs: AtomicU64,
    pub frees: AtomicU64,
    pub retired: AtomicU64,
    pub bump_bytes: AtomicU64,
    pub large_bytes: AtomicU64,
}

/// Shared, read-only view: chunk table and the retire stacks.
pub struct ArenaShared {
    chunk_size: usize,
    chunks: Vec<std::sync::OnceLock<Chunk>>,
    committed: AtomicUsize,
    hugepages: bool,
    /// The file behind the chunks when the arena is shared.
    file: Option<SharedFile>,
    /// Slots retired by epoch reclamation, per class, drained by the writer.
    retired: Vec<SegQueue<u64>>,
    /// Objects beyond the largest class: page-granular, one mapping each,
    /// unmapped on free (Phase 0 simplification, see §4).
    large: std::sync::RwLock<std::collections::HashMap<u64, Chunk>>,
    pub stats: ArenaStats,
}

impl ArenaShared {
    #[inline]
    pub fn class_of(bytes: usize) -> Option<usize> {
        CLASSES.iter().position(|&c| bytes + HEADER <= c)
    }

    #[inline]
    fn locate(&self, offset: u64) -> *mut u8 {
        let chunk = (offset / self.chunk_size as u64) as usize;
        let off = (offset % self.chunk_size as u64) as usize;
        debug_assert!(chunk < self.committed.load(Acquire));
        unsafe { self.chunks[chunk].get().expect("chunk").ptr.add(off) }
    }

    #[inline]
    pub fn header(&self, offset: u64) -> &SlotHeader {
        unsafe { &*(self.locate(offset) as *const SlotHeader) }
    }

    /// Object bytes at `offset`. The caller holds an epoch guard (in-process
    /// readers) or re-checks the sequence (external readers, §8).
    #[inline]
    pub fn bytes(&self, offset: u64) -> &[u8] {
        let h = self.header(offset);
        let len = h.len.load(Acquire) as usize;
        unsafe { std::slice::from_raw_parts(self.locate(offset).add(HEADER), len) }
    }

    /// Mutable payload of a slot. Only the writer may call this, and only
    /// on a slot no published snapshot can reach (one it allocated in the
    /// current batch).
    ///
    /// # Safety
    /// The caller guarantees no reader can observe the slot.
    #[inline]
    #[allow(clippy::mut_from_ref)] // the caller's unsafe contract above is the exclusivity proof
    pub unsafe fn bytes_mut(&self, offset: u64) -> &mut [u8] {
        let h = self.header(offset);
        let len = h.len.load(Relaxed) as usize;
        std::slice::from_raw_parts_mut(self.locate(offset).add(HEADER), len)
    }

    /// Object bytes at any offset, including large objects.
    #[inline]
    pub fn with_bytes<R>(&self, offset: u64, f: impl FnOnce(&[u8]) -> R) -> R {
        if offset & LARGE_BIT != 0 {
            let map = self.large.read().unwrap();
            let c = map.get(&offset).expect("large object");
            let b = unsafe {
                let h = &*(c.ptr as *const SlotHeader);
                std::slice::from_raw_parts(c.ptr.add(HEADER), h.len.load(Relaxed) as usize)
            };
            f(b)
        } else {
            f(self.bytes(offset))
        }
    }

    /// Kind byte recorded in the slot header at `offset`.
    pub fn kind_of(&self, offset: u64) -> u8 {
        if offset & LARGE_BIT != 0 {
            let map = self.large.read().unwrap();
            return map
                .get(&offset)
                .map(|c| unsafe {
                    ((*(c.ptr as *const SlotHeader)).class.load(Relaxed) >> 8) as u8
                })
                .unwrap_or(0);
        }
        (self.header(offset).class.load(Relaxed) >> 8) as u8
    }

    /// Copy of the object at `offset` if its slot still holds the version
    /// with sequence `seq`; `None` once the slot was recycled. For readers
    /// holding no epoch pin (watch cursors resolving ring records): the
    /// seqlock protocol in [`ArenaWriter::put`] makes the copy consistent
    /// when the sequence matches before and after.
    pub fn copy_checked(&self, offset: u64, seq: u64) -> Option<Vec<u8>> {
        if offset & LARGE_BIT != 0 {
            let map = self.large.read().unwrap();
            let c = map.get(&offset)?;
            let h = unsafe { &*(c.ptr as *const SlotHeader) };
            if h.seq.load(Acquire) != seq {
                return None;
            }
            let len = h.len.load(Acquire) as usize;
            return Some(unsafe { std::slice::from_raw_parts(c.ptr.add(HEADER), len) }.to_vec());
        }
        let h = self.header(offset);
        if h.seq.load(Acquire) != seq {
            return None;
        }
        let len = h.len.load(Acquire) as usize;
        let mut out = vec![0u8; len];
        unsafe {
            std::ptr::copy_nonoverlapping(self.locate(offset).add(HEADER), out.as_mut_ptr(), len);
        }
        if h.seq.load(Acquire) != seq {
            return None;
        }
        Some(out)
    }

    pub fn free_large(&self, id: u64) {
        if let Some(c) = self.large.write().unwrap().remove(&id) {
            self.stats.large_bytes.fetch_sub(c.len as u64, Relaxed);
        }
    }

    /// Return a slot to its class; called from epoch deferred functions on
    /// any thread.
    pub fn retire(&self, offset: u64) {
        let class = (self.header(offset).class.load(Relaxed) & 0xff) as usize;
        self.retired[class].push(offset);
        self.stats.retired.fetch_add(1, Relaxed);
    }

    pub fn committed_bytes(&self) -> usize {
        self.committed.load(Relaxed) * self.chunk_size
    }

    /// The file the chunks are carved from, if the arena was made shared.
    /// Offsets below [`LARGE_BIT`] are offsets into it; large objects are
    /// private mappings and never in it.
    pub fn shared_file(&self) -> Option<&SharedFile> {
        self.file.as_ref()
    }

    pub fn chunk_size(&self) -> usize {
        self.chunk_size
    }
}

/// The applier's side: bump allocation and the free lists.
pub struct ArenaWriter {
    pub shared: Arc<ArenaShared>,
    free: Vec<Vec<u64>>,
    bump_chunk: usize,
    bump_off: usize,
    next_large_id: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct ArenaOpts {
    pub chunk_size: usize,
    pub max_chunks: usize,
    pub hugepages: bool,
    /// Carve the chunks from a memfd other processes can map (§8), and
    /// put the watch ring in one too. Off: anonymous memory.
    pub shared: bool,
}

impl Default for ArenaOpts {
    fn default() -> Self {
        Self {
            chunk_size: 1 << 30,
            max_chunks: 256,
            hugepages: true,
            shared: false,
        }
    }
}

/// Offsets at or above this are large-object ids, not arena offsets.
pub const LARGE_BIT: u64 = 1 << 62;

impl ArenaWriter {
    pub fn new(opts: ArenaOpts) -> Self {
        let shared = Arc::new(ArenaShared {
            chunk_size: opts.chunk_size,
            chunks: (0..opts.max_chunks)
                .map(|_| std::sync::OnceLock::new())
                .collect(),
            committed: AtomicUsize::new(0),
            hugepages: opts.hugepages,
            file: opts
                .shared
                .then(|| SharedFile::create("karavel-arena", opts.chunk_size * opts.max_chunks)),
            retired: CLASSES.iter().map(|_| SegQueue::new()).collect(),
            large: Default::default(),
            stats: ArenaStats::default(),
        });
        let mut w = ArenaWriter {
            shared,
            free: CLASSES.iter().map(|_| Vec::new()).collect(),
            bump_chunk: 0,
            bump_off: 0,
            next_large_id: 1,
        };
        w.commit_chunk();
        w
    }

    fn commit_chunk(&mut self) {
        let n = self.shared.committed.load(Relaxed);
        assert!(n < self.shared.chunks.len(), "arena: out of chunks");
        let file = self
            .shared
            .file
            .as_ref()
            .map(|f| (f, n * self.shared.chunk_size));
        let c = Chunk::map(self.shared.chunk_size, self.shared.hugepages, file);
        let _ = self.shared.chunks[n].set(c);
        self.shared.committed.store(n + 1, Release);
    }

    /// Drain slots retired since the last batch into the free lists.
    pub fn drain_retired(&mut self) -> usize {
        let mut n = 0;
        for (class, q) in self.shared.retired.iter().enumerate() {
            while let Some(off) = q.pop() {
                self.free[class].push(off);
                n += 1;
            }
        }
        self.shared.stats.frees.fetch_add(n as u64, Relaxed);
        n
    }

    /// Allocate a slot and copy `bytes` in. Returns (offset, seq).
    pub fn put(&mut self, kind: u8, rv: u64, bytes: &[u8]) -> (u64, u64) {
        let Some(class) = ArenaShared::class_of(bytes.len()) else {
            self.shared.stats.allocs.fetch_add(1, Relaxed);
            return self.put_large(kind, rv, bytes);
        };
        self.alloc_in(class, kind, rv, bytes.len(), Some(bytes))
    }

    /// Allocate a zeroed slot of `len` payload bytes in a size class (so
    /// `len` ≤ the largest class). Returns (offset, seq). Used for index
    /// blocks, which the writer then fills through [`ArenaShared::bytes_mut`].
    pub fn alloc_zeroed(&mut self, kind: u8, rv: u64, len: usize) -> (u64, u64) {
        let class = ArenaShared::class_of(len).expect("block larger than the largest class");
        self.alloc_in(class, kind, rv, len, None)
    }

    /// Like [`alloc_zeroed`](Self::alloc_zeroed) but leaves the payload as
    /// it was; the caller overwrites all of it.
    pub fn alloc_uninit(&mut self, kind: u8, rv: u64, len: usize) -> (u64, u64) {
        let class = ArenaShared::class_of(len).expect("block larger than the largest class");
        self.alloc_in(class, kind, rv, len, Some(&[]))
    }

    fn alloc_in(
        &mut self,
        class: usize,
        kind: u8,
        rv: u64,
        len: usize,
        bytes: Option<&[u8]>,
    ) -> (u64, u64) {
        self.shared.stats.allocs.fetch_add(1, Relaxed);
        let size = CLASSES[class];
        let (offset, reused) = match self.free[class].pop() {
            Some(off) => (off, true),
            None => {
                if self.bump_off + size > self.shared.chunk_size {
                    self.commit_chunk();
                    self.bump_chunk += 1;
                    self.bump_off = 0;
                }
                let off = (self.bump_chunk * self.shared.chunk_size + self.bump_off) as u64;
                self.bump_off += size;
                self.shared.stats.bump_bytes.fetch_add(size as u64, Relaxed);
                (off, false)
            }
        };
        let h = self.shared.header(offset);
        let seq = if reused {
            // Odd during the write, even and larger afterwards.
            let s = h.seq.load(Relaxed) | 1;
            h.seq.store(s, Release);
            s + 1
        } else {
            h.seq.store(1, Release);
            2
        };
        unsafe {
            let dst = self.shared.locate(offset).add(HEADER);
            match bytes {
                Some(b) if b.len() == len => std::ptr::copy_nonoverlapping(b.as_ptr(), dst, len),
                Some(_) => {}
                None => std::ptr::write_bytes(dst, 0, len),
            }
        }
        h.len.store(len as u64, Relaxed);
        h.rv.store(rv, Relaxed);
        h.class.store(class as u64 | ((kind as u64) << 8), Relaxed);
        h.seq.store(seq, Release);
        (offset, seq)
    }

    fn put_large(&mut self, kind: u8, rv: u64, bytes: &[u8]) -> (u64, u64) {
        let len = (bytes.len() + HEADER + 4095) & !4095;
        let c = Chunk::map(len, false, None);
        unsafe {
            let h = &*(c.ptr as *const SlotHeader);
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), c.ptr.add(HEADER), bytes.len());
            h.len.store(bytes.len() as u64, Relaxed);
            h.rv.store(rv, Relaxed);
            h.class.store(0xff | ((kind as u64) << 8), Relaxed);
            h.seq.store(2, Release);
        }
        let id = LARGE_BIT | self.next_large_id;
        self.next_large_id += 1;
        self.shared.stats.large_bytes.fetch_add(len as u64, Relaxed);
        self.shared.large.write().unwrap().insert(id, c);
        (id, 2)
    }

    pub fn free_list_len(&self) -> usize {
        self.free.iter().map(Vec::len).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alloc_reuse_and_seq() {
        let mut w = ArenaWriter::new(ArenaOpts {
            chunk_size: 1 << 20,
            max_chunks: 4,
            hugepages: false,
            shared: false,
        });
        let (o1, s1) = w.put(1, 10, b"hello");
        assert_eq!(w.shared.bytes(o1), b"hello");
        assert_eq!(s1, 2);
        w.shared.retire(o1);
        assert_eq!(w.drain_retired(), 1);
        let (o2, s2) = w.put(1, 11, b"world!");
        assert_eq!(o2, o1);
        assert_eq!(s2, 4);
        assert_eq!(w.shared.bytes(o2), b"world!");
        assert_eq!(w.shared.header(o2).rv.load(Relaxed), 11);
        // Crossing a chunk boundary commits a new chunk.
        for _ in 0..5000 {
            w.put(1, 1, &[0u8; 300]);
        }
        assert!(w.shared.committed_bytes() >= 2 << 20);
        let (big, _) = w.put(1, 1, &vec![7u8; 100_000]);
        assert!(big & LARGE_BIT != 0);
        assert_eq!(w.shared.with_bytes(big, |b| b.len()), 100_000);
        w.shared.free_large(big);
    }

    /// A shared arena's offsets are offsets into its file: a second,
    /// read-only mapping of the file sees what the writer put.
    #[test]
    fn shared_arena_is_a_file() {
        let mut w = ArenaWriter::new(ArenaOpts {
            chunk_size: 1 << 20,
            max_chunks: 4,
            hugepages: false,
            shared: true,
        });
        let mut offs = Vec::new();
        for i in 0..5000u32 {
            let body = format!("object-{i}").repeat(20);
            offs.push((w.put(1, i as u64, body.as_bytes()), body));
        }
        assert!(w.shared.committed_bytes() >= 2 << 20);
        let f = w.shared.shared_file().expect("shared");
        let ro = f.read_only().unwrap();
        use std::os::fd::AsRawFd;
        unsafe {
            let p = libc::mmap(
                std::ptr::null_mut(),
                f.len(),
                libc::PROT_READ,
                libc::MAP_SHARED,
                ro.as_raw_fd(),
                0,
            );
            assert!(p != libc::MAP_FAILED);
            // The read-only descriptor cannot be mapped writable.
            let bad = libc::mmap(
                std::ptr::null_mut(),
                4096,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                ro.as_raw_fd(),
                0,
            );
            assert!(bad == libc::MAP_FAILED);
            let base = p as *const u8;
            for ((off, seq), body) in &offs {
                let h = &*(base.add(*off as usize) as *const SlotHeader);
                assert_eq!(h.seq.load(Acquire), *seq);
                let len = h.len.load(Acquire) as usize;
                let got = std::slice::from_raw_parts(base.add(*off as usize + HEADER), len);
                assert_eq!(got, body.as_bytes());
            }
            libc::munmap(p, f.len());
        }
    }
}
