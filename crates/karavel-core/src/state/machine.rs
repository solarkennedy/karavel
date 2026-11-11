//! The state machine: the single applier (ARCHITECTURE.md §4). A batch of
//! `Put`/`Delete` operations is applied in order: version check, partial
//! decode for index keys, copy into a fresh arena slot, index update on
//! copy-on-write blocks, ring append, old slot retired through the epoch.
//! Then the index snapshot is published (one atomic store) and readers see
//! the batch as of its last log index.
//!
//! `apply` reads nothing but the batch and the arena: no clock, no
//! randomness (§4 "pure function of the log").

use super::arena::{ArenaOpts, ArenaShared, ArenaWriter, LARGE_BIT};
use super::cow::Cow;
use super::index::{
    Derived, Entry, IKey, Key, Published, Snap, View, Writer as IndexWriter, SET_LABEL, SET_NODE,
};
use super::partial::{self, Layout};
use super::ring::{Interner, Record, Ring, OP_DELETE, OP_PUT};
use super::sets::Sets;
use super::table::Table;
use bytes::Bytes;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Instant;

/// Kind codes used in keys and slot headers.
pub const KIND_POD: u8 = 1;
pub const KIND_NODE: u8 = 2;
pub const KIND_OTHER: u8 = 3;
/// Bytes the machine never decodes (the north door's catch-all: objects
/// the gateway has no kind for, in whatever encoding the apiserver chose,
/// JSON for custom resources); no labels, no node, no readiness.
pub const KIND_OPAQUE: u8 = 4;

fn derive(interner: &Interner, p: &partial::Partial<'_>, buf: &mut String) -> Derived {
    let mut labels = Vec::with_capacity(p.labels.len());
    for (k, v) in &p.labels {
        buf.clear();
        buf.push_str(k);
        buf.push('=');
        buf.push_str(v);
        labels.push(interner.intern_str(buf));
    }
    Derived {
        labels,
        node: (!p.node_name.is_empty()).then(|| interner.intern_str(p.node_name)),
    }
}

pub fn layout_of(kind: u8) -> Layout {
    match kind {
        KIND_POD => Layout::Pod,
        KIND_NODE => Layout::Node,
        KIND_OPAQUE => Layout::Opaque,
        _ => Layout::Generic,
    }
}

#[derive(Debug, Clone)]
pub enum Op {
    Put {
        key: Key,
        /// `None` = unconditional (create or replace). `Some(0)` = must not
        /// exist (create). Otherwise must equal the current version.
        expected_rv: Option<u64>,
        bytes: Bytes,
    },
    Delete {
        key: Key,
        expected_rv: Option<u64>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyError {
    Conflict {
        current: u64,
    },
    NotFound,
    AlreadyExists {
        current: u64,
    },
    Decode(&'static str),
    /// The declared capacity (`MachineOpts::capacity`) is exhausted.
    CapacityExceeded,
    /// Not the applier's verdict: the operation never reached it, or may
    /// have and nobody can say (a replicated store without a leader, or
    /// whose leader changed mid-write). The caller reads before it
    /// retries anything not conditional on a version.
    Unavailable(&'static str),
}

#[derive(Default)]
pub struct MachineStats {
    pub applied: AtomicU64,
    pub conflicts: AtomicU64,
    pub batches: AtomicU64,
    /// Nanoseconds spent in the last publish (flip).
    pub last_flip_ns: AtomicU64,
    pub flip_ns_total: AtomicU64,
    pub apply_ns_total: AtomicU64,
    /// Per-stage totals over all ops, for the Phase 0 breakdown.
    pub decode_ns: AtomicU64,
    pub arena_ns: AtomicU64,
    pub derive_old_ns: AtomicU64,
    pub index_ns: AtomicU64,
    /// Split of `index_ns`: primary table vs secondary sets.
    pub index_primary_ns: AtomicU64,
    pub index_secondary_ns: AtomicU64,
    pub ring_ns: AtomicU64,
    pub lookup_ns: AtomicU64,
    /// Live objects per kind code, kept by the applier: the same on every
    /// replica, and right after a recovery or a restore.
    pub live: KindCounts,
}

pub struct KindCounts([AtomicU64; 256]);

impl Default for KindCounts {
    fn default() -> Self {
        KindCounts(std::array::from_fn(|_| AtomicU64::new(0)))
    }
}

impl KindCounts {
    #[inline]
    pub fn get(&self, kind: u8) -> u64 {
        self.0[kind as usize].load(Relaxed)
    }
    #[inline]
    fn set(&self, kind: u8, n: u64) {
        self.0[kind as usize].store(n, Relaxed);
    }
}

/// The applier's own per-kind counts, written out to the shared ones
/// (`MachineStats::live`) when a batch is published and not before: a
/// reader's counts are those of the state it can read. While a replica
/// loads a snapshot that is the difference between the old state's
/// counts and a tally of the load in progress.
struct Live {
    counts: Box<[u64; 256]>,
    /// Kinds changed since the last publish, one bit each.
    dirty: [u64; 4],
}

impl Live {
    fn new() -> Live {
        Live {
            counts: Box::new([0; 256]),
            dirty: [0; 4],
        }
    }
    #[inline]
    fn add(&mut self, kind: u8) {
        self.counts[kind as usize] += 1;
        self.dirty[(kind >> 6) as usize] |= 1 << (kind & 63);
    }
    #[inline]
    fn sub(&mut self, kind: u8) {
        self.counts[kind as usize] -= 1;
        self.dirty[(kind >> 6) as usize] |= 1 << (kind & 63);
    }
    fn clear(&mut self) {
        *self.counts = [0; 256];
        self.dirty = [u64::MAX; 4];
    }
    fn publish(&mut self, to: &KindCounts) {
        for (w, word) in self.dirty.iter_mut().enumerate() {
            while *word != 0 {
                let kind = (w * 64 + word.trailing_zeros() as usize) as u8;
                to.set(kind, self.counts[kind as usize]);
                *word &= *word - 1;
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct MachineOpts {
    pub arena: ArenaOpts,
    pub ring_capacity: usize,
    /// Objects the indexes are sized for (§4 "capacity assertion").
    pub capacity: usize,
    /// Log index (and resourceVersion) of the first operation. Until the
    /// log is durable a restarted machine starts above anything a previous
    /// instance handed out, so clients watching from their last version
    /// see new events rather than a silent gap.
    pub first_index: u64,
}

impl Default for MachineOpts {
    fn default() -> Self {
        Self {
            arena: ArenaOpts::default(),
            ring_capacity: 1 << 24,
            capacity: 1 << 20,
            first_index: 1,
        }
    }
}

/// One object's term in the state digest: its key, version and bytes.
/// XXH3 (a fixed, specified function) so replicas on different builds
/// agree; the key and version are chained in as seeds so the object is
/// hashed once.
pub fn object_digest(kind: u8, ns: &str, name: &str, rv: u64, bytes: &[u8]) -> u128 {
    use xxhash_rust::xxh3::{xxh3_128_with_seed, xxh3_64_with_seed};
    let s = xxh3_64_with_seed(ns.as_bytes(), ((kind as u64) << 56) ^ rv);
    let s = xxh3_64_with_seed(name.as_bytes(), s);
    xxh3_128_with_seed(bytes, s)
}

pub struct Machine {
    /// The sum (wrapping) of `object_digest` over every live object: a
    /// checksum of the whole state that costs one hash to keep current
    /// when an object is written and one when it is replaced or removed.
    /// Two machines that applied the same log hold the same value; the
    /// replicated store compares them (`karavel-repl`, `Check`).
    digest: u128,
    arena: ArenaWriter,
    index: IndexWriter,
    ring: Arc<Ring>,
    interner: Arc<Interner>,
    next_index: u64,
    /// Batch tag for copy-on-write ownership; incremented per `apply`.
    batch: u64,
    next_id: u32,
    free_ids: Vec<u32>,
    /// Slots and index blocks replaced in this batch, retired together
    /// after publish.
    retiring: Vec<u64>,
    label_buf: String,
    live: Live,
    pub stats: Arc<MachineStats>,
}

/// Read side: cheap to clone per thread.
#[derive(Clone)]
pub struct Reader {
    pub arena: Arc<ArenaShared>,
    snap: Arc<Published>,
    table: Table,
    sets: Sets,
    rev: Table,
    pub ring: Arc<Ring>,
    pub interner: Arc<Interner>,
    pub stats: Arc<MachineStats>,
}

/// Everything one batch needs, borrowed disjointly from the machine.
struct Batch<'a> {
    cow: Cow<'a>,
    index: &'a mut IndexWriter,
    ring: &'a Ring,
    interner: &'a Interner,
    next_index: &'a mut u64,
    digest: &'a mut u128,
    next_id: &'a mut u32,
    free_ids: &'a mut Vec<u32>,
    label_buf: &'a mut String,
    live: &'a mut Live,
    stats: &'a MachineStats,
}

impl Machine {
    pub fn new(opts: MachineOpts) -> (Machine, Reader) {
        let shared = opts.arena.shared;
        let mut arena = ArenaWriter::new(opts.arena);
        let mut retiring = Vec::new();
        let (mut w, published) = {
            let mut cow = Cow {
                arena: &mut arena,
                batch: 0,
                retired: &mut retiring,
            };
            IndexWriter::new(&mut cow, opts.capacity)
        };
        // The empty snapshot is "as of" the index before the first
        // operation, so a list before any write returns a version a watch
        // can start from.
        w.publish(opts.first_index.max(1) - 1);
        let ring = Arc::new(if shared {
            Ring::new_shared(opts.ring_capacity)
        } else {
            Ring::new(opts.ring_capacity)
        });
        ring.reset(opts.first_index.max(1));
        let interner = Arc::new(Interner::default());
        let stats = Arc::new(MachineStats::default());
        let reader = Reader {
            arena: arena.shared.clone(),
            snap: published,
            table: w.table,
            sets: w.sets,
            rev: w.rev,
            ring: ring.clone(),
            interner: interner.clone(),
            stats: stats.clone(),
        };
        (
            Machine {
                digest: 0,
                arena,
                index: w,
                ring,
                interner,
                next_index: opts.first_index.max(1),
                batch: 1,
                next_id: 0,
                free_ids: Vec::new(),
                retiring,
                label_buf: String::new(),
                live: Live::new(),
                stats,
            },
            reader,
        )
    }

    pub fn applied_index(&self) -> u64 {
        self.next_index - 1
    }

    /// The checksum of the live object set (keys, versions and bytes).
    pub fn digest(&self) -> u128 {
        self.digest
    }

    /// Apply one batch. Returns the new resourceVersion per operation.
    pub fn apply(&mut self, ops: &[Op]) -> Vec<Result<u64, ApplyError>> {
        let t0 = Instant::now();
        self.arena.drain_retired();
        let guard = crossbeam_epoch::pin();
        let mut results = Vec::with_capacity(ops.len());
        {
            let mut b = Batch {
                cow: Cow {
                    arena: &mut self.arena,
                    batch: self.batch,
                    retired: &mut self.retiring,
                },
                index: &mut self.index,
                ring: &self.ring,
                interner: &self.interner,
                next_index: &mut self.next_index,
                digest: &mut self.digest,
                next_id: &mut self.next_id,
                free_ids: &mut self.free_ids,
                label_buf: &mut self.label_buf,
                live: &mut self.live,
                stats: &self.stats,
            };
            for op in ops {
                let r = match op {
                    Op::Put {
                        key,
                        expected_rv,
                        bytes,
                    } => b.put(key, *expected_rv, bytes),
                    Op::Delete { key, expected_rv } => b.delete(key, *expected_rv),
                };
                if r.is_err() {
                    self.stats.conflicts.fetch_add(1, Relaxed);
                }
                results.push(r);
            }
        }
        let published = self.next_index - 1;
        let tf = Instant::now();
        self.index.publish(published);
        self.live.publish(&self.stats.live);
        let flip = tf.elapsed().as_nanos() as u64;
        self.ring.wake();
        self.batch += 1;
        if !self.retiring.is_empty() {
            let shared = self.arena.shared.clone();
            let slots = std::mem::take(&mut self.retiring);
            unsafe {
                guard.defer_unchecked(move || {
                    for o in slots {
                        if o & LARGE_BIT != 0 {
                            shared.free_large(o);
                        } else {
                            shared.retire(o);
                        }
                    }
                })
            };
        }
        guard.flush();
        drop(guard);
        self.stats
            .index_primary_ns
            .store(self.index.primary_ns, Relaxed);
        self.stats
            .index_secondary_ns
            .store(self.index.secondary_ns, Relaxed);
        self.stats.last_flip_ns.store(flip, Relaxed);
        self.stats.flip_ns_total.fetch_add(flip, Relaxed);
        self.stats
            .apply_ns_total
            .fetch_add(t0.elapsed().as_nanos() as u64, Relaxed);
        self.stats.batches.fetch_add(1, Relaxed);
        self.stats.applied.fetch_add(ops.len() as u64, Relaxed);
        results
    }

    pub fn arena(&self) -> &ArenaWriter {
        &self.arena
    }

    /// Insert an object at an existing version, for recovery from a
    /// snapshot: no log index is consumed and no ring record is written.
    /// Nothing is published until `publish_loaded`.
    pub fn load(&mut self, key: &Key, rv: u64, bytes: &[u8]) -> Result<(), ApplyError> {
        let mut b = Batch {
            cow: Cow {
                arena: &mut self.arena,
                batch: self.batch,
                retired: &mut self.retiring,
            },
            index: &mut self.index,
            ring: &self.ring,
            interner: &self.interner,
            next_index: &mut self.next_index,
            digest: &mut self.digest,
            next_id: &mut self.next_id,
            free_ids: &mut self.free_ids,
            label_buf: &mut self.label_buf,
            live: &mut self.live,
            stats: &self.stats,
        };
        let ik = b.ikey(key);
        if b.index.get(b.cow.shared(), ik).is_some() {
            return Err(ApplyError::AlreadyExists { current: rv });
        }
        let p = partial::decode(layout_of(key.kind), bytes).map_err(|e| ApplyError::Decode(e.0))?;
        let new = derive(b.interner, &p, b.label_buf);
        let (offset, seq) = b.cow.arena.put(key.kind, rv, bytes);
        let id = b.alloc_id();
        let entry = Entry {
            offset,
            seq,
            rv,
            id,
        };
        if b.index.upsert(&mut b.cow, ik, entry, new).is_err() {
            b.cow.free(offset);
            b.free_ids.push(id);
            return Err(ApplyError::CapacityExceeded);
        }
        b.live.add(key.kind);
        *b.digest = b
            .digest
            .wrapping_add(object_digest(key.kind, &key.ns, &key.name, rv, bytes));
        Ok(())
    }

    /// Empty the machine and move it to log index `index`, as if it had
    /// been created there: every object is removed (its slot retired
    /// through the epoch, so readers holding an older snapshot finish
    /// undisturbed), the ring is reset so every watch cursor gets `Gone`,
    /// and the next operation will be `index + 1`. The caller then
    /// `load`s the object set as of `index` and calls `publish_loaded`.
    /// This is how a replica installs a snapshot, on a fresh machine or a
    /// running one, without readers ever seeing a mapping go away.
    pub fn reset_to(&mut self, index: u64) {
        let mut all = Vec::with_capacity(self.index.len() as usize);
        self.index
            .table
            .for_each(&self.arena.shared, self.index.primary_root(), |ik, e| {
                all.push((ik, e))
            });
        {
            let mut cow = Cow {
                arena: &mut self.arena,
                batch: self.batch,
                retired: &mut self.retiring,
            };
            for (ik, e) in all {
                self.index.remove(&mut cow, ik, e.id);
                cow.free(e.offset);
                self.free_ids.push(e.id);
            }
        }
        self.live.clear();
        self.digest = 0;
        self.next_index = index + 1;
        self.ring.reset(index + 1);
    }

    /// Publish everything `load` inserted, at the index the machine was
    /// created at (`MachineOpts::first_index - 1`).
    pub fn publish_loaded(&mut self) {
        self.apply(&[]);
    }
}

impl Batch<'_> {
    #[inline]
    fn ikey(&self, key: &Key) -> IKey {
        IKey {
            kind: key.kind,
            ns: self.interner.intern(&key.ns),
            name: self.interner.intern(&key.name),
        }
    }

    fn alloc_id(&mut self) -> u32 {
        self.free_ids.pop().unwrap_or_else(|| {
            let id = *self.next_id;
            *self.next_id += 1;
            id
        })
    }

    fn check(cur: Option<Entry>, expected: Option<u64>) -> Result<(), ApplyError> {
        match (cur, expected) {
            (_, None) => Ok(()),
            (None, Some(0)) => Ok(()),
            (None, Some(_)) => Err(ApplyError::NotFound),
            (Some(e), Some(0)) => Err(ApplyError::AlreadyExists { current: e.rv }),
            (Some(e), Some(x)) if e.rv == x => Ok(()),
            (Some(e), Some(_)) => Err(ApplyError::Conflict { current: e.rv }),
        }
    }

    fn put(&mut self, key: &Key, expected: Option<u64>, bytes: &Bytes) -> Result<u64, ApplyError> {
        let t0 = Instant::now();
        let ik = self.ikey(key);
        let cur = self.index.get(self.cow.shared(), ik);
        Self::check(cur, expected)?;
        let t1 = Instant::now();
        let p = partial::decode(layout_of(key.kind), bytes).map_err(|e| ApplyError::Decode(e.0))?;
        let new = derive(self.interner, &p, self.label_buf);
        let t2 = Instant::now();
        let rv = *self.next_index;
        let (offset, seq) = self.cow.arena.put(key.kind, rv, bytes);
        let t3 = Instant::now();
        let id = match cur {
            Some(old) => old.id,
            None => self.alloc_id(),
        };
        let t4 = Instant::now();
        let entry = Entry {
            offset,
            seq,
            rv,
            id,
        };
        if self.index.upsert(&mut self.cow, ik, entry, new).is_err() {
            // Nothing was published; give the slot back and keep the log
            // index unchanged.
            self.cow.free(offset);
            if cur.is_none() {
                self.free_ids.push(id);
            }
            return Err(ApplyError::CapacityExceeded);
        }
        *self.next_index += 1;
        if cur.is_none() {
            self.live.add(key.kind);
        }
        let t5 = Instant::now();
        self.ring.append(Record {
            index: rv,
            offset,
            seq,
            prev_rv: cur.map(|e| e.rv).unwrap_or(0),
            ns_id: ik.ns,
            name_id: ik.name,
            kind: key.kind,
            op: OP_PUT,
            ..Default::default()
        });
        *self.digest = self
            .digest
            .wrapping_add(object_digest(key.kind, &key.ns, &key.name, rv, bytes));
        if let Some(old) = cur {
            // The old term is taken from the bytes in the arena, not from
            // anything remembered: a slot that changed since it was
            // written leaves the digest wrong, which is the point.
            self.forget(key, &old);
            self.cow.free(old.offset);
        }
        let t6 = Instant::now();
        let s = self.stats;
        s.lookup_ns.fetch_add((t1 - t0).as_nanos() as u64, Relaxed);
        s.decode_ns.fetch_add((t2 - t1).as_nanos() as u64, Relaxed);
        s.arena_ns.fetch_add((t3 - t2).as_nanos() as u64, Relaxed);
        s.derive_old_ns
            .fetch_add((t4 - t3).as_nanos() as u64, Relaxed);
        s.index_ns.fetch_add((t5 - t4).as_nanos() as u64, Relaxed);
        s.ring_ns.fetch_add((t6 - t5).as_nanos() as u64, Relaxed);
        Ok(rv)
    }

    fn delete(&mut self, key: &Key, expected: Option<u64>) -> Result<u64, ApplyError> {
        let ik = self.ikey(key);
        let cur = self
            .index
            .get(self.cow.shared(), ik)
            .ok_or(ApplyError::NotFound)?;
        Self::check(Some(cur), expected)?;
        let rv = *self.next_index;
        *self.next_index += 1;
        self.index.remove(&mut self.cow, ik, cur.id);
        self.free_ids.push(cur.id);
        self.live.sub(key.kind);
        self.ring.append(Record {
            index: rv,
            offset: cur.offset,
            seq: cur.seq,
            prev_rv: cur.rv,
            ns_id: ik.ns,
            name_id: ik.name,
            kind: key.kind,
            op: OP_DELETE,
            ..Default::default()
        });
        self.forget(key, &cur);
        self.cow.free(cur.offset);
        Ok(rv)
    }

    fn forget(&mut self, key: &Key, old: &Entry) {
        let d = self.cow.shared().with_bytes(old.offset, |b| {
            object_digest(key.kind, &key.ns, &key.name, old.rv, b)
        });
        *self.digest = self.digest.wrapping_sub(d);
    }
}

impl Reader {
    /// Interned form of `key`, if both its namespace and name have ever
    /// been seen (otherwise the object cannot exist).
    #[inline]
    pub fn ikey(&self, key: &Key) -> Option<IKey> {
        Some(IKey {
            kind: key.kind,
            ns: self.interner.lookup(&key.ns)?,
            name: self.interner.lookup(&key.name)?,
        })
    }

    /// The current snapshot. Index blocks and object bytes it points at
    /// stay valid while an epoch pin taken before this call is held.
    #[inline]
    pub fn snapshot(&self) -> Snap {
        **self.snap.load()
    }

    /// The indexes as of `snap`, which the caller took with `snapshot()`
    /// and keeps valid with a pin held since: for a read that makes
    /// several lookups and has to make them all in one state (each of
    /// the calls below that takes no snapshot loads the current one for
    /// itself, and a batch may be published between two of them).
    #[inline]
    pub fn view_at(&self, snap: Snap) -> View<'_> {
        View {
            arena: &self.arena,
            table: self.table,
            sets: self.sets,
            rev: self.rev,
            snap,
        }
    }

    #[inline]
    fn view(&self) -> View<'_> {
        View {
            arena: &self.arena,
            table: self.table,
            sets: self.sets,
            rev: self.rev,
            snap: self.snapshot(),
        }
    }

    /// Pin the epoch: entries read from the snapshot (and the slots they
    /// point at) stay valid while the guard lives.
    #[inline]
    pub fn pin(&self) -> crossbeam_epoch::Guard {
        crossbeam_epoch::pin()
    }

    /// The entry for `key` in the current snapshot. The caller holds a pin
    /// if it will read the slot afterwards.
    #[inline]
    pub fn entry(&self, key: &Key) -> Option<Entry> {
        let ik = self.ikey(key)?;
        self.view().get(ik)
    }

    /// The entry for an interned key (a ring record's ids).
    #[inline]
    pub fn entry_of(&self, ik: IKey) -> Option<Entry> {
        self.view().get(ik)
    }

    /// The entry a dense id refers to (a member of a node or label set).
    #[inline]
    pub fn by_id(&self, id: u32) -> Option<Entry> {
        self.view().by_id(id)
    }

    /// Dense ids of objects carrying label `key=value`.
    pub fn ids_with_label(&self, kv: &str) -> Vec<u32> {
        let Some(id) = self.interner.lookup(kv) else {
            return Vec::new();
        };
        self.view().set_members(SET_LABEL, id)
    }

    /// Copy of the object at an entry, if its slot still holds that
    /// version (always, under a pin taken before the entry was read).
    #[inline]
    pub fn copy(&self, e: &Entry) -> Option<Bytes> {
        self.arena.copy_checked(e.offset, e.seq).map(Bytes::from)
    }

    /// Kind byte of the object at an entry (sets mix kinds: a label set
    /// holds every object carrying the label).
    #[inline]
    pub fn kind_of(&self, e: &Entry) -> u8 {
        self.arena.kind_of(e.offset)
    }

    /// The state digest computed from scratch over a snapshot the caller
    /// keeps valid with a pin: what `Machine::digest` was when that
    /// snapshot was published, if nothing went wrong in between.
    pub fn digest_at(&self, snap: Snap) -> u128 {
        let mut d = 0u128;
        self.scan_at(snap, |ik, b, rv| {
            let ns = self.interner.resolve(ik.ns).unwrap_or_default();
            let nm = self.interner.resolve(ik.name).unwrap_or_default();
            d = d.wrapping_add(object_digest(ik.kind, &ns, &nm, rv, b));
        });
        d
    }

    /// Visit every entry in the snapshot without reading objects.
    pub fn scan_entries(&self, f: impl FnMut(IKey, Entry)) -> u64 {
        let v = self.view();
        v.for_each(f);
        v.snap.index
    }

    /// As `scan_entries`, over an older snapshot the caller took with
    /// `snapshot()` and has kept valid with a pin held since (a list at a
    /// revision: the continued pages of a paginated list).
    pub fn scan_entries_at(&self, snap: Snap, f: impl FnMut(IKey, Entry)) {
        View {
            arena: &self.arena,
            table: self.table,
            sets: self.sets,
            rev: self.rev,
            snap,
        }
        .for_each(f)
    }

    /// Ring records for log indexes above `after`, at most `limit`.
    /// `Err(oldest)` when the ring no longer holds them: the caller relists.
    pub fn records_after(
        &self,
        after: u64,
        limit: usize,
        out: &mut Vec<Record>,
    ) -> Result<u64, u64> {
        self.ring.read_after(after, limit, out)
    }

    /// Ring position 0 holds the record with this log index.
    pub fn first_index(&self) -> u64 {
        self.ring.first_index()
    }

    /// Run `f` on the object's bytes and version, under an epoch pin so the
    /// slot cannot be recycled meanwhile. No copy.
    pub fn get<R>(&self, key: &Key, f: impl FnOnce(&[u8], u64) -> R) -> Option<R> {
        let _g = crossbeam_epoch::pin();
        let ik = self.ikey(key)?;
        let entry = self.view().get(ik)?;
        Some(self.arena.with_bytes(entry.offset, |b| f(b, entry.rv)))
    }

    pub fn rv(&self, key: &Key) -> Option<u64> {
        let _g = crossbeam_epoch::pin();
        let ik = self.ikey(key)?;
        self.view().get(ik).map(|e| e.rv)
    }

    /// Published log index.
    pub fn index(&self) -> u64 {
        self.snapshot().index
    }

    pub fn len(&self) -> usize {
        self.snapshot().len as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Dense ids of pods bound to `node`.
    pub fn pods_on_node(&self, node: &str) -> Vec<u32> {
        let Some(id) = self.interner.lookup(node) else {
            return Vec::new();
        };
        let _g = crossbeam_epoch::pin();
        self.view().set_members(SET_NODE, id)
    }

    pub fn count_label(&self, kv: &str) -> u64 {
        let Some(id) = self.interner.lookup(kv) else {
            return 0;
        };
        let _g = crossbeam_epoch::pin();
        self.view().set_len(SET_LABEL, id)
    }

    /// Visit every object's bytes. Holds one snapshot and an epoch pin for
    /// the duration; the applier is never waited on.
    pub fn scan(&self, mut f: impl FnMut(IKey, &[u8], u64)) -> usize {
        let _g = crossbeam_epoch::pin();
        let v = self.view();
        v.for_each(|k, e| self.arena.with_bytes(e.offset, |b| f(k, b, e.rv)));
        v.snap.len as usize
    }

    /// `scan` at a snapshot the caller took under a pin it still holds.
    pub fn scan_at(&self, snap: Snap, mut f: impl FnMut(IKey, &[u8], u64)) -> usize {
        let v = View {
            arena: &self.arena,
            table: self.table,
            sets: self.sets,
            rev: self.rev,
            snap,
        };
        v.for_each(|k, e| self.arena.with_bytes(e.offset, |b| f(k, b, e.rv)));
        v.snap.len as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use karavel_k8s_proto::k8s::io::api::core::v1 as core;
    use karavel_k8s_proto::k8s::io::apimachinery::pkg::apis::meta::v1 as meta;
    use prost::Message;

    fn pod(name: &str, node: &str, app: &str) -> Bytes {
        core::Pod {
            metadata: Some(meta::ObjectMeta {
                name: Some(name.into()),
                namespace: Some("default".into()),
                labels: [("app".to_string(), app.to_string())].into_iter().collect(),
                ..Default::default()
            }),
            spec: Some(core::PodSpec {
                node_name: Some(node.into()),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec()
        .into()
    }

    fn key(name: &str) -> Key {
        Key {
            kind: KIND_POD,
            ns: Arc::from("default"),
            name: Arc::from(name),
        }
    }

    fn small() -> MachineOpts {
        MachineOpts {
            arena: ArenaOpts {
                chunk_size: 1 << 22,
                max_chunks: 8,
                hugepages: false,
                shared: false,
            },
            ring_capacity: 16,
            capacity: 1000,
            first_index: 1,
        }
    }

    #[test]
    fn put_cas_delete_and_indexes() {
        let (mut m, r) = Machine::new(small());
        let res = m.apply(&[
            Op::Put {
                key: key("a"),
                expected_rv: Some(0),
                bytes: pod("a", "n1", "web"),
            },
            Op::Put {
                key: key("b"),
                expected_rv: None,
                bytes: pod("b", "n1", "web"),
            },
        ]);
        assert_eq!(res, vec![Ok(1), Ok(2)]);
        assert_eq!(r.index(), 2);
        assert_eq!(r.pods_on_node("n1").len(), 2);
        assert_eq!(r.count_label("app=web"), 2);
        assert_eq!(r.get(&key("a"), |_, rv| rv), Some(1));
        // Stale CAS conflicts; correct CAS moves the pod and updates indexes.
        let res = m.apply(&[
            Op::Put {
                key: key("a"),
                expected_rv: Some(99),
                bytes: pod("a", "n2", "web"),
            },
            Op::Put {
                key: key("a"),
                expected_rv: Some(1),
                bytes: pod("a", "n2", "db"),
            },
            Op::Put {
                key: key("c"),
                expected_rv: Some(0),
                bytes: pod("c", "n2", "db"),
            },
        ]);
        assert_eq!(res[0], Err(ApplyError::Conflict { current: 1 }));
        assert_eq!(res[1], Ok(3));
        assert_eq!(r.pods_on_node("n1").len(), 1);
        assert_eq!(r.pods_on_node("n2").len(), 2);
        assert_eq!(r.count_label("app=web"), 1);
        assert_eq!(r.count_label("app=db"), 2);
        assert_eq!(
            r.get(&key("a"), |b, _| partial::decode(Layout::Pod, b)
                .unwrap()
                .node_name
                .to_string()),
            Some("n2".into())
        );
        let res = m.apply(&[Op::Delete {
            key: key("b"),
            expected_rv: Some(2),
        }]);
        assert_eq!(res, vec![Ok(5)]);
        assert!(r.get(&key("b"), |_, _| ()).is_none());
        assert_eq!(r.len(), 2);
        assert_eq!(r.scan(|_, _, _| ()), 2);
        // The ring has one record per op, including the conflict-free ones only.
        let mut recs = Vec::new();
        assert_eq!(r.ring.read(0, 100, &mut recs), Ok(5));
        assert_eq!(recs.iter().filter(|x| x.op == OP_DELETE).count(), 1);
        assert_eq!(r.interner.resolve(recs[0].name_id).as_deref(), Some("a"));
        // Retired slots come back once the global epoch advances, which
        // crossbeam does every so many pins and only when no thread (in
        // the whole test process) holds an older pin.
        for _ in 0..5000 {
            if m.arena().free_list_len() >= 1 {
                break;
            }
            m.apply(&[]);
            std::thread::yield_now();
        }
        assert!(m.arena().free_list_len() >= 1);
    }

    #[test]
    fn a_reader_holding_a_snapshot_sees_it_unchanged() {
        let (mut m, r) = Machine::new(small());
        m.apply(&[Op::Put {
            key: key("a"),
            expected_rv: None,
            bytes: pod("a", "n1", "web"),
        }]);
        let g = crossbeam_epoch::pin();
        let s1 = r.snapshot();
        for i in 0..50 {
            m.apply(&[Op::Put {
                key: key("a"),
                expected_rv: None,
                bytes: pod("a", &format!("n{i}"), "web"),
            }]);
        }
        let v = View {
            arena: &r.arena,
            table: r.table,
            sets: r.sets,
            rev: r.rev,
            snap: s1,
        };
        let e = v.get(r.ikey(&key("a")).unwrap()).unwrap();
        assert_eq!(e.rv, 1);
        let node = r.arena.with_bytes(e.offset, |b| {
            partial::decode(Layout::Pod, b)
                .unwrap()
                .node_name
                .to_string()
        });
        assert_eq!(node, "n1");
        assert_eq!(
            v.set_members(SET_NODE, r.interner.lookup("n1").unwrap()),
            vec![0]
        );
        assert_eq!(r.rv(&key("a")), Some(51));
        drop(g);
    }

    /// The digest kept by the applier is the digest of the state: equal
    /// to one computed from scratch after any mix of creates, replaces,
    /// refused writes and deletes, equal on two machines given the same
    /// operations, different when one object differs in bytes alone, and
    /// reproduced by loading the object set into another machine.
    #[test]
    fn digest_follows_the_state() {
        let scratch = |r: &Reader| {
            let _g = r.pin();
            r.digest_at(r.snapshot())
        };
        let ops = |salt: &str| -> Vec<Op> {
            let mut v = Vec::new();
            for i in 0..200u32 {
                let n = format!("p{}", i % 37);
                v.push(match i % 7 {
                    3 => Op::Delete {
                        key: key(&n),
                        expected_rv: None,
                    },
                    5 => Op::Put {
                        key: key(&n),
                        expected_rv: Some(0),
                        bytes: pod(&n, "n0", "web"),
                    },
                    _ => Op::Put {
                        key: key(&n),
                        expected_rv: None,
                        bytes: pod(
                            &n,
                            &format!("n{}{}", i % 5, if i == 198 { salt } else { "" }),
                            "web",
                        ),
                    },
                });
            }
            v
        };
        let (mut a, ra) = Machine::new(small());
        let (mut b, rb) = Machine::new(small());
        let (mut c, _rc) = Machine::new(small());
        assert_eq!(a.digest(), 0);
        for chunk in ops("").chunks(9) {
            a.apply(chunk);
            assert_eq!(a.digest(), scratch(&ra));
        }
        b.apply(&ops(""));
        c.apply(&ops("x"));
        assert_ne!(a.digest(), 0);
        assert_eq!(a.digest(), b.digest());
        assert_eq!(b.digest(), scratch(&rb));
        assert_ne!(a.digest(), c.digest(), "one object's bytes differ");

        // The object set, loaded elsewhere at the same versions.
        let (mut d, rd) = Machine::new(small());
        d.reset_to(a.applied_index());
        let g = ra.pin();
        ra.scan_at(ra.snapshot(), |ik, bytes, rv| {
            let k = Key {
                kind: ik.kind,
                ns: ra.interner.resolve(ik.ns).unwrap(),
                name: ra.interner.resolve(ik.name).unwrap(),
            };
            d.load(&k, rv, bytes).unwrap();
        });
        drop(g);
        d.publish_loaded();
        assert_eq!(d.digest(), a.digest());
        assert_eq!(d.digest(), scratch(&rd));
        d.reset_to(0);
        assert_eq!(d.digest(), 0);
    }

    /// What one term of the digest costs, by object size; a replace
    /// pays it twice (the old object, the new).
    /// `cargo test --release -p karavel-core digest_cost -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn digest_cost() {
        for size in [256usize, 1024, 4096, 16384] {
            let b = vec![7u8; size];
            let n = 2_000_000u64;
            let t = std::time::Instant::now();
            let mut d = 0u128;
            for i in 0..n {
                d = d.wrapping_add(object_digest(1, "default", "web-7d9f8c6b5-x2x4z", i, &b));
            }
            let ns = t.elapsed().as_nanos() as f64 / n as f64;
            println!("{size:>6} bytes: {ns:.0} ns ({:x})", d as u16);
        }
    }

    /// A machine reset to an index and loaded with another object set:
    /// what installing a snapshot does. Old cursors are gone, counts and
    /// versions are the snapshot's, and the next write follows it.
    #[test]
    fn reset_and_load() {
        let (mut m, r) = Machine::new(MachineOpts {
            arena: ArenaOpts {
                chunk_size: 1 << 22,
                max_chunks: 8,
                hugepages: false,
                shared: false,
            },
            ring_capacity: 16,
            capacity: 1000,
            first_index: 1,
        });
        let put = |n: &str| Op::Put {
            key: key(n),
            expected_rv: None,
            bytes: pod(n, "n1", "web"),
        };
        m.apply(&[put("a"), put("b"), put("c")]);
        assert_eq!(r.stats.live.get(KIND_POD), 3);
        let mut out = Vec::new();
        assert_eq!(r.records_after(0, 10, &mut out), Ok(3));

        m.reset_to(100);
        m.load(&key("x"), 40, &pod("x", "n2", "db")).unwrap();
        m.load(&key("b"), 97, &pod("b", "n2", "db")).unwrap();
        // Until the load is published a reader has the old state, and
        // the old state's counts with it.
        assert_eq!(r.len(), 3);
        assert_eq!(r.stats.live.get(KIND_POD), 3);
        m.publish_loaded();
        assert_eq!(r.index(), 100);
        assert_eq!(r.len(), 2);
        assert_eq!(r.stats.live.get(KIND_POD), 2);
        assert_eq!(r.rv(&key("a")), None);
        assert_eq!(r.rv(&key("b")), Some(97));
        assert_eq!(r.pods_on_node("n1"), Vec::<u32>::new());
        assert_eq!(r.pods_on_node("n2").len(), 2);
        assert_eq!(r.count_label("app=web"), 0);
        // A cursor from before the reset is behind the ring.
        out.clear();
        assert_eq!(r.records_after(3, 10, &mut out), Err(101));
        assert_eq!(r.records_after(100, 10, &mut out), Ok(100));
        let res = m.apply(&[put("y")]);
        assert_eq!(res, vec![Ok(101)]);
        assert_eq!(r.records_after(100, 10, &mut out), Ok(101));
        assert_eq!(out.len(), 1);
    }
}
