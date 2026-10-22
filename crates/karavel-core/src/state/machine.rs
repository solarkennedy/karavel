//! The state machine: the single applier (ARCHITECTURE.md §4). A batch of
//! `Put`/`Delete` operations is applied in order: version check, partial
//! decode for index keys, copy into a fresh arena slot, index update on
//! the write copy, ring append, old slot retired through the epoch. Then
//! the index is published (left-right flip) and readers see the batch as
//! of its last log index.
//!
//! `apply` reads nothing but the batch and the arena: no clock, no
//! randomness (§4 "pure function of the log").

#[allow(unused_imports)]
use super::arena::LARGE_BIT as _LB;
use super::arena::{ArenaOpts, ArenaShared, ArenaWriter, LARGE_BIT};
use super::index::{Derived, Entry, IndexOp, Key, Maps};
use super::partial::{self, Layout};
use super::ring::{Interner, Record, Ring, OP_DELETE, OP_PUT};
use bytes::Bytes;
use left_right::{ReadHandle, WriteHandle};
use rustc_hash::FxHashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Instant;

/// Kind codes used in keys and slot headers.
pub const KIND_POD: u8 = 1;
pub const KIND_NODE: u8 = 2;
pub const KIND_OTHER: u8 = 3;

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
    Conflict { current: u64 },
    NotFound,
    AlreadyExists { current: u64 },
    Decode(&'static str),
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
    pub ring_ns: AtomicU64,
    pub lookup_ns: AtomicU64,
}

pub struct MachineOpts {
    pub arena: ArenaOpts,
    pub ring_capacity: usize,
}

impl Default for MachineOpts {
    fn default() -> Self {
        Self {
            arena: ArenaOpts::default(),
            ring_capacity: 1 << 24,
        }
    }
}

pub struct Machine {
    arena: ArenaWriter,
    index: WriteHandle<Maps, IndexOp>,
    ring: Arc<Ring>,
    interner: Arc<Interner>,
    next_index: u64,
    next_id: u32,
    free_ids: Vec<u32>,
    /// Entries written in the current batch, not yet published.
    pending: FxHashMap<Key, Option<Entry>>,
    /// Slots replaced in this batch, retired together after publish.
    retiring: Vec<u64>,
    label_buf: String,
    pub stats: Arc<MachineStats>,
}

/// Read side: cheap to clone per thread.
#[derive(Clone)]
pub struct Reader {
    pub arena: Arc<ArenaShared>,
    index: ReadHandle<Maps>,
    pub ring: Arc<Ring>,
    pub interner: Arc<Interner>,
    pub stats: Arc<MachineStats>,
}

impl Machine {
    pub fn new(opts: MachineOpts) -> (Machine, Reader) {
        let arena = ArenaWriter::new(opts.arena);
        let (mut w, r) = left_right::new::<Maps, IndexOp>();
        w.publish();
        let ring = Arc::new(Ring::new(opts.ring_capacity));
        let interner = Arc::new(Interner::default());
        let stats = Arc::new(MachineStats::default());
        let reader = Reader {
            arena: arena.shared.clone(),
            index: r,
            ring: ring.clone(),
            interner: interner.clone(),
            stats: stats.clone(),
        };
        (
            Machine {
                arena,
                index: w,
                ring,
                interner,
                next_index: 1,
                next_id: 0,
                free_ids: Vec::new(),
                pending: FxHashMap::default(),
                retiring: Vec::new(),
                label_buf: String::new(),
                stats,
            },
            reader,
        )
    }

    pub fn applied_index(&self) -> u64 {
        self.next_index - 1
    }

    fn current(&self, key: &Key) -> Option<Entry> {
        if let Some(e) = self.pending.get(key) {
            return *e;
        }
        self.index.enter().and_then(|m| m.primary.get(key).copied())
    }

    fn alloc_id(&mut self) -> u32 {
        self.free_ids.pop().unwrap_or_else(|| {
            let id = self.next_id;
            self.next_id += 1;
            id
        })
    }

    /// Apply one batch. Returns the new resourceVersion per operation.
    pub fn apply(&mut self, ops: &[Op]) -> Vec<Result<u64, ApplyError>> {
        let t0 = Instant::now();
        self.arena.drain_retired();
        let guard = crossbeam_epoch::pin();
        let mut results = Vec::with_capacity(ops.len());
        self.pending.clear();
        for op in ops {
            let r = match op {
                Op::Put {
                    key,
                    expected_rv,
                    bytes,
                } => self.put(key, *expected_rv, bytes, &guard),
                Op::Delete { key, expected_rv } => self.delete(key, *expected_rv, &guard),
            };
            if r.is_err() {
                self.stats.conflicts.fetch_add(1, Relaxed);
            }
            results.push(r);
        }
        let published = self.next_index - 1;
        self.index.append(IndexOp::Published(published));
        let tf = Instant::now();
        self.index.publish();
        let flip = tf.elapsed().as_nanos() as u64;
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
        self.stats.last_flip_ns.store(flip, Relaxed);
        self.stats.flip_ns_total.fetch_add(flip, Relaxed);
        self.stats
            .apply_ns_total
            .fetch_add(t0.elapsed().as_nanos() as u64, Relaxed);
        self.stats.batches.fetch_add(1, Relaxed);
        self.stats.applied.fetch_add(ops.len() as u64, Relaxed);
        results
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

    fn put(
        &mut self,
        key: &Key,
        expected: Option<u64>,
        bytes: &Bytes,
        _guard: &crossbeam_epoch::Guard,
    ) -> Result<u64, ApplyError> {
        let t0 = Instant::now();
        let cur = self.current(key);
        Self::check(cur, expected)?;
        let t1 = Instant::now();
        let p = partial::decode(layout_of(key.kind), bytes).map_err(|e| ApplyError::Decode(e.0))?;
        let mut buf = std::mem::take(&mut self.label_buf);
        let new = derive(&self.interner, &p, &mut buf);
        self.label_buf = buf;
        let t2 = Instant::now();
        let rv = self.next_index;
        self.next_index += 1;
        let (offset, seq) = self.arena.put(key.kind, rv, bytes);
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
        self.pending.insert(key.clone(), Some(entry));
        self.index.append(IndexOp::Upsert {
            key: key.clone(),
            entry,
            new,
        });
        let t5 = Instant::now();
        self.ring.append(Record {
            index: rv,
            offset,
            seq,
            prev_rv: cur.map(|e| e.rv).unwrap_or(0),
            ns_id: self.interner.intern(&key.ns),
            name_id: self.interner.intern(&key.name),
            kind: key.kind,
            op: OP_PUT,
            ..Default::default()
        });
        if let Some(old) = cur {
            self.retiring.push(old.offset);
        }
        let t6 = Instant::now();
        let s = &self.stats;
        s.lookup_ns.fetch_add((t1 - t0).as_nanos() as u64, Relaxed);
        s.decode_ns.fetch_add((t2 - t1).as_nanos() as u64, Relaxed);
        s.arena_ns.fetch_add((t3 - t2).as_nanos() as u64, Relaxed);
        s.derive_old_ns
            .fetch_add((t4 - t3).as_nanos() as u64, Relaxed);
        s.index_ns.fetch_add((t5 - t4).as_nanos() as u64, Relaxed);
        s.ring_ns.fetch_add((t6 - t5).as_nanos() as u64, Relaxed);
        Ok(rv)
    }

    fn delete(
        &mut self,
        key: &Key,
        expected: Option<u64>,
        _guard: &crossbeam_epoch::Guard,
    ) -> Result<u64, ApplyError> {
        let cur = self.current(key).ok_or(ApplyError::NotFound)?;
        Self::check(Some(cur), expected)?;
        let rv = self.next_index;
        self.next_index += 1;
        self.pending.insert(key.clone(), None);
        self.index.append(IndexOp::Remove {
            key: key.clone(),
            id: cur.id,
        });
        self.free_ids.push(cur.id);
        self.ring.append(Record {
            index: rv,
            offset: cur.offset,
            seq: cur.seq,
            prev_rv: cur.rv,
            ns_id: self.interner.intern(&key.ns),
            name_id: self.interner.intern(&key.name),
            kind: key.kind,
            op: OP_DELETE,
            ..Default::default()
        });
        self.retiring.push(cur.offset);
        Ok(rv)
    }

    pub fn arena(&self) -> &ArenaWriter {
        &self.arena
    }
}

impl Reader {
    /// Run `f` on the object's bytes and version, under an epoch pin so the
    /// slot cannot be recycled meanwhile. No copy.
    pub fn get<R>(&self, key: &Key, f: impl FnOnce(&[u8], u64) -> R) -> Option<R> {
        let _g = crossbeam_epoch::pin();
        let entry = {
            let m = self.index.enter()?;
            m.primary.get(key).copied()?
        };
        Some(self.arena.with_bytes(entry.offset, |b| f(b, entry.rv)))
    }

    pub fn rv(&self, key: &Key) -> Option<u64> {
        self.index.enter()?.primary.get(key).map(|e| e.rv)
    }

    /// Published log index.
    pub fn index(&self) -> u64 {
        self.index.enter().map(|m| m.index).unwrap_or(0)
    }

    pub fn len(&self) -> usize {
        self.index.enter().map(|m| m.primary.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Dense ids of pods bound to `node`.
    pub fn pods_on_node(&self, node: &str) -> Vec<u32> {
        let Some(id) = self.interner.lookup(node) else {
            return Vec::new();
        };
        self.index
            .enter()
            .and_then(|m| m.by_node.get(&id).map(|b| b.iter().collect()))
            .unwrap_or_default()
    }

    pub fn count_label(&self, kv: &str) -> u64 {
        let Some(id) = self.interner.lookup(kv) else {
            return 0;
        };
        self.index
            .enter()
            .and_then(|m| m.labels.get(&id).map(|b| b.len()))
            .unwrap_or(0)
    }

    /// Visit every object's bytes; holds the read side for the duration.
    pub fn scan(&self, mut f: impl FnMut(&Key, &[u8], u64)) -> usize {
        let _g = crossbeam_epoch::pin();
        let Some(m) = self.index.enter() else {
            return 0;
        };
        for (k, e) in m.primary.iter() {
            self.arena.with_bytes(e.offset, |b| f(k, b, e.rv));
        }
        m.primary.len()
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

    #[test]
    fn put_cas_delete_and_indexes() {
        let (mut m, r) = Machine::new(MachineOpts {
            arena: ArenaOpts {
                chunk_size: 1 << 20,
                max_chunks: 8,
                hugepages: false,
            },
            ring_capacity: 16,
        });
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
        // The ring has one record per op, including the conflict-free ones only.
        let mut recs = Vec::new();
        assert_eq!(r.ring.read(0, 100, &mut recs), Ok(5));
        assert_eq!(recs.iter().filter(|x| x.op == OP_DELETE).count(), 1);
        assert_eq!(r.interner.resolve(recs[0].name_id).as_deref(), Some("a"));
        // Retired slots come back after the epoch advances.
        for _ in 0..3 {
            m.apply(&[]);
        }
        assert!(m.arena().free_list_len() >= 1);
    }
}
