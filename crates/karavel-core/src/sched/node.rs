use super::intern::Interner;
use roaring::RoaringBitmap;
use std::sync::atomic::{AtomicI64, AtomicU8, Ordering::Relaxed};

/// The resources the scheduler reasons about. Extended resources come later.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Resources {
    pub cpu_milli: i64,
    pub mem_bytes: i64,
    pub pods: i64,
}

impl Resources {
    pub const fn new(cpu_milli: i64, mem_bytes: i64, pods: i64) -> Self {
        Self {
            cpu_milli,
            mem_bytes,
            pods,
        }
    }

    pub fn fits(&self, free: &Resources) -> bool {
        self.cpu_milli <= free.cpu_milli
            && self.mem_bytes <= free.mem_bytes
            && self.pods <= free.pods
    }

    pub fn add(&self, o: &Resources) -> Resources {
        Resources::new(
            self.cpu_milli + o.cpu_milli,
            self.mem_bytes + o.mem_bytes,
            self.pods + o.pods,
        )
    }

    pub fn sub(&self, o: &Resources) -> Resources {
        Resources::new(
            self.cpu_milli - o.cpu_milli,
            self.mem_bytes - o.mem_bytes,
            self.pods - o.pods,
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Effect {
    NoSchedule,
    PreferNoSchedule,
    NoExecute,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Taint {
    pub key: String,
    pub value: String,
    pub effect: Effect,
}

/// What the applier extracts from a `v1.Node` (ARCHITECTURE.md §4, "the
/// applier extracts index keys itself").
#[derive(Debug, Clone)]
pub struct NodeSpec {
    pub name: String,
    pub allocatable: Resources,
    pub labels: Vec<(String, String)>,
    pub taints: Vec<Taint>,
    pub unschedulable: bool,
}

pub const FLAG_UNSCHEDULABLE: u8 = 1;
pub const FLAG_NOT_READY: u8 = 2;

/// Struct-of-arrays node index. One slot per node; slots are dense `u32`s and
/// are the node's identity everywhere in core.
///
/// Free resources are written only by the applier (`reserve`/`release`) and
/// read relaxed by scheduler threads. Tearing across columns is acceptable
/// because the apply-time check is authoritative.
/// Free resources for one slot, kept together so a filter touches one cache
/// line per node rather than three.
#[repr(C)]
pub struct FreeCols {
    cpu: AtomicI64,
    mem: AtomicI64,
    pods: AtomicI64,
}

pub struct NodeTable {
    names: Vec<String>,
    alloc: Vec<Resources>,
    free: Vec<FreeCols>,
    flags: Vec<AtomicU8>,
    taint_set: Vec<u32>,
    node_labels: Vec<Vec<u32>>,
    pub taint_sets: Interner<Vec<Taint>>,
    pub label_kv: Interner<(String, String)>,
    label_index: Vec<RoaringBitmap>,
}

impl NodeTable {
    pub fn build(specs: Vec<NodeSpec>) -> Self {
        let n = specs.len();
        let mut t = NodeTable {
            names: Vec::with_capacity(n),
            alloc: Vec::with_capacity(n),
            free: Vec::with_capacity(n),
            flags: Vec::with_capacity(n),
            taint_set: Vec::with_capacity(n),
            node_labels: Vec::with_capacity(n),
            taint_sets: Interner::new(),
            label_kv: Interner::new(),
            label_index: Vec::new(),
        };
        for spec in specs {
            t.push(spec);
        }
        t
    }

    fn push(&mut self, spec: NodeSpec) -> u32 {
        let slot = self.names.len() as u32;
        self.names.push(spec.name);
        self.alloc.push(spec.allocatable);
        self.free.push(FreeCols {
            cpu: AtomicI64::new(spec.allocatable.cpu_milli),
            mem: AtomicI64::new(spec.allocatable.mem_bytes),
            pods: AtomicI64::new(spec.allocatable.pods),
        });
        self.flags.push(AtomicU8::new(if spec.unschedulable {
            FLAG_UNSCHEDULABLE
        } else {
            0
        }));
        let mut taints = spec.taints;
        taints.sort_by(|a, b| (&a.key, &a.value).cmp(&(&b.key, &b.value)));
        self.taint_set.push(self.taint_sets.intern(taints));
        let mut ids = Vec::with_capacity(spec.labels.len());
        for kv in spec.labels {
            let id = self.label_kv.intern(kv);
            if id as usize >= self.label_index.len() {
                self.label_index
                    .resize_with(id as usize + 1, RoaringBitmap::new);
            }
            self.label_index[id as usize].insert(slot);
            ids.push(id);
        }
        ids.sort_unstable();
        self.node_labels.push(ids);
        slot
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.names.len()
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    pub fn name(&self, slot: u32) -> &str {
        &self.names[slot as usize]
    }

    #[inline]
    pub fn allocatable(&self, slot: u32) -> Resources {
        self.alloc[slot as usize]
    }

    #[inline]
    pub fn free(&self, slot: u32) -> Resources {
        let f = &self.free[slot as usize];
        Resources::new(
            f.cpu.load(Relaxed),
            f.mem.load(Relaxed),
            f.pods.load(Relaxed),
        )
    }

    #[inline]
    pub fn flags(&self, slot: u32) -> u8 {
        self.flags[slot as usize].load(Relaxed)
    }

    #[inline]
    pub fn taint_set_id(&self, slot: u32) -> u32 {
        self.taint_set[slot as usize]
    }

    #[inline]
    pub fn labels(&self, slot: u32) -> &[u32] {
        &self.node_labels[slot as usize]
    }

    /// Nodes carrying `key=value`, or an empty bitmap if no node does.
    pub fn nodes_with_label(&self, kv_id: u32) -> Option<&RoaringBitmap> {
        self.label_index.get(kv_id as usize)
    }

    /// Applier only. Checks and subtracts; never leaves a column negative.
    pub fn reserve(&self, slot: u32, req: &Resources) -> bool {
        if !req.fits(&self.free(slot)) || self.flags(slot) != 0 {
            return false;
        }
        let f = &self.free[slot as usize];
        f.cpu.fetch_sub(req.cpu_milli, Relaxed);
        f.mem.fetch_sub(req.mem_bytes, Relaxed);
        f.pods.fetch_sub(req.pods, Relaxed);
        true
    }

    /// Applier only.
    pub fn release(&self, slot: u32, req: &Resources) {
        let f = &self.free[slot as usize];
        f.cpu.fetch_add(req.cpu_milli, Relaxed);
        f.mem.fetch_add(req.mem_bytes, Relaxed);
        f.pods.fetch_add(req.pods, Relaxed);
    }

    pub fn set_flags(&self, slot: u32, flags: u8) {
        self.flags[slot as usize].store(flags, Relaxed);
    }

    /// Debug check that no node is overcommitted.
    pub fn verify_no_overcommit(&self) -> Result<(), String> {
        for slot in 0..self.len() as u32 {
            let f = self.free(slot);
            if f.cpu_milli < 0 || f.mem_bytes < 0 || f.pods < 0 {
                return Err(format!(
                    "node {} overcommitted: free {:?}",
                    self.name(slot),
                    f
                ));
            }
        }
        Ok(())
    }
}
