use super::intern::Interner;
use roaring::RoaringBitmap;
use std::sync::atomic::{AtomicU16, AtomicU32, AtomicU8, Ordering::Relaxed};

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
/// Everything filter and score touch for one node, in 32 bytes: two nodes
/// per cache line. At 1M nodes a pod visiting 50k candidates streams ~1.6 MB
/// instead of ~12 MB with one array per column (docs/phase0, finding 3).
///
/// Units: cpu in millicores (u32), memory in KiB (u32, max 4 TiB), pods u16.
/// Requests are rounded up to KiB at the table boundary.
#[repr(C, align(32))]
pub struct Slot {
    free_cpu: AtomicU32,
    free_mem_kib: AtomicU32,
    free_pods: AtomicU16,
    flags: AtomicU8,
    _pad: u8,
    taint_set: AtomicU16,
    alloc_pods: u16,
    alloc_cpu: u32,
    alloc_mem_kib: u32,
}

const _: () = assert!(std::mem::size_of::<Slot>() == 32);

#[inline]
fn kib_ceil(bytes: i64) -> u32 {
    ((bytes.max(0) + 1023) / 1024).min(u32::MAX as i64) as u32
}

/// Per topology key: which domain (interned label value) each node is in.
pub struct Topology {
    pub key: u32,
    pub domain_of: Vec<u32>,
    pub domains: u32,
    pub values: Interner<String>,
}

pub struct NodeTable {
    names: Vec<String>,
    slots: Vec<Slot>,
    /// Label keys, in registration order; `topologies[key_id]` is the index.
    pub topology_keys: Interner<String>,
    topologies: Vec<Topology>,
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
            slots: Vec::with_capacity(n),
            node_labels: Vec::with_capacity(n),
            taint_sets: Interner::new(),
            label_kv: Interner::new(),
            label_index: Vec::new(),
            topology_keys: Interner::new(),
            topologies: Vec::new(),
        };
        for spec in specs {
            t.push(spec);
        }
        t.build_topologies();
        t
    }

    /// Every label key is a potential topology key; build the domain column
    /// for each. Cost is one pass over labels.
    fn build_topologies(&mut self) {
        let n = self.names.len();
        for slot in 0..n {
            for &kv in &self.node_labels[slot] {
                let (k, v) = self.label_kv.get(kv).clone();
                let key = self.topology_keys.intern(k);
                if key as usize >= self.topologies.len() {
                    self.topologies.push(Topology {
                        key,
                        domain_of: vec![super::spread::NO_DOMAIN; n],
                        domains: 0,
                        values: Interner::new(),
                    });
                }
                let t = &mut self.topologies[key as usize];
                let d = t.values.intern(v);
                t.domain_of[slot] = d;
                t.domains = t.values.len() as u32;
            }
        }
    }

    pub fn topology(&self, key: u32) -> &Topology {
        &self.topologies[key as usize]
    }

    pub fn topology_key(&self, name: &str) -> Option<u32> {
        self.topology_keys.lookup(&name.to_string())
    }

    fn push(&mut self, spec: NodeSpec) -> u32 {
        let slot = self.names.len() as u32;
        self.names.push(spec.name);
        let mut taints = spec.taints;
        taints.sort_by(|a, b| (&a.key, &a.value).cmp(&(&b.key, &b.value)));
        let taint_set = self.taint_sets.intern(taints);
        assert!(
            taint_set <= u16::MAX as u32,
            "more than 65535 distinct taint sets"
        );
        let a = spec.allocatable;
        let cpu = a.cpu_milli.clamp(0, u32::MAX as i64) as u32;
        let mem = kib_ceil(a.mem_bytes);
        let pods = a.pods.clamp(0, u16::MAX as i64) as u16;
        self.slots.push(Slot {
            free_cpu: AtomicU32::new(cpu),
            free_mem_kib: AtomicU32::new(mem),
            free_pods: AtomicU16::new(pods),
            flags: AtomicU8::new(if spec.unschedulable {
                FLAG_UNSCHEDULABLE
            } else {
                0
            }),
            _pad: 0,
            taint_set: AtomicU16::new(taint_set as u16),
            alloc_pods: pods,
            alloc_cpu: cpu,
            alloc_mem_kib: mem,
        });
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
        let s = &self.slots[slot as usize];
        Resources::new(
            s.alloc_cpu as i64,
            s.alloc_mem_kib as i64 * 1024,
            s.alloc_pods as i64,
        )
    }

    #[inline]
    pub fn free(&self, slot: u32) -> Resources {
        let s = &self.slots[slot as usize];
        Resources::new(
            s.free_cpu.load(Relaxed) as i64,
            s.free_mem_kib.load(Relaxed) as i64 * 1024,
            s.free_pods.load(Relaxed) as i64,
        )
    }

    #[inline]
    pub fn flags(&self, slot: u32) -> u8 {
        self.slots[slot as usize].flags.load(Relaxed)
    }

    #[inline]
    pub fn taint_set_id(&self, slot: u32) -> u32 {
        self.slots[slot as usize].taint_set.load(Relaxed) as u32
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
    /// Memory is rounded up to KiB, matching what the filter compared against.
    pub fn reserve(&self, slot: u32, req: &Resources) -> bool {
        let s = &self.slots[slot as usize];
        if s.flags.load(Relaxed) != 0 {
            return false;
        }
        let (cpu, mem, pods) = (
            req.cpu_milli.max(0) as u32,
            kib_ceil(req.mem_bytes),
            req.pods.max(0) as u16,
        );
        if cpu > s.free_cpu.load(Relaxed)
            || mem > s.free_mem_kib.load(Relaxed)
            || pods > s.free_pods.load(Relaxed)
        {
            return false;
        }
        s.free_cpu.fetch_sub(cpu, Relaxed);
        s.free_mem_kib.fetch_sub(mem, Relaxed);
        s.free_pods.fetch_sub(pods, Relaxed);
        true
    }

    /// Applier only.
    pub fn release(&self, slot: u32, req: &Resources) {
        let s = &self.slots[slot as usize];
        s.free_cpu.fetch_add(req.cpu_milli.max(0) as u32, Relaxed);
        s.free_mem_kib.fetch_add(kib_ceil(req.mem_bytes), Relaxed);
        s.free_pods.fetch_add(req.pods.max(0) as u16, Relaxed);
    }

    pub fn set_flags(&self, slot: u32, flags: u8) {
        self.slots[slot as usize].flags.store(flags, Relaxed);
    }

    /// Debug check: free never exceeds allocatable. The columns are unsigned,
    /// so an overcommit would show up as a wrap past allocatable.
    pub fn verify_no_overcommit(&self) -> Result<(), String> {
        for (i, s) in self.slots.iter().enumerate() {
            if s.free_cpu.load(Relaxed) > s.alloc_cpu
                || s.free_mem_kib.load(Relaxed) > s.alloc_mem_kib
                || s.free_pods.load(Relaxed) > s.alloc_pods
            {
                return Err(format!(
                    "node {} free exceeds allocatable (wrapped)",
                    self.names[i]
                ));
            }
        }
        Ok(())
    }
}
