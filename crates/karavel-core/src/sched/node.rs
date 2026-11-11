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
    /// No `Ready=True` condition. Upstream's scheduler still places onto
    /// such nodes unless they carry the not-ready taint, which the node
    /// lifecycle controller adds; `FLAG_NOT_READY` is honoured by the
    /// filter as a conservative stand-in until that controller exists.
    pub not_ready: bool,
}

pub const FLAG_UNSCHEDULABLE: u8 = 1;
pub const FLAG_NOT_READY: u8 = 2;
pub const FLAG_REMOVED: u8 = 4;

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
    by_name: rustc_hash::FxHashMap<String, u32>,
    slots: Vec<Slot>,
    /// Label keys, in registration order; `topologies[key_id]` is the index.
    pub topology_keys: Interner<String>,
    topologies: Vec<Topology>,
    node_labels: Vec<Vec<u32>>,
    pub taint_sets: Interner<Vec<Taint>>,
    pub label_kv: Interner<(String, String)>,
    label_index: Vec<RoaringBitmap>,
    /// Slots whose node was removed; reused by the next `add`.
    removed: Vec<u32>,
}

impl Default for NodeTable {
    fn default() -> Self {
        Self::new()
    }
}

impl NodeTable {
    pub fn new() -> Self {
        NodeTable {
            names: Vec::new(),
            by_name: Default::default(),
            slots: Vec::new(),
            node_labels: Vec::new(),
            taint_sets: Interner::new(),
            label_kv: Interner::new(),
            label_index: Vec::new(),
            topology_keys: Interner::new(),
            topologies: Vec::new(),
            removed: Vec::new(),
        }
    }

    pub fn build(specs: Vec<NodeSpec>) -> Self {
        let mut t = Self::new();
        for spec in specs {
            t.add(spec);
        }
        t
    }

    pub fn topology(&self, key: u32) -> &Topology {
        &self.topologies[key as usize]
    }

    pub fn topology_key(&self, name: &str) -> Option<u32> {
        self.topology_keys.lookup(&name.to_string())
    }

    pub fn slot_of(&self, name: &str) -> Option<u32> {
        self.by_name.get(name).copied()
    }

    /// Slots that currently hold a node (removed slots are skipped by the
    /// filter through `FLAG_REMOVED`).
    pub fn live(&self) -> usize {
        self.names.len() - self.removed.len()
    }

    fn taint_set_of(&mut self, mut taints: Vec<Taint>) -> u16 {
        taints.sort_by(|a, b| (&a.key, &a.value).cmp(&(&b.key, &b.value)));
        let id = self.taint_sets.intern(taints);
        assert!(id <= u16::MAX as u32, "more than 65535 distinct taint sets");
        id as u16
    }

    fn flags_of(spec: &NodeSpec) -> u8 {
        let mut f = 0;
        if spec.unschedulable {
            f |= FLAG_UNSCHEDULABLE;
        }
        if spec.not_ready {
            f |= FLAG_NOT_READY;
        }
        f
    }

    /// Add a node, or replace the one with the same name. Returns its slot.
    /// Single writer: the applier (or the live scheduler's intake), between
    /// scheduling runs.
    pub fn add(&mut self, spec: NodeSpec) -> u32 {
        if let Some(&slot) = self.by_name.get(&spec.name) {
            self.update(slot, spec);
            return slot;
        }
        let taint_set = self.taint_set_of(spec.taints.clone());
        let a = spec.allocatable;
        let cpu = a.cpu_milli.clamp(0, u32::MAX as i64) as u32;
        let mem = kib_ceil(a.mem_bytes);
        let pods = a.pods.clamp(0, u16::MAX as i64) as u16;
        let flags = Self::flags_of(&spec);
        let slot = match self.removed.pop() {
            Some(slot) => {
                let s = &mut self.slots[slot as usize];
                *s.free_cpu.get_mut() = cpu;
                *s.free_mem_kib.get_mut() = mem;
                *s.free_pods.get_mut() = pods;
                *s.flags.get_mut() = flags;
                *s.taint_set.get_mut() = taint_set;
                s.alloc_pods = pods;
                s.alloc_cpu = cpu;
                s.alloc_mem_kib = mem;
                self.names[slot as usize] = spec.name.clone();
                slot
            }
            None => {
                let slot = self.names.len() as u32;
                self.names.push(spec.name.clone());
                self.slots.push(Slot {
                    free_cpu: AtomicU32::new(cpu),
                    free_mem_kib: AtomicU32::new(mem),
                    free_pods: AtomicU16::new(pods),
                    flags: AtomicU8::new(flags),
                    _pad: 0,
                    taint_set: AtomicU16::new(taint_set),
                    alloc_pods: pods,
                    alloc_cpu: cpu,
                    alloc_mem_kib: mem,
                });
                self.node_labels.push(Vec::new());
                for t in &mut self.topologies {
                    t.domain_of.push(super::spread::NO_DOMAIN);
                }
                slot
            }
        };
        self.by_name.insert(spec.name, slot);
        self.set_labels(slot, spec.labels);
        slot
    }

    fn set_labels(&mut self, slot: u32, labels: Vec<(String, String)>) {
        let old = std::mem::take(&mut self.node_labels[slot as usize]);
        for kv in old {
            self.label_index[kv as usize].remove(slot);
            let (k, _) = self.label_kv.get(kv);
            if let Some(key) = self.topology_keys.lookup(k) {
                self.topologies[key as usize].domain_of[slot as usize] = super::spread::NO_DOMAIN;
            }
        }
        let mut ids = Vec::with_capacity(labels.len());
        for (k, v) in labels {
            let id = self.label_kv.intern((k.clone(), v.clone()));
            if id as usize >= self.label_index.len() {
                self.label_index
                    .resize_with(id as usize + 1, RoaringBitmap::new);
            }
            self.label_index[id as usize].insert(slot);
            ids.push(id);
            // Every label key is a potential topology key.
            let key = self.topology_keys.intern(k);
            if key as usize >= self.topologies.len() {
                self.topologies.push(Topology {
                    key,
                    domain_of: vec![super::spread::NO_DOMAIN; self.names.len()],
                    domains: 0,
                    values: Interner::new(),
                });
            }
            let t = &mut self.topologies[key as usize];
            let d = t.values.intern(v);
            t.domain_of[slot as usize] = d;
            t.domains = t.values.len() as u32;
        }
        ids.sort_unstable();
        self.node_labels[slot as usize] = ids;
    }

    /// Replace a node's spec in place. Free resources move by the change in
    /// allocatable (a shrink below what is already reserved leaves the node
    /// overcommitted exactly as upstream's kubelet-reported shrink would,
    /// and the filter stops placing until pods leave).
    pub fn update(&mut self, slot: u32, spec: NodeSpec) {
        let taint_set = self.taint_set_of(spec.taints.clone());
        let flags = Self::flags_of(&spec);
        let a = spec.allocatable;
        let cpu = a.cpu_milli.clamp(0, u32::MAX as i64) as u32;
        let mem = kib_ceil(a.mem_bytes);
        let pods = a.pods.clamp(0, u16::MAX as i64) as u16;
        let s = &self.slots[slot as usize];
        let used_cpu = s.alloc_cpu - s.free_cpu.load(Relaxed).min(s.alloc_cpu);
        let used_mem = s.alloc_mem_kib - s.free_mem_kib.load(Relaxed).min(s.alloc_mem_kib);
        let used_pods = s.alloc_pods - s.free_pods.load(Relaxed).min(s.alloc_pods);
        let s = &mut self.slots[slot as usize];
        s.alloc_cpu = cpu;
        s.alloc_mem_kib = mem;
        s.alloc_pods = pods;
        s.free_cpu.store(cpu.saturating_sub(used_cpu), Relaxed);
        s.free_mem_kib.store(mem.saturating_sub(used_mem), Relaxed);
        s.free_pods.store(pods.saturating_sub(used_pods), Relaxed);
        s.flags.store(flags, Relaxed);
        s.taint_set.store(taint_set, Relaxed);
        if self.names[slot as usize] != spec.name {
            self.by_name.remove(&self.names[slot as usize]);
            self.names[slot as usize] = spec.name.clone();
            self.by_name.insert(spec.name, slot);
        }
        self.set_labels(slot, spec.labels);
    }

    /// Remove a node. Its slot is skipped by the filter and reused later.
    pub fn remove(&mut self, slot: u32) {
        let name = std::mem::take(&mut self.names[slot as usize]);
        self.by_name.remove(&name);
        self.set_labels(slot, Vec::new());
        let s = &mut self.slots[slot as usize];
        s.flags.store(FLAG_REMOVED, Relaxed);
        s.free_cpu.store(0, Relaxed);
        s.free_mem_kib.store(0, Relaxed);
        s.free_pods.store(0, Relaxed);
        s.alloc_cpu = 0;
        s.alloc_mem_kib = 0;
        s.alloc_pods = 0;
        self.removed.push(slot);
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

    /// Every node in the table (removed slots excluded).
    pub fn live_slots(&self) -> RoaringBitmap {
        self.by_name.values().copied().collect()
    }

    /// The values label `key` takes on the nodes that carry it, each
    /// with the nodes carrying it: what a selector operator other than
    /// `In` is evaluated over (`Exists`, `Gt`, `Lt`, and the complements).
    pub fn label_values(&self, key: &str) -> Vec<(&str, &RoaringBitmap)> {
        let Some(k) = self.topology_keys.lookup(&key.to_string()) else {
            return Vec::new();
        };
        self.topologies[k as usize]
            .values
            .iter()
            .filter_map(|(_, v)| {
                let kv = self.label_kv.lookup(&(key.to_string(), v.clone()))?;
                let nodes = self.label_index.get(kv as usize)?;
                (!nodes.is_empty()).then_some((v.as_str(), nodes))
            })
            .collect()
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

    /// Record a binding made outside this scheduler even if it overcommits
    /// the node (columns saturate at zero; the filter then sees the node as
    /// full, which is what upstream's cache does with such a pod too).
    pub fn force_reserve(&self, slot: u32, req: &Resources) {
        let s = &self.slots[slot as usize];
        let _ = s.free_cpu.try_update(Relaxed, Relaxed, |f| {
            Some(f.saturating_sub(req.cpu_milli.max(0) as u32))
        });
        let _ = s.free_mem_kib.try_update(Relaxed, Relaxed, |f| {
            Some(f.saturating_sub(kib_ceil(req.mem_bytes)))
        });
        let _ = s.free_pods.try_update(Relaxed, Relaxed, |f| {
            Some(f.saturating_sub(req.pods.max(0) as u16))
        });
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
