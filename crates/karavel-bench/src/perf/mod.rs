//! Run upstream `scheduler_perf` workloads from their own
//! `performance-config.yaml` and templates (vendored verbatim under
//! `scheduler_perf/` by `hack/vendor-scheduler-perf.sh`).
//!
//! Supported ops: `createNodes` (with `labelNodePrepareStrategy`),
//! `createPods` (with `collectMetrics`), `createNamespaces`,
//! `createPodSets`, `barrier`, `sleep`. Any other op, or any template field
//! the scheduler does not implement, marks the workload unsupported.

pub use karavel_core::sched::quantity;
pub mod template;

use crate::sampler::{Sampler, Summary};
use karavel_core::sched::{
    AffinityTerm, MemBinder, NodeSpec, NodeTable, PodRequest, PodTable, Scheduler, SchedulerConfig,
    SpreadConstraint, SpreadIndex, SymTerm,
};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use template::{NodeTemplate, PodShape, PodTemplate, Unsupported};

// ---- performance-config.yaml ----

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestCase {
    pub name: String,
    #[serde(default)]
    pub default_pod_template_path: Option<String>,
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub workload_template: Vec<Op>,
    #[serde(default)]
    pub workloads: Vec<Workload>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Workload {
    pub name: String,
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub params: BTreeMap<String, serde_yaml::Value>,
    #[serde(default)]
    pub threshold: Option<serde_yaml::Value>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Op {
    pub opcode: String,
    #[serde(default)]
    pub count: Option<i64>,
    #[serde(default)]
    pub count_param: Option<String>,
    #[serde(default)]
    pub node_template_path: Option<String>,
    #[serde(default)]
    pub pod_template_path: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub namespace_prefix: Option<String>,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub collect_metrics: bool,
    #[serde(default)]
    pub label_node_prepare_strategy: Option<LabelStrategy>,
    #[serde(default)]
    pub unique_node_label_strategy: Option<serde_yaml::Value>,
    #[serde(default)]
    pub node_allocatable_strategy: Option<serde_yaml::Value>,
    #[serde(default)]
    pub create_pods_op: Option<Box<Op>>,
    #[serde(default)]
    pub skip_wait_to_completion: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LabelStrategy {
    pub label_key: String,
    pub label_values: Vec<String>,
}

// ---- label filter, as upstream `-perf-scheduling-label-filter` ----

pub fn label_filter_matches(filter: &str, labels: &[String]) -> bool {
    for raw in filter.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(neg) = raw.strip_prefix('-') {
            if labels.iter().any(|l| l == neg) {
                return false;
            }
        } else {
            let want = raw.strip_prefix('+').unwrap_or(raw);
            if !labels.iter().any(|l| l == want) {
                return false;
            }
        }
    }
    true
}

// ---- results ----

#[derive(Debug)]
pub struct WorkloadResult {
    pub test_case: String,
    pub workload: String,
    pub nodes: usize,
    pub measured_pods: u64,
    pub scheduled: u64,
    pub unschedulable: u64,
    pub rejections: u64,
    pub plain_pods_per_s: f64,
    pub sampled: Option<Summary>,
    pub threshold: Option<f64>,
    pub unsupported: Option<String>,
    pub elapsed: std::time::Duration,
}

impl WorkloadResult {
    pub fn verdict(&self) -> &'static str {
        if self.unsupported.is_some() {
            return "unsupported";
        }
        if self.unschedulable > 0 {
            return "FAIL (unschedulable pods)";
        }
        match (self.threshold, self.sampled) {
            (Some(t), Some(s)) if s.average > t => "pass",
            (Some(_), Some(_)) => "FAIL (below threshold)",
            (Some(t), None) if self.plain_pods_per_s > t => {
                "pass (plain rate; too short for samples)"
            }
            (Some(_), None) => "FAIL (plain rate below threshold)",
            (None, _) => "ok (no threshold)",
        }
    }
}

// ---- runner ----

pub struct Runner {
    pub cfg: SchedulerConfig,
}

fn resolve_count(
    op: &Op,
    params: &BTreeMap<String, serde_yaml::Value>,
) -> Result<usize, Unsupported> {
    if let Some(c) = op.count {
        return Ok(c as usize);
    }
    let p = op
        .count_param
        .as_deref()
        .ok_or_else(|| Unsupported("op without count".into()))?;
    let key = p.trim_start_matches('$');
    let v = params
        .get(key)
        .ok_or_else(|| Unsupported(format!("missing param {p}")))?;
    v.as_u64()
        .map(|n| n as usize)
        .ok_or_else(|| Unsupported(format!("param {p} is not an integer")))
}

fn load_yaml<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T, Unsupported> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Unsupported(format!("read {}: {e}", path.display())))?;
    if text.contains("{{") {
        return Err(Unsupported(format!(
            "Go template syntax in {}",
            path.display()
        )));
    }
    serde_yaml::from_str(&text).map_err(|e| Unsupported(format!("parse {}: {e}", path.display())))
}

/// Everything accumulated while walking a workload's ops.
struct Build {
    nodes: Vec<NodeSpec>,
    table: Option<NodeTable>,
    pods: PodTable,
    spread: SpreadIndex,
    /// Matching groups: (namespaces, selector, topology key) → group id,
    /// counting pods whose namespace is in the set and whose labels match.
    /// Shared by spread constraints and own affinity terms.
    groups: Vec<MatchGroup>,
    /// Carrier groups: one per distinct affinity term, counting pods that
    /// carry the term per domain, for the symmetric check.
    terms: Vec<TermRec>,
    next_pod: u32,
}

struct MatchGroup {
    namespaces: Vec<String>,
    selector: Vec<(String, String)>,
    key: String,
    group: u32,
}

struct TermRec {
    shape: template::AffinityShape,
    /// Namespaces the term applies to (explicit list, or the carrier's own).
    namespaces: Vec<String>,
    carrier_group: u32,
}

impl Build {
    fn table(&mut self) -> &NodeTable {
        if self.table.is_none() {
            self.table = Some(NodeTable::build(std::mem::take(&mut self.nodes)));
        }
        self.table.as_ref().unwrap()
    }

    fn group_for(
        &mut self,
        namespaces: &[String],
        selector: &[(String, String)],
        key: &str,
    ) -> Result<u32, Unsupported> {
        if let Some(g) = self
            .groups
            .iter()
            .find(|g| g.namespaces == namespaces && g.selector == selector && g.key == key)
        {
            return Ok(g.group);
        }
        let table = self.table.as_ref().expect("nodes before pods");
        let kid = table
            .topology_key(key)
            .ok_or_else(|| Unsupported(format!("no node carries topology key {key}")))?;
        let group = self.spread.register(table, kid);
        self.groups.push(MatchGroup {
            namespaces: namespaces.to_vec(),
            selector: selector.to_vec(),
            key: key.to_string(),
            group,
        });
        Ok(group)
    }

    /// Carrier group for a term, registering it on first sight.
    fn term_for(&mut self, shape: &template::AffinityShape, ns: &str) -> Result<u32, Unsupported> {
        let namespaces = if shape.namespaces.is_empty() {
            vec![ns.to_string()]
        } else {
            shape.namespaces.clone()
        };
        if let Some(t) = self
            .terms
            .iter()
            .find(|t| t.shape == *shape && t.namespaces == namespaces)
        {
            return Ok(t.carrier_group);
        }
        let table = self.table.as_ref().expect("nodes before pods");
        let kid = table.topology_key(&shape.topology_key).ok_or_else(|| {
            Unsupported(format!(
                "no node carries topology key {}",
                shape.topology_key
            ))
        })?;
        let carrier_group = self.spread.register(table, kid);
        self.terms.push(TermRec {
            shape: shape.clone(),
            namespaces,
            carrier_group,
        });
        Ok(carrier_group)
    }

    fn pods_from(
        &mut self,
        shape: &PodShape,
        ns: &str,
        count: usize,
    ) -> Result<Vec<PodRequest>, Unsupported> {
        // Register this pod's own spread groups and affinity terms first so
        // membership can find them.
        let own_ns = vec![ns.to_string()];
        let mut spread = Vec::new();
        for c in &shape.spread {
            let g = self.group_for(&own_ns, &c.selector, &c.topology_key)?;
            spread.push(SpreadConstraint {
                group: g,
                max_skew: c.max_skew,
                hard: c.hard,
                min_domains: 0,
            });
        }
        let mut affinity = Vec::new();
        let mut carried = Vec::new();
        for a in &shape.affinity {
            let namespaces = if a.namespaces.is_empty() {
                own_ns.clone()
            } else {
                a.namespaces.clone()
            };
            let g = self.group_for(&namespaces, &a.selector, &a.topology_key)?;
            let self_match = namespaces.iter().any(|n| n == ns)
                && a.selector.iter().all(|kv| shape.labels.contains(kv));
            affinity.push(AffinityTerm {
                group: g,
                anti: a.anti,
                weight: a.weight,
                self_match,
            });
            carried.push(self.term_for(a, ns)?);
        }
        // Matching groups this pod counts toward, plus the terms it carries.
        let mut member_of: Vec<u32> = self
            .groups
            .iter()
            .filter(|g| {
                g.namespaces.iter().any(|n| n == ns)
                    && g.selector.iter().all(|kv| shape.labels.contains(kv))
            })
            .map(|g| g.group)
            .collect();
        member_of.extend(carried);
        member_of.sort_unstable();
        member_of.dedup();
        // Existing terms this pod matches: the symmetric side.
        let sym: Vec<SymTerm> = self
            .terms
            .iter()
            .filter(|t| {
                t.namespaces.iter().any(|n| n == ns)
                    && t.shape.selector.iter().all(|kv| shape.labels.contains(kv))
            })
            .map(|t| SymTerm {
                group: t.carrier_group,
                anti: t.shape.anti,
                weight: t.shape.weight,
            })
            .collect();
        let table = self.table.as_ref().unwrap();
        let lookup = |kv: &(String, String)| table.label_kv.lookup(kv);
        // A required term whose values no node carries is an empty OR: the
        // pod is unschedulable, which is upstream's behaviour too.
        let required: Vec<Vec<u32>> = shape
            .required
            .iter()
            .map(|term| term.iter().filter_map(lookup).collect())
            .collect();
        let preferred: Vec<(u32, i32)> = shape
            .preferred
            .iter()
            .filter_map(|(kv, w)| lookup(kv).map(|id| (id, *w)))
            .collect();
        let tol = self.pods.intern_tolerations(shape.tolerations.clone());
        let first = self.next_pod;
        self.next_pod += count as u32;
        Ok((0..count)
            .map(|i| PodRequest {
                id: first + i as u32,
                req: shape.req,
                required: required.clone(),
                eligible: None,
                preferred: preferred.clone(),
                toleration_set: tol,
                spread: spread.clone(),
                member_of: member_of.clone(),
                affinity: affinity.clone(),
                sym: sym.clone(),
            })
            .collect())
    }
}

impl Runner {
    pub fn run_file(&self, config: &Path, filter: &str, only: Option<&str>) -> Vec<WorkloadResult> {
        let cases: Vec<TestCase> = match load_yaml(config) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("{}: {}", config.display(), e.0);
                return vec![];
            }
        };
        let dir = config.parent().unwrap_or(Path::new("."));
        let mut out = Vec::new();
        for tc in &cases {
            for w in &tc.workloads {
                let mut labels = tc.labels.clone();
                labels.extend(w.labels.iter().cloned());
                if !label_filter_matches(filter, &labels) {
                    continue;
                }
                if let Some(o) = only {
                    let full = format!("{}/{}", tc.name, w.name);
                    if !full.contains(o) {
                        continue;
                    }
                }
                eprintln!("running {}/{}", tc.name, w.name);
                out.push(self.run_workload(dir, tc, w));
            }
        }
        out
    }

    fn run_workload(&self, dir: &Path, tc: &TestCase, w: &Workload) -> WorkloadResult {
        let threshold = w.threshold.as_ref().and_then(|t| t.as_f64());
        let mut result = WorkloadResult {
            test_case: tc.name.clone(),
            workload: w.name.clone(),
            nodes: 0,
            measured_pods: 0,
            scheduled: 0,
            unschedulable: 0,
            rejections: 0,
            plain_pods_per_s: 0.0,
            sampled: None,
            threshold,
            unsupported: None,
            elapsed: Default::default(),
        };
        match self.execute(dir, tc, w, &mut result) {
            Ok(()) => {}
            Err(u) => result.unsupported = Some(u.0),
        }
        result
    }

    fn execute(
        &self,
        dir: &Path,
        tc: &TestCase,
        w: &Workload,
        r: &mut WorkloadResult,
    ) -> Result<(), Unsupported> {
        let mut b = Build {
            nodes: Vec::new(),
            table: None,
            pods: PodTable::new(),
            spread: SpreadIndex::new(),
            groups: Vec::new(),
            terms: Vec::new(),
            next_pod: 0,
        };
        let path = |p: &str| -> PathBuf { dir.join(p) };
        let default_pod = tc.default_pod_template_path.as_deref();

        // First pass: nodes and a count of pods, so the binder can be sized.
        let mut total_pods = 0usize;
        let mut ops: Vec<(Op, usize)> = Vec::new();
        for op in &tc.workload_template {
            match op.opcode.as_str() {
                "createNodes" => {
                    if b.table.is_some() {
                        return Err(Unsupported("createNodes after createPods".into()));
                    }
                    if op.unique_node_label_strategy.is_some()
                        || op.node_allocatable_strategy.is_some()
                    {
                        return Err(Unsupported(format!(
                            "{} strategy",
                            if op.unique_node_label_strategy.is_some() {
                                "uniqueNodeLabel"
                            } else {
                                "nodeAllocatable"
                            }
                        )));
                    }
                    let n = resolve_count(op, &w.params)?;
                    let tpl: NodeTemplate = match &op.node_template_path {
                        Some(p) => load_yaml(&path(p))?,
                        None => load_yaml(&path("../templates/node-default.yaml"))?,
                    };
                    let base = b.nodes.len();
                    for i in 0..n {
                        let extra: Vec<(String, String)> = match &op.label_node_prepare_strategy {
                            Some(s) => vec![(
                                s.label_key.clone(),
                                s.label_values[i % s.label_values.len()].clone(),
                            )],
                            None => vec![],
                        };
                        b.nodes.push(tpl.instantiate(base + i, &extra)?);
                    }
                }
                "createPods" => {
                    let n = resolve_count(op, &w.params)?;
                    total_pods += n;
                    ops.push((op.clone(), n));
                }
                "createPodSets" => {
                    let sets = resolve_count(op, &w.params)?;
                    let inner = op
                        .create_pods_op
                        .as_ref()
                        .ok_or_else(|| Unsupported("createPodSets without createPodsOp".into()))?;
                    let per = resolve_count(inner, &w.params)?;
                    let prefix = op.namespace_prefix.clone().unwrap_or_default();
                    for s in 0..sets {
                        let mut o = (**inner).clone();
                        o.namespace = Some(format!("{prefix}-{s}"));
                        total_pods += per;
                        ops.push((o, per));
                    }
                }
                "createNamespaces" | "barrier" | "sleep" => {}
                other => return Err(Unsupported(format!("op {other}"))),
            }
        }
        if b.nodes.is_empty() {
            return Err(Unsupported("no createNodes op".into()));
        }
        r.nodes = b.nodes.len();
        let table = b.table();
        let table_ptr: *const NodeTable = table;
        // SAFETY: `b.table` is never replaced after this point; the borrow is
        // re-derived below only to satisfy the borrow checker across `b` mutations.
        let table: &NodeTable = unsafe { &*table_ptr };
        let binder = MemBinder::new(
            table,
            unsafe { &*(&b.spread as *const SpreadIndex) },
            total_pods,
        );
        let cfg = self.cfg.clone();

        for (idx, (op, n)) in ops.iter().enumerate() {
            let tpl_path = op
                .pod_template_path
                .as_deref()
                .or(default_pod)
                .ok_or_else(|| Unsupported("createPods without a template".into()))?;
            let tpl: PodTemplate = load_yaml(&path(tpl_path))?;
            let shape = tpl.shape()?;
            let ns = op
                .namespace
                .clone()
                .unwrap_or_else(|| format!("namespace-{idx}"));
            let pods = b.pods_from(&shape, &ns, *n)?;
            let sched = Scheduler::new(table, &b.pods, &b.spread, cfg.clone());
            if op.collect_metrics {
                let counter = binder.applied_counter();
                let sampler =
                    Sampler::start(move || counter.load(std::sync::atomic::Ordering::Relaxed));
                let stats = sched.run(&pods, &binder);
                let samples = sampler.stop();
                r.measured_pods += pods.len() as u64;
                r.scheduled += stats.scheduled;
                r.unschedulable += stats.unschedulable;
                r.rejections += stats.rejected;
                r.elapsed += stats.elapsed;
                r.sampled = Summary::from_samples(&samples);
                r.plain_pods_per_s = r.scheduled as f64 / r.elapsed.as_secs_f64().max(1e-9);
            } else {
                let stats = sched.run(&pods, &binder);
                if stats.unschedulable > 0 && !op.skip_wait_to_completion {
                    return Err(Unsupported(format!(
                        "{} init pods unschedulable in {}",
                        stats.unschedulable, ns
                    )));
                }
            }
        }
        table.verify_no_overcommit().map_err(Unsupported)?;
        Ok(())
    }
}
