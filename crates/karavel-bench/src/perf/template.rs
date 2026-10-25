//! The subset of `v1.Node` and `v1.Pod` that scheduler_perf templates use,
//! read from their YAML verbatim, and the translation into scheduler types.
//! Anything the scheduler does not support yet is reported as
//! [`Unsupported`] rather than silently ignored.

use super::quantity;
use karavel_core::sched::{Effect, NodeSpec, Resources, Taint, Toleration};
use serde::Deserialize;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsupported(pub String);

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Metadata {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub generate_name: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub finalizers: Vec<String>,
}

// ---- Node ----

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeTemplate {
    #[serde(default)]
    pub metadata: Metadata,
    #[serde(default)]
    pub spec: NodeSpecYaml,
    #[serde(default)]
    pub status: NodeStatusYaml,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeSpecYaml {
    #[serde(default)]
    pub taints: Vec<TaintYaml>,
    #[serde(default)]
    pub unschedulable: bool,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaintYaml {
    pub key: String,
    #[serde(default)]
    pub value: String,
    pub effect: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeStatusYaml {
    #[serde(default)]
    pub capacity: BTreeMap<String, String>,
    #[serde(default)]
    pub allocatable: BTreeMap<String, String>,
}

fn effect(s: &str) -> Result<Effect, Unsupported> {
    match s {
        "NoSchedule" => Ok(Effect::NoSchedule),
        "PreferNoSchedule" => Ok(Effect::PreferNoSchedule),
        "NoExecute" => Ok(Effect::NoExecute),
        other => Err(Unsupported(format!("taint effect {other}"))),
    }
}

impl NodeTemplate {
    /// Instantiate node `index` of a `createNodes` op. Upstream names nodes
    /// `generateName + random`; we use the index. Every node gets
    /// `kubernetes.io/hostname = name`, as upstream's node preparer does.
    pub fn instantiate(
        &self,
        index: usize,
        extra_labels: &[(String, String)],
    ) -> Result<NodeSpec, Unsupported> {
        let name = match (&self.metadata.name, &self.metadata.generate_name) {
            (Some(n), _) => n.clone(),
            (None, Some(g)) => format!("{g}{index}"),
            (None, None) => format!("node-{index}"),
        };
        let res = if self.status.allocatable.is_empty() {
            &self.status.capacity
        } else {
            &self.status.allocatable
        };
        let get = |k: &str| res.get(k).map(String::as_str);
        let cpu = get("cpu").and_then(quantity::cpu_milli).unwrap_or(0);
        let mem = get("memory").and_then(quantity::bytes).unwrap_or(0);
        let pods = get("pods").and_then(quantity::count).unwrap_or(0);
        for k in res.keys() {
            if !matches!(k.as_str(), "cpu" | "memory" | "pods" | "ephemeral-storage") {
                return Err(Unsupported(format!("node resource {k}")));
            }
        }
        let mut labels: Vec<(String, String)> = self
            .metadata
            .labels
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        labels.extend(extra_labels.iter().cloned());
        if !labels.iter().any(|(k, _)| k == "kubernetes.io/hostname") {
            labels.push(("kubernetes.io/hostname".into(), name.clone()));
        }
        let taints = self
            .spec
            .taints
            .iter()
            .map(|t| {
                Ok(Taint {
                    key: t.key.clone(),
                    value: t.value.clone(),
                    effect: effect(&t.effect)?,
                })
            })
            .collect::<Result<Vec<_>, Unsupported>>()?;
        Ok(NodeSpec {
            name,
            allocatable: Resources::new(cpu, mem, pods),
            labels,
            taints,
            unschedulable: self.spec.unschedulable,
            not_ready: false,
        })
    }
}

// ---- Pod ----

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodTemplate {
    #[serde(default)]
    pub metadata: Metadata,
    #[serde(default)]
    pub spec: PodSpecYaml,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodSpecYaml {
    #[serde(default)]
    pub containers: Vec<ContainerYaml>,
    #[serde(default)]
    pub init_containers: Vec<ContainerYaml>,
    #[serde(default)]
    pub node_selector: BTreeMap<String, String>,
    #[serde(default)]
    pub affinity: Option<AffinityYaml>,
    #[serde(default)]
    pub tolerations: Vec<TolerationYaml>,
    #[serde(default)]
    pub topology_spread_constraints: Vec<SpreadYaml>,
    #[serde(default)]
    pub priority: Option<i32>,
    #[serde(default)]
    pub scheduling_gates: Vec<serde_yaml::Value>,
    #[serde(default)]
    pub volumes: Vec<serde_yaml::Value>,
    #[serde(default)]
    pub node_name: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContainerYaml {
    #[serde(default)]
    pub resources: ResourcesYaml,
    #[serde(default)]
    pub ports: Vec<PortYaml>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PortYaml {
    #[serde(default)]
    pub host_port: Option<i32>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourcesYaml {
    #[serde(default)]
    pub requests: BTreeMap<String, String>,
    #[serde(default)]
    pub limits: BTreeMap<String, String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AffinityYaml {
    #[serde(default)]
    pub node_affinity: Option<NodeAffinityYaml>,
    #[serde(default)]
    pub pod_affinity: Option<PodAffinityYaml>,
    #[serde(default)]
    pub pod_anti_affinity: Option<PodAffinityYaml>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodAffinityYaml {
    #[serde(default)]
    pub required_during_scheduling_ignored_during_execution: Vec<PodAffinityTermYaml>,
    #[serde(default)]
    pub preferred_during_scheduling_ignored_during_execution: Vec<WeightedPodAffinityTermYaml>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WeightedPodAffinityTermYaml {
    pub weight: i32,
    pub pod_affinity_term: PodAffinityTermYaml,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodAffinityTermYaml {
    #[serde(default)]
    pub label_selector: Option<LabelSelectorYaml>,
    #[serde(default)]
    pub namespaces: Vec<String>,
    #[serde(default)]
    pub namespace_selector: Option<serde_yaml::Value>,
    pub topology_key: String,
    #[serde(default)]
    pub match_label_keys: Vec<String>,
    #[serde(default)]
    pub mismatch_label_keys: Vec<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeAffinityYaml {
    #[serde(default)]
    pub required_during_scheduling_ignored_during_execution: Option<NodeSelectorYaml>,
    #[serde(default)]
    pub preferred_during_scheduling_ignored_during_execution: Vec<PreferredYaml>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeSelectorYaml {
    #[serde(default)]
    pub node_selector_terms: Vec<TermYaml>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TermYaml {
    #[serde(default)]
    pub match_expressions: Vec<ReqYaml>,
    #[serde(default)]
    pub match_fields: Vec<ReqYaml>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReqYaml {
    pub key: String,
    pub operator: String,
    #[serde(default)]
    pub values: Vec<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreferredYaml {
    pub weight: i32,
    #[serde(default)]
    pub preference: TermYaml,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TolerationYaml {
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    pub operator: Option<String>,
    #[serde(default)]
    pub value: Option<String>,
    #[serde(default)]
    pub effect: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpreadYaml {
    pub max_skew: u32,
    pub topology_key: String,
    pub when_unsatisfiable: String,
    #[serde(default)]
    pub label_selector: Option<LabelSelectorYaml>,
    #[serde(default)]
    pub node_affinity_policy: Option<String>,
    #[serde(default)]
    pub node_taints_policy: Option<String>,
    #[serde(default)]
    pub min_domains: Option<u32>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LabelSelectorYaml {
    #[serde(default)]
    pub match_labels: BTreeMap<String, String>,
    #[serde(default)]
    pub match_expressions: Vec<ReqYaml>,
}

/// A pod template reduced to what the scheduler types need, before
/// label-id interning (which needs the node table).
#[derive(Debug, Clone)]
pub struct PodShape {
    pub labels: Vec<(String, String)>,
    pub req: Resources,
    /// AND of terms; each term is an OR over `(key, value)` pairs.
    pub required: Vec<Vec<(String, String)>>,
    pub preferred: Vec<((String, String), i32)>,
    pub tolerations: Vec<Toleration>,
    pub spread: Vec<SpreadShape>,
    pub affinity: Vec<AffinityShape>,
}

/// One `podAffinity` / `podAntiAffinity` term.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AffinityShape {
    pub anti: bool,
    /// `None` for required terms.
    pub weight: Option<i32>,
    /// `matchLabels` plus `In` expressions, sorted.
    pub selector: Vec<(String, String)>,
    /// Explicit `namespaces`; empty means the pod's own namespace.
    pub namespaces: Vec<String>,
    pub topology_key: String,
}

#[derive(Debug, Clone)]
pub struct SpreadShape {
    pub max_skew: u32,
    pub topology_key: String,
    pub hard: bool,
    /// `matchLabels`, sorted.
    pub selector: Vec<(String, String)>,
}

impl PodTemplate {
    pub fn shape(&self) -> Result<PodShape, Unsupported> {
        let s = &self.spec;
        let mut affinity = Vec::new();
        if let Some(a) = &s.affinity {
            for (anti, pa) in [(false, &a.pod_affinity), (true, &a.pod_anti_affinity)] {
                let Some(pa) = pa else { continue };
                for t in &pa.required_during_scheduling_ignored_during_execution {
                    affinity.push(pod_affinity_term(t, anti, None)?);
                }
                for w in &pa.preferred_during_scheduling_ignored_during_execution {
                    affinity.push(pod_affinity_term(
                        &w.pod_affinity_term,
                        anti,
                        Some(w.weight),
                    )?);
                }
            }
        }
        if !s.scheduling_gates.is_empty() {
            return Err(Unsupported("SchedulingGates".into()));
        }
        if !s.volumes.is_empty() {
            return Err(Unsupported("volumes".into()));
        }
        if s.containers
            .iter()
            .any(|c| c.ports.iter().any(|p| p.host_port.is_some()))
        {
            return Err(Unsupported("hostPort (NodePorts plugin)".into()));
        }
        if s.node_name.is_some() {
            return Err(Unsupported("spec.nodeName preset".into()));
        }
        if s.priority.is_some_and(|p| p > 0) {
            return Err(Unsupported(
                "DefaultPreemption (pod carries a priority)".into(),
            ));
        }

        // Requests: sum over containers, max with init containers, as upstream.
        let mut cpu = 0;
        let mut mem = 0;
        for c in &s.containers {
            for (k, v) in &c.resources.requests {
                match k.as_str() {
                    "cpu" => {
                        cpu +=
                            quantity::cpu_milli(v).ok_or_else(|| Unsupported(format!("cpu {v}")))?
                    }
                    "memory" => {
                        mem +=
                            quantity::bytes(v).ok_or_else(|| Unsupported(format!("memory {v}")))?
                    }
                    "ephemeral-storage" => {}
                    other => return Err(Unsupported(format!("request {other}"))),
                }
            }
        }
        for c in &s.init_containers {
            if let Some(v) = c.resources.requests.get("cpu") {
                cpu = cpu.max(quantity::cpu_milli(v).unwrap_or(0));
            }
            if let Some(v) = c.resources.requests.get("memory") {
                mem = mem.max(quantity::bytes(v).unwrap_or(0));
            }
        }

        let mut required: Vec<Vec<(String, String)>> = s
            .node_selector
            .iter()
            .map(|(k, v)| vec![(k.clone(), v.clone())])
            .collect();
        let mut preferred = Vec::new();
        if let Some(na) = s.affinity.as_ref().and_then(|a| a.node_affinity.as_ref()) {
            if let Some(req) = &na.required_during_scheduling_ignored_during_execution {
                if req.node_selector_terms.len() > 1 {
                    return Err(Unsupported(
                        "nodeAffinity with multiple nodeSelectorTerms (OR of terms)".into(),
                    ));
                }
                for term in &req.node_selector_terms {
                    for e in &term.match_expressions {
                        required.push(expr_to_term(e)?);
                    }
                    for f in &term.match_fields {
                        if f.key != "metadata.name" || f.operator != "In" {
                            return Err(Unsupported(format!(
                                "matchFields {} {}",
                                f.key, f.operator
                            )));
                        }
                        required.push(
                            f.values
                                .iter()
                                .map(|v| ("kubernetes.io/hostname".to_string(), v.clone()))
                                .collect(),
                        );
                    }
                }
            }
            for p in &na.preferred_during_scheduling_ignored_during_execution {
                if !p.preference.match_fields.is_empty() {
                    return Err(Unsupported("preferred matchFields".into()));
                }
                for e in &p.preference.match_expressions {
                    if e.operator != "In" {
                        return Err(Unsupported(format!("preferred operator {}", e.operator)));
                    }
                    for v in &e.values {
                        preferred.push(((e.key.clone(), v.clone()), p.weight));
                    }
                }
            }
        }

        let tolerations = s
            .tolerations
            .iter()
            .map(|t| {
                let eff = t.effect.as_deref().map(effect).transpose()?;
                let exists = t.operator.as_deref() == Some("Exists");
                Ok(Toleration {
                    key: t.key.clone().filter(|k| !k.is_empty()),
                    value: if exists {
                        None
                    } else {
                        Some(t.value.clone().unwrap_or_default())
                    },
                    effect: eff,
                })
            })
            .collect::<Result<Vec<_>, Unsupported>>()?;

        let spread = s
            .topology_spread_constraints
            .iter()
            .map(|c| {
                if c.min_domains.is_some() {
                    return Err(Unsupported("topologySpread minDomains".into()));
                }
                if let Some(sel) = &c.label_selector {
                    if !sel.match_expressions.is_empty() {
                        return Err(Unsupported(
                            "topologySpread labelSelector matchExpressions".into(),
                        ));
                    }
                }
                let hard = match c.when_unsatisfiable.as_str() {
                    "DoNotSchedule" => true,
                    "ScheduleAnyway" => false,
                    o => return Err(Unsupported(format!("whenUnsatisfiable {o}"))),
                };
                let mut selector: Vec<(String, String)> = c
                    .label_selector
                    .as_ref()
                    .map(|l| {
                        l.match_labels
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect()
                    })
                    .unwrap_or_default();
                selector.sort();
                Ok(SpreadShape {
                    max_skew: c.max_skew,
                    topology_key: c.topology_key.clone(),
                    hard,
                    selector,
                })
            })
            .collect::<Result<Vec<_>, Unsupported>>()?;

        Ok(PodShape {
            labels: self
                .metadata
                .labels
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            req: Resources::new(cpu, mem, 1),
            required,
            preferred,
            tolerations,
            spread,
            affinity,
        })
    }
}

fn pod_affinity_term(
    t: &PodAffinityTermYaml,
    anti: bool,
    weight: Option<i32>,
) -> Result<AffinityShape, Unsupported> {
    if t.namespace_selector.is_some() {
        return Err(Unsupported("InterPodAffinity namespaceSelector".into()));
    }
    if !t.match_label_keys.is_empty() || !t.mismatch_label_keys.is_empty() {
        return Err(Unsupported("InterPodAffinity matchLabelKeys".into()));
    }
    let mut selector: Vec<(String, String)> = Vec::new();
    if let Some(sel) = &t.label_selector {
        selector.extend(sel.match_labels.iter().map(|(k, v)| (k.clone(), v.clone())));
        for e in &sel.match_expressions {
            if e.operator != "In" || e.values.len() != 1 {
                return Err(Unsupported(format!(
                    "InterPodAffinity selector operator {} with {} values",
                    e.operator,
                    e.values.len()
                )));
            }
            selector.push((e.key.clone(), e.values[0].clone()));
        }
    }
    selector.sort();
    let mut namespaces = t.namespaces.clone();
    namespaces.sort();
    Ok(AffinityShape {
        anti,
        weight,
        selector,
        namespaces,
        topology_key: t.topology_key.clone(),
    })
}

fn expr_to_term(e: &ReqYaml) -> Result<Vec<(String, String)>, Unsupported> {
    match e.operator.as_str() {
        "In" => Ok(e
            .values
            .iter()
            .map(|v| (e.key.clone(), v.clone()))
            .collect()),
        other => Err(Unsupported(format!("nodeAffinity operator {other}"))),
    }
}
