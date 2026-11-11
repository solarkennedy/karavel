//! Node and pod generators matching upstream templates exactly.

use karavel_core::sched::{
    Effect, NodeSpec, NodeTable, PodRequest, PodTable, Resources, SpreadConstraint, SpreadIndex,
    Taint, Toleration,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    /// scheduler_perf `templates/node-default.yaml` + `pod-default.yaml`.
    Basic,
    /// scheduler_perf SchedulingNodeAffinity: nodes labelled zone1,
    /// pods require `topology.kubernetes.io/zone In [zone1, zone2]`.
    Affinity,
    /// k8s-1M `make_nodes` + `make_pods`.
    K8s1m,
    /// scheduler_perf TopologySpreading: nodes zone in moon-1..3; measured
    /// pods `color: blue` with maxSkew 5 on zone, DoNotSchedule.
    Spread,
    /// As Spread but on `kubernetes.io/hostname` with maxSkew 1
    /// (the shape of SchedulingWithNodeInclusionPolicy).
    SpreadHost,
}

const GI: i64 = 1 << 30;
const MI: i64 = 1 << 20;
const ZONE: &str = "topology.kubernetes.io/zone";
const HOSTNAME: &str = "kubernetes.io/hostname";

pub fn build_nodes(shape: Shape, n: usize, zones: u32) -> (NodeTable, PodTable) {
    let specs: Vec<NodeSpec> = (0..n)
        .map(|i| match shape {
            Shape::Basic | Shape::Spread | Shape::SpreadHost => NodeSpec {
                name: format!("scheduler-perf-{i}"),
                allocatable: Resources::new(4000, 32 * GI, 110),
                labels: vec![
                    (ZONE.into(), format!("moon-{}", i as u32 % zones.max(1) + 1)),
                    (HOSTNAME.into(), format!("scheduler-perf-{i}")),
                ],
                taints: vec![],
                unschedulable: false,
                not_ready: false,
            },
            Shape::Affinity => NodeSpec {
                name: format!("scheduler-perf-{i}"),
                allocatable: Resources::new(4000, 32 * GI, 110),
                labels: vec![(ZONE.into(), "zone1".into())],
                taints: vec![],
                unschedulable: false,
                not_ready: false,
            },
            Shape::K8s1m => NodeSpec {
                name: format!("kwok-node-{i}"),
                allocatable: Resources::new(32_000, 256 * GI, 32),
                labels: vec![
                    ("type".into(), "kwok".into()),
                    ("kwok-group".into(), (i / 10_000).to_string()),
                ],
                taints: vec![Taint {
                    key: "kwok.x-k8s.io/node".into(),
                    value: "fake".into(),
                    effect: Effect::NoSchedule,
                }],
                unschedulable: false,
                not_ready: false,
            },
        })
        .collect();
    (NodeTable::build(specs), PodTable::new())
}

/// `measured` distinguishes scheduler_perf's init pods (plain `pod-default`)
/// from the measured pods that carry the shape's constraints.
pub fn build_pods(
    shape: Shape,
    nt: &NodeTable,
    pt: &mut PodTable,
    sp: &mut SpreadIndex,
    first_id: u32,
    n: usize,
    measured: bool,
) -> Vec<PodRequest> {
    let default_req = Resources::new(100, 500 * MI, 1);
    let mut spread = vec![];
    let mut member_of = vec![];
    let (req, required, tol) = match shape {
        Shape::Basic => (default_req, vec![], pt.intern_tolerations(vec![])),
        Shape::Affinity => {
            let term: Vec<u32> = ["zone1", "zone2"]
                .iter()
                .filter_map(|z| nt.label_kv.lookup(&(ZONE.to_string(), z.to_string())))
                .collect();
            (default_req, vec![term], pt.intern_tolerations(vec![]))
        }
        Shape::Spread | Shape::SpreadHost => {
            if measured {
                let (key, skew) = if shape == Shape::Spread {
                    (ZONE, 5)
                } else {
                    (HOSTNAME, 1)
                };
                let g = sp.register(
                    nt,
                    nt.topology_key(key).expect("nodes carry the topology key"),
                );
                spread = vec![SpreadConstraint {
                    group: g,
                    max_skew: skew,
                    hard: true,
                    min_domains: 0,
                }];
                member_of = vec![g];
            }
            (default_req, vec![], pt.intern_tolerations(vec![]))
        }
        Shape::K8s1m => (
            Resources::new(0, 0, 1),
            vec![],
            pt.intern_tolerations(vec![
                Toleration {
                    key: Some("kwok.x-k8s.io/node".into()),
                    value: None,
                    effect: Some(Effect::NoSchedule),
                },
                Toleration {
                    key: Some("node.kubernetes.io/not-ready".into()),
                    value: None,
                    effect: Some(Effect::NoSchedule),
                },
                Toleration {
                    key: Some("node.kubernetes.io/not-ready".into()),
                    value: None,
                    effect: Some(Effect::NoExecute),
                },
            ]),
        ),
    };
    (0..n)
        .map(|i| PodRequest {
            id: first_id + i as u32,
            req,
            required: required.clone(),
            eligible: None,
            preferred: vec![],
            toleration_set: tol,
            spread: spread.clone(),
            member_of: member_of.clone(),
            affinity: vec![],
            sym: vec![],
        })
        .collect()
}

/// For spread shapes: (observed max skew across domains, allowed maxSkew),
/// computed from the final assignments of the measured pods. Also
/// cross-checks the live counters against the assignments.
pub fn max_skew(
    shape: Shape,
    nt: &NodeTable,
    sp: &SpreadIndex,
    binder: &karavel_core::sched::MemBinder<'_>,
    first_measured: u32,
    n: usize,
) -> Option<(u32, u32)> {
    let (key, allowed) = match shape {
        Shape::Spread => (ZONE, 5),
        Shape::SpreadHost => (HOSTNAME, 1),
        _ => return None,
    };
    let topo = nt.topology(nt.topology_key(key)?);
    let mut counts = vec![0u32; topo.domains as usize];
    for p in first_measured..first_measured + n as u32 {
        if let Some(node) = binder.assignment(p) {
            counts[topo.domain_of[node as usize] as usize] += 1;
        }
    }
    let (lo, hi) = (*counts.iter().min()?, *counts.iter().max()?);
    let live: u32 = (0..topo.domains).map(|d| sp.count(0, d)).sum();
    assert_eq!(
        live,
        counts.iter().sum::<u32>(),
        "spread counters disagree with assignments"
    );
    Some((hi - lo, allowed))
}
