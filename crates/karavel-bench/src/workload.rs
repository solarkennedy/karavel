//! Node and pod generators matching upstream templates exactly.

use karavel_core::sched::{
    Effect, NodeSpec, NodeTable, PodRequest, PodTable, Resources, Taint, Toleration,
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
}

const GI: i64 = 1 << 30;
const MI: i64 = 1 << 20;
const ZONE: &str = "topology.kubernetes.io/zone";

pub fn build_nodes(shape: Shape, n: usize, zones: u32) -> (NodeTable, PodTable) {
    let specs: Vec<NodeSpec> = (0..n)
        .map(|i| match shape {
            Shape::Basic => NodeSpec {
                name: format!("scheduler-perf-{i}"),
                allocatable: Resources::new(4000, 32 * GI, 110),
                labels: vec![(ZONE.into(), format!("moon-{}", i as u32 % zones.max(1) + 1))],
                taints: vec![],
                unschedulable: false,
            },
            Shape::Affinity => NodeSpec {
                name: format!("scheduler-perf-{i}"),
                allocatable: Resources::new(4000, 32 * GI, 110),
                labels: vec![(ZONE.into(), "zone1".into())],
                taints: vec![],
                unschedulable: false,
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
            },
        })
        .collect();
    (NodeTable::build(specs), PodTable::new())
}

pub fn build_pods(
    shape: Shape,
    nt: &NodeTable,
    pt: &mut PodTable,
    first_id: u32,
    n: usize,
) -> Vec<PodRequest> {
    let (req, required, tol) = match shape {
        Shape::Basic => (
            Resources::new(100, 500 * MI, 1),
            vec![],
            pt.intern_tolerations(vec![]),
        ),
        Shape::Affinity => {
            let term: Vec<u32> = ["zone1", "zone2"]
                .iter()
                .filter_map(|z| nt.label_kv.lookup(&(ZONE.to_string(), z.to_string())))
                .collect();
            (
                Resources::new(100, 500 * MI, 1),
                vec![term],
                pt.intern_tolerations(vec![]),
            )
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
            preferred: vec![],
            toleration_set: tol,
        })
        .collect()
}
