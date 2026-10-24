#!/usr/bin/env bash
# Vendor upstream scheduler_perf workload configs and templates, verbatim,
# so karavel-bench runs the same workloads from the same files.
set -euo pipefail
SHA="${SCHEDULER_PERF_SHA:-f78e722310e50bcaca9276be22276d9e91d91308}"   # kubernetes v1.37.1
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$ROOT/crates/karavel-bench/scheduler_perf"
BASE="https://raw.githubusercontent.com/kubernetes/kubernetes/$SHA/test/integration/scheduler_perf"

TOPICS=(misc affinity topology_spreading default_preemption volumes batching)
TEMPLATES=(
  node-default.yaml node-with-name.yaml node-with-taint.yaml
  pod-default.yaml light-pod.yaml pod-with-label.yaml pod-with-finalizer.yaml
  gated-pod.yaml gated-pod-with-pod-affinity.yaml daemonset-pod.yaml
  pod-hostport-80.yaml pod-saturation.yaml pod-large-cpu.yaml
  pod-high-priority-large-cpu.yaml pod-high-priority.yaml pod-low-priority.yaml
  pod-with-node-affinity.yaml pod-with-pod-affinity.yaml pod-with-pod-anti-affinity.yaml
  pod-with-pod-anti-affinity-label.yaml pod-with-preferred-pod-affinity.yaml
  pod-with-preferred-pod-anti-affinity.yaml pod-affinity-ns-selector.yaml
  pod-anti-affinity-ns-selector.yaml pod-preferred-affinity-ns-selector.yaml
  pod-preferred-anti-affinity-ns-selector.yaml pod-with-topology-spreading.yaml
  pod-with-preferred-topology-spreading.yaml pod-with-node-inclusion-policy.yaml
  pod-with-secret-volume.yaml namespace-with-labels.yaml service.yaml
  pv-aws.yaml pvc.yaml pv-csi.yaml pvc-once-pod.yaml
  churn/node-default.yaml churn/pod-default.yaml churn/service-default.yaml
)

echo "Vendoring scheduler_perf @ $SHA into $OUT"
rm -rf "$OUT"; mkdir -p "$OUT/templates/churn"
for t in "${TOPICS[@]}"; do
  mkdir -p "$OUT/$t"
  curl -fsSL "$BASE/$t/performance-config.yaml" -o "$OUT/$t/performance-config.yaml"
  echo "  $t/performance-config.yaml"
done
# topic-local templates and scheduler configs that the configs reference
mkdir -p "$OUT/misc/templates" "$OUT/default_preemption/templates"
for f in node-with-extended-resource.yaml pod-with-extended-resource.yaml; do
  curl -fsSL "$BASE/misc/templates/$f" -o "$OUT/misc/templates/$f"
done
for f in pod-high-priority.yaml gang-pod.yaml; do
  curl -fsSL "$BASE/default_preemption/templates/$f" -o "$OUT/default_preemption/templates/$f"
done
curl -fsSL "$BASE/batching/scheduler-config-no-topology.yaml" -o "$OUT/batching/scheduler-config-no-topology.yaml"
for f in "${TEMPLATES[@]}"; do
  curl -fsSL "$BASE/templates/$f" -o "$OUT/templates/$f"
done
echo "$SHA" > "$OUT/SHA"
echo "done"
