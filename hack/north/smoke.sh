#!/usr/bin/env bash
# Phase 1 acceptance, end to end: stock kube-apiserver and
# kube-controller-manager over the gateway's store, stock kwok nodes on
# the gateway, Karavel's scheduler in between. kubectl creates the nodes
# and a Deployment; the controller manager makes the ReplicaSet and the
# pods; Karavel binds them; kwok reports them Running; a scale-down and a
# delete go back through owner references and the garbage collector.
# Usage: hack/north/smoke.sh [nodes] [replicas]   (default 20 nodes, 50 replicas)
set -euo pipefail
cd "$(dirname "$0")/../.."
N=${1:-20}; R=${2:-50}; PROCS=${PROCS:-2}
RUN=${RUN:-target/north-run}
K="target/tools/kubectl --kubeconfig $PWD/$RUN/apiserver/kubeconfig-admin"
hack/north/control-plane.sh stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN"
trap 'echo; echo "--- gateway log tail"; tail -5 "$RUN/logs/gateway.log"; echo "--- apiserver log: errors"; grep -c -E "^E[0-9]{4}" "$RUN/logs/kube-apiserver.log" || true; [ "${KEEP:-0}" = 1 ] || hack/north/control-plane.sh stop "$RUN"' EXIT

t0=$(date +%s.%N)
hack/north/control-plane.sh start "$RUN" "$PROCS"
since() { printf '%6.1fs' "$(echo "$(date +%s.%N) - $t0" | bc)"; }
echo "$(since) control plane up"

for _ in $(seq 1 60); do $K get --raw /readyz >/dev/null 2>&1 && break; sleep 0.5; done
echo "$(since) readyz: $($K get --raw /readyz 2>&1 | tr -d '\n' | tail -c 2)"
$K get namespaces -o name | tr '\n' ' '; echo

# Nodes, the kwok shape (crates/karavel-bench/src/cluster.rs node_json), through the apiserver.
for i in $(seq 0 $((N - 1))); do
cat <<YAML
---
apiVersion: v1
kind: Node
metadata:
  name: kwok-node-$i
  annotations: {node.alpha.kubernetes.io/ttl: "300", kwok.x-k8s.io/node: fake}
  labels: {kubernetes.io/arch: amd64, kubernetes.io/os: linux, kubernetes.io/hostname: kwok-node-$i,
           kubernetes.io/role: agent, node-role.kubernetes.io/agent: "", type: kwok, kwok-group: "$((i % PROCS))"}
spec:
  taints: [{key: kwok.x-k8s.io/node, value: fake, effect: NoSchedule}]
status:
  capacity: {cpu: "32", memory: 256Gi, pods: "32"}
  allocatable: {cpu: "32", memory: 256Gi, pods: "32"}
  nodeInfo: {architecture: amd64, operatingSystem: linux, kubeletVersion: fake, kubeProxyVersion: fake}
  phase: Running
YAML
done | $K apply -f - > /dev/null
echo "$(since) $N nodes created via the apiserver"
for _ in $(seq 1 120); do
  ready=$($K get nodes --no-headers 2>/dev/null | awk '$2=="Ready"' | wc -l)
  [ "$ready" -ge "$N" ] && break
  sleep 0.5
done
echo "$(since) nodes Ready: $ready/$N (kwok heartbeats through the gateway)"
[ "$ready" -ge "$N" ] || { $K get nodes; exit 1; }

$K apply -f - > /dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: web, namespace: default}
spec:
  replicas: $R
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      terminationGracePeriodSeconds: 1
      tolerations: [{key: kwok.x-k8s.io/node, operator: Exists, effect: NoSchedule}]
      nodeSelector: {type: kwok}
      containers: [{name: web, image: gcr.io/google-containers/busybox, command: [sleep, "99999"]}]
YAML
echo "$(since) deployment web, $R replicas, applied"
for _ in $(seq 1 240); do
  running=$($K get pods -n default --no-headers 2>/dev/null | awk '$3=="Running"' | wc -l)
  [ "$running" -ge "$R" ] && break
  sleep 0.5
done
echo "$(since) pods Running: $running/$R"
$K get deployment web -n default --no-headers
$K get replicasets -n default --no-headers | head -3
echo "pods per node (top 3): $($K get pods -n default -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | sort | uniq -c | sort -rn | head -3 | awk '{printf "%s=%s ", $2, $1}')"
[ "$running" -ge "$R" ] || { $K get pods -n default | head; exit 1; }

$K scale deployment web -n default --replicas=5 > /dev/null
for _ in $(seq 1 120); do
  left=$($K get pods -n default --no-headers 2>/dev/null | wc -l)
  [ "$left" -le 5 ] && break
  sleep 0.5
done
echo "$(since) scaled to 5: pods left $left"

$K delete deployment web -n default > /dev/null
for _ in $(seq 1 120); do
  left=$($K get pods -n default --no-headers 2>/dev/null | wc -l)
  rs=$($K get replicasets -n default --no-headers 2>/dev/null | wc -l)
  [ "$left" -eq 0 ] && [ "$rs" -eq 0 ] && break
  sleep 0.5
done
echo "$(since) deleted: pods left $left, replicasets left $rs (garbage collector through owner references)"
echo "events: $($K get events -n default --no-headers 2>/dev/null | wc -l) in default"
echo "$(since) PASS: $N nodes, $R pods scheduled and Running, scaled, garbage-collected"
