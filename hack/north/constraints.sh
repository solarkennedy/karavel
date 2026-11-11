#!/usr/bin/env bash
# Constraints between pods, end to end (COMPATIBILITY.md §3, the live
# scheduler): the stock apiserver and controller manager over the
# gateway's store, six kwok nodes in three zones, and three Deployments
# whose pods Karavel's scheduler has to place by what other pods are
# where:
#   spread  nine replicas, topologySpreadConstraints over zones, maxSkew
#           1, DoNotSchedule: three to a zone;
#   solo    eight replicas, required podAntiAffinity to their own label
#           by hostname: six Running, one to a node, two Pending with a
#           FailedScheduling event;
#   near    four replicas, required podAffinity by zone to a pod pinned
#           in zone b: all four in zone b.
# Then a node's worth of `solo` is deleted and a waiting replica takes
# the place; a node is cordoned (a plain pod waits, one tolerating
# `unschedulable` is placed); and a pod naming another scheduler is left
# alone until that scheduler binds it through pods/binding; and with the
# nodes full a pod of a PriorityClass preempts one pod of none.
# Usage: hack/north/constraints.sh
# Env: RUN (target/north-run), REPLICAS, LEADER, SDK as hack/north/control-plane.sh.
set -euo pipefail
cd "$(dirname "$0")/../.."
PROCS=${PROCS:-2}
RUN=${RUN:-target/north-run}
K="target/tools/kubectl --kubeconfig $PWD/$RUN/apiserver/kubeconfig-admin"
hack/north/control-plane.sh stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN"
trap 'hack/north/control-plane.sh stop "$RUN" > /dev/null 2>&1 || true' EXIT
hack/north/control-plane.sh start "$RUN" "$PROCS" > /dev/null
for _ in $(seq 1 60); do $K get --raw /readyz > /dev/null 2>&1 && break; sleep 0.5; done
fail() { echo "FAIL: $*" >&2; $K get pods -o wide 2>&1 | head -40 >&2; exit 1; }

N=6
for i in $(seq 0 $((N - 1))); do
zone=$(echo abc | cut -c$((i % 3 + 1)))
cat <<YAML
---
apiVersion: v1
kind: Node
metadata:
  name: kwok-node-$i
  annotations: {node.alpha.kubernetes.io/ttl: "300", kwok.x-k8s.io/node: fake}
  labels: {kubernetes.io/arch: amd64, kubernetes.io/os: linux, kubernetes.io/hostname: kwok-node-$i,
           topology.kubernetes.io/zone: $zone, type: kwok, kwok-group: "$((i % PROCS))"}
spec:
  taints: [{key: kwok.x-k8s.io/node, value: fake, effect: NoSchedule}]
status:
  capacity: {cpu: "32", memory: 256Gi, pods: "110"}
  allocatable: {cpu: "32", memory: 256Gi, pods: "110"}
  nodeInfo: {architecture: amd64, operatingSystem: linux, kubeletVersion: fake, kubeProxyVersion: fake}
  phase: Running
YAML
done | $K apply -f - > /dev/null
for _ in $(seq 1 120); do [ "$($K get nodes --no-headers 2> /dev/null | awk '$2=="Ready"' | wc -l)" -ge "$N" ] && break; sleep 0.5; done
[ "$($K get nodes --no-headers | awk '$2=="Ready"' | wc -l)" -ge "$N" ] || fail "nodes not Ready"
echo "$N kwok nodes Ready, two to a zone"

deploy() { # <name> <replicas> <extra pod spec yaml, indented 6>
cat <<YAML | $K apply -f - > /dev/null
apiVersion: apps/v1
kind: Deployment
metadata: {name: $1, namespace: default}
spec:
  replicas: $2
  selector: {matchLabels: {app: $1}}
  template:
    metadata: {labels: {app: $1}}
    spec:
      tolerations: [{key: kwok.x-k8s.io/node, operator: Exists, effect: NoSchedule}]
      containers: [{name: c, image: registry.k8s.io/pause:3.10, resources: {requests: {cpu: 100m, memory: 16Mi}}}]
$3
YAML
}
# name -> "node zone" per bound pod of a Deployment
placed() { $K get pods -l app="$1" -o json | jq -r '.items[] | select(.spec.nodeName != null) | .spec.nodeName' | while read -r n; do echo "$n $(echo abc | cut -c$((${n##*-} % 3 + 1)))"; done; }
bound() { placed "$1" | wc -l; }
wait_bound() { for _ in $(seq 1 120); do [ "$(bound "$1")" -ge "$2" ] && return 0; sleep 0.25; done; fail "$1: $(bound "$1") of $2 bound"; }

deploy spread 9 '      topologySpreadConstraints:
      - {maxSkew: 1, topologyKey: topology.kubernetes.io/zone, whenUnsatisfiable: DoNotSchedule, labelSelector: {matchLabels: {app: spread}}}'
wait_bound spread 9
got=$(placed spread | awk '{print $2}' | sort | uniq -c | awk '{printf "%s=%s ", $2, $1}')
[ "$got" = "a=3 b=3 c=3 " ] || fail "spread by zone: $got"
echo "spread: nine replicas, by zone $got"

deploy solo 8 '      affinity:
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
          - {topologyKey: kubernetes.io/hostname, labelSelector: {matchLabels: {app: solo}}}'
wait_bound solo 6
sleep 1.5
[ "$(bound solo)" = 6 ] || fail "solo: $(bound solo) bound, six nodes"
[ "$(placed solo | awk '{print $1}' | sort -u | wc -l)" = 6 ] || fail "solo: two on one node"
pending=$($K get pods -l app=solo --field-selector=status.phase=Pending --no-headers | wc -l)
[ "$pending" = 2 ] || fail "solo: $pending Pending, wanted 2"
ev=$($K get events --field-selector reason=FailedScheduling -o json | jq -r '[.items[] | select(.involvedObject.name | startswith("solo-"))] | length')
[ "$ev" -ge 2 ] || fail "solo: $ev FailedScheduling events"
echo "solo: six replicas on six nodes, two Pending with FailedScheduling"

cat <<YAML | $K apply -f - > /dev/null
apiVersion: v1
kind: Pod
metadata: {name: anchor, namespace: default, labels: {app: anchor}}
spec:
  nodeSelector: {topology.kubernetes.io/zone: b}
  tolerations: [{key: kwok.x-k8s.io/node, operator: Exists, effect: NoSchedule}]
  containers: [{name: c, image: registry.k8s.io/pause:3.10}]
YAML
deploy near 4 '      affinity:
        podAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
          - {topologyKey: topology.kubernetes.io/zone, labelSelector: {matchLabels: {app: anchor}}}'
wait_bound near 4
got=$(placed near | awk '{print $2}' | sort -u | tr '\n' ' ')
[ "$got" = "b " ] || fail "near: in zones $got, the anchor is in b"
echo "near: four replicas in zone b, with the pod they name"

# A place opens: the ReplicaSet controller does not replace the deleted
# pod while two of its eight exist unbound, so one of those takes it.
victim=$($K get pods -l app=solo -o json | jq -r '[.items[] | select(.spec.nodeName != null)][0].metadata.name')
node=$($K get pod "$victim" -o jsonpath='{.spec.nodeName}')
$K delete pod "$victim" --wait=false > /dev/null
for _ in $(seq 1 80); do
  [ "$($K get pods -l app=solo -o json | jq -r --arg n "$node" --arg v "$victim" '[.items[] | select(.spec.nodeName == $n and .metadata.name != $v)] | length')" = 1 ] && break
  sleep 0.25
done
[ "$($K get pods -l app=solo -o json | jq -r --arg n "$node" --arg v "$victim" '[.items[] | select(.spec.nodeName == $n and .metadata.name != $v)] | length')" = 1 ] || fail "solo: nobody took $node after $victim was deleted"
[ "$(placed solo | awk '{print $1}' | sort | uniq -d | wc -l)" = 0 ] || fail "solo: two on one node after the delete"
echo "solo: $victim deleted from $node, a waiting replica took its place"

# A cordoned node is closed by the taint upstream's scheduler reads it
# as: a pod waits, a pod that tolerates it (as a DaemonSet's do) goes on.
$K cordon kwok-node-5 > /dev/null
onnode() { # <name> <extra toleration yaml or empty>
cat <<YAML | $K apply -f - > /dev/null
apiVersion: v1
kind: Pod
metadata: {name: $1, namespace: default}
spec:
  nodeSelector: {kubernetes.io/hostname: kwok-node-5}
  tolerations:
  - {key: kwok.x-k8s.io/node, operator: Exists, effect: NoSchedule}
$2
  containers: [{name: c, image: registry.k8s.io/pause:3.10}]
YAML
}
onnode waits ''
onnode tolerates '  - {key: node.kubernetes.io/unschedulable, operator: Exists, effect: NoSchedule}'
for _ in $(seq 1 80); do [ "$($K get pod tolerates -o jsonpath='{.spec.nodeName}')" = kwok-node-5 ] && break; sleep 0.25; done
[ "$($K get pod tolerates -o jsonpath='{.spec.nodeName}')" = kwok-node-5 ] || fail "the pod tolerating unschedulable was not placed on the cordoned node"
sleep 1
[ -z "$($K get pod waits -o jsonpath='{.spec.nodeName}')" ] || fail "a plain pod was placed on the cordoned node"
$K uncordon kwok-node-5 > /dev/null
for _ in $(seq 1 80); do [ "$($K get pod waits -o jsonpath='{.spec.nodeName}')" = kwok-node-5 ] && break; sleep 0.25; done
[ "$($K get pod waits -o jsonpath='{.spec.nodeName}')" = kwok-node-5 ] || fail "the waiting pod was not placed after uncordon"
echo "cordon: the tolerating pod placed on the cordoned node, the plain one after uncordon"

# A pod that names another scheduler is not ours to place; that
# scheduler binds it through the Binding subresource.
cat <<YAML | $K apply -f - > /dev/null
apiVersion: v1
kind: Pod
metadata: {name: theirs, namespace: default}
spec:
  schedulerName: somebody-else
  tolerations: [{key: kwok.x-k8s.io/node, operator: Exists, effect: NoSchedule}]
  containers: [{name: c, image: registry.k8s.io/pause:3.10}]
YAML
sleep 1.5
[ -z "$($K get pod theirs -o jsonpath='{.spec.nodeName}')" ] || fail "a pod naming another scheduler was placed"
echo '{"apiVersion":"v1","kind":"Binding","metadata":{"name":"theirs"},"target":{"apiVersion":"v1","kind":"Node","name":"kwok-node-3"}}' \
  | $K create --raw /api/v1/namespaces/default/pods/theirs/binding -f - > /dev/null
for _ in $(seq 1 80); do [ "$($K get pod theirs -o jsonpath='{.status.phase}')" = Running ] && break; sleep 0.25; done
[ "$($K get pod theirs -o jsonpath='{.spec.nodeName} {.status.phase}')" = "kwok-node-3 Running" ] || fail "theirs: $($K get pod theirs -o jsonpath='{.spec.nodeName} {.status.phase}')"
echo "another scheduler's pod: left alone, then bound through pods/binding and Running on kwok-node-3"

# Preemption: the nodes are filled with pods of no priority, and a pod
# of a PriorityClass that fits nowhere makes room for itself.
$K delete deployment spread solo near --wait=false > /dev/null
$K delete pod anchor waits tolerates theirs --wait=false > /dev/null
for _ in $(seq 1 120); do [ "$($K get pods --no-headers 2> /dev/null | wc -l)" = 0 ] && break; sleep 0.25; done
cat <<YAML | $K apply -f - > /dev/null
apiVersion: scheduling.k8s.io/v1
kind: PriorityClass
metadata: {name: important}
value: 1000
YAML
deploy filler 12 '' > /dev/null
$K set resources deployment filler --requests=cpu=16,memory=16Mi > /dev/null
for _ in $(seq 1 160); do [ "$($K get pods -l app=filler --field-selector=status.phase=Running --no-headers 2> /dev/null | wc -l)" = 12 ] && [ "$($K get pods -l app=filler --no-headers | wc -l)" = 12 ] && break; sleep 0.25; done
[ "$($K get pods -l app=filler --field-selector=status.phase=Running --no-headers | wc -l)" = 12 ] || fail "filler: not 12 Running (two 16-CPU pods to a 32-CPU node)"
cat <<YAML | $K apply -f - > /dev/null
apiVersion: v1
kind: Pod
metadata: {name: vip, namespace: default}
spec:
  priorityClassName: important
  tolerations: [{key: kwok.x-k8s.io/node, operator: Exists, effect: NoSchedule}]
  containers: [{name: c, image: registry.k8s.io/pause:3.10, resources: {requests: {cpu: "16", memory: 16Mi}}}]
YAML
for _ in $(seq 1 160); do [ "$($K get pod vip -o jsonpath='{.status.phase}')" = Running ] && break; sleep 0.25; done
[ "$($K get pod vip -o jsonpath='{.status.phase}')" = Running ] || fail "vip did not get a node"
pre=$($K get events --field-selector reason=Preempted -o json | jq -r '.items | length')
[ "$pre" = 1 ] || fail "$pre pods were preempted for vip, one was enough"
sleep 1
[ "$($K get pods -l app=filler --field-selector=status.phase=Running --no-headers | wc -l)" = 11 ] || fail "filler: $($K get pods -l app=filler --field-selector=status.phase=Running --no-headers | wc -l) Running after the preemption, wanted 11"
[ "$($K get pods -l app=filler --field-selector=status.phase=Pending --no-headers | wc -l)" = 1 ] || fail "filler: the replacement of the preempted pod should be Pending"
echo "preemption: vip (priority 1000) Running on $($K get pod vip -o jsonpath='{.spec.nodeName}'); one filler pod preempted, its replacement Pending"
echo PASS
