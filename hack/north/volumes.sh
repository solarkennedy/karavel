#!/usr/bin/env bash
# Pods with volumes, handed to the stock scheduler (COMPATIBILITY.md §2).
#
# Karavel's scheduler does not know volume binding or volume zones and
# does not place a pod that has a PersistentVolumeClaim. With
# VOLUME_SCHEDULER=1 the control plane carries an admission policy
# (hack/north/volume-handoff.yaml) that gives such a pod the
# schedulerName of a stock kube-scheduler running beside it. Here, on
# six kwok nodes in three zones:
#   - a pod whose claim can only bind a volume that lives in zone b
#     (WaitForFirstConsumer, a local PersistentVolume with node
#     affinity): the stock scheduler binds the claim and places the pod
#     in zone b, and kwok runs it;
#   - a StatefulSet of two with claims, volumes in zones a and c: one
#     pod in each;
#   - a pod without a claim: still Karavel's own scheduler's.
# Usage: hack/north/volumes.sh
# Env: RUN (target/north-run), REPLICAS, LEADER as hack/north/control-plane.sh.
set -euo pipefail
cd "$(dirname "$0")/../.."
PROCS=${PROCS:-2}
RUN=${RUN:-target/north-run}
K="target/tools/kubectl --kubeconfig $PWD/$RUN/apiserver/kubeconfig-admin"
hack/north/control-plane.sh stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN"
trap 'hack/north/control-plane.sh stop "$RUN" > /dev/null 2>&1 || true' EXIT
VOLUME_SCHEDULER=1 hack/north/control-plane.sh start "$RUN" "$PROCS" > /dev/null
for _ in $(seq 1 60); do $K get --raw /readyz > /dev/null 2>&1 && break; sleep 0.5; done
fail() { echo "FAIL: $*" >&2; $K get pods,pvc,pv -o wide 2>&1 | head -30 >&2; exit 1; }
zone_of() { echo abc | cut -c$((${1##*-} % 3 + 1)); }

N=6
for i in $(seq 0 $((N - 1))); do
cat <<YAML
---
apiVersion: v1
kind: Node
metadata:
  name: kwok-node-$i
  annotations: {node.alpha.kubernetes.io/ttl: "300", kwok.x-k8s.io/node: fake}
  labels: {kubernetes.io/arch: amd64, kubernetes.io/os: linux, kubernetes.io/hostname: kwok-node-$i,
           topology.kubernetes.io/zone: $(zone_of "n-$i"), type: kwok, kwok-group: "$((i % PROCS))"}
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

pv() { # <name> <zone>
cat <<YAML
---
apiVersion: v1
kind: PersistentVolume
metadata: {name: $1}
spec:
  capacity: {storage: 1Gi}
  accessModes: [ReadWriteOnce]
  storageClassName: $3
  local: {path: /mnt/$1}
  nodeAffinity:
    required:
      nodeSelectorTerms:
      - matchExpressions: [{key: topology.kubernetes.io/zone, operator: In, values: [$2]}]
YAML
}
{
cat <<YAML
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: local}
provisioner: kubernetes.io/no-provisioner
volumeBindingMode: WaitForFirstConsumer
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: local-set}
provisioner: kubernetes.io/no-provisioner
volumeBindingMode: WaitForFirstConsumer
YAML
pv pv-b b local; pv pv-a a local-set; pv pv-c c local-set
cat <<YAML
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: data, namespace: default}
spec:
  storageClassName: local
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
---
apiVersion: v1
kind: Pod
metadata: {name: db, namespace: default}
spec:
  tolerations: [{key: kwok.x-k8s.io/node, operator: Exists, effect: NoSchedule}]
  containers: [{name: c, image: registry.k8s.io/pause:3.10, volumeMounts: [{name: d, mountPath: /d}]}]
  volumes: [{name: d, persistentVolumeClaim: {claimName: data}}]
---
apiVersion: v1
kind: Pod
metadata: {name: plain, namespace: default}
spec:
  tolerations: [{key: kwok.x-k8s.io/node, operator: Exists, effect: NoSchedule}]
  containers: [{name: c, image: registry.k8s.io/pause:3.10}]
---
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: set, namespace: default}
spec:
  serviceName: set
  replicas: 2
  podManagementPolicy: Parallel
  selector: {matchLabels: {app: set}}
  template:
    metadata: {labels: {app: set}}
    spec:
      tolerations: [{key: kwok.x-k8s.io/node, operator: Exists, effect: NoSchedule}]
      containers: [{name: c, image: registry.k8s.io/pause:3.10, volumeMounts: [{name: d, mountPath: /d}]}]
  volumeClaimTemplates:
  - metadata: {name: d}
    spec:
      storageClassName: local-set
      accessModes: [ReadWriteOnce]
      resources: {requests: {storage: 1Gi}}
YAML
} | $K apply -f - > /dev/null

running() { [ "$($K get pod "$1" -o jsonpath='{.status.phase}' 2> /dev/null)" = Running ]; }
for _ in $(seq 1 120); do running db && running plain && running set-0 && running set-1 && break; sleep 0.25; done
for p in db plain set-0 set-1; do running "$p" || fail "$p is not Running"; done
who() { $K get pod "$1" -o jsonpath='{.spec.schedulerName}'; }
node() { $K get pod "$1" -o jsonpath='{.spec.nodeName}'; }
by() { $K get events --field-selector "involvedObject.name=$1,reason=Scheduled" -o jsonpath='{.items[0].source.component}{.items[0].reportingComponent}'; }

[ "$(who db)" = karavel-volume-scheduler ] || fail "db is $(who db)'s"
[ "$(zone_of "$(node db)")" = b ] || fail "db is on $(node db), its volume is in zone b"
[ "$($K get pvc data -o jsonpath='{.status.phase} {.spec.volumeName}')" = "Bound pv-b" ] || fail "claim data: $($K get pvc data -o jsonpath='{.status.phase} {.spec.volumeName}')"
echo "db: handed to $(who db), claim bound to pv-b, placed on $(node db) in zone b, Running"

zones=$(for p in set-0 set-1; do zone_of "$(node "$p")"; done | sort | tr '\n' ' ')
[ "$zones" = "a c " ] || fail "the StatefulSet's pods are in zones $zones, their volumes in a and c"
[ "$($K get pvc -l app=set --no-headers | awk '$2=="Bound"' | wc -l)" = 2 ] || fail "the StatefulSet's claims are not both Bound"
echo "set: two pods handed over, one beside each volume (zones $zones)"

[ "$(who plain)" = default-scheduler ] || fail "plain is $(who plain)'s"
case "$(by plain)" in *default-scheduler*) ;; *) fail "plain was scheduled by '$(by plain)'" ;; esac
echo "plain: no claim, placed by Karavel's scheduler on $(node plain)"
echo PASS
