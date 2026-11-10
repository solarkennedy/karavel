#!/usr/bin/env bash
# Is a pod the Tier B ReplicaSet controller writes the pod the stock one
# would have got through the apiserver? The same ReplicaSet is run twice
# on the Karavel control plane, once with kube-controller-manager's
# ReplicaSet controller (Tier A) and once with the SDK's (Tier B,
# sdk/replicaset), and one Running pod and the ReplicaSet's status from
# each are compared field by field, less what differs between any two
# pods (names, uids, times, addresses) and less managedFields, which the
# SDK does not write (docs/COMPATIBILITY.md §4).
# Usage: hack/sdk/compare.sh        Output: target/sdk-compare/{a,b}-*.json and the diff.
set -euo pipefail
cd "$(dirname "$0")/../.."
. hack/sdk/lib.sh
PROCS=1
OUT=target/sdk-compare; rm -rf "$OUT"; mkdir -p "$OUT"
RUN=target/sdk-compare/run
K="target/tools/kubectl --kubeconfig $PWD/$RUN/apiserver/kubeconfig-admin"
trap 'hack/north/control-plane.sh stop "$RUN" > /dev/null 2>&1 || true' EXIT

norm_pod='del(.metadata.name, .metadata.uid, .metadata.creationTimestamp, .metadata.resourceVersion, .metadata.managedFields,
  .metadata.ownerReferences[].uid, .spec.nodeName, .status.hostIP, .status.hostIPs, .status.podIP, .status.podIPs, .status.startTime)
  | (.status.conditions[]? |= del(.lastTransitionTime, .lastProbeTime))
  | (.status.containerStatuses[]? |= del(.state.running.startedAt, .containerID))
  | (.status.initContainerStatuses[]? |= del(.state, .containerID))
  | (.spec.volumes[]? | select(.name | startswith("kube-api-access-")) | .name) = "kube-api-access"
  | (.spec.containers[].volumeMounts[]? | select(.name | startswith("kube-api-access-")) | .name) = "kube-api-access"
  | (.spec.initContainers[]?.volumeMounts[]? | select(.name | startswith("kube-api-access-")) | .name) = "kube-api-access"'

for tier in a b; do
  rm -rf "$RUN"; mkdir -p "$RUN"
  SDK=$([ $tier = b ] && echo 1 || echo 0) hack/north/control-plane.sh start "$RUN" $PROCS > /dev/null
  for _ in $(seq 1 60); do $K get --raw /readyz >/dev/null 2>&1 && break; sleep 0.5; done
  for _ in $(seq 1 60); do $K get serviceaccount default -n default >/dev/null 2>&1 && break; sleep 0.5; done
  make_nodes 3
  $K apply -f - > /dev/null <<YAML
apiVersion: apps/v1
kind: ReplicaSet
metadata: {name: web, namespace: default, labels: {app: web}}
spec:
  replicas: 3
  minReadySeconds: 2
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web, tier: front}, annotations: {example.com/note: "x"}}
    spec:
      tolerations: [{key: kwok.x-k8s.io/node, operator: Exists, effect: NoSchedule}]
      nodeSelector: {type: kwok}
      initContainers: [{name: init, image: busybox, command: ["true"]}]
      containers:
      - name: web
        image: nginx
        ports: [{containerPort: 80}]
        resources: {requests: {cpu: 100m, memory: 64Mi}, limits: {cpu: 200m, memory: 64Mi}}
        env: [{name: NODE, valueFrom: {fieldRef: {fieldPath: spec.nodeName}}}]
      - name: sidecar
        image: busybox
        resources: {limits: {cpu: 50m, memory: 16Mi}}
YAML
  for _ in $(seq 1 120); do
    [ "$($K get rs web -n default -o jsonpath='{.status.availableReplicas}' 2>/dev/null)" = 3 ] && break
    sleep 0.5
  done
  $K get rs web -n default -o json | jq -S '.status' > "$OUT/$tier-rs-status.json"
  pod=$($K get pods -n default -o name | sort | head -1)
  $K get "$pod" -n default -o json | jq -S "$norm_pod" > "$OUT/$tier-pod.json"
  $K get "$pod" -n default -o json --show-managed-fields | jq -S '[.metadata.managedFields[]? | {manager, operation, subresource}]' > "$OUT/$tier-managers.json"
  $K get events -n default -o json | jq -S '[.items[] | select(.reason == "SuccessfulCreate") | del(.metadata, .involvedObject.uid, .involvedObject.resourceVersion, .firstTimestamp, .lastTimestamp, .eventTime, .message)] | .[0]' > "$OUT/$tier-event.json"
  # Scale down and adoption, each tier doing its own.
  $K scale rs web -n default --replicas=1 > /dev/null
  for _ in $(seq 1 120); do [ "$($K get pods -n default --no-headers 2>/dev/null | wc -l)" -le 1 ] && break; sleep 0.5; done
  left=$($K get pods -n default --no-headers | wc -l)
  $K run stray -n default --image=nginx --labels=app=web --overrides='{"spec":{"tolerations":[{"operator":"Exists"}]}}' > /dev/null
  owner=""
  for _ in $(seq 1 60); do
    # Adopted, then one of the two deleted: the ReplicaSet wants one.
    owner=$($K get pod stray -n default -o jsonpath='{.metadata.ownerReferences[0].name}' 2>/dev/null || echo deleted)
    [ -n "$owner" ] && break; sleep 0.5
  done
  for _ in $(seq 1 60); do [ "$($K get pods -n default --no-headers 2>/dev/null | grep -vc Terminating)" -le 1 ] && break; sleep 0.5; done
  echo "tier $tier: scaled to 1 -> $left pod; a matching bare pod -> owner '$owner'; pods now $($K get pods -n default --no-headers | grep -vc Terminating); rs status $($K get rs web -n default -o jsonpath='{.status.replicas}/{.status.readyReplicas}')"
  hack/north/control-plane.sh stop "$RUN" > /dev/null
done
echo "--- pod, Tier A vs Tier B"
diff "$OUT/a-pod.json" "$OUT/b-pod.json" && echo "identical ($(wc -l < "$OUT/a-pod.json") lines of normalized JSON)"
echo "--- ReplicaSet status"
diff "$OUT/a-rs-status.json" "$OUT/b-rs-status.json" && echo identical
echo "--- SuccessfulCreate event"
diff "$OUT/a-event.json" "$OUT/b-event.json" && echo identical
echo "--- managedFields managers (A, then B)"
jq -c . "$OUT/a-managers.json" "$OUT/b-managers.json"
