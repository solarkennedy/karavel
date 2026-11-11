#!/usr/bin/env bash
# Phase 1b's measurement (ARCHITECTURE.md §11): the pod production path,
# ReplicaSet -> pods, with the stock controller over HTTP (Tier A:
# kube-controller-manager -> kube-apiserver -> the etcd seam) and with
# the same controller ported to the SDK door (Tier B: sdk/replicaset ->
# staging region -> applier). Same gateway, same apiserver, same kwok
# nodes, same ReplicaSet; only who runs the ReplicaSet controller differs.
#
# One ReplicaSet is scaled from 0 to R. Reported: seconds until R pods
# exist (the production path itself), until the ReplicaSet reports them
# all Ready (scheduler and kwok included, the same for both), and the CPU
# each control plane process spent until the pods existed.
#
# Usage: hack/sdk/bench.sh <a|b> [replicas] [nodes]      (20000, 200)
# Env: REPLICAS (the store as a Raft cluster of N, docs/phase2; needs no
# DATA), KCM_QPS (Tier A's client rate limit; upstream's default is 20, the
# north scripts use 1000), DATA (a directory: durable log with fsync;
# unset: in memory), PROCS (2 kwok processes), SDK_ARGS, WAIT_READY (1).
set -euo pipefail
cd "$(dirname "$0")/../.."
. hack/sdk/lib.sh
TIER=$1; R=${2:-20000}; N=${3:-200}; PROCS=${PROCS:-2}
RUN=${RUN:-target/sdk-bench}
K="target/tools/kubectl --kubeconfig $PWD/$RUN/apiserver/kubeconfig-admin"
hack/north/control-plane.sh stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN"
[ -n "${DATA:-}" ] && { rm -rf "$DATA" "$DATA"-[2-9]; mkdir -p "$DATA"; }
trap '[ "${KEEP:-0}" = 1 ] || hack/north/control-plane.sh stop "$RUN" > /dev/null 2>&1' EXIT
SDK=$([ "$TIER" = b ] && echo 1 || echo 0) hack/north/control-plane.sh start "$RUN" "$PROCS" > /dev/null
for _ in $(seq 1 60); do $K get --raw /readyz >/dev/null 2>&1 && break; sleep 0.5; done
for _ in $(seq 1 60); do $K get serviceaccount default -n default >/dev/null 2>&1 && break; sleep 0.5; done
make_nodes "$N" $(( (R + N - 1) / N + 10 ))

$K apply -f - > /dev/null <<YAML
apiVersion: apps/v1
kind: ReplicaSet
metadata: {name: bench, namespace: default}
spec:
  replicas: 0
  selector: {matchLabels: {app: bench}}
  template:
    metadata: {labels: {app: bench}}
    spec:
      terminationGracePeriodSeconds: 1
      tolerations: [{key: kwok.x-k8s.io/node, operator: Exists, effect: NoSchedule}]
      nodeSelector: {type: kwok}
      containers:
      - name: app
        image: registry.k8s.io/pause:3.10
        resources: {requests: {cpu: 10m, memory: 16Mi}}
YAML
sleep 2

# CPU seconds a process has used (user + system).
# (The apiserver's pid file holds the shell it was started from.)
cpu() { local pid
  if [ "$1" = kube-apiserver ]; then pid=$(pgrep -x kube-apiserver | head -1); else pid=$(cat "$RUN/$1.pid" 2>/dev/null); fi
  [ -n "$pid" ] || { echo 0; return; }
  awk -v hz="$(getconf CLK_TCK)" '{printf "%.2f", ($14 + $15) / hz}' "/proc/$pid/stat" 2>/dev/null || echo 0; }
PROCS_CP="gateway kube-apiserver kube-controller-manager karavel-controllers"
declare -A c0; for p in $PROCS_CP; do c0[$p]=$(cpu $p); done
count() { curl -sk --cert "$RUN/apiserver/client-admin.pem" --key "$RUN/apiserver/client-admin-key.pem" \
  "https://127.0.0.1:6444/api/v1/namespaces/default/pods?limit=1" | jq '(.metadata.remainingItemCount // 0) + (.items | length)'; }

t0=$(date +%s.%N)
$K scale rs bench -n default --replicas="$R" > /dev/null
half=""
while :; do
  n=$(count)
  [ -z "$half" ] && [ "$n" -ge $((R / 2)) ] && half=$(echo "$(date +%s.%N) - $t0" | bc)
  [ "$n" -ge "$R" ] && break
  sleep 0.02
done
created=$(echo "$(date +%s.%N) - $t0" | bc)
declare -A c1; for p in $PROCS_CP; do c1[$p]=$(cpu $p); done
ready="-"
if [ "${WAIT_READY:-1}" = 1 ]; then
  for _ in $(seq 1 3000); do
    [ "$($K get rs bench -n default -o jsonpath='{.status.readyReplicas}' 2>/dev/null)" = "$R" ] && { ready=$(echo "$(date +%s.%N) - $t0" | bc); break; }
    sleep 0.2
  done
fi
[ "${REPLICAS:-0}" -gt 0 ] && TIER="$TIER, $REPLICAS replica(s)"
printf 'tier %s%s: %d pods created in %.2f s (%.0f pods/s; half at %.2f s); all Ready at %s s\n' \
  "$TIER" "${DATA:+ (durable)}" "$R" "$created" "$(echo "$R / $created" | bc -l)" "$half" "$ready"
printf '  cpu until created:'
total=0
for p in $PROCS_CP; do d=$(echo "${c1[$p]} - ${c0[$p]}" | bc); total=$(echo "$total + $d" | bc); printf ' %s=%ss' "$p" "$d"; done
printf ' total=%ss (%.2f ms/pod)\n' "$total" "$(echo "$total * 1000 / $R" | bc -l)"
[ -f "$RUN/karavel-controllers.pid" ] && tail -1 "$RUN/logs/karavel-controllers.log" | sed 's/^/  /' || true
grep -E '^  sdk:' "$RUN/logs/gateway.log" | tail -1 || true
grep -E '^  (log|replica)' "$RUN/logs/gateway.log" | tail -1 | cut -c1-400 || true
