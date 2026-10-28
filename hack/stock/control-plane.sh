#!/usr/bin/env bash
# The stock control plane for the comparison run: etcd, kube-apiserver,
# kube-scheduler and kube-controller-manager from the pinned Kubernetes
# release (hack/fetch-tools.sh), with a dev CA minted by `karavel-bench
# certs`, serving the same kwok fleet and the same driver
# (hack/stock/driver) as the Karavel gateway. Same knobs on both sides is
# the point; every flag that is a choice is listed under KNOBS.
#
# Usage: hack/stock/control-plane.sh start <run-dir> <advertise-ip> <kwok-procs>
#        hack/stock/control-plane.sh stop <run-dir>
#        hack/stock/control-plane.sh status <run-dir>
# Env: TOOLS (target/tools), KARAVEL_BENCH (target/release/karavel-bench),
# ETCD_DATA (<run-dir>/etcd), and the KNOBS below.
set -euo pipefail
cd "$(dirname "$0")/../.."
# stage.sh exports GOMAXPROCS=4 for the kwok fleet; the stock control
# plane gets upstream's default (all cores), as on any real box.
unset GOMAXPROCS
TOOLS=${TOOLS:-target/tools}
KB=${KARAVEL_BENCH:-target/release/karavel-bench}

# KNOBS (defaults are upstream's unless noted; k8s-1M's choices in comments).
MAX_INFLIGHT=${MAX_INFLIGHT:-3000}                 # upstream 400; k8s-1M raised it (value not published)
MAX_MUTATING_INFLIGHT=${MAX_MUTATING_INFLIGHT:-1000} # upstream 200
WATCH_CACHE=${WATCH_CACHE:-true}
FEATURE_GATES=${FEATURE_GATES:-}                   # k8s-1M: BtreeWatchCache=false (1.32); gone in 1.37
PERCENTAGE_NODES_TO_SCORE=${PERCENTAGE_NODES_TO_SCORE:-5} # k8s-1M: 5
NODE_MONITOR_GRACE=${NODE_MONITOR_GRACE:-50s}      # upstream default, what karavel-gateway::lifecycle uses
ETCD_FSYNC=${ETCD_FSYNC:-true}                     # k8s-1M used mem_etcd (no durability); Karavel fsyncs, so does this
SCHEDULER_QPS=${SCHEDULER_QPS:-5000}               # upstream 50/100: a 50 QPS scheduler would be the benchmark
SCHEDULER_BURST=${SCHEDULER_BURST:-10000}
SCHEDULER_PARALLELISM=${SCHEDULER_PARALLELISM:-16}

cmd=$1; shift
case "$cmd" in
start)
  RUN=$1; IP=$2; PROCS=${3:-0}
  mkdir -p "$RUN/logs" "${ETCD_DATA:-$RUN/etcd}"
  RUN=$(cd "$RUN" && pwd)
  # Certificates: one CA, the serving cert, admin (system:masters), the
  # scheduler and controller-manager identities, and the kwok fleet.
  "$KB" certs --dir "$RUN" --advertise "$IP:6443" \
    --client "admin@system:masters,system:kube-scheduler@system:kube-scheduler,system:kube-controller-manager@system:kube-controller-manager" \
    --kwok-procs "$PROCS"
  # Service account signing key (required by kube-apiserver).
  [ -f "$RUN/sa.key" ] || openssl genrsa -out "$RUN/sa.key" 2048 2>/dev/null
  openssl rsa -in "$RUN/sa.key" -pubout -out "$RUN/sa.pub" 2>/dev/null

  nohup "$TOOLS/etcd" --name stock --data-dir "${ETCD_DATA:-$RUN/etcd}" \
    --listen-client-urls http://127.0.0.1:2379 --advertise-client-urls http://127.0.0.1:2379 \
    --listen-peer-urls http://127.0.0.1:2380 \
    --quota-backend-bytes 8589934592 --auto-compaction-retention 10m \
    $( [ "$ETCD_FSYNC" = true ] || echo --unsafe-no-fsync ) \
    > "$RUN/logs/etcd.log" 2>&1 &
  echo $! > "$RUN/etcd.pid"

  nohup "$TOOLS/kube-apiserver" \
    --etcd-servers=http://127.0.0.1:2379 \
    --bind-address=0.0.0.0 --secure-port=6443 --advertise-address="$IP" \
    --tls-cert-file="$RUN/server.pem" --tls-private-key-file="$RUN/server-key.pem" \
    --client-ca-file="$RUN/ca.pem" \
    --authorization-mode=AlwaysAllow \
    --service-account-key-file="$RUN/sa.pub" --service-account-signing-key-file="$RUN/sa.key" \
    --service-account-issuer=https://kubernetes.default.svc \
    --service-cluster-ip-range=10.96.0.0/12 \
    --enable-admission-plugins=NamespaceLifecycle,DefaultTolerationSeconds,TaintNodesByCondition,DefaultStorageClass \
    --disable-admission-plugins=ServiceAccount \
    --max-requests-inflight="$MAX_INFLIGHT" --max-mutating-requests-inflight="$MAX_MUTATING_INFLIGHT" \
    --watch-cache="$WATCH_CACHE" \
    ${FEATURE_GATES:+--feature-gates="$FEATURE_GATES"} \
    --enable-priority-and-fairness=false \
    --profiling=false \
    > "$RUN/logs/kube-apiserver.log" 2>&1 &
  echo $! > "$RUN/kube-apiserver.pid"

  for i in $(seq 1 120); do
    curl -sk --cert "$RUN/client-admin.pem" --key "$RUN/client-admin-key.pem" \
      "https://127.0.0.1:6443/healthz" 2>/dev/null | grep -q ok && break
    sleep 1
  done
  curl -sk --cert "$RUN/client-admin.pem" --key "$RUN/client-admin-key.pem" "https://127.0.0.1:6443/healthz" | grep -q ok \
    || { echo "kube-apiserver did not come up; see $RUN/logs/kube-apiserver.log" >&2; exit 1; }

  cat > "$RUN/scheduler-config.yaml" <<YAML
apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
clientConnection:
  kubeconfig: $RUN/kubeconfig-system_kube-scheduler
  qps: $SCHEDULER_QPS
  burst: $SCHEDULER_BURST
percentageOfNodesToScore: $PERCENTAGE_NODES_TO_SCORE
parallelism: $SCHEDULER_PARALLELISM
leaderElection:
  leaderElect: false
YAML
  nohup "$TOOLS/kube-scheduler" --config="$RUN/scheduler-config.yaml" \
    --authentication-kubeconfig="$RUN/kubeconfig-system_kube-scheduler" \
    --authorization-kubeconfig="$RUN/kubeconfig-system_kube-scheduler" \
    --secure-port=0 --v=1 \
    > "$RUN/logs/kube-scheduler.log" 2>&1 &
  echo $! > "$RUN/kube-scheduler.pid"

  # Only the controllers the comparison needs: node lifecycle (the
  # counterpart of karavel-gateway::lifecycle) and garbage collection.
  nohup "$TOOLS/kube-controller-manager" \
    --kubeconfig="$RUN/kubeconfig-system_kube-controller-manager" \
    --authentication-kubeconfig="$RUN/kubeconfig-system_kube-controller-manager" \
    --authorization-kubeconfig="$RUN/kubeconfig-system_kube-controller-manager" \
    --controllers=node-lifecycle-controller,garbage-collector-controller \
    --node-monitor-grace-period="$NODE_MONITOR_GRACE" \
    --kube-api-qps=1000 --kube-api-burst=2000 \
    --leader-elect=false --secure-port=0 --use-service-account-credentials=false \
    > "$RUN/logs/kube-controller-manager.log" 2>&1 &
  echo $! > "$RUN/kube-controller-manager.pid"
  echo "stock control plane up: https://$IP:6443, admin kubeconfig $RUN/kubeconfig-admin, kwok kubeconfigs $RUN/kubeconfig-<g>"
  ;;
stop)
  RUN=$1
  # kube-apiserver drains for up to a minute on SIGTERM and may not exit at
  # all without clients going away; wait, then SIGKILL, so the port is free.
  for p in kube-controller-manager kube-scheduler kube-apiserver etcd; do
    [ -f "$RUN/$p.pid" ] || continue
    pid=$(cat "$RUN/$p.pid")
    kill "$pid" 2>/dev/null || true
    for i in $(seq 1 20); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
    kill -9 "$pid" 2>/dev/null || true
    rm -f "$RUN/$p.pid"
  done
  echo stopped
  ;;
status)
  RUN=$1
  for p in etcd kube-apiserver kube-scheduler kube-controller-manager; do
    if [ -f "$RUN/$p.pid" ] && kill -0 "$(cat "$RUN/$p.pid")" 2>/dev/null; then echo "$p: running ($(cat "$RUN/$p.pid"))"; else echo "$p: down"; fi
  done
  ;;
*) echo "usage: $0 start <run-dir> <advertise-ip> <kwok-procs> | stop <run-dir> | status <run-dir>" >&2; exit 2;;
esac
