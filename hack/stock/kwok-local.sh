#!/usr/bin/env bash
# Local kwok processes against a control plane, the way the fleet script
# runs them remotely: hack/stock/kwok-local.sh start <run-dir> <procs> |
# stop. Group g uses <run-dir>/kubeconfig-<g>; logs in <run-dir>/kwok-<g>.log.
set -euo pipefail
cd "$(dirname "$0")/../.."
KWOK_BIN=${KWOK_BIN:-target/tools/kwok}
STAGES=crates/karavel-bench/kwok-stages
GOMAXPROCS=${GOMAXPROCS:-4}
LEASE_SECONDS=${LEASE_SECONDS:-40}
case "$1" in
start)
  RUN=$2; PROCS=$3
  for g in $(seq 0 $((PROCS - 1))); do
    port=$((10247 + g))
    GOMAXPROCS=$GOMAXPROCS nohup "$KWOK_BIN" \
      --config=$STAGES/node-initialize.yaml --config=$STAGES/node-heartbeat-with-lease.yaml \
      --config=$STAGES/pod-ready.yaml --config=$STAGES/pod-complete.yaml --config=$STAGES/pod-delete.yaml \
      --kubeconfig="$RUN/kubeconfig-$g" --manage-nodes-with-label-selector="kwok-group=$g" \
      --node-ip=127.0.0.1 --node-port=$port --server-address=127.0.0.1:$port \
      --cidr=10.0.0.1/24 --node-lease-duration-seconds=$LEASE_SECONDS --v=WARN \
      > "$RUN/kwok-$g.log" 2>&1 &
    echo $! >> "$RUN/kwok.pids"
  done
  echo "started $PROCS kwok process(es)"
  ;;
stop)
  RUN=$2
  [ -f "$RUN/kwok.pids" ] && { xargs kill < "$RUN/kwok.pids" 2>/dev/null || true; rm -f "$RUN/kwok.pids"; }
  echo stopped
  ;;
*) echo "usage: $0 start <run-dir> <procs> | stop <run-dir>" >&2; exit 2;;
esac
