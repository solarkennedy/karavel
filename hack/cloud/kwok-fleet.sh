#!/usr/bin/env bash
# Run the kwok fleet for `karavel-bench cluster --external` (or any gateway)
# on remote hosts: ships the run dir (CA, client certs, kubeconfigs with
# relative paths), the kwok binary and the stage files to each host and
# starts that host's share of the kwok processes. Group g (nodes labelled
# kwok-group=g) runs on host g % <number of hosts>.
#
# Usage: hack/cloud/kwok-fleet.sh start <run-dir> <procs> <host>...
#        hack/cloud/kwok-fleet.sh stop <host>...
#        hack/cloud/kwok-fleet.sh cpu <host>...     # "<hostname> <kwok CPU seconds> <kwok processes>" per host
# Env: KWOK_BIN (target/tools/kwok), REMOTE_DIR (\$HOME/karavel-kwok on the remote, or
# $KWOK_REMOTE_DIR), GOMAXPROCS (4, what k8s-1M used), LEASE_SECONDS (40),
# KWOK_V (WARN), SSH_OPTS.
set -euo pipefail
cd "$(dirname "$0")/../.."
cmd=$1; shift
KWOK_BIN=${KWOK_BIN:-target/tools/kwok}
# Default under the remote $HOME: /tmp is noexec on some boxes (DSM).
D=${REMOTE_DIR:-${KWOK_REMOTE_DIR:-\$HOME/karavel-kwok}}
GOMAXPROCS=${GOMAXPROCS:-4}
LEASE_SECONDS=${LEASE_SECONDS:-40}
KWOK_V=${KWOK_V:-WARN}
SSH="ssh ${SSH_OPTS:--o ServerAliveInterval=15}"
STAGES=crates/karavel-bench/kwok-stages

case "$cmd" in
start)
  RUN=$1; PROCS=$2; shift 2
  HOSTS=("$@"); H=${#HOSTS[@]}
  [ "$H" -gt 0 ] || { echo "no hosts" >&2; exit 2; }
  B=target/kwok-fleet-bundle
  rm -rf "$B"; mkdir -p "$B/run" "$B/kwok-stages"
  cp "$RUN"/ca.pem "$RUN"/kubeconfig-* "$B/run/" 2>/dev/null || true
  cp "$RUN"/client-*.pem "$B/run/" 2>/dev/null || true
  cp "$KWOK_BIN" "$B/kwok"
  cp "$STAGES"/*.yaml "$B/kwok-stages/"
  cat > "$B/start.sh" <<SH
#!/bin/sh
# start.sh <host-index> <hosts> <procs>
h=\$1; H=\$2; P=\$3; D=$D
cd \$D
ulimit -n \$(ulimit -Hn) 2>/dev/null
for p in \$(ps -eo pid,comm | awk '\$2=="kwok"{print \$1}'); do kill \$p 2>/dev/null; done
sleep 1
g=\$h
n=0
while [ \$g -lt \$P ]; do
  port=\$((10247 + g))
  GOMAXPROCS=$GOMAXPROCS nohup \$D/kwok \\
    --config=\$D/kwok-stages/node-initialize.yaml \\
    --config=\$D/kwok-stages/node-heartbeat-with-lease.yaml \\
    --config=\$D/kwok-stages/pod-ready.yaml \\
    --config=\$D/kwok-stages/pod-complete.yaml \\
    --config=\$D/kwok-stages/pod-delete.yaml \\
    --kubeconfig=\$D/run/kubeconfig-\$g \\
    --manage-nodes-with-label-selector=kwok-group=\$g \\
    --node-ip=127.0.0.1 --node-port=\$port --server-address=127.0.0.1:\$port \\
    --cidr=10.0.0.1/24 --node-lease-duration-seconds=$LEASE_SECONDS --v=$KWOK_V \\
    > \$D/kwok-\$g.log 2>&1 &
  n=\$((n + 1))
  g=\$((g + H))
done
echo "\$(hostname): started \$n kwok process(es)"
SH
  chmod +x "$B/start.sh"
  i=0
  for host in "${HOSTS[@]}"; do
    $SSH "$host" "mkdir -p $D" </dev/null
    tar -C "$B" -czf - . | $SSH "$host" "tar -C $D -xzf -"
    $SSH "$host" "sh $D/start.sh $i $H $PROCS" </dev/null
    i=$((i + 1))
  done
  ;;
stop)
  for host in "$@"; do
    $SSH "$host" "for p in \$(ps -eo pid,comm | awk '\$2==\"kwok\"{print \$1}'); do kill \$p; done; echo \$(hostname): stopped" </dev/null
  done
  ;;
cpu)
  # Cumulative user+system CPU seconds of all kwok processes on each host,
  # and how many are running (fewer than started: one died).
  for host in "$@"; do
    $SSH "$host" "echo \$(hostname) \$(ps -eo comm,cputimes 2>/dev/null | awk '\$1==\"kwok\"{s+=\$2;n++} END{print s+0, n+0}')" </dev/null
  done
  ;;
*) echo "usage: $0 start <run-dir> <procs> <host>... | stop <host>... | cpu <host>..." >&2; exit 2;;
esac
