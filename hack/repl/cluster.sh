#!/usr/bin/env bash
# Three Karavel gateways as one replicated store (ARCHITECTURE.md §7,
# Phase 2), on this machine: replica i serves the API on 127.0.0.1:645i
# (plain HTTP, the harness door) and talks to its peers on 745i, with its
# log and snapshots in <run-dir>/data-i.
#
# Usage: hack/repl/cluster.sh start <run-dir>            all three
#        hack/repl/cluster.sh start-one <run-dir> <i>    one (again, after a kill)
#        hack/repl/cluster.sh kill <run-dir> <i>         kill -9 replica i
#        hack/repl/cluster.sh pause|resume <run-dir> <i> SIGSTOP / SIGCONT replica i (a replica
#                                                        that stops hearing and being heard, then
#                                                        wakes believing nothing has changed)
#        hack/repl/cluster.sh leader <run-dir>           print the leading replica's number
#        hack/repl/cluster.sh status <run-dir>           each replica's last status line
#        hack/repl/cluster.sh stop <run-dir>
# Env: KARAVEL_BENCH (target/release/karavel-bench), GATEWAY_ARGS (more
# flags for every gateway, e.g. "--fsync false" or "--snapshot-log-mib 8"),
# STATS_SECS (2).
set -euo pipefail
cd "$(dirname "$0")/../.."
KB=${KARAVEL_BENCH:-target/release/karavel-bench}
PEERS=1=127.0.0.1:7451,2=127.0.0.1:7452,3=127.0.0.1:7453
cmd=$1; RUN=$2
start_one() {
  local i=$1
  mkdir -p "$RUN/logs" "$RUN/data-$i"
  nohup "$KB" gateway --scheduler --tls false --listen "127.0.0.1:645$i" --workers 2 \
    --run-dir "$RUN/gw-$i" --data-dir "$RUN/data-$i" --stats-secs "${STATS_SECS:-2}" \
    --raft-id "$i" --raft-listen "127.0.0.1:745$i" --raft-peers "$PEERS" ${GATEWAY_ARGS:-} \
    >> "$RUN/logs/gw-$i.log" 2>&1 &
  echo $! > "$RUN/gw-$i.pid"
}
# The replica that says it is leading, among those that answer (a killed
# or paused one does not).
leader() {
  local i
  for _ in $(seq 1 150); do
    for i in 1 2 3; do
      [ "$(curl -s --max-time 0.3 "http://127.0.0.1:645$i/karavel/replica" 2>/dev/null | jq -r '.leading' 2>/dev/null)" = true ] && { echo "$i"; return 0; }
    done
    sleep 0.1
  done
  return 1
}
case "$cmd" in
start)
  mkdir -p "$RUN"; RUN=$(cd "$RUN" && pwd)
  for i in 1 2 3; do start_one "$i"; done
  l=$(leader) || { echo "no leader; see $RUN/logs" >&2; exit 1; }
  echo "replicas up: http://127.0.0.1:6451 :6452 :6453; replica $l leads"
  ;;
start-one) RUN=$(cd "$RUN" && pwd); start_one "$3";;
kill) kill -9 "$(cat "$RUN/gw-$3.pid")" 2>/dev/null || true;;
pause) kill -STOP "$(cat "$RUN/gw-$3.pid")" 2>/dev/null || true;;
resume) kill -CONT "$(cat "$RUN/gw-$3.pid")" 2>/dev/null || true;;
leader) leader;;
status)
  for i in 1 2 3; do
    if kill -0 "$(cat "$RUN/gw-$i.pid" 2>/dev/null)" 2>/dev/null; then grep -E '^  replica' "$RUN/logs/gw-$i.log" | tail -1; else echo "  replica $i: down"; fi
  done
  ;;
stop)
  for i in 1 2 3; do
    [ -f "$RUN/gw-$i.pid" ] || continue
    pid=$(cat "$RUN/gw-$i.pid"); kill "$pid" 2>/dev/null || true
    for _ in $(seq 1 20); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
    kill -9 "$pid" 2>/dev/null || true; rm -f "$RUN/gw-$i.pid"
  done
  echo stopped
  ;;
*) echo "usage: $0 start|start-one|kill|pause|resume|leader|status|stop <run-dir> [i]" >&2; exit 2;;
esac
