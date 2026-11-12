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
#        hack/repl/cluster.sh add <run-dir> <i>          start a blank replica i (4..9) and have the
#                                                        leader add it: sent the state, then a voter
#        hack/repl/cluster.sh remove <run-dir> <i>       have the leader remove replica i (itself
#                                                        too), then stop it if it runs
#        hack/repl/cluster.sh cut <run-dir> <i> <j>      requests from replica i to replica j go nowhere
#                                                        (one direction; cut j i as well for the link)
#        hack/repl/cluster.sh heal <run-dir>             undo every cut and slow disk
#        hack/repl/cluster.sh slow-disk <run-dir> <i> <ms>   replica i's log waits ms before each sync
#        hack/repl/cluster.sh leader <run-dir>           print the leading replica's number
#        hack/repl/cluster.sh status <run-dir>           each replica's last status line
#        hack/repl/cluster.sh stop <run-dir>
# Env: KARAVEL_BENCH (target/release/karavel-bench), GATEWAY_ARGS (more
# flags for every gateway, e.g. "--fsync false" or "--snapshot-log-mib 8"),
# STATS_SECS (2), SIZE (3: how many replicas `start` forms the cluster of, 1..9),
# TLS (1 at `start`: the replicas talk to each other over TLS, with certificates
# minted into <run-dir>/raft-tls; replicas started or added later follow suit).
set -euo pipefail
cd "$(dirname "$0")/../.."
KB=${KARAVEL_BENCH:-target/release/karavel-bench}
cmd=$1; RUN=$2
# The replicas this run directory has started and not removed.
ids() { ls "$RUN"/gw-*.pid 2> /dev/null | sed 's/.*gw-\([0-9]\)\.pid/\1/' | sort; }
start_one() {
  local i=$1 how
  mkdir -p "$RUN/logs" "$RUN/data-$i"
  # A replica of the cluster as it was formed names its peers; one added
  # later joins, and learns them from the leader.
  if [ -e "$RUN/joined-$i" ]; then how="--raft-join"; else how="--raft-peers $(cat "$RUN/peers")"; fi
  if [ -d "$RUN/raft-tls" ]; then
    [ -e "$RUN/raft-tls/replica-$i.pem" ] || "$KB" certs --dir "$RUN/raft-tls" --replica "$i" > /dev/null
    how="$how --raft-tls-ca $RUN/raft-tls/ca.pem --raft-tls-cert $RUN/raft-tls/replica-$i.pem --raft-tls-key $RUN/raft-tls/replica-$i-key.pem"
  fi
  # Faults on request, for the checker: files in <run-dir>/faults
  # (crates/karavel-repl/src/faults.rs; `cut`, `heal` and `slow-disk` below).
  mkdir -p "$RUN/faults"
  KARAVEL_FAULTS="$RUN/faults" nohup "$KB" gateway --scheduler --tls false --listen "127.0.0.1:645$i" --workers 2 \
    --run-dir "$RUN/gw-$i" --data-dir "$RUN/data-$i" --stats-secs "${STATS_SECS:-2}" \
    --raft-id "$i" --raft-listen "127.0.0.1:745$i" $how ${GATEWAY_ARGS:-} \
    >> "$RUN/logs/gw-$i.log" 2>&1 &
  echo $! > "$RUN/gw-$i.pid"
}
# The replica that says it is leading, among those that answer (a killed
# or paused one does not).
leader() {
  local i
  for _ in $(seq 1 150); do
    for i in $(ids); do
      [ "$(curl -s --max-time 0.3 "http://127.0.0.1:645$i/karavel/replica" 2>/dev/null | jq -r '.leading' 2>/dev/null)" = true ] && { echo "$i"; return 0; }
    done
    sleep 0.1
  done
  return 1
}
case "$cmd" in
start)
  mkdir -p "$RUN"; RUN=$(cd "$RUN" && pwd)
  n=${SIZE:-3}
  for i in $(seq 1 "$n"); do printf '%s=127.0.0.1:745%s\n' "$i" "$i"; done | paste -sd, > "$RUN/peers"
  [ "${TLS:-0}" != 1 ] || mkdir -p "$RUN/raft-tls"
  for i in $(seq 1 "$n"); do start_one "$i"; done
  l=$(leader) || { echo "no leader; see $RUN/logs" >&2; exit 1; }
  echo "replicas up: http://127.0.0.1:6451$(for i in $(seq 2 "$n"); do printf ' :645%s' "$i"; done); replica $l leads"
  ;;
add)
  RUN=$(cd "$RUN" && pwd); i=$3
  [ ! -e "$RUN/data-$i" ] || { echo "replica $i has been here before: a new replica takes a new number" >&2; exit 1; }
  touch "$RUN/joined-$i"; start_one "$i"
  for _ in $(seq 1 100); do curl -s --max-time 0.3 -o /dev/null "http://127.0.0.1:645$i/karavel/replica" && break; sleep 0.1; done
  for _ in $(seq 1 20); do
    l=$(leader) || break
    out=$(curl -s --max-time 120 -w '\n%{http_code}' -X POST "http://127.0.0.1:645$l/karavel/replicas" -d "{\"id\":$i,\"addr\":\"127.0.0.1:745$i\"}" || true)
    [ "${out##*$'\n'}" = 200 ] && { echo "replica $i added by replica $l; voters: $(echo "${out%$'\n'*}" | jq -c '.voters | keys')"; exit 0; }
    sleep 0.5
  done
  echo "replica $i was not added: ${out:-no leader}" >&2; exit 1
  ;;
remove)
  RUN=$(cd "$RUN" && pwd); i=$3
  for _ in $(seq 1 20); do
    l=$(leader) || break
    out=$(curl -s --max-time 30 -w '\n%{http_code}' -X DELETE "http://127.0.0.1:645$l/karavel/replicas/$i" || true)
    if [ "${out##*$'\n'}" = 200 ]; then
      kill "$(cat "$RUN/gw-$i.pid" 2> /dev/null)" 2> /dev/null || true; rm -f "$RUN/gw-$i.pid"
      echo "replica $i removed by replica $l; voters: $(echo "${out%$'\n'*}" | jq -c '.voters | keys')"; exit 0
    fi
    sleep 0.5
  done
  echo "replica $i was not removed: ${out:-no leader}" >&2; exit 1
  ;;
start-one) RUN=$(cd "$RUN" && pwd); start_one "$3";;
kill) kill -9 "$(cat "$RUN/gw-$3.pid")" 2>/dev/null || true;;
pause) kill -STOP "$(cat "$RUN/gw-$3.pid")" 2>/dev/null || true;;
resume) kill -CONT "$(cat "$RUN/gw-$3.pid")" 2>/dev/null || true;;
cut) mkdir -p "$RUN/faults"; touch "$RUN/faults/drop-$3-$4";;
heal) rm -f "$RUN"/faults/drop-* "$RUN"/faults/slow-disk-*;;
slow-disk) mkdir -p "$RUN/faults"; echo "$4" > "$RUN/faults/slow-disk-$3";;
leader) leader;;
status)
  for i in $(ids); do
    if kill -0 "$(cat "$RUN/gw-$i.pid" 2>/dev/null)" 2>/dev/null; then grep -E '^  replica' "$RUN/logs/gw-$i.log" | tail -1; else echo "  replica $i: down"; fi
  done
  ;;
stop)
  for i in $(ids); do
    [ -f "$RUN/gw-$i.pid" ] || continue
    pid=$(cat "$RUN/gw-$i.pid"); kill "$pid" 2>/dev/null || true
    for _ in $(seq 1 20); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
    kill -9 "$pid" 2>/dev/null || true; rm -f "$RUN/gw-$i.pid"
  done
  echo stopped
  ;;
*) echo "usage: $0 start|start-one|add|remove|kill|pause|resume|cut|heal|slow-disk|leader|status|stop <run-dir> [i]" >&2; exit 2;;
esac
