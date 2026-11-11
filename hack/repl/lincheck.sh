#!/usr/bin/env bash
# Is the replicated store linearizable under faults? Three gateways as
# one store (hack/repl/cluster.sh), clients on every replica writing,
# reading and listing a few registers (hack/repl/lincheck), and a nemesis
# that, one fault at a time with a pause between:
#   - pauses the leader (SIGSTOP) for longer than an election, then lets
#     it go: it wakes still believing it leads, with clients waiting on it;
#   - kills the leader (SIGKILL) and starts it again;
#   - pauses a follower, so it falls behind and then catches up;
#   - kills a follower and starts it again;
#   - pauses both followers, leaving a leader that cannot prove it leads;
#   - kills the leader and a follower at once: no quorum until they return.
# The checker then decides whether any client saw something a single
# copy of the store could not have shown it.
#
# Usage: hack/repl/lincheck.sh [seconds] [faults]    (40; faults: any of pause-leader kill-leader
#        pause-follower kill-follower pause-two kill-two, default all in that order; or "none")
# Env: RUN (target/repl-lincheck), CLIENTS (3 per replica), KEEP, GATEWAY_ARGS: more flags for
# every gateway. "--snapshot-log-mib 1" makes replicas snapshot and purge every few thousand
# writes, so restarts load snapshots and laggards are sent them. "--unsafe-local-reads" turns
# the read barrier off: the negative control, which this check must fail.
set -euo pipefail
cd "$(dirname "$0")/../.."
SECS=${1:-40}; FAULTS=${2:-"pause-leader kill-leader pause-follower kill-follower pause-two kill-two"}
RUN=${RUN:-target/repl-lincheck}
C=hack/repl/cluster.sh
[ -x target/lincheck ] || (cd hack/repl/lincheck && go build -o ../../../target/lincheck .)
$C stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN"
trap '[ "${KEEP:-0}" = 1 ] || { for i in 1 2 3; do $C resume "$RUN" $i; done; $C stop "$RUN" > /dev/null 2>&1; }' EXIT
$C start "$RUN"

target/lincheck -urls http://127.0.0.1:6451,http://127.0.0.1:6452,http://127.0.0.1:6453 \
  -duration "${SECS}s" -clients "${CLIENTS:-3}" -history "$RUN/history.jsonl" > "$RUN/lincheck.out" 2>&1 &
checker=$!

follower() { local l; l=$($C leader "$RUN"); for i in 1 2 3; do [ "$i" != "$l" ] && { echo "$i"; return; }; done; }
if [ "$FAULTS" != none ]; then
  sleep 3
  t0=$SECONDS
  while [ $((SECONDS - t0)) -lt $((SECS - 9)) ]; do
    for f in $FAULTS; do
      [ $((SECONDS - t0)) -lt $((SECS - 9)) ] || break
      case "$f" in
        pause-leader)   v=$($C leader "$RUN"); echo "  nemesis: pause leader (replica $v) 2.5 s"; $C pause "$RUN" "$v"; sleep 2.5; $C resume "$RUN" "$v";;
        kill-leader)    v=$($C leader "$RUN"); echo "  nemesis: kill leader (replica $v), back after 2 s"; $C kill "$RUN" "$v"; sleep 2; $C start-one "$RUN" "$v";;
        pause-follower) v=$(follower); echo "  nemesis: pause follower (replica $v) 2.5 s"; $C pause "$RUN" "$v"; sleep 2.5; $C resume "$RUN" "$v";;
        kill-follower)  v=$(follower); echo "  nemesis: kill follower (replica $v), back after 2 s"; $C kill "$RUN" "$v"; sleep 2; $C start-one "$RUN" "$v";;
        kill-two)       v=$($C leader "$RUN"); w=$(follower); echo "  nemesis: kill leader and a follower (replicas $v, $w): no quorum for 2 s"; $C kill "$RUN" "$v"; $C kill "$RUN" "$w"; sleep 2; $C start-one "$RUN" "$v"; $C start-one "$RUN" "$w"; sleep 2;;
        pause-two)      v=$(follower); for w in 1 2 3; do [ "$w" != "$v" ] && [ "$w" != "$($C leader "$RUN")" ] && break; done; echo "  nemesis: pause both followers (replicas $v, $w) 2.5 s: the leader is alone"; $C pause "$RUN" "$v"; $C pause "$RUN" "$w"; sleep 2.5; $C resume "$RUN" "$v"; $C resume "$RUN" "$w";;
      esac
      sleep 2.5
    done
  done
fi
rc=0; wait "$checker" || rc=$?
cat "$RUN/lincheck.out"
exit "$rc"
