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
# And, asked for by name, faults that leave every process running and
# serving its clients while the replicas cannot all hear each other:
#   - partition-leader: the leader is cut off from both followers, which
#     elect one of themselves; the old leader goes on being asked;
#   - partition-follower: a follower is cut off from the other two;
#   - partition-bridge: the link between the leader and one follower is
#     cut, both still reaching the third replica;
#   - one-way: what the leader sends reaches nobody, while it still
#     hears what the followers send;
#   - slow-disk: the leader's log takes 300 ms over every sync.
# The checker then decides whether any client saw something a single
# copy of the store could not have shown it.
#
# Usage: hack/repl/lincheck.sh [seconds] [faults]    (40; faults: any of pause-leader kill-leader
#        pause-follower kill-follower pause-two kill-two, default all in that order; also
#        partition-leader partition-follower partition-bridge one-way slow-disk; or "none";
#        "every" is all eleven)
# Env: RUN (target/repl-lincheck), CLIENTS (3 per replica), KEEP, GATEWAY_ARGS: more flags for
# every gateway. "--snapshot-log-mib 1" makes replicas snapshot and purge every few thousand
# writes, so restarts load snapshots and laggards are sent them. "--unsafe-local-reads" turns
# the read barrier off: the negative control, which this check must fail.
set -euo pipefail
cd "$(dirname "$0")/../.."
SECS=${1:-40}; FAULTS=${2:-"pause-leader kill-leader pause-follower kill-follower pause-two kill-two"}
[ "$FAULTS" != every ] || FAULTS="pause-leader partition-leader kill-leader one-way pause-follower partition-follower kill-follower partition-bridge pause-two slow-disk kill-two"
RUN=${RUN:-target/repl-lincheck}
C=hack/repl/cluster.sh
[ -x target/lincheck ] || (cd hack/repl/lincheck && go build -o ../../../target/lincheck .)
$C stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN"
trap '[ "${KEEP:-0}" = 1 ] || { $C heal "$RUN"; for i in 1 2 3; do $C resume "$RUN" $i; done; $C stop "$RUN" > /dev/null 2>&1; }' EXIT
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
        partition-leader)   v=$($C leader "$RUN"); echo "  nemesis: cut the leader (replica $v) off from both followers 4 s"; for w in 1 2 3; do [ "$w" = "$v" ] || { $C cut "$RUN" "$v" "$w"; $C cut "$RUN" "$w" "$v"; }; done; sleep 4; $C heal "$RUN";;
        partition-follower) v=$(follower); echo "  nemesis: cut a follower (replica $v) off from the other two 4 s"; for w in 1 2 3; do [ "$w" = "$v" ] || { $C cut "$RUN" "$v" "$w"; $C cut "$RUN" "$w" "$v"; }; done; sleep 4; $C heal "$RUN";;
        partition-bridge)   v=$($C leader "$RUN"); w=$(follower); echo "  nemesis: cut the link between the leader (replica $v) and replica $w 4 s"; $C cut "$RUN" "$v" "$w"; $C cut "$RUN" "$w" "$v"; sleep 4; $C heal "$RUN";;
        one-way)            v=$($C leader "$RUN"); echo "  nemesis: the leader (replica $v) is heard by nobody, and hears 4 s"; for w in 1 2 3; do [ "$w" = "$v" ] || $C cut "$RUN" "$v" "$w"; done; sleep 4; $C heal "$RUN";;
        slow-disk)          v=$($C leader "$RUN"); echo "  nemesis: the leader's (replica $v) log takes 300 ms a sync, 4 s"; $C slow-disk "$RUN" "$v" 300; sleep 4; $C heal "$RUN";;
      esac
      sleep 2.5
    done
  done
fi
rc=0; wait "$checker" || rc=$?
cat "$RUN/lincheck.out"
exit "$rc"
