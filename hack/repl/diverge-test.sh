#!/usr/bin/env bash
# A replica whose state is not the leader's finds out and stops
# (docs/phase2/replication, "A replica that differs").
#
# Three gateways as one replicated store, the leader logging its state
# checksum five times a second, a writer keeping the state moving. One
# follower is restarted with a test hook that, a few seconds in, puts an
# object in its machine that no log entry created. Then:
#   - that replica must stop by itself, saying why, and leave DIVERGED
#     in its data directory;
#   - the other two must go on taking writes and comparing checksums;
#   - the stopped replica must refuse to start beside the marker;
#   - with the marker removed it must rebuild from its own disk, catch
#     up, pass the checks, and list what the others list.
#
# Usage: hack/repl/diverge-test.sh
# Env: RUN (target/repl-diverge), GATEWAY_ARGS, KEEP=1.
set -euo pipefail
export LC_ALL=C
cd "$(dirname "$0")/../.."
RUN=${RUN:-target/repl-diverge}
C=hack/repl/cluster.sh
export GATEWAY_ARGS="--raft-check-ms 200 ${GATEWAY_ARGS:-}"
$C stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN"
trap '[ "${KEEP:-0}" = 1 ] || { touch "$RUN/stop"; $C stop "$RUN" > /dev/null 2>&1; }' EXIT
$C start "$RUN"
api() { echo "http://127.0.0.1:645$1"; }
rep() { curl -s --max-time 2 "$(api "$1")/karavel/replica"; }
alive() { kill -0 "$(cat "$RUN/gw-$1.pid")" 2> /dev/null; }
fail() { echo "FAIL: $*" >&2; exit 1; }
wait_for() { # <seconds> <what> <command...>
  local n=$(($1 * 10)) what=$2; shift 2
  for _ in $(seq 1 "$n"); do "$@" && return 0; sleep 0.1; done
  fail "timed out: $what"
}

L=$($C leader "$RUN")
F=$(for i in 1 2 3; do [ "$i" = "$L" ] || { echo "$i"; break; }; done)
O=$(for i in 1 2 3; do [ "$i" = "$L" ] || [ "$i" = "$F" ] || echo "$i"; done)
writer() {
  local n=0 l=$L code
  while [ ! -e "$RUN/stop" ]; do
    n=$((n + 1))
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 -X POST -H 'content-type: application/json' \
      "$(api "$l")/api/v1/namespaces/default/configmaps" -d "{\"metadata\":{\"name\":\"w-$n\"},\"data\":{\"n\":\"$n\"}}" || true)
    [ "$code" = 201 ] && echo "w-$n" >> "$RUN/acked"
    sleep 0.02
  done
}
writer &

compared() { rep "$1" | jq -r '.checksCompared // 0'; }
more_compared() { [ "$(compared "$1")" -gt "$2" ]; }
wait_for 10 "replicas comparing checksums" more_compared "$F" 2
echo "replica $L leads; replicas compare checksums ($(compared "$F") so far on replica $F)"

# The follower again, with the hook.
$C kill "$RUN" "$F"; sleep 0.3
KARAVEL_TEST_DIVERGE_AFTER_SECS=3 $C start-one "$RUN" "$F"
t0=$EPOCHREALTIME
stopped() { ! alive "$F"; }
wait_for 30 "replica $F stopping itself" stopped
took=$(echo "$EPOCHREALTIME - $t0 - 3" | bc)
grep -q "fatal: replica $F: state differs from the leader's" "$RUN/logs/gw-$F.log" || fail "replica $F stopped without saying why"
[ -f "$RUN/data-$F/DIVERGED" ] || fail "no DIVERGED marker"
echo "replica $F stopped itself ${took}s after its state was changed:"
grep "fatal: replica $F" "$RUN/logs/gw-$F.log" | tail -1 | cut -c1-240 | sed 's/^/  /'

# The other two are untouched.
for i in $L $O; do alive "$i" || fail "replica $i is down"; done
c0=$(compared "$O"); a0=$(wc -l < "$RUN/acked")
wait_for 10 "the others comparing on" more_compared "$O" "$c0"
sleep 1
a1=$(wc -l < "$RUN/acked")
[ "$a1" -gt "$a0" ] || fail "writes stopped"
echo "replicas $L and $O carry on: $((a1 - a0)) writes acknowledged in the last second or so"

# It will not start beside the marker.
$C start-one "$RUN" "$F"
wait_for 10 "replica $F refusing to start" stopped
tail -5 "$RUN/logs/gw-$F.log" | grep -q "stopped itself earlier" || fail "replica $F did not say why it would not start"
echo "replica $F refuses to start beside the marker"

# Without it, it rebuilds from disk and is checked like any other.
rm "$RUN/data-$F/DIVERGED"
$C start-one "$RUN" "$F"
up() { [ "$(rep "$F" | jq -r '.replicated' 2> /dev/null)" = true ]; }
wait_for 20 "replica $F starting" up
wait_for 20 "replica $F comparing checksums" more_compared "$F" 2
touch "$RUN/stop"; wait
sleep 1.5
alive "$F" || fail "replica $F stopped again"
list() { curl -s --max-time 10 "$(api "$1")/api/v1/namespaces/default/configmaps" | jq -r '.items[] | "\(.metadata.name) \(.metadata.resourceVersion)"' | sort; }
for i in 1 2 3; do list "$i" > "$RUN/list-$i"; done
cmp -s "$RUN/list-1" "$RUN/list-2" && cmp -s "$RUN/list-1" "$RUN/list-3" || fail "replicas list different objects"
missing=$(comm -23 <(sort "$RUN/acked") <(cut -d' ' -f1 "$RUN/list-1" | sort) | wc -l)
[ "$missing" = 0 ] || fail "$missing acknowledged writes missing"
echo "replica $F is back: $(wc -l < "$RUN/list-1") objects, the same on all three, none acknowledged missing ($(wc -l < "$RUN/acked") acknowledged); $(compared "$F") comparisons since"
echo PASS
