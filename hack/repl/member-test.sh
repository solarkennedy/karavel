#!/usr/bin/env bash
# The cluster's replicas change while it takes writes
# (docs/phase2/replication, "Changing the replicas").
#
# One gateway as a cluster of one, and writers creating ConfigMaps
# through every replica there is at the moment, recording every 201.
# Under them:
#   - replicas 2 and 3 are added (each sent the state, then a voter);
#   - replica 3 is killed for good, replica 4 is added in its place and
#     3 is removed;
#   - replica 5 is added, then whichever replica leads is removed, and
#     the rest elect another.
# At the end the three replicas left must agree on who the voters are,
# list exactly the same objects at the same versions, hold every
# acknowledged write, and have compared checksums without a difference.
#
# Usage: hack/repl/member-test.sh [seconds-between-steps]     (default 3)
# Env: RUN (target/repl-member), GATEWAY_ARGS, KEEP=1.
set -euo pipefail
export LC_ALL=C
cd "$(dirname "$0")/../.."
STEP=${1:-3}
RUN=${RUN:-target/repl-member}
C=hack/repl/cluster.sh
export GATEWAY_ARGS="--raft-check-ms 200 ${GATEWAY_ARGS:-}"
$C stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN"
trap '[ "${KEEP:-0}" = 1 ] || { touch "$RUN/stop"; $C stop "$RUN" > /dev/null 2>&1; }' EXIT
SIZE=1 $C start "$RUN"
api() { echo "http://127.0.0.1:645$1"; }
rep() { curl -s --max-time 2 "$(api "$1")/karavel/replica"; }
fail() { echo "FAIL: $*" >&2; exit 1; }

writer() { # <w>: create ConfigMaps through each replica that is there, in turn
  local w=$1 n=0 code i
  while [ ! -e "$RUN/stop" ]; do
    for i in $(ls "$RUN"/gw-*.pid 2> /dev/null | sed 's/.*gw-\([0-9]\)\.pid/\1/'); do
      n=$((n + 1))
      code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 -X POST -H 'content-type: application/json' \
        "$(api "$i")/api/v1/namespaces/default/configmaps" -d "{\"metadata\":{\"name\":\"w$w-$n\"},\"data\":{\"n\":\"$n\"}}" || true)
      echo "$EPOCHREALTIME $code w$w-$n $i" >> "$RUN/writer-$w.log"
      [ "$code" = 201 ] || sleep 0.05
    done
  done
}
for w in 1 2 3; do writer "$w" & done
acked() { cat "$RUN"/writer-*.log 2> /dev/null | awk '$2 == 201' | wc -l; }

sleep "$STEP"
echo "$(acked) writes acknowledged by the cluster of one"
$C add "$RUN" 2; sleep "$STEP"
$C add "$RUN" 3; sleep "$STEP"
echo "$(acked) acknowledged; replica 3 is killed for good"
$C kill "$RUN" 3; sleep 1
$C add "$RUN" 4
$C remove "$RUN" 3; sleep "$STEP"
$C add "$RUN" 5; sleep "$STEP"
L=$($C leader "$RUN")
echo "$(acked) acknowledged; the leader (replica $L) is removed"
$C remove "$RUN" "$L"
N=$($C leader "$RUN") || fail "no leader after the leader was removed"
echo "replica $N leads"
sleep "$STEP"
touch "$RUN/stop"; wait

left=$(ls "$RUN"/gw-*.pid | sed 's/.*gw-\([0-9]\)\.pid/\1/' | sort | paste -sd' ')
want=$(echo "$left" | tr ' ' ',')
[ "$(echo "$left" | wc -w)" = 3 ] || fail "replicas left: $left"
for i in $left; do
  kill -0 "$(cat "$RUN/gw-$i.pid")" 2> /dev/null || fail "replica $i is down"
  v=$(rep "$i" | jq -r '.voters | keys | join(",")')
  [ "$v" = "$want" ] || fail "replica $i has voters $v, the replicas left are $want"
  [ "$(rep "$i" | jq -r '.learners | length')" = 0 ] || fail "replica $i still lists a learner"
done
echo "replicas $left agree that the voters are $want"

list() { curl -s --max-time 20 "$(api "$1")/api/v1/namespaces/default/configmaps" | jq -r '.items[] | .metadata.name + "@" + .metadata.resourceVersion' | sort; }
same=no
for _ in $(seq 1 100); do
  for i in $left; do list "$i" > "$RUN/list-$i"; done
  same=yes; first=
  for i in $left; do
    [ -n "$first" ] || { first=$RUN/list-$i; continue; }
    cmp -s "$first" "$RUN/list-$i" || same=no
  done
  [ "$same" = yes ] && [ -s "$first" ] && break
  sleep 0.2
done
cat "$RUN"/writer-*.log | awk '$2 == 201 {print $3}' | sort > "$RUN/acked"
sed 's/@.*//' "$first" | sort > "$RUN/present"
lost=$(comm -23 "$RUN/acked" "$RUN/present" | wc -l)
stall=$(cat "$RUN"/writer-*.log | awk '$2 == 201 {print $1}' | sort -n | awk 'NR > 1 && $1 - p > m {m = $1 - p} {p = $1} END {printf "%.2f", m}')
echo "writes: $(wc -l < "$RUN/acked") acknowledged, $(cat "$RUN"/writer-*.log | awk '$2 != 201' | wc -l) refused or unanswered ($(awk '$2 != 201 {print $2}' "$RUN"/writer-*.log | sort | uniq -c | awk '{printf "%s×%s ", $1, $2}'))"
echo "acknowledged and missing: $lost"
echo "replicas identical (name@resourceVersion, $(wc -l < "$first") objects): $same"
echo "longest stall in acknowledgements: $stall s"
for i in $left; do
  c=$(rep "$i" | jq -r .checksCompared)
  [ "$c" -gt 0 ] || fail "replica $i compared no checksums"
  echo "replica $i: $c checksum comparisons, no difference"
done
ls "$RUN"/data-*/DIVERGED > /dev/null 2>&1 && fail "a replica stopped itself: $(ls "$RUN"/data-*/DIVERGED)"
[ "$lost" = 0 ] && [ "$same" = yes ] && echo PASS || { echo FAIL; exit 1; }
