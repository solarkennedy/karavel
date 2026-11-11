#!/usr/bin/env bash
# Phase 2's acceptance (ARCHITECTURE.md §4 "Durability"): nothing
# acknowledged is lost by a quorum of healthy replicas, and the replicas
# agree.
#
# Three gateways as one replicated store (hack/repl/cluster.sh), a writer
# on each creating ConfigMaps as fast as curl allows and recording every
# 201. While they write, the leader is killed with SIGKILL, later brought
# back, and then whoever leads next is killed and brought back too. At
# the end every acknowledged object must be on every replica, and the
# three replicas must list exactly the same objects at the same
# resourceVersions. Also reported: how long writes stalled at each kill,
# and that the scheduler follows the leader (a pod created after each
# failover is bound).
#
# Usage: hack/repl/kill-test.sh [seconds-per-phase]     (default 8)
# Env: RUN (target/repl-kill), GATEWAY_ARGS.
set -euo pipefail
export LC_ALL=C
cd "$(dirname "$0")/../.."
PHASE=${1:-8}
RUN=${RUN:-target/repl-kill}
C=hack/repl/cluster.sh
$C stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN"
trap '[ "${KEEP:-0}" = 1 ] || { touch "$RUN/stop"; $C stop "$RUN" > /dev/null 2>&1; }' EXIT
$C start "$RUN"
api() { echo "http://127.0.0.1:645$1"; }
post() { curl -s -o /dev/null -w '%{http_code}' --max-time 5 -X POST -H 'content-type: application/json' "$1" -d "$2" || true; }

# One schedulable node (no kubelet behind it; Ready is asserted).
L=$($C leader "$RUN")
post "$(api "$L")/api/v1/nodes" '{"metadata":{"name":"n1","labels":{"kubernetes.io/hostname":"n1"}},
  "status":{"capacity":{"cpu":"64","memory":"256Gi","pods":"500"},"allocatable":{"cpu":"64","memory":"256Gi","pods":"500"},
            "conditions":[{"type":"Ready","status":"True"}]}}' > /dev/null
pod() { post "$(api "$1")/api/v1/namespaces/default/pods" "{\"metadata\":{\"name\":\"$2\"},\"spec\":{\"containers\":[{\"name\":\"c\",\"image\":\"pause\"}],\"tolerations\":[{\"operator\":\"Exists\"}]}}" > /dev/null; }
bound() { # <replica> <pod>: wait for spec.nodeName
  for _ in $(seq 1 100); do
    [ -n "$(curl -s --max-time 2 "$(api "$1")/api/v1/namespaces/default/pods/$2" | jq -r '.spec.nodeName // empty' 2>/dev/null)" ] && { echo yes; return; }
    sleep 0.1
  done
  echo NO
}

writer() { # <replica>: create ConfigMaps through it until told to stop
  local i=$1 n=0 code
  while [ ! -e "$RUN/stop" ]; do
    n=$((n + 1))
    code=$(post "$(api "$i")/api/v1/namespaces/default/configmaps" "{\"metadata\":{\"name\":\"w$i-$n\"},\"data\":{\"n\":\"$n\"}}")
    echo "$EPOCHREALTIME $code w$i-$n" >> "$RUN/writer-$i.log"
    [ "$code" = 201 ] || sleep 0.05
  done
}
for i in 1 2 3; do writer "$i" & done

disturbed=0
fail_over() { # kill the leader, report the new one, bring the old one back
  local old new now term t0
  old=$($C leader "$RUN"); t0=$EPOCHREALTIME
  term=$(curl -s "$(api "$old")/karavel/replica" | jq -r .term)
  $C kill "$RUN" "$old"
  new=$($C leader "$RUN")
  pod "$new" "after-$1"
  printf 'kill %s: replica %s (leader) killed; replica %s leads after %.2f s; a pod created then is bound: %s\n' \
    "$1" "$old" "$new" "$(echo "$EPOCHREALTIME - $t0" | bc)" "$(bound "$new" "after-$1")"
  sleep "$PHASE"
  $C start-one "$RUN" "$old"
  sleep "$PHASE"
  # The replica that came back follows; it did not take the lead back,
  # nor cost the cluster an election.
  now=$($C leader "$RUN")
  [ "$now" = "$new" ] && [ "$(curl -s "$(api "$now")/karavel/replica" | jq -r .term)" = "$((term + 1))" ] \
    || { echo "kill $1: replica $old's return disturbed the leader (replica $new led, replica $now leads, term $(curl -s "$(api "$now")/karavel/replica" | jq -r .term) after $term)"; disturbed=1; }
}
pod "$L" before; echo "scheduler on the first leader (replica $L) binds: $(bound "$L" before)"
sleep "$PHASE"
fail_over 1
fail_over 2
touch "$RUN/stop"; wait

# Let every replica apply everything, then compare.
list() { curl -s --max-time 20 "$(api "$1")/api/v1/namespaces/default/configmaps" | jq -r '.items[] | .metadata.name + "@" + .metadata.resourceVersion' | sort; }
for _ in $(seq 1 100); do
  list 1 > "$RUN/list-1"; list 2 > "$RUN/list-2"; list 3 > "$RUN/list-3"
  cmp -s "$RUN/list-1" "$RUN/list-2" && cmp -s "$RUN/list-1" "$RUN/list-3" && [ -s "$RUN/list-1" ] && break
  sleep 0.2
done
cat "$RUN"/writer-*.log | awk '$2 == 201 {print $3}' | sort > "$RUN/acked"
cat "$RUN"/writer-*.log | awk '$2 != 201 {print $3}' | sort > "$RUN/unacked"
sed 's/@.*//' "$RUN/list-1" | sort > "$RUN/present"
lost=$(comm -23 "$RUN/acked" "$RUN/present" | wc -l)
extra=$(comm -12 "$RUN/unacked" "$RUN/present" | wc -l)
same=no; cmp -s "$RUN/list-1" "$RUN/list-2" && cmp -s "$RUN/list-1" "$RUN/list-3" && same=yes
# The longest gap between consecutive acknowledgements, any writer.
stall=$(cat "$RUN"/writer-*.log | awk '$2 == 201 {print $1}' | sort -n | awk 'NR > 1 && $1 - p > m {m = $1 - p} {p = $1} END {printf "%.2f", m}')
echo "writes: $(wc -l < "$RUN/acked") acknowledged, $(wc -l < "$RUN/unacked") refused or unanswered ($(awk '$2 != 201 {print $2}' "$RUN"/writer-*.log | sort | uniq -c | awk '{printf "%s×%s ", $1, $2}'))"
echo "acknowledged and missing: $lost"
echo "not acknowledged but applied (outcome was unknown to the client): $extra"
echo "replicas identical (name@resourceVersion, $(wc -l < "$RUN/list-1") objects): $same"
echo "longest stall in acknowledgements: $stall s"
$C status "$RUN"
echo "a returning replica left the leader alone: $([ "$disturbed" = 0 ] && echo yes || echo NO)"
[ "$lost" = 0 ] && [ "$same" = yes ] && [ "$disturbed" = 0 ] && echo PASS || { echo FAIL; exit 1; }
