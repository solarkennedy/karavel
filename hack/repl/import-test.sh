#!/usr/bin/env bash
# A single-node store becomes a replicated one in place
# (docs/phase2/replication, "From one node to a cluster").
#
# A gateway with a data directory and no replication takes writes
# (ConfigMaps created, replaced and deleted, a node with its Lease, a pod
# the scheduler binds) and is killed. The same directory is then started
# as the one replica of a new cluster, which takes the store over: every
# object must be there at the resourceVersion it had, and the next write
# must get the next version. Then replicas 2 and 3 are added and must
# hold the same, and replica 1, the one that was the single node, is
# killed and the cluster goes on.
#
# Usage: hack/repl/import-test.sh [objects]     (default 400)
# Env: RUN (target/repl-import), GATEWAY_ARGS, KEEP=1, TLS=1.
set -euo pipefail
export LC_ALL=C
cd "$(dirname "$0")/../.."
N=${1:-400}
RUN=${RUN:-target/repl-import}
KB=${KARAVEL_BENCH:-target/release/karavel-bench}
C=hack/repl/cluster.sh
$C stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN/logs"
RUN=$(cd "$RUN" && pwd)
trap '[ "${KEEP:-0}" = 1 ] || { kill -9 "$(cat "$RUN/single.pid" 2> /dev/null)" 2> /dev/null || true; $C stop "$RUN" > /dev/null 2>&1; }' EXIT
api() { echo "http://127.0.0.1:645$1"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
send() { curl -s -o /dev/null -w '%{http_code}' --max-time 5 -X "$1" -H 'content-type: application/json' "$2" ${3:+-d "$3"} || true; }
# Everything a replica holds of the kinds written here, as name@version.
contents() {
  local i=$1 p
  for p in api/v1/namespaces/default/configmaps api/v1/nodes api/v1/namespaces/default/pods; do
    curl -s --max-time 20 "$(api "$i")/$p" | jq -r --arg p "${p##*/}" '.items[] | $p + "/" + .metadata.name + "@" + .metadata.resourceVersion'
  done | sort
}
leases() { curl -s --max-time 5 "$(api "$1")/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases" | jq -r '[.items[].metadata.name] | sort | join(",")'; }

# 1. The single node.
nohup "$KB" gateway --scheduler --tls false --listen 127.0.0.1:6451 --workers 2 \
  --run-dir "$RUN/gw-1" --data-dir "$RUN/data-1" --stats-secs 2 ${GATEWAY_ARGS:-} > "$RUN/logs/single.log" 2>&1 &
echo $! > "$RUN/single.pid"
for _ in $(seq 1 100); do [ "$(send GET "$(api 1)/api/v1/namespaces/default")" = 200 ] && break; sleep 0.1; done
[ "$(send GET "$(api 1)/api/v1/namespaces/default")" = 200 ] || fail "the single node did not start; see $RUN/logs/single.log"
CM=$(api 1)/api/v1/namespaces/default/configmaps
for n in $(seq 1 "$N"); do send POST "$CM" "{\"metadata\":{\"name\":\"c$n\"},\"data\":{\"n\":\"$n\"}}" > /dev/null; done
for n in $(seq 1 7 "$N"); do send PUT "$CM/c$n" "{\"metadata\":{\"name\":\"c$n\"},\"data\":{\"n\":\"again\"}}" > /dev/null; done
for n in $(seq 3 11 "$N"); do send DELETE "$CM/c$n" > /dev/null; done
send POST "$(api 1)/api/v1/nodes" '{"metadata":{"name":"n1","labels":{"kubernetes.io/hostname":"n1"}},
  "status":{"capacity":{"cpu":"8","memory":"32Gi","pods":"110"},"allocatable":{"cpu":"8","memory":"32Gi","pods":"110"},
            "conditions":[{"type":"Ready","status":"True"}]}}' > /dev/null
send POST "$(api 1)/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases" \
  '{"metadata":{"name":"n1","namespace":"kube-node-lease"},"spec":{"holderIdentity":"n1","leaseDurationSeconds":40}}' > /dev/null
send POST "$(api 1)/api/v1/namespaces/default/pods" \
  '{"metadata":{"name":"p1"},"spec":{"containers":[{"name":"c","image":"pause"}],"tolerations":[{"operator":"Exists"}]}}' > /dev/null
for _ in $(seq 1 50); do [ -n "$(curl -s "$(api 1)/api/v1/namespaces/default/pods/p1" | jq -r '.spec.nodeName // empty')" ] && break; sleep 0.1; done
contents 1 > "$RUN/before"
top=$(sed 's/.*@//' "$RUN/before" | sort -n | tail -1)
[ "$(wc -l < "$RUN/before")" -gt "$((N / 2))" ] || fail "the single node holds $(wc -l < "$RUN/before") objects"
grep -q '^pods/p1@' "$RUN/before" || fail "no pod on the single node"
echo "single node: $(wc -l < "$RUN/before") objects, highest resourceVersion $top, Lease $(leases 1); killed"
kill -9 "$(cat "$RUN/single.pid")"; sleep 0.3

# 2. The same directory, as the one replica of a new cluster.
SIZE=1 $C start "$RUN"
grep -h "took over the single-node store" "$RUN/logs/gw-1.log" | sed 's/^/  /' || fail "replica 1 did not take the store over; see $RUN/logs/gw-1.log"
contents 1 > "$RUN/after"
cmp -s "$RUN/before" "$RUN/after" || { diff "$RUN/before" "$RUN/after" | head -5; fail "replica 1 does not hold what the single node held"; }
[ "$(leases 1)" = n1 ] || fail "the Lease is gone: '$(leases 1)'"
[ "$(curl -s "$(api 1)/api/v1/namespaces/default/pods/p1" | jq -r .spec.nodeName)" = n1 ] || fail "the pod lost its node"
rv=$(curl -s -X POST -H 'content-type: application/json' "$CM" -d '{"metadata":{"name":"after"},"data":{}}' | jq -r .metadata.resourceVersion)
[ "$rv" -gt "$top" ] || fail "the next write got version $rv, not above $top"
echo "replica 1: the same $(wc -l < "$RUN/after") objects at the same versions, the Lease, the bound pod; the next write is version $rv"

# 3. It grows, and no longer needs the first.
$C add "$RUN" 2
$C add "$RUN" 3
contents 1 > "$RUN/all-1"
for i in 2 3; do
  for _ in $(seq 1 50); do contents "$i" > "$RUN/all-$i"; cmp -s "$RUN/all-1" "$RUN/all-$i" && break; sleep 0.2; done
  cmp -s "$RUN/all-1" "$RUN/all-$i" || fail "replica $i does not hold what replica 1 holds"
done
echo "replicas 2 and 3 hold the same $(wc -l < "$RUN/all-1") objects"
$C kill "$RUN" 1; rm -f "$RUN/gw-1.pid"
L=$($C leader "$RUN") || fail "no leader without replica 1"
[ "$(send POST "$(api "$L")/api/v1/namespaces/default/configmaps" '{"metadata":{"name":"without-1"},"data":{}}')" = 201 ] || fail "no writes without replica 1"
grep -v '^configmaps/without-1@' <(contents "$L") | cmp -s - "$RUN/all-1" || fail "replica $L lost something with replica 1"
echo "replica 1 killed: replica $L leads, everything is still there"
echo PASS
