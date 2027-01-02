#!/usr/bin/env bash
# Leases through any replica (docs/phase2/replication, "Leases from a
# follower").
#
# Leases are the leader's soft state (ARCHITECTURE.md §4): renewals never
# reach the log. A replica that is not leading passes every Lease call
# to the one that is, so a kubelet or an apiserver beside any replica
# works. Three gateways; every step goes through a follower unless it
# says otherwise:
#   - create, get, list, renew, a stale renewal (409), patch, delete;
#   - what one replica wrote, the other two read, at the same version;
#   - a watch through a follower sees renewals made through the other
#     follower and through the leader, in order;
#   - a node identity's watch sees its own Leases only;
#   - renewals leave the log alone; a Lease that changes hands does not;
#   - the leader is killed: the Leases are there on the new one (rebuilt
#     from the log) with the holders they had, a renewal with the version
#     from before is refused and one with the new version is taken,
#     through either survivor.
#
# Usage: hack/repl/lease-test.sh
# Env: RUN (target/repl-lease), GATEWAY_ARGS, KEEP=1.
set -euo pipefail
export LC_ALL=C
cd "$(dirname "$0")/../.."
RUN=${RUN:-target/repl-lease}
C=hack/repl/cluster.sh
$C stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN"
trap '[ "${KEEP:-0}" = 1 ] || { pkill -P $$ curl 2> /dev/null || true; $C stop "$RUN" > /dev/null 2>&1; }' EXIT
$C start "$RUN"
NS=/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases
api() { echo "http://127.0.0.1:645$1"; }
fails=0
ok() { echo "  ok    $*"; }
bad() { echo "  FAIL  $*"; fails=$((fails + 1)); }
expect() { # <what> <want> <got>
  if [ "$2" = "$3" ]; then ok "$1: $3"; else bad "$1: wanted $2, got $3"; fi
}
# req <replica> <method> <path> [body] [user]: prints "<code> <body>"
req() {
  local out code
  out=$(curl -s --max-time 5 -w '\n%{http_code}' -X "$2" "$(api "$1")$3" \
    ${4:+-H 'content-type: application/json' -d "$4"} ${5:+-H "Impersonate-User: $5"} 2> /dev/null || true)
  code=${out##*$'\n'}
  echo "$code ${out%$'\n'*}"
}
code() { echo "${1%% *}"; }
body() { echo "${1#* }"; }
rv() { body "$1" | jq -r '.metadata.resourceVersion // empty' 2> /dev/null; }
lease() { # <name> <rv|""> <renewTime-seconds>
  jq -nc --arg n "$1" --arg rv "$2" --arg t "$3" '{apiVersion:"coordination.k8s.io/v1",kind:"Lease",
    metadata:({name:$n,namespace:"kube-node-lease"} + (if $rv == "" then {} else {resourceVersion:$rv} end)),
    spec:{holderIdentity:$n,leaseDurationSeconds:40,renewTime:("2026-11-11T00:00:" + $t + ".000000Z")}}'
}

L=$($C leader "$RUN")
F=$(for i in 1 2 3; do [ "$i" = "$L" ] || { echo "$i"; break; }; done)
G=$(for i in 1 2 3; do [ "$i" = "$L" ] || [ "$i" = "$F" ] || echo "$i"; done)
echo "replica $L leads; followers $F and $G"

echo "create, read, renew through followers"
r=$(req "$F" POST "$NS" "$(lease n1 "" 01)" kwok-1); expect "create n1 through follower $F" 201 "$(code "$r")"
v1=$(rv "$r")
r=$(req "$G" POST "$NS" "$(lease n2 "" 01)" kwok-2); expect "create n2 through follower $G" 201 "$(code "$r")"
r=$(req "$F" POST "$NS" "$(lease n1 "" 01)" kwok-1); expect "create n1 again" 409 "$(code "$r")"
for i in $L $F $G; do
  r=$(req "$i" GET "$NS/n1"); expect "get n1 from replica $i" "200 $v1" "$(code "$r") $(rv "$r")"
done
r=$(req "$G" GET "$NS"); expect "list through follower $G" "200 n1,n2" "$(code "$r") $(body "$r" | jq -r '[.items[].metadata.name] | sort | join(",")' 2> /dev/null)"
r=$(req "$F" GET "$NS/nope"); expect "get a Lease that is not there" 404 "$(code "$r")"

# Watches, opened before the renewals: everything through follower G; a
# node identity's through follower F.
curl -s -N --max-time 60 "$(api "$G")$NS?watch=1&resourceVersion=$v1" > "$RUN/watch-all" 2> /dev/null &
curl -s -N --max-time 60 -H 'Impersonate-User: kwok-1' "$(api "$F")$NS?watch=1" > "$RUN/watch-kwok1" 2> /dev/null &
sleep 0.5

r=$(req "$F" PUT "$NS/n1" "$(lease n1 "$v1" 02)" kwok-1); expect "renew n1 through follower $F" 200 "$(code "$r")"
v2=$(rv "$r")
[ -n "$v2" ] && [ "$v2" != "$v1" ] && ok "the renewal has a new version ($v1 -> $v2)" || bad "the renewal's version: '$v1' -> '$v2'"
r=$(req "$G" PUT "$NS/n1" "$(lease n1 "$v1" 03)" kwok-1); expect "renew n1 with the old version through follower $G" 409 "$(code "$r")"
r=$(req "$G" PUT "$NS/n1" "$(lease n1 "$v2" 03)" kwok-1); expect "renew n1 through follower $G" 200 "$(code "$r")"
v3=$(rv "$r")
r=$(req "$L" PUT "$NS/n1" "$(lease n1 "$v3" 04)" kwok-1); expect "renew n1 through the leader" 200 "$(code "$r")"
v4=$(rv "$r")
r=$(req "$G" GET "$NS/n2"); w2=$(rv "$r")
r=$(req "$G" PUT "$NS/n2" "$(lease n2 "$w2" 02)" kwok-2); expect "renew n2 through follower $G" 200 "$(code "$r")"
for i in $L $F $G; do
  r=$(req "$i" GET "$NS/n1"); expect "n1 as replica $i has it" "$v4 2026-11-11T00:00:04.000000Z" "$(rv "$r") $(body "$r" | jq -r .spec.renewTime 2> /dev/null)"
done
r=$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' -X PATCH -H 'content-type: application/merge-patch+json' \
  "$(api "$F")$NS/n1" -d '{"metadata":{"labels":{"k":"v"}}}' || true)
expect "patch n1 through follower $F" 200 "$r"
r=$(req "$G" GET "$NS/n1"); expect "the patch, read through follower $G" v "$(body "$r" | jq -r '.metadata.labels.k // empty' 2> /dev/null)"

echo "two Leases change hands"
logged() { curl -s --max-time 5 "$(api "$L")/karavel/replica" | jq -r .resourceVersion; }
holder() { body "$1" | jq -r '"\(.spec.holderIdentity) \(.spec.leaseTransitions)"' 2> /dev/null; }
for n in e1 e2; do
  r=$(req "$F" POST "$NS" "$(lease "$n" "" 01)" kwok-3); expect "create $n" 201 "$(code "$r")"
done
g0=$(logged)
for _ in $(seq 1 20); do
  r=$(req "$F" GET "$NS/e1"); r=$(req "$F" PUT "$NS/e1" "$(lease e1 "$(rv "$r")" 02)" kwok-3)
done
expect "twenty renewals of e1 are not in the log" "200 $g0" "$(code "$r") $(logged)"
b=$(body "$r" | jq -c '.spec.holderIdentity = "other" | .spec.leaseTransitions = 1')
r=$(req "$G" PUT "$NS/e1" "$b" kwok-4); expect "e1 is taken over, by PUT" "200 other 1" "$(code "$r") $(holder "$r")"
r=$(req "$F" PUT "$NS/e1" "$b" kwok-3); expect "and again at the version it was taken over from" 409 "$(code "$r")"
r=$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' -X PATCH -H 'content-type: application/merge-patch+json' \
  "$(api "$F")$NS/e2" -d '{"spec":{"holderIdentity":"other","leaseTransitions":1}}' || true)
expect "e2 is taken over, by PATCH" 200 "$r"
expect "both are in the log" $((g0 + 2)) "$(logged)"

sleep 0.7
echo "watches through followers"
seen=$(jq -r 'select(.object.metadata.name == "n1") | .object.spec.renewTime[17:19]' "$RUN/watch-all" 2> /dev/null | tr '\n' ' ')
expect "a watch through follower $G saw n1's renewals in order" "02 03 04 04 " "$seen"
expect "and n2's" 1 "$(jq -r 'select(.object.metadata.name == "n2") | .type' "$RUN/watch-all" 2> /dev/null | grep -c MODIFIED || true)"
expect "kwok-1's watch through follower $F saw only its own Lease" "n1" "$(jq -r '.object.metadata.name' "$RUN/watch-kwok1" 2> /dev/null | sort -u | tr '\n' ' ' | sed 's/ $//')"
n=$(jq -r 'select(.type == "MODIFIED") | .type' "$RUN/watch-kwok1" 2> /dev/null | wc -l)
[ "$n" -ge 3 ] && ok "with its renewals ($n events)" || bad "kwok-1's watch saw $n renewals"

echo "the leader is killed"
# Two watches through the followers, open across the kill: both are the
# dead leader's, relayed, and both must end so their clients come back.
curl -s -N --max-time 60 "$(api "$F")$NS?watch=1" > /dev/null 2>&1 & w1=$!
curl -s -N --max-time 60 "$(api "$G")$NS?watch=1" > /dev/null 2>&1 & w2=$!
sleep 0.3
$C kill "$RUN" "$L"
N=$($C leader "$RUN")
ended() { ! kill -0 "$1" 2> /dev/null; }
for _ in $(seq 1 50); do ended "$w1" && ended "$w2" && break; sleep 0.1; done
ended "$w1" && ended "$w2" && ok "watches open through the followers ended when the leader died" || bad "a watch through a follower is still open after the leader died"
S=$(for i in $F $G; do [ "$i" = "$N" ] || echo "$i"; done)
echo "replica $N leads; replica $S follows"
got() { [ "$(code "$(req "$S" GET "$NS/n1")")" = 200 ]; }
for _ in $(seq 1 50); do got && break; sleep 0.1; done
r=$(req "$S" GET "$NS/n1"); expect "n1 is there after the failover, through the follower" 200 "$(code "$r")"
v5=$(rv "$r")
r=$(req "$N" GET "$NS/n1"); expect "and the new leader has it at the same version" "$v5" "$(rv "$r")"
[ -n "$v5" ] && [ "$v5" -gt "$v4" ] && ok "Lease versions went forward over the failover ($v4 -> $v5)" || bad "Lease versions went backwards over the failover: $v4 -> '$v5'"
for n in e1 e2; do
  r=$(req "$S" GET "$NS/$n"); expect "$n is still with who took it over" "other 1" "$(holder "$r")"
done
r=$(req "$S" PUT "$NS/n1" "$(lease n1 "$v4" 05)" kwok-1); expect "a renewal with the version from before the failover" 409 "$(code "$r")"
r=$(req "$S" PUT "$NS/n1" "$(lease n1 "$v5" 05)" kwok-1); expect "a renewal with the current one, through the follower" 200 "$(code "$r")"
r=$(req "$S" DELETE "$NS/n2"); expect "delete n2 through the follower" 200 "$(code "$r")"
for i in $N $S; do
  r=$(req "$i" GET "$NS/n2"); expect "n2 is gone from replica $i" 404 "$(code "$r")"
done
$C start-one "$RUN" "$L"
back() { [ "$(code "$(req "$L" GET "$NS/n1")")" = 200 ]; }
for _ in $(seq 1 100); do back && break; sleep 0.1; done
r=$(req "$L" GET "$NS/n1"); expect "the old leader, back as a follower, serves n1" "200 05" "$(code "$r") $(body "$r" | jq -r '.spec.renewTime[17:19]' 2> /dev/null)"
r=$(req "$L" GET "$NS/n2"); expect "and not n2" 404 "$(code "$r")"

echo "the leader is paused until another leads, then resumed"
P=$($C leader "$RUN")
r=$(req "$P" GET "$NS/n1"); p1=$(rv "$r")
curl -s -N --max-time 60 "$(api "$P")$NS?watch=1" > /dev/null 2>&1 & w3=$!
sleep 0.3
# Who leads is asked while the old leader cannot answer: for about a
# second after it wakes it still believes it does (COMPATIBILITY §5).
$C pause "$RUN" "$P"; sleep 3; Q=$($C leader "$RUN"); $C resume "$RUN" "$P"
[ -n "$Q" ] && [ "$Q" != "$P" ] && ok "replica $Q leads; replica $P wakes up a follower" || bad "nobody took over from the paused replica $P"
for _ in $(seq 1 50); do ended "$w3" && break; sleep 0.1; done
ended "$w3" && ok "the watch that was open on replica $P ended" || bad "a watch on the deposed leader is still open"
for _ in $(seq 1 50); do r=$(req "$P" GET "$NS/n1"); [ "$(code "$r")" = 200 ] && [ "$(rv "$r")" != "$p1" ] && break; sleep 0.1; done
q1=$(rv "$(req "$Q" GET "$NS/n1")")
expect "replica $P answers with the new leader's n1, not its own old one" "200 $q1" "$(code "$r") $(rv "$r")"
[ -n "$q1" ] && [ "$q1" -gt "$p1" ] && ok "Lease versions went forward again ($p1 -> $q1)" || bad "Lease versions: $p1 -> '$q1'"
r=$(req "$P" PUT "$NS/n1" "$(lease n1 "$q1" 06)" kwok-1); expect "a renewal through replica $P" 200 "$(code "$r")"

[ "$fails" = 0 ] && echo PASS || { echo "FAIL: $fails checks"; exit 1; }
