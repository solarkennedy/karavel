# A replicated store on one machine

Three gateways as one Raft cluster (`crates/karavel-repl`), for trying
replication and for its acceptance test. Design, results and what is
open: `docs/phase2/replication-2026-11-10.md`; what a client can see:
`docs/COMPATIBILITY.md` §5.

```
cargo build --release -p karavel-bench
hack/repl/cluster.sh start target/repl-run     # replicas on http://127.0.0.1:6451..6453, peers on 7451..7453
curl -s -X POST -H 'content-type: application/json' http://127.0.0.1:6452/api/v1/namespaces/default/configmaps \
  -d '{"metadata":{"name":"x"},"data":{"k":"v"}}'            # through any replica
curl -s http://127.0.0.1:6453/api/v1/namespaces/default/configmaps | jq '.items[].metadata.name'
hack/repl/cluster.sh leader target/repl-run     # which replica leads
hack/repl/cluster.sh kill target/repl-run 2     # kill -9 one; start-one brings it back
hack/repl/cluster.sh status target/repl-run     # term, log, commit, applied, sync times per replica
hack/repl/cluster.sh stop target/repl-run
```

`hack/repl/kill-test.sh [seconds-per-phase]` writes through all three
replicas while the leader is killed and brought back, twice, then checks
that every acknowledged write is on every replica and that the replicas
list the same objects at the same versions.

`hack/repl/lincheck.sh [seconds] [faults]` is the linearizability check:
clients on every replica writing, reading, listing and watching a few
registers while a nemesis pauses and kills replicas, then
`hack/repl/lincheck` (Go, standard library) decides whether any client
saw something one copy of the store could not have shown it.
`GATEWAY_ARGS=--unsafe-local-reads` turns the read barrier off, which
the check must then fail; `GATEWAY_ARGS="--snapshot-log-kib 256
--raft-keep-entries 50"` makes replicas snapshot, purge and send
snapshots during the run. `curl http://127.0.0.1:645<i>/karavel/replica`
is a replica's own view of the cluster. `hack/repl/lincheck.sh 110
every` adds the faults that leave every process running: partitions
(`cluster.sh cut <run-dir> <i> <j>` drops what replica i sends to
replica j, `heal` undoes it) and a slow disk (`slow-disk <run-dir> <i>
<ms>`).

`hack/repl/diverge-test.sh` changes one follower's state behind the
log's back and checks that the replica notices from the leader's logged
checksum, stops, stays stopped while `DIVERGED` is in its data
directory, and comes back clean without it, with the other two serving
throughout. `--raft-check-ms` sets how often checksums are compared
(5000; `/karavel/replica` shows `checks`, `checksCompared` and
`lastCheck`).

`hack/repl/lease-test.sh` is Leases through any replica: every Lease
call made through followers and read back through the others, watches
relayed from the leader, the leader killed and then paused.

`hack/repl/cluster.sh add <run-dir> <i>` starts a blank replica and has
the leader add it; `remove <run-dir> <i>` has the leader remove one
(itself too) and stops it; `SIZE=1 hack/repl/cluster.sh start` forms a
cluster of one to grow from. `hack/repl/member-test.sh` grows one
replica to three, replaces a dead one and removes the leader, under
writes, and checks nothing acknowledged is missing.

`TLS=1` in front of `cluster.sh start` (or any of the tests) mints a CA
and a certificate per replica into `<run-dir>/raft-tls` and has the
replicas talk to each other over mutual TLS (`--raft-tls-ca`,
`--raft-tls-cert`, `--raft-tls-key`; `karavel-bench certs --dir <d>
--replica 1,2,3` mints a set).

`hack/repl/import-test.sh` writes to a plain durable gateway (no
`--raft-*`), kills it, starts its directory as the one replica of a new
cluster and checks every object is there at the version it had; then
grows it to three and kills the first.

The full control plane on a replicated store: `REPLICAS=3
hack/north/control-plane.sh start <run-dir> [kwok-procs]` (also
`hack/north/smoke.sh`, `hack/sdk/bench.sh`). The gateway with the north
door and the nodes is replica 1 and asks to lead; replicas 2 and 3 are
bare gateways. `LEADER=2` has replica 2 ask instead, which leaves the
north door and the nodes beside a follower.

On real machines each replica is `karavel-bench gateway --data-dir <dir>
--raft-id <i> --raft-listen <addr> --raft-peers 1=<addr>,2=<addr>,3=<addr>`
with the same peer list everywhere. A replica added later is started
with `--raft-join` in place of the peer list, then `curl -X POST
<leader>/karavel/replicas -d '{"id":4,"addr":"<its raft-listen>"}'`;
`curl -X DELETE <leader>/karavel/replicas/3` removes one. Nodes and the apiserver can go to any replica; beside the leader
(`--raft-campaign` on the replica that has them) their Lease calls are
local instead of a round trip.
