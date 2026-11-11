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

The full control plane on a replicated store: `REPLICAS=3
hack/north/control-plane.sh start <run-dir> [kwok-procs]` (also
`hack/north/smoke.sh`, `hack/sdk/bench.sh`). The gateway with the north
door and the nodes is replica 1 and asks to lead; replicas 2 and 3 are
bare gateways.

On real machines each replica is `karavel-bench gateway --data-dir <dir>
--raft-id <i> --raft-listen <addr> --raft-peers 1=<addr>,2=<addr>,3=<addr>`
with the same peer list everywhere. Nodes and the apiserver go to the
leader (`--raft-campaign` on the replica that has them).
