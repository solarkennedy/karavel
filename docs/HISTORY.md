# History

How Karavel got where it is, phase by phase, as the README told it
before it was cut down for publishing (2026-11-12). Each phase's design
and results are in its own directory under `docs/`; `docs/RESULTS.md`
is the Phase 0 closing write-up and `docs/TODO.md` the current work list.

The original thesis, kept for the record:

> The monolith is where the speed comes from. RDMA is what makes the
> monolith's high availability nearly free.

The second sentence did not survive Phase 0: under etcd's durability
guarantee a quorum commit waits on fsync, so RDMA replication would cut
about 1 ms from a 2 ms commit and nothing on the k8s-1M path.
Replication was built over TCP (`research/Karavel sidecar architecture
plan.md`, `docs/phase2/`).

## Phase 0, to 2026-11-08: the engine and the climb to 100k nodes

The climb reached 100k nodes
(`docs/RESULTS.md`). The scheduler exists and runs upstream
`scheduler_perf` workloads from upstream's own files
(`cargo run --release -p karavel-bench -- perf --labels performance`). A
first cut of `karavel-gateway` serves stock kwok v0.8.0 unchanged over
plain HTTP or node mTLS (`cargo run --release -p karavel-bench -- cluster
--nodes 10000 --procs 4 --tls --kwok-bin target/tools/kwok`), and stock
kubelet v1.37.1 runs pods against it on a fake CRI, locally or from
another machine (`hack/fetch-tools.sh` downloads the pinned kubelet and
kwok; `hack/run-kubelet.sh`, `hack/nas-kubelet.sh`;
`hack/kubeletsim` drives it the way kubelet's client does without root).
The gateway serves all of that from the state machine (arena, copy-on-write
index, watch ring, single applier), which on its own sustains 100k
updates/s of 10 KB pods with flat memory (`cargo run --release -p
karavel-bench -- state`). See [`docs/phase0/`](docs/phase0/) for results.
Two replicas fed one log with different batching and reader timing stay
identical over 2M operations, and a third that writes the log to disk
and is rebuilt from a snapshot plus the log at every comparison stays
identical too (`karavel-bench determinism`). Writes are durable the way
etcd's are, one synced RocksDB write per batch before it is applied or
acknowledged, when the gateway is given `--data-dir` (building RocksDB
needs `clang` and `libclang`; set `LIBCLANG_PATH` if bindgen cannot find
it). The scheduler runs in the gateway's process and binds pods through
the log (`karavel-bench cluster --scheduler`). All of it ran together for
six hours on a Synology NAS with the box's stock kubelet in the mix,
2000 kwok nodes, 16k resident pods churning at 50/s and the gateway
crash-restarted every half hour: 71 checks, zero failures, a replica
rebuilt from the log identical every time (`karavel-bench soak`,
`hack/nas-soak.sh`). It found that Leases did not survive a restart,
now fixed, and that nothing read liveness: the node lifecycle controller
now runs in the gateway too (Unknown, taints, eviction; verified by
killing a kwok process mid-soak). Lease renewals and pod events are routed
to the node identity that holds the node's Lease rather than filtered
per watcher, the two watcher-count costs found while predicting the 1M run
(`docs/phase0/lease-routing-2026-10-26.md`). The comparison side exists:
`hack/stock/control-plane.sh` runs the pinned stock control plane and
`hack/stock/driver` (client-go) drives the k8s-1M shape against either
it or the gateway, measuring from the outside; `hack/cloud/README.md` is
the runbook for the server-box run, which went to 100k nodes on a 32-vCPU
core: nodes and Leases pass, 15.6–16.4k pods/s against the 17k bar, with
the cause found and fixed but not measured there since; stock Kubernetes
on the same box and fleet bound 156 pods/s with etcd fsync off and did
not register 50k nodes with it on. The soak runs against a remote kwok
fleet too (`karavel-bench soak --external`, `stage.sh soak`). No
replication yet.

## Phase 1, 2026-11-08 to 2026-11-09: the north door is a Kubernetes control plane

 The gateway serves the etcd v3 API on a unix socket
from its store, and the **stock `kube-apiserver`** runs on it
(`--etcd-servers=unix://etcd.sock`) with the stock
`kube-controller-manager` behind it, Node,RBAC and the default admission
chain on. The gateway fronts the apiserver as an authenticating proxy, so
a node needs only the gateway: what it does not serve itself
(TokenRequests, CSRs, the rest of the API) is forwarded as the kubelet's
own identity, and its own paths have a node authorizer. The Kubernetes
conformance suite (the 203 tests of the SIGs fake nodes can answer) passes
every test here that it passes on a stock control plane with the same kwok
nodes; the four preemption tests were the difference until 2026-11-11,
when the scheduler learned priority and preemption and they passed
([`docs/phase1/`](docs/phase1/), `hack/north/e2e.sh`). No Go was written:
the apiserver is the north door, the seam is the one k3s uses.

## Phase 1b, 2026-11-10: the SDK door

 A co-located Go process maps the
arena and the watch ring read-only and writes in batches through a
staging region (`karavel-bench gateway --sdk-socket`, [`sdk/`](sdk/)); no
HTTP, no watch stream, no cgo. The ReplicaSet controller is ported onto
it and writes pods equal field for field to the stock controller's.
20,000 pods from one ReplicaSet on an 8-core machine: 27 s through
`kube-controller-manager` and the apiserver, 2 s through the door, at a
tenth of the CPU ([`docs/phase1b/`](docs/phase1b/), `hack/sdk/bench.sh`).
A write through the door goes around what the apiserver enforces (quota,
limit ranges, policy admission): `docs/COMPATIBILITY.md` §4.

## Phase 2, 2026-11-10: replication, a first increment

 The store runs as
a Raft cluster (`karavel-bench gateway --raft-id ...`,
[`crates/karavel-repl`](crates/karavel-repl/): openraft over TCP, the log
in RocksDB). A write is acknowledged once a quorum has it on disk; every
replica takes writes and serves reads; Leases and the scheduler follow
the leader. With three gateways and the leader killed twice under load,
no acknowledged write was lost and the replicas ended identical, 1.6 s
without a leader each time (`hack/repl/kill-test.sh`,
[`docs/phase2/`](docs/phase2/)). Reads are linearizable on every replica,
checked under pauses, kills and loss of quorum (`hack/repl/lincheck.sh`).
Replicas compare a checksum of their whole state through the log while
running, and one that differs from the leader stops itself
(`hack/repl/diverge-test.sh`). Lease calls on a replica that is not
leading go to the leader, so nodes and the apiserver can sit beside any
replica (`hack/repl/lease-test.sh`). Replicas are added, removed and
replaced while it runs (`hack/repl/member-test.sh`), and talk over
mutual TLS when given certificates. A single-node store's directory
started as a replica is taken over in place, versions kept
(`hack/repl/import-test.sh`). Not yet: anything measured on more than
one machine;
[`docs/TODO.md`](docs/TODO.md) is the work list towards a drop-in
replacement.
