# Karavel

A Kubernetes-compatible control plane over a monolithic, RDMA-native engine.

> The monolith is where the speed comes from. RDMA is what makes the monolith's
> high availability nearly free.

**Status 2026-11-08: Phase 0 is closed** at 100,000 nodes; the 1M run is
blocked on cloud quota. [`docs/RESULTS.md`](docs/RESULTS.md) is the
closing write-up and scores the pass table. The second sentence of the
thesis did not survive it: under etcd's durability guarantee a quorum
commit waits on fsync, so RDMA replication would cut about 1 ms from a
2 ms commit and nothing on the k8s-1M path. Replication, when built, goes
over TCP first (`research/Karavel sidecar architecture plan.md`).

## Goal: the k8s-1M problem

Karavel exists to solve the problem posed by
[k8s-1m](https://bchess.github.io/k8s-1m/): run a functional Kubernetes
cluster with **one million nodes**. That write-up pushed upstream Kubernetes to
1M (kwok) nodes and 1M pods and recorded where it broke. Its findings are the
requirements for this project:

| Bottleneck found at 1M nodes | Upstream limit | What it implies for Karavel |
|---|---|---|
| Lease renewals (1 per node per 10 s) | ~100k writes/s; etcd sustains ~50k | Heartbeats must not be API writes through a general-purpose log applier |
| Watch fan-out (18 watches per kubelet, ~18M total) | apiserver watch cache lock contention at ~40k events/s; Go GC is the largest aggregate limit | Watches are log cursors over already-encoded bytes; fan-out served by a horizontally scalable tier, not by the state owner |
| Scheduling | stock scheduler: 50k pods on 50k nodes in 4.5 min; 256 sharded Go schedulers reached ~14k pods/s | In-process scheduler over a columnar node index; target 1M pods in under a minute (~17k pods/s) |
| Durability | fsync caps a single store at ~100k writes/s | Durability policy per kind: ephemeral kinds are not fsync-bound |
| Connections | ~2M TCP connections across 8 apiservers | One multiplexed stream per node agent, terminated by a stateless gateway tier |

The author's conclusion is that cluster size matters less than the rate of
operations on a single resource kind, and that upstream's ceiling is the
apiserver's watch cache and garbage collector rather than etcd. Karavel's
answer is to move the state, the log, and the scheduler into one native process
and to keep the Kubernetes API as the compatibility surface rather than the
engine.

**The Kubernetes front end is not on the scale path.** At 1M nodes it accepts
top-level intent such as ReplicaSets from humans and ordinary controllers.
Nodes run **stock kubelet and stock kwok**; the 1M-node run uses kwok exactly
as k8s-1M did. They speak the Kubernetes API to `karavel-gateway`, a Rust
implementation of the kubelet-facing subset of that API served straight from
the engine's memory, so heartbeats, pod status, and pod watches never touch
the Go front door. The embedded scheduler is the main bet: k8s-1M reached ~14k pods/s with 256 sharded
Go schedulers on ~8,700 cores; Karavel aims to beat that on one machine.

## Premise

Kubernetes' API is good. Its implementation is a federation of loosely-coupled
controllers reconciling shared state through etcd over TCP — fine for
elasticity, expensive for latency, and it pays repeatedly for serialization it
does not need.

Karavel keeps the API and replaces the engine:

- **Compatible API surface.** Existing manifests, clients, `kubectl`, and CRD-based
  controllers work unchanged against the subset Karavel implements.
- **Monolithic engine.** One process owns the log, the state, and the scheduler,
  in one address space. Reads are pointer dereferences; watches are cursors into
  a log; the scheduler reads live objects with no deserialization.
- **RDMA where it pays.** Confined to log replication — the one hop where it
  turns a ~1 ms quorum commit into microseconds. TCP is a first-class transport,
  not an afterthought.

## Shape

| Component | Language | Role |
|---|---|---|
| `karavel-core` | Rust | Log, arena, index, scheduler, lifecycle, transport |
| north door | stock | Unmodified `kube-apiserver` over the gateway's etcd-shaped seam (`karavel-gateway::etcd`, a unix socket); `kube-controller-manager` unmodified against it |
| `karavel-gateway` | Rust | South door: the kubelet-facing Kubernetes API subset, served from the arena; proxies the rest |
| nodes | stock | Unmodified `kubelet` and `kwok`; no Karavel agent |

Shared-memory arena holding objects in Kubernetes protobuf encoding; consensus
from `openraft`; RDMA via UCX behind a swappable `Transport` trait.

## Layout

```
crates/karavel-k8s-proto   prost types from vendored Kubernetes protos (hack/vendor-protos.sh)
crates/karavel-core        the engine: log, arena, indexes, scheduler, liveness
crates/karavel-gateway     the south door: kubelet-facing API subset
crates/karavel-rdma        UCP wrapper behind the Transport trait (Phase 2)
crates/karavel-bench       scheduler_perf, k8s-1M and Phase 0 harness
hack/north/                the north door: stock kube-apiserver and controller manager over the gateway (Phase 1)
docs/                      architecture and reviews
research/                  cloud RDMA survey, RPC landscape, kwok and scheduler_perf references
```

Toolchain is pinned in `rust-toolchain.toml`; `protoc` must be on `PATH`.

## Status

**Phase 0 closed 2026-11-08; the climb reached 100k nodes**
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

**Phase 1, 2026-11-08 to 2026-11-09: the north door is a Kubernetes
control plane.** The gateway serves the etcd v3 API on a unix socket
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

**Phase 1b, 2026-11-10: the SDK door.** A co-located Go process maps the
arena and the watch ring read-only and writes in batches through a
staging region (`karavel-bench gateway --sdk-socket`, [`sdk/`](sdk/)); no
HTTP, no watch stream, no cgo. The ReplicaSet controller is ported onto
it and writes pods equal field for field to the stock controller's.
20,000 pods from one ReplicaSet on an 8-core machine: 27 s through
`kube-controller-manager` and the apiserver, 2 s through the door, at a
tenth of the CPU ([`docs/phase1b/`](docs/phase1b/), `hack/sdk/bench.sh`).
A write through the door goes around what the apiserver enforces (quota,
limit ranges, policy admission): `docs/COMPATIBILITY.md` §4.

**Phase 2, 2026-11-10: replication, a first increment.** The store runs as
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

- [`docs/RESULTS.md`](docs/RESULTS.md) — the closing write-up: the pass
  table scored at 100k nodes, the stock comparison, what the 1M run
  still needs
- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — the design, its open
  questions, and the alternatives that were rejected and why
- [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md) — what Karavel leaves
  out, limits or changes, and why; performance stances first
- [`research/`](research/) — cloud RDMA capability survey and RDMA RPC
  framework landscape, with sources

Benchmarks, at three layers: upstream `scheduler_perf` workloads verbatim for
the scheduler, SIG Scalability's ClusterLoader2 and its SLOs for the control
plane, and the k8s-1M run itself. Next steps are the 1M stage itself, when
the quota allows (`docs/RESULTS.md` lists what it still needs), and what
Phase 2 left open (`docs/phase2/`, "Still open").
