# Karavel

A Kubernetes-compatible control plane over a monolithic, RDMA-native engine.

> The monolith is where the speed comes from. RDMA is what makes the monolith's
> high availability nearly free.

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
| `karavel-api` | Go | Kubernetes north door on `k8s.io/apiserver` |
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
api/                       the north door, Go, on k8s.io/apiserver (Phase 1)
docs/                      architecture and reviews
research/                  cloud RDMA survey, RPC landscape, kwok and scheduler_perf references
```

Toolchain is pinned in `rust-toolchain.toml`; `protoc` must be on `PATH`.

## Status

**Phase 0 in progress.** The scheduler exists and runs upstream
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
the runbook for the server-box run. No replication yet.

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — the design, its open
  questions, and the alternatives that were rejected and why
- [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md) — what Karavel leaves
  out, limits or changes, and why; performance stances first
- [`research/`](research/) — cloud RDMA capability survey and RDMA RPC
  framework landscape, with sources

Benchmarks, at three layers: upstream `scheduler_perf` workloads verbatim for
the scheduler, SIG Scalability's ClusterLoader2 and its SLOs for the control
plane, and the k8s-1M run itself. Next step is Phase 0: the scheduler against
`scheduler_perf` at 1M nodes, the state machine and heartbeat path at k8s-1M
rates, then the RDMA delta.
