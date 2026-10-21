# Karavel

A Kubernetes-compatible control plane over a monolithic, RDMA-native engine.

> The monolith is where the speed comes from. RDMA is what makes the monolith's
> high availability nearly free.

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
| `karavel-agent` | Rust | Per worker node; plain gRPC, not on the fast path |

Shared-memory arena holding objects in Kubernetes protobuf encoding; consensus
from `openraft`; RDMA via UCX behind a swappable `Transport` trait.

## Status

**Design draft.** Nothing implemented.

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — the design, its open
  questions, and the alternatives that were rejected and why
- [`research/`](research/) — cloud RDMA capability survey and RDMA RPC
  framework landscape, with sources

Next step is Phase 0: measure the monolith delta and the RDMA delta separately,
before building on either.
