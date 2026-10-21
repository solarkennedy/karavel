# Karavel Architecture

Status: **design draft**, 2026-10-21. Nothing implemented.

## 1. Thesis

> The monolith is where the speed comes from. RDMA is what makes the monolith's
> high availability nearly free.

Kubernetes' API is worth keeping. Its implementation spends most of its budget
on costs that are architectural rather than fundamental: serializing objects
repeatedly, re-serializing them per watcher, deserializing the world inside the
scheduler, and round-tripping every write through etcd over TCP.

Karavel keeps the API and collapses the implementation into one process that
holds state in native form. Reads become pointer dereferences. Watches become
cursors into a log. Scheduling becomes a local scan over an in-memory index.

RDMA is confined to exactly one subsystem: replicating the log. That is the one
hop where it delivers a large multiple (a quorum commit plausibly moving from
~1 ms over TCP to ~5–10 µs), and it is what removes the usual choice between
"fast and single-node" and "replicated and millisecond-bound."

**This thesis is a hypothesis, not a conclusion.** Phase 0 exists to measure it
before the rest is built. See §11.

## 2. Non-goals

- Not a Kubernetes fork. No `kube-*` code lineage, no `kube-*` in names.
- Not a distributed database. Consensus and persistence are libraries.
- Not an RDMA-only system. TCP is a first-class transport, not a fallback of
  last resort; most deployments will never have RDMA.
- Not aiming for 100% API coverage. Aiming for the subset real applications and
  common controllers use, plus CRDs for ecosystem compatibility.
- No attempt to make one-sided RDMA safe for untrusted tenants. See §10.
- **Admission webhooks are deferred, and that is a stance, not a gap.** A
  mutating or validating webhook is a synchronous HTTP round trip out of the
  north door, which dwarfs every latency win in this design. Karavel's position
  is that if you want the performance, you do not install webhooks. Revisit only
  if an ecosystem controller we care about is unusable without them, and even
  then the engine should not need to know they exist.

## 3. Components

### `karavel-core` (Rust)

The monolith. Single process per control-plane node, owning:

- the replicated log and its persistence
- the object arena (all cluster state, in shared memory)
- the index over the arena (name/namespace/kind → object)
- derived columnar indexes for scheduling
- the scheduler
- Tier C controllers only — initially none beyond the scheduler (§6a)
- pod lifecycle and node reconciliation
- RDMA/TCP endpoints to peer replicas and to node agents

Threading: **one writer** thread applies the log and is the only mutator. Many
reader threads serve lookups over epoch-protected immutable object versions.
Cores pinned; engine kept off the cores doing TLS and JSON.

**Zero-copy is confined to this process.** Storage, the scheduler, and the
Tier C controllers share pointers into the arena. Everything outside core —
notably `karavel-api` — reads by copying (§8). This is the boundary that keeps
epoch reclamation an in-process concern.

The single applier thread is the system's **write throughput ceiling**: roughly
1M entries/s if `apply()` costs ~1 µs, roughly 100k/s at ~10 µs. Both are far
above Kubernetes' ~1k/s, so this is believed acceptable — but it is a Phase 0
measurement, not an assumption. Note that sharding is *not* an available escape
hatch (§13); a writer bottleneck must be fixed by making `apply()` cheaper.

### `karavel-api` (Go)

The north door. Stateless, horizontally scalable, several processes if wanted.
Built on `k8s.io/apiserver`'s generic registry with a custom
`storage.Interface` implementation pointed at the arena — the same seam kine
uses to redirect etcd to SQL.

This buys the expensive semantic surface wholesale: server-side apply, strategic
merge patch, multi-version conversion and defaulting, admission, field
selectors, OpenAPI discovery. Reimplementing server-side apply alone would be a
multi-month detour with no performance payoff, because none of it is on a
latency-critical path.

It is a **client** of the south door, with no privileged back channel. If the
south API is not sufficient to build a full control plane on, that is a bug in
the south API.

### `karavel-agent` (Rust)

Per worker node. Speaks ordinary gRPC/TCP to core — worker nodes are explicitly
*not* on the fast path. Owns the container runtime interface and node status
reporting.

## 4. State model

### The log is the only mutation path

Every state change is an entry in an append-only log applied by the single
writer. Nothing mutates the arena except the applier.

- `resourceVersion` **is the log index** — a `u64`. Cluster-wide, monotonic,
  totally ordered. No etcd revision translation.
- CAS is trivial: the applier compares the entry's expected version against the
  object's current one and rejects on mismatch → `409 Conflict`.
- A watch is a cursor into the log. `410 Gone` is "your cursor is behind the
  truncation point."
- Leases/TTL are expiry entries evaluated by the applier, not a separate
  mechanism.

### The state machine must be a pure function of the log

`apply()` may not read a clock, consume randomness, or depend on floating-point
scoring order. Anything time-derived becomes an explicit logged decision by the
leader.

The case that forces this: **lease expiry.** If each replica expired node leases
against its own clock, replicas would mark different nodes `NotReady` at
different times and diverge. The leader writes `lease X expired at index N`;
followers apply that entry rather than evaluating time themselves.

This is the same rule that makes the scheduler a proposer (§6): log **outcomes,
never intents**. It applies equally to Tier B and Tier C controllers, which are
likewise proposers — they read via pointers and submit entries.

Consequence: **watches are nearly free**, and the scheduler — being in-process —
skips the watch stream entirely and reads the index. The log exists for
*replicas and the north door*, not for internal coordination. That inversion is
the central structural difference from Kubernetes.

### Objects are immutable once published

The applier does copy-on-write on the single object it is changing and
atomically swaps the index pointer. Readers pin an epoch; reclamation happens
once no reader can observe the old version (`crossbeam-epoch`).

Readers therefore dereference real objects with no copy and no blocking. Writes
copy one small object. This is the strongest form of "no extra copies" that is
concurrency-safe.

Two invariants fall out, both load-bearing:

**The arena is a cache; the log is the truth.** The arena needs no crash
consistency at all — it is reconstructible by replaying the log onto a snapshot.
No persistent-memory discipline, no durability fences, no torn-write recovery. A
core restart rebuilds it and bumps an **arena generation counter**; mapped
`karavel-api` processes observe the change and remap.

**Arena memory is never unmapped or decommitted while core lives** — freed
objects return to size-class free lists inside the mapped region and are
recycled. This is what makes the external optimistic read protocol (§8)
memory-safe: a reader that loses the race observes a stale or garbage *value*,
caught by a version check, and never takes a fault.

### Snapshots are free, by construction

Because published objects are immutable, a snapshot at log index N is taken by
capturing the index at N and serializing in the background while the writer
continues. No stop-the-world, no `fork`, no double-buffering. This property is
easy to destroy accidentally; preserve it.

### Arena growth vs. pinned registration

RDMA memory regions pin physical pages and cannot be grown, which conflicts with
state that grows as the cluster does. **Chunked registration**: the arena is a
table of independently-registered chunks, and offsets are `(chunk, offset)`.
Rejected alternatives were pre-registering one oversized region (wasteful,
inflexible) and On-Demand Paging (NVIDIA-specific, reintroduces page-fault
latency into the RDMA path).

Scale budget, since this memory is pinned and cannot be swapped: ~150k pods at
~10 KB of protobuf is ~1.5 GB, plus copy-on-write garbage awaiting reclamation,
plus columnar indexes. Single-digit GB.

### Persistence and consensus are bought, not built

| Layer | Choice | Rationale |
|---|---|---|
| Consensus | `openraft` (transport-agnostic) or `raft-rs` | Raft is a solved library; writing one is not the project |
| Durable log + snapshots | `redb` or RocksDB | Local persistence engine, no clustering needed from it |
| Transport | UCX behind a `Transport` trait | §7 |

What remains for us to write is the state machine. That is the only part that is
actually Karavel.

## 5. Fast path and slow path

The arena stores objects in **Kubernetes protobuf wire encoding** — byte-for-byte
what etcd holds today. This is the decision that makes the Go/Rust split cheap
(§8).

**Fast path** — kinds the engine reasons about, with `prost`-generated Rust types
and derived columnar indexes:

- `v1.Pod`
- `v1.Node`
- `v1.Service`
- `discovery.v1.EndpointSlice`
- `coordination.v1.Lease`
- `v1.PersistentVolumeClaim`

*Open: this list is a proposal. v1 could plausibly ship with Pod, Node, Lease
only, treating Service/EndpointSlice/PVC as slow-path until networking and
storage are designed.*

**Slow path** — everything else, including all CRDs: stored as opaque bytes with
extracted index keys (namespace, name, labels). Served by the north door,
never interpreted by the engine. CRDs therefore cost almost nothing
architecturally, which is what makes ecosystem controllers viable.

### The deliberate exception to zero-copy

The ideal layout for serving API objects is whole objects. The ideal layout for
the scheduler's filter/score loop over thousands of nodes is columnar — packed
arrays of allocatable resources, taints, and labels that scan linearly and
vectorize. Pointer-chasing per-node objects costs more than the copy it avoids.

So the applier maintains a **derived columnar index** of scheduling-relevant
fields alongside the canonical objects. This is a second copy of those fields,
on purpose. It is small, derived rather than re-serialized, and worth a
microsecond-vs-millisecond scheduling cycle.

## 6. Scheduler

In-process, same address space, dereferencing live objects. In Kubernetes the
scheduler is the heaviest read-amplifier in the system, re-deserializing the
entire node and pod set through watch streams; here that cost goes to ~zero.

**The scheduler is a proposer, not a mutator.** It reads via pointers for free,
computes a binding, and submits a log entry. Critically, the log records the
**binding as an outcome** ("pod X → node Y"), never the intent ("run the
scheduler"). If followers had to recompute scoring, correctness would depend on
bit-identical float ordering across replicas and binary versions forever.

Zero-copy read path, single-writer commit path.

## 6a. Built-in controllers

**Something has to feed pods to the scheduler.** An engine that binds 100k
pods/s behind a pod *producer* limited to HTTP round trips is pointless — the
scheduler starves and the monolith's advantage never materializes.

But the constraint is **HTTP, not process boundaries.** Those are easy to
conflate and an earlier draft of this document did. A controller outside core
that reads state locally and submits *batched* log entries is not limited to
HTTP rates: a thousand pod creations become one ring submission the applier
applies at ~1 µs each. That distinction is what makes a gradual migration
possible, and keeps most controller work in Go.

So controllers live in one of three tiers, and they can move between them as
measurement demands.

### Tier A — upstream controllers, unmodified, over the Kubernetes API

`kube-controller-manager` runs as an ordinary north-door client. Zero controller
code written by us.

This is where Phase 1 starts, and it is worth more than its throughput suggests:
`kube-controller-manager` is the most demanding Kubernetes client that exists —
informers, server-side apply, finalizers, owner references, leader election via
`coordination.v1.Lease`. If it runs correctly against Karavel, the north door is
genuinely compatible, proven against the hardest possible client rather than
against our own test suite.

### Tier B — Go controllers on the Karavel SDK

The expected long-term home for most controllers. Out of core's address space,
written in Go, but not speaking HTTP:

- **Reads**: map the arena read-only, optimistic copy per §8. No watch stream, no
  deserialization of the world, no re-serialization per watcher.
- **Writes**: batched entries into the staging ring. No TLS, no JSON, no
  per-object round trip.

This removes both costs that actually bound `kube-controller-manager` today
while keeping the implementation in the language whose ecosystem has the types,
and it is where upstream controller logic can be ported incrementally rather
than rewritten.

### Tier C — in-core Rust

Reserved for the cases where copying the read set is itself prohibitive, which
is a narrower set than it first appears:

- **The scheduler.** Its read set is the entire node and pod population, scanned
  per cycle. Optimistic-copying all of it defeats the purpose; it needs pointer
  access and the columnar indexes (§5).
- **Owner-reference garbage collection**, eventually — a graph traversal over all
  objects.
- Possibly **EndpointSlice**, the highest-churn writer in a large cluster.

Everything else earns Tier C by measurement, not by assumption.

All tiers are **proposers** under §4's determinism rule: submit outcomes, never
intents. Tier C additionally inherits the no-clock, no-randomness constraint
inside `apply()`.

### Why this ordering, and the cost it avoids

Reimplementing `kube-controller-manager` would be the largest body of work in
the project — plausibly larger than the storage engine — and the least
glamorous. Its semantics are subtle in ways invisible until they bite: ReplicaSet
expectation tracking (which exists to avoid double-creating pods when an
informer lags), finalizer and owner-reference ordering, pod disruption budgets,
StatefulSet identity guarantees, Job backoff and completion counting. Much of
this is behaviour real applications depend on that upstream never specified.

Starting at Tier A means none of that work gates a working system, and each
later migration is independently justified, independently revertable, and
independently measurable against the Tier A baseline.

Caveat for Tier B: reusing upstream controller *code* is harder than it looks.
`k8s.io/kubernetes` is not a consumable module — the controller implementations
live outside the staging repos and its `go.mod` is a thicket of `v0.0.0` replace
directives. `apimachinery`, `client-go` and the API types import cleanly;
`pkg/controller` does not. Expect to port logic rather than import it.

## 7. Replication and transport

```rust
trait Transport {
    fn append_to_peer_log(&self, peer: PeerId, entries: &[LogEntry]) -> Result<()>;
    fn flush(&self, peer: PeerId) -> Result<()>;
    fn peer_failed(&self, peer: PeerId);
}
```

**TCP first.** Phase 0 and Phase 1 need no RDMA code at all. UCX arrives as a
second, swappable backend. This ordering means FFI work cannot block the
premise-validation experiment, and if UCX's fault-tolerance story proves
inadequate we can drop to raw libibverbs behind the same trait without touching
the engine.

**RDMA mechanism**: one-sided write into the follower's pre-registered log ring,
followed by a doorbell (send/immediate) so the follower applies. The follower
validates on apply; the leader never writes into live state remotely.

**Scope keeps this simple.** The fast path is 3–5 core replicas plus, at most,
tens of high-performance controllers — well under 50 queue pairs, an order of
magnitude below the well-corroborated ~256 RC QP cache-thrashing ceiling.
Therefore:

- **DC transport is not required.** DC is NVIDIA-proprietary and, among clouds,
  effectively Azure-only. Requiring it would hardware-lock the project. It stays
  an optional fast path where available, never a dependency.
- **No relay/proxy tier is needed.** Earlier drafts had one; the narrowed scope
  deleted it.

### UCX's known costs

Accepted with open eyes: poll-driven progress (`ucp_worker_progress`, awkward
event-fd integration); opaque transport auto-selection that is painful to debug
when it silently picks a slow path; **weak peer-failure handling**, inherited
from MPI's assumption that the whole job dies together — the axis that matters
most to a control plane that must survive arbitrary node loss; out-of-band
address bootstrap is ours to build; heavyweight build and dependency tree.

Rust binding reality: no production-ready crate exists (`async-rdma` dead and
GPL; `sideway` pre-1.0 and sync-only; `ofi-libfabric-sys` raw bindgen). We own a
`karavel-rdma` crate — bindgen plus a safe wrapper over roughly 25 UCP calls,
~1–2k lines. Named as a first-class component rather than wished away. Binding
UCP is less work than binding full verbs.

## 8. The Go/Rust boundary

The arena is a **shared-memory segment** (hugepages, registered once as an RDMA
MR), mapped by core and by each `karavel-api` process. Objects are addressed by
**arena-relative offsets, never raw pointers**, so the segment can map at
different base addresses per process.

Go reaches it with `syscall.Mmap` and treats it as `[]byte` — **no cgo on the
data path.**

Write path: the north door parses JSON → Go struct → k8s protobuf (which
apiserver already does today), writes the encoded object into a **staging
region** of the segment, and hands core a handle. Core validates and links it
into the index. The staging region exists so a buggy or compromised front door
cannot corrupt live state.

Read path: the north door **copies** the encoded object out of the arena, then
serves it. Protobuf clients need no conversion beyond that copy — the bytes are
already in the right format. JSON clients additionally pay one
unmarshal/marshal, exactly as they do against Kubernetes today.

### The external read protocol is optimistic, not pinned

`karavel-api` is not a participant in epoch reclamation, and must not be — a
stalled or crashed api process must never be able to block the applier or fill
the arena. Instead:

1. Read the object's version stamp.
2. Copy the bytes.
3. Re-read the version stamp. If it changed, the copy may be torn: retry.
4. After a bounded number of retries (a hot object under heavy churn), fall back
   to requesting the object from core over the message ring.

No pin, no lease, no deadline, no liveness protocol. Safety rests on §4's
invariant that arena memory is recycled but never unmapped, so a lost race
yields a bad *value* — caught by step 3 — rather than a fault.

**Rejected:** a cross-process epoch table with reader leases and deadlines,
which would permit true zero-copy reads from the north door. It was the hardest
piece of concurrency in the design, required a watchdog to reap slots held by
dead PIDs, and bought latency on a path that is explicitly not
latency-critical. Zero-copy stops at core's process boundary (§3).

This is why protobuf-in-arena is the right canonical format: it makes the
custom `storage.Interface` a near-drop-in (etcd also stores these exact bytes),
it gives Rust `prost`-generated types for the fast-path kinds, and it gives CRDs
an opaque-bytes path for free.

### What copies actually remain

Honesty matters more than the slogan here:

| Path | Copies |
|---|---|
| Scheduler reading state | none |
| Tier C controllers reading state | none |
| Tier B controller read (Go SDK) | arena → optimistic copy |
| Tier B controller write | batched entries → staging ring |
| Tier A controller (upstream, over HTTP) | full JSON/protobuf round trip, as upstream |
| Core reader threads | none |
| Protobuf client read | arena → api buffer → socket |
| JSON client read | arena → api buffer → Go struct → JSON → socket |
| Any write | JSON → struct → protobuf → arena (once) |
| Log replication | arena → log ring → peer ring |
| Columnar index | scheduling fields duplicated, deliberately (§5) |

Most copies that motivated this project were never network copies — they were
serialization copies between components that chose to be separate processes.
Removing those is a design decision, not a hardware purchase.

## 9. Fast-path clients

Two tiers, and the boundary is a hard rule:

- **Tier 1 — internal arena ABI.** Raw offsets into registered memory. Used only
  by core, its replicas, and co-located processes. Versioned per build. Never
  exposed externally. We stay free to change layout.
- **Tier 2 — south RPC.** Schema'd, versioned, read-in-place message protocol
  for external fast-path clients. Stable.

If external clients could dereference the arena directly, no struct could ever
change again.

**For true zero-copy controllers: run a read-only core replica on the
controller's own machine.** It already receives the full log; let it map the
arena locally. Reads become local shared-memory dereferences — faster than RDMA
(nanoseconds, not microseconds), no rkey exposure, no queue pair, no security
boundary. RDMA's job shrinks to streaming the log into remote ring buffers, and
every read in the system becomes local.

There is no RDMA RPC framework to adopt for Tier 2. eRPC is abandoned (2024);
Arrow Flight removed its UCX transport (2025); gRPC-over-RDMA is a dead end
(RR-Compound archived 2026-06; Microsoft's own conclusion was "RPC Considered
Harmful" for RDMA); Seastar has no RDMA code; only the Mochi stack lives, and it
imports the Argobots runtime. The repeated failure of RPC-over-RDMA is itself
evidence for one-sided-into-shared-memory as the right shape.

## 10. Security

**rkeys are not a security boundary.** They are 32-bit, unencrypted, and
measurably guessable — ReDMArk (USENIX Security 2021) measured ~2.85 bits of
effective entropy on Mellanox hardware. Protection Domains do not help once a
valid rkey is known, and no production capability-broker layer for RDMA
multi-tenancy exists.

Therefore:

1. One-sided RDMA access is for **trusted infrastructure only** — replicas and
   co-located agents. Never tenant clients.
2. **Secrets and ConfigMaps must not live in any RDMA-registered region**, or
   must occupy a separately-registered MR never exposed to a peer.
3. Untrusted fast-path clients get two-sided RPC, or a local read-only replica.

## 11. Phases

**Phase 0 — validate the premise.** No RDMA, no Kubernetes compatibility. Two
measurements, each isolating one variable:

1. A parse-once in-process state machine vs. apiserver+etcd on the same write
   and watch workload. Measures the *monolith* delta.
2. The replication hop over TCP vs. SoftRoCE vs. real hardware. Measures the
   *RDMA* delta.

Target hardware: develop free on SoftRoCE (alive in mainline, actively patched
through 2026, one-sided READ/WRITE are core paths), then rent Azure
`Standard_HC44-16rs` — $3.168/hr/node, ~$6.34/hr for two, and the only cloud SKU
whose own documentation states RC, UD, *and* DCT in one sentence. Note it
retires 2027-05-31, so it is a measurement target, not a CI dependency.

If the monolith is 20× and RDMA is 5%, we want to know in week two. The
architecture survives either result because RDMA is confined behind one trait.

**Phase 1 — single node, no consensus.** WAL + snapshot, full fast-path types,
in-core scheduler, Go north door, `kubectl` works, and **upstream
`kube-controller-manager` running unmodified as a Tier A client** — which is the
phase's real compatibility test. **Deliberately no HA.** Do not write a Raft
until one node is correct.

**Phase 1b — the Karavel SDK.** Arena read mapping plus a batched write ring for
Go, and one controller ported to Tier B (ReplicaSet, since it is the pod
production path) measured against its Tier A baseline. This is the phase that
proves the migration path exists before the project depends on it.

**Phase 2 — replication.** openraft over the `Transport` trait, TCP backend,
then UCX. Followers serve reads.

**Phase 3 — worker nodes.** `karavel-agent`, CRI, real workloads.

## 12. Open questions

- Fast-path type list (§5) — six kinds, or three for v1?
- Durability policy: fsync-per-entry, group commit, or quorum-without-fsync?
  RDMA's cheap commit makes the last option genuinely tempting and genuinely
  dangerous.
- Networking: Services and EndpointSlices imply a dataplane. kube-proxy
  replacement, eBPF, or delegate to an existing CNI?
- Log truncation policy vs. `410 Gone` tolerance of real controllers, which also
  sizes the shared-memory log ring the north door tails.
- Staging-region backpressure: the ring is bounded, so a full ring must surface
  as `429` from the north door rather than blocking. Needs specifying.
- Scheduler retry storms: many pods targeting one hot node produce bindings that
  fail capacity checks at apply time and retry. The applier should do
  last-moment capacity reservation and the scheduler needs backoff, or livelock
  presents as "the scheduler is busy but nothing is being scheduled."
- Controller fidelity: how do we validate reimplemented controller semantics
  against upstream behaviour that is largely unspecified? (Run the Kubernetes
  e2e conformance suite against Karavel?)
- Does `openraft` tolerate a transport whose commit is 5 µs without its own
  overheads dominating? (Possible that at RDMA speeds the consensus library
  becomes the bottleneck and a purpose-built protocol is warranted — defer.)

## 13. Rejected alternatives

| Option | Why rejected |
|---|---|
| etcd behind an aggressive cache | Abandons the premise |
| Embedded KV (redb/SQLite) behind an etcd-shaped seam | The kine approach; a week's work instead of a quarter, but permanently caps the ceiling — every read re-serializes, HA still unsolved |
| Writing our own consensus protocol | Raft is a library; this is not the project (revisit only if §12's openraft concern proves real) |
| Derecho (C++ RSM-over-RDMA library) | Startlingly on-point, but research-grade, C++-only, small community, maintenance risk. Worth re-reading before committing to openraft |
| North door in Rust | Would mean reimplementing server-side apply, patch, conversion, admission — months, on a path where latency is irrelevant |
| North door in-process with core | TLS and JSON for hundreds of bursty controllers would contend with the log applier's cores. Tail-latency disaster; process isolation is the point |
| AWS EFA | No RC transport, ever. One-sided support is actually fine on Nitro v4+ — the disqualifier is the transport model |
| Requiring DC transport | NVIDIA-proprietary, effectively Azure-only among clouds. Hardware lock-in for a capability the narrowed scope does not need |
| One-sided RDMA reads by external clients | rkey entropy is ~2.85 bits (§10). Local read-only replicas are both safer and faster |
| Sharding the applier by namespace or kind | A single global monotonic `resourceVersion` is what makes list-then-watch consistency work *across* resources. Per-shard versions would break controllers that list at an RV and watch from it. A writer bottleneck must be fixed by making `apply()` cheaper |
| Cross-process epoch table with reader leases | Would give the north door zero-copy reads, at the cost of the hardest concurrency in the system plus a watchdog reaping dead readers — on a path that is not latency-critical (§8) |
| Controllers reaching the API over HTTP *permanently* | Pod production would cap at round-trip rates and starve the scheduler. Note this indicts HTTP, not out-of-process execution — hence Tier B (§6a) |
| Rewriting all controllers in core up front | Largest body of work in the project, gating a working system on the least interesting part of it. Tier A gives a correct baseline immediately and makes each migration independently justified (§6a) |
| Per-node RDMA to every kubelet | Worker nodes do not need the fast path; this is what forced the deleted relay tier and the DC dependency |
