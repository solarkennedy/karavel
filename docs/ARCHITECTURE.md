# Karavel Architecture

Status: **design draft**, 2026-10-21, revised the same day against the k8s-1M
goal (`docs/REVIEW-2026-10-21-k8s-1m.md`). Phase 0 (§11) was built and
measured through 2026-11-08 and is closed; `RESULTS.md` scores it against
§6's pass table. Dated notes in the text mark what measurement changed.

## 1. Thesis

> The monolith is where the speed comes from. RDMA is what makes the monolith's
> high availability nearly free.

Kubernetes' API is worth keeping. Its implementation spends most of its budget
on costs that are architectural rather than fundamental: serializing objects
repeatedly, re-serializing them per watcher, deserializing the world inside the
scheduler, and round-tripping every write through etcd over TCP.

Karavel keeps the API and collapses the implementation into one process that
holds state in one place. Reads become pointer dereferences to already-encoded
bytes. Watches become cursors into a log. Scheduling becomes a local scan over
a columnar index, so the scheduler never decodes an object at all.

RDMA is confined to exactly one subsystem: replicating the log. That is the one
hop where it delivers a large multiple (a quorum commit plausibly moving from
~1 ms over TCP to ~5–10 µs), and it is what removes the usual choice between
"fast and single-node" and "replicated and millisecond-bound."

**The goal is the k8s-1M problem**: one million nodes and one million pods
(see README). That write-up found upstream's limits in write rate (Lease
renewals), watch fan-out, apiserver GC, and scheduler throughput — none of them
commit latency. RDMA is therefore orthogonal to the goal; it makes replicated
HA cost about what single-node costs, which is worth having, and it stays
behind one trait. What is on the path to 1M is the monolith: heartbeats as
soft state, watches as log cursors, and above all the in-process scheduler.

**This thesis is a hypothesis, not a conclusion.** Phase 0 exists to measure it
before the rest is built. See §11.

2026-11-08: the monolith half held up (`RESULTS.md`). The RDMA half did not
survive §4's durability decision: with fsync on the commit path, RDMA takes a
~2 ms quorum commit to ~1 ms and nothing on the k8s-1M path changes, so
replication is TCP first and RDMA is an experiment behind the trait, not the
HA story.

## 2. Non-goals

- Not a Kubernetes fork. No `kube-*` code lineage, no `kube-*` in names.
- Not a distributed database. Consensus and persistence are libraries.
- Not an RDMA-only system. TCP is a first-class transport, not a fallback of
  last resort; most deployments will never have RDMA.
- **The Kubernetes API is not on the scale path.** At 1M nodes the north door
  accepts top-level intent (ReplicaSets and the like) from humans and ordinary
  controllers, on the order of hundreds of clients. Node agents, heartbeats,
  pod status, pod assignment, and scheduling never touch it. Everything
  k8s-1M measured inside the apiserver is out of scope by construction.
- Not aiming for 100% API coverage. Aiming for the subset real applications and
  common controllers use, plus CRDs for ecosystem compatibility.
  The running list of what is left out, limited or changed, with reasons,
  is `docs/COMPATIBILITY.md`.
- No attempt to make one-sided RDMA safe for untrusted tenants. See §10.
- **No HTTP admission webhooks; admission is CEL policy.** A mutating or
  validating webhook is a synchronous HTTP round trip out of the north door
  on every write, which dwarfs every latency win in this design. The
  trade-off offered instead: mutation and validation are still available,
  as upstream's own CEL admission policies (`ValidatingAdmissionPolicy`,
  GA since 1.30; `MutatingAdmissionPolicy`, GA since 1.36), evaluated in-process by
  the same apiserver library the north door reuses, so they come for free
  and need no Karavel-specific language. In practice the webhooks people
  actually write (defaulting, label and sidecar injection, policy checks)
  are expressible in CEL; anyone needing to call out to another service on
  the write path is asking for a latency the system does not offer.
  Admission runs at the north door, a proposer, so it is outside the
  determinism rule for `apply()` (§4) and never on the node path (§6b).
  *2026-11-25:* as built, the north door is the stock kube-apiserver, whose
  default admission plugins call webhooks; they are skipped only on the
  gateway's own paths and the SDK door (COMPATIBILITY §1).

## 3. Components

### `karavel-core` (Rust)

The monolith. Single process per control-plane node, owning:

- the replicated log and its persistence
- the object arena (all cluster state, in shared memory)
- the index over the arena (name/namespace/kind → object)
- derived columnar indexes for scheduling
- the scheduler
- Tier C controllers only — the scheduler and node lifecycle (§6a; `karavel-gateway::sched`, `::lifecycle`)
- pod lifecycle and node reconciliation
- node liveness as soft state (§4)
- RDMA/TCP endpoints to peer replicas; the south protocol to gateways (§6b)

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

2026-11-08, as built (`phase1/north-door`): the north door is the **stock
`kube-apiserver` binary**, and the seam is one level down from the plan: the
gateway serves the etcd v3 API on a unix socket from its store
(`karavel-gateway::etcd`), the seam kine actually sits at. No Go is written;
`kubectl` and an unmodified `kube-controller-manager` ran on the first day.
The paragraphs below describe the planned custom storage layer; what they say
about scale and the client relationship still holds, with the apiserver's own
watch cache in place of "disabled" (it is the apiserver's copy of the world
for the hundreds of north clients, and it is off the scale path).

This buys the expensive semantic surface wholesale: server-side apply, strategic
merge patch, multi-version conversion and defaulting, admission, field
selectors, OpenAPI discovery. Reimplementing server-side apply alone would be a
multi-month detour with no performance payoff, because none of it is on a
latency-critical path.

It is a **client** of the south door, with no privileged back channel. If the
south API is not sufficient to build a full control plane on, that is a bug in
the south API.

Scale target: hundreds of clients, not a million. It runs with the generic
registry's watch cache **disabled**, so watches land on the custom
`storage.Interface` as log cursors rather than a second copy of the world on
the Go heap. The only large-scale load it sees is a Tier A controller listing
Pods or Nodes, which materializes that list in Go once per request; that is
the cost that eventually moves pod production to Tier B (§6a).

Transport between north door and core is shared memory (§8). UCX or any RDMA
transport for this hop was considered and rejected: for colocated processes
mmap is the floor, and UCX from Go would put cgo and a progress thread on the
data path for nothing (§13).

### `karavel-gateway` (Rust)

The south door: a Rust implementation of the **kubelet-facing subset of the
Kubernetes API**, served directly from the arena and the log, so that stock
`kubelet` and stock `kwok` work unchanged at 1M nodes without touching the Go
north door. Stateless, horizontally scalable. Terminates node TLS (standard
kubelet mTLS and bootstrap), serves the node's list/watch streams as log
cursors, turns Lease renewals into heartbeats, and proxies anything outside
its whitelist to the north door. Core never holds node connections; the
applier's cores never see TLS. See §6b.

### Node agent: stock `kubelet` and stock `kwok`

There is no Karavel agent. Worker nodes run unmodified `kubelet`; the 1M-node
benchmark runs unmodified `kwok` exactly as k8s-1M did (100 controller
processes, 10k nodes each; see the [k8s-1M write-up](https://bchess.github.io/k8s-1m/)
for the node and pod templates and the rates they generate). Both speak the
Kubernetes API to a gateway (§6b). Worker nodes are explicitly *not* on the
RDMA fast path.

This is what makes the k8s-1M comparison apples-to-apples, and it is what
makes the gateway's API fidelity the compatibility test for the south door, in
the same way `kube-controller-manager` is for the north door.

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

The case that forces this: **node liveness.** If each replica expired node
leases against its own clock, replicas would mark different nodes `NotReady` at
different times and diverge. The leader writes `node X unreachable at index N`
(and later `node X recovered at index N`); followers apply that entry rather
than evaluating time themselves.

### Heartbeats are soft state; only transitions are logged

k8s-1M's largest write source is Lease renewal: 1M nodes every 10 s is 100k
writes/s, and that one number sets upstream's cluster size limit. Nodes still
send them — stock kubelet and kwok PUT a Lease every 10 s — but the gateway
(§6b) turns a PUT that changes only `renewTime` into a heartbeat: renewals
are **never log entries**. The leader keeps liveness in a timer wheel over
1M nodes, outside the arena. Followers do not need it: on leader change the
new leader starts a fresh grace period for every node, which is also what
makes failover deterministic.

The `coordination.v1.Lease` object is **virtual**: synthesized on read from
soft state so `kubectl get lease`, kubelet's own get-then-update, and
node-lifecycle logic still work, with `resourceVersion` equal to the index of
the last logged transition. The PUT returns the synthesized object with a
fresh `resourceVersion`, which is all the client checks. The Lease's
creation, its deletion and every write that changes *more than
`renewTime`* are transitions and are logged, so the object survives a
restart or a failover with its holder and a stale `renewTime`; only the
renewals between are soft. The holder matters beyond nodes: leader
election is a Lease changing hands, and one that went back to its
previous holder takes the lead from a healthy one. A transition is proposed
by the leader whose map it was checked against, in the term of that map and
before that map is rebuilt, or refused: a leader that was replaced and has
not noticed would otherwise forward it to one whose map never learns of it,
and one that leads on with a new map would not have it there either. (Found
the hard way, 2026-10-25: with the whole Lease soft, every one vanished at
a gateway restart, and kwok, which creates its Lease once and only ever
updates it, got 404 on every renewal for the rest of its life;
`phase0/soak`.)

Delivery of renewals is **routed, not filtered**. Every kwok process
watches all Leases with no selector, so a renewal delivered to every
watcher and dropped by all but the holder costs one channel receive per
watcher per renewal: 224 kwok processes at 100k renewals/s is 22M
receives/s on the gateway's worker threads before a byte is sent. The
gateway instead keeps a queue per node identity and sends each renewal
to its holder's queue only, under the lock that assigns the version, so
each queue is in version order; a watch from a non-node identity gets the
whole stream from a separate channel that costs nothing while nobody
listens. The holder is persisted with each transition as an unknown
protobuf field in the logged bytes, invisible to clients, so after a
restart each kwok process's watch at `resourceVersion=0` (what client-go
sends after a dropped connection, expecting the full state) replays
exactly its own Leases (`phase0/lease-routing`). The lease map is
sharded 64 ways so a list, a resume, or the lifecycle sweep holds one
shard at a time while renewals on the others proceed.

**Pod events are routed the same way.** Each kwok process watches every
bound pod (`spec.nodeName!=`) and filters for its own nodes; served
from the ring, that is one cursor per process scanning every pod
record, with a shared decode cache behind one mutex, and one copy of
each event's bytes per process. At 17k pods/s and 224 processes that
is ~11M events/s and the NIC. Instead, one router task reads the ring's
pod records once and sends each to the identity holding the node's
Lease (the holder map the Lease path already keeps); a pod watch from a
node identity is a queue, replayed from the `spec.nodeName` index at
`resourceVersion=0` or from the ring on a resume. A pod on a node with
no holder goes to every node watcher. Non-node watchers (the scheduler
in-process, admin, the driver) still get ring cursors.

Pod status patches from nodes are coalesced by the applier, so status churn
costs entries proportional to transitions rather than to reports.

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

Scale budget, since this memory is pinned and cannot be swapped, at the 1M
target with real (not kwok) object sizes:

| Kind | Count | Size | Total |
|---|---|---|---|
| Node | 1M | 10–50 KB (dominated by `status.images`) | 10–50 GB |
| Pod | 1M | ~10 KB | ~10 GB |
| Lease | virtual | — | 0 |
| CoW garbage at 100k updates/s × 10 KB | | | ~1 GB/s churn |

Tens of GB of hugepages on one machine, which is ordinary for the machine class
this runs on. Consequences: `status.images` is stored as a separately-updated
slow-path blob so the hot Node object stays small; reclamation must sustain
~1 GB/s of retired versions with size-class free lists that do not fragment
under 1M-object churn (a Phase 0 measurement); and a snapshot or follower
catch-up is tens of GB, so both need a transfer policy even though neither
stops the writer.

### Persistence and consensus are bought, not built

| Layer | Choice | Rationale |
|---|---|---|
| Consensus | `openraft` (transport-agnostic) or `raft-rs` | Raft is a solved library; writing one is not the project |
| Durable log + snapshots | RocksDB, group commit (`state/log.rs`, 2026-10-24) | k8s-1M measured fsync capping a single store at ~100k/s; one synced write per applied batch is the answer. A write-ahead log is historically hard to get right (torn tails, fsync error semantics, directory durability); RocksDB's has the field exposure ours never will. `redb` is single-writer with per-commit fsync and rejected (§13) |
| Transport | UCX behind a `Transport` trait | §7 |

What remains for us to write is the state machine. That is the only part that is
actually Karavel. The rest of this section specifies it. Decisions marked
*(by recommendation)* were taken 2026-10-21 without a measurement behind them
and are the first to revisit if Phase 0 disagrees.

### Log entries

Two operations carry almost everything:

- `Put { key, expected_rv, bytes }` — the complete new object in Kubernetes
  protobuf, produced by the proposer. `key` is (kind, namespace, name).
- `Delete { key, expected_rv }`

plus `Transition { node, state }` for liveness (leader only), `Expire { key }`
for TTL (leader timer), and raft's own membership entries. A raft entry is a
**batch** of operations — what one ring drain produces.

A `Put` may carry a **capacity assertion** `{ node slot, request vector }`.
That is how a binding works: the scheduler decodes the pod on its own thread,
sets `spec.nodeName` and the `PodScheduled` condition, encodes, and submits a
`Put` with the assertion. The applier checks capacity, checks the version,
swaps. The applier never decodes a whole pod on the hot path.

**Patches are resolved by the proposer, not the applier** *(by
recommendation)*. The gateway or north door reads the current object with an
optimistic copy, applies the patch, and submits a `Put` with the version it
read. On conflict it retries — the same loop the apiserver runs internally in
`GuaranteedUpdate`. Merge logic stays out of the applier; contention is low
because one node owns each pod's status.

**The applier extracts index keys itself.** A partial protobuf decode of
fast-path kinds pulls only labels, `spec.nodeName`, resource requests, owner
references and config references, skipping everything else: ~1–2 µs for a
10 KB pod. Proposers never supply derived fields, so a buggy proposer cannot
corrupt an index. This is the one place the trust boundary costs CPU.

### Arena layout

One reserved virtual range, committed in 1 GiB hugepage chunks on demand, each
chunk registered separately for RDMA; offsets are plain `u64`. Each slot has a
header: seqlock-style sequence number, size class, kind, `resourceVersion`.
Size classes run from 256 B to 64 KB with four steps per doubling (a
10 KB pod wastes 15%, not 57%); larger objects (a Node with a big image
list, a 1 MB ConfigMap) go to a page-granular large class.

Free lists are owned by the applier thread, so allocation is lock-free.
Epoch reclamation returns freed slots through a per-class lock-free stack
that the applier drains at the start of each batch. The index entry stores
(offset, sequence) together, so an external optimistic reader (§8) that
follows a stale pointer into a reused slot detects it on the re-read.

### Index: copy-on-write blocks, one snapshot per batch

*(measured 2026-10-22, `docs/phase0/state-2026-10-22.md`; replaces the
original "left-right, by recommendation")* An index is a tree of
fixed-layout blocks living in the object arena, and a snapshot is the
offset of its root. The writer never mutates a block a published snapshot
can reach: the first touch of a block in a batch copies it into a fresh
slot (tagged with the batch number) and retires the old one through the
same epoch as replaced objects; later touches in the batch find the block
tagged and mutate it in place. Publishing a batch is one atomic store of
(roots, log index). Readers pin the epoch, load the snapshot and hold it
for as long as they like: a reader listing a million objects costs the
memory of the blocks it keeps alive, never applier time, and sees the
index **as of a log index**, never a half-applied batch. A consistent list
at a `resourceVersion` falls out for free.

No reference counts anywhere, which is the point: a refcounted persistent
map (HAMT) copies a node by bumping the counts of up to 32 children in
scattered allocations, ~3 µs per insert at 100k objects and as much again
to drop; a copy-on-write block is a memcpy and the old block is freed by
the epoch. Left-right was rejected because its publish applies the batch a
second time inside the flip and waits for every reader to leave the old
copy, so one full scan stalled the applier for the scan's length (~35 ms
per 1M objects on fast cores, 97 ms on slow ones).

The primary map (kind, namespace, name) → (offset, sequence, rv, dense id)
is a fixed-capacity linear-probing hash table whose slots are grouped into
12-slot, 512-byte pages (one arena class) under a two-level directory;
probing continues across pages, so only the table can be full, and the
capacity is the §4 assertion. An update copies one cold page (8 cache
lines) and finds the directory blocks already copied by the batch's
earlier touches. The secondary indexes (`spec.nodeName` → pods, label
`key=value` → ids, the config reference index) are persistent sets of
dense ids in roaring shape: a directory of containers, each a sorted
`u16` array or an 8 KB bitmap; a label shared by a million objects costs
8 KB per touched container per batch, never a copy of the set. An update
that changes neither node nor labels (a status update) touches no set at
all. Per-namespace ordered name maps for pagination will use the same
block discipline; the columnar scheduling columns (§6) are atomics outside
it.

### Watch ring

After apply, each operation appends a 64-byte record — index, kind, key,
offset, sequence, op — to an in-memory ring that watch cursors in the gateway
and north door read. 10M records is 640 MB and ~100 s of history at 100k
ops/s; older cursors get `410 Gone`. Ring size is the truncation policy.
Leases never appear in it.

### Applier budget

Per operation: lookup, version check, partial decode, allocate and copy
10 KB, index updates, columnar update, ring append, retire the old slot.
**3–5 µs**, a ceiling of 200–300k ops/s. The k8s-1M creation burst is ~50k
ops/s across pod creates, bindings and status patches — about a quarter of
the applier. Phase 0 measurement 2 (2026-10-22): 3.8 µs at 100k objects,
6.8 µs at 400k, 100k updates/s sustained with flat memory; the index is the
largest item, the copy is 1.8 µs (`docs/phase0/state-2026-10-22.md`).

### Snapshots are log compaction

Objects are immutable and versioned, so the log after index N is already the
incremental delta from a snapshot at N. RocksDB holds the log as one column
family (frame sequence number → the proposed batch), the current snapshot's
index in a `meta` family, and the live object set at N in a `snap-N`
family, written by a reader under an epoch pin that walks the index at N and
reads the arena with no copy, while the applier keeps going. One synced
write of the `meta` key makes the snapshot current; frames at or below N
and older snapshot families are then deleted. Recovery loads the object set
into the arena at its recorded versions and replays the frames above N,
checking each frame's recorded start index against the machine
(`phase0/durability`). Follower catch-up ships a RocksDB checkpoint — tens
of GB, hence the transfer-policy open question.

### Durability

**The target is etcd's guarantee and nothing beyond it** (decided
2026-10-24): a write is acknowledged to the client only after it is fsynced
on a quorum (on the single node, in Phase 1), a restart recovers every
acknowledged write, and nothing acknowledged is ever lost by a quorum of
healthy replicas. That is what upstream offers through etcd and what
controllers assume; stronger guarantees buy nothing a Kubernetes client can
observe. Note the reference run is *weaker* than this: k8s-1M ran
`mem_etcd`, an in-memory store with no fsync, so the k8s-1M benchmark
here runs with durability on and the comparison favours upstream.

Implemented 2026-10-24 on RocksDB (`state/log.rs`, `phase0/durability`):
the applier writes the batch as one frame with `sync = true`, applies,
publishes, and only then answers, so nothing is visible or acknowledged
before it is durable. One synced write per applied batch; **one policy for
every entry** — a per-kind no-fsync flag is meaningless when fsync is per
batch. A failed synced write aborts the process: the data may or may not be
on disk and a later fsync cannot be trusted to say, which is also why etcd
and RocksDB itself stop on one. Quorum-without-fsync stays a later
experiment, not a v1 option. The frame holds the *proposed* batch,
conflicts included, so replay reproduces the original results and a
restart doubles as a determinism check (§11 measurement 5).

**Events go in the log** *(by recommendation)* like everything else, with
TTL via `Expire`. Keeping them out would break "the log is the only mutation
path" for a kind whose volume is small once Leases are virtual. If Event
volume with real kubelets proves otherwise, the fallback is a separate
unreplicated ring, not a special case in the applier.

### Determinism, restated

Timestamps, UIDs and `managedFields` come from the proposer, as the apiserver
sets them today. The applier reads nothing but the entry and the arena.

## 5. Fast path and slow path

The arena stores objects in **Kubernetes protobuf wire encoding** — byte-for-byte
what etcd holds today. This is the decision that makes the Go/Rust split cheap
(§8).

**Fast path** — kinds the engine reasons about, with `prost`-generated Rust types
and derived columnar indexes:

- `v1.Pod`
- `v1.Node`
- `coordination.v1.Lease` (virtual; §4)

Decided for v1. `v1.Service`, `discovery.v1.EndpointSlice` and
`v1.PersistentVolumeClaim` are slow-path until networking and storage are
designed. `v1.ConfigMap` and `v1.Secret` are slow-path bytes, but the applier
maintains a **reference index** (pod → referenced ConfigMaps/Secrets, and the
inverse) because the gateway must serve kubelet's per-object watches and
enforce node authorization for them (§6b).
`v1.Event` is slow-path with no durability and an aggressive TTL; k8s-1M's
etcd was dominated by Events once real kubelets were involved.

Indexes the applier maintains beyond name/namespace/kind, because fan-out and
scheduling must be lookups rather than scans: `spec.nodeName → pods`,
pod → config references and inverse, and the columnar scheduling index below.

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

In-process, same address space, reading the columnar index (§5) and
dereferencing live objects only when a decision needs a field the index does
not carry. In Kubernetes the scheduler is the heaviest read-amplifier in the
system, re-deserializing the entire node and pod set through watch streams;
here that cost goes to ~zero. Note that protobuf in the arena is *not*
zero-copy at the field level — decoding with `prost` copies — which is
exactly why the columnar index exists and why the applier does a partial
decode rather than a full one (§4).

**The scheduler is a proposer, not a mutator.** It reads via pointers for free,
computes a binding, and submits a log entry. Critically, the log records the
**binding as an outcome** ("pod X → node Y"), never the intent ("run the
scheduler"). If followers had to recompute scoring, correctness would depend on
bit-identical float ordering across replicas and binary versions forever.

Zero-copy read path, single-writer commit path.

### This is the main bet

k8s-1M reached ~14k pods/s with 256 sharded Go schedulers, 29 relays, and
~8,700 cores, and most of the effort went into relays, long-tail latency and GC
tuning rather than scheduling. Embedding removes all of it: no watch stream, no
scatter-gather over gRPC, no stragglers, no Permit round trip. **Target: 1M
pods in under a minute (~17k pods/s) on one machine**, with upstream-equivalent
filter and score semantics for the plugins in scope.

The columnar index (§5) fixes the per-node cost. It does not fix the per-pod
cost: a scan is still O(N) per pod, and at 1M nodes that is milliseconds per
pod on one core, an order of magnitude short. Hence:

With the index below and upstream's own sampling rule, filter-and-score is
**not** the bottleneck: a pod costs single-digit microseconds, under 10% of one
core at 17k pods/s. The design therefore centres on the global-state plugins
(topology spread) and the commit path.

### Index layout

- **Struct of arrays, one slot per node.** Free CPU, free memory, free pod
  slots, and flags (unschedulable, not-ready) as `Vec<AtomicU64>`. The applier
  stores relaxed, readers load relaxed. No copy-on-write for columns; tearing
  across columns is acceptable because the apply-time capacity check is
  authoritative.
- **Interned sets.** Taint sets and topology domains are interned to small
  IDs. A million nodes share a handful of taint sets, so toleration matching
  is a cached map from toleration-set ID to acceptable taint-set IDs.
- **Roaring bitmaps for everything selector-shaped.** Node label `key=value`
  → node bitmap; pod label `key=value` → pod bitmap. A `nodeSelector` is an
  intersection. Bitmaps are copy-on-write per container under the epoch
  scheme.
- **Spread groups for topology spread.** One counter per topology domain per
  distinct (namespace, selector, topology key), maintained by the applier on
  bind and unbind, with a count histogram so the minimum is O(1). This
  replaces upstream's O(pods) PreFilter scan with one load per constraint.
  Counters are dense per domain: trivial for zone-like keys, 4 MB per group
  for `kubernetes.io/hostname` at 1M nodes — fine for tens of groups, an open
  question for thousands (§12).

### Sampling, matched to upstream

Upstream scores a sample at scale: `percentageOfNodesToScore` (adaptive by
default, 5% above 500 nodes) with `minFeasibleNodesToFind = 100`, scanning from
a rotating start index. Karavel implements **the same two knobs with the same
semantics**, so the benchmark sets identical values on Karavel and on the
stock cluster it is compared against. Scoring every feasible node would put
the per-pod cost back into milliseconds and is not what upstream does either.

### Threads and partitions

- Many scheduler threads. Reads are epoch-protected pointers and the
  scheduler is a proposer, so N threads run over the same index and submit
  bindings independently. Scheduler cores are a first-class resource.
- Nodes are split into P partitions, P well above the thread count. Each
  thread owns partitions and makes its first placement attempt there from a
  rotating offset, which bounds conflicts without locking. Bitmap narrowing
  runs globally first; if the feasible set within owned partitions is empty
  the thread crosses partitions. *Open (§12): whether this preference model
  or a stricter per-partition-instance model is right is a benchmark question.*
- Each thread keeps local tentative reservations for bindings it has proposed
  but the applier has not yet applied, so it never conflicts with itself.
- The unscheduled-pod queue is an applier-maintained index sharded by hash
  across threads. A thread pulls a batch; pods from the same ReplicaSet in a
  batch share one narrowing and one spread computation, which is where most of
  the per-pod cost disappears for real workloads.

### Commit path

Bindings are batched into the staging ring, hundreds per submission. The
applier updates the pod, the free-resource columns, the `spec.nodeName` index
and the spread counters, and **rejects on overcommit or on a violated
DoNotSchedule constraint**, re-checked from committed state under the single
writer; rejected bindings return to the scheduler with backoff. The
proposer's own filter is an optimization, never the guarantee — Phase 0
showed two proposers racing to the same minimum-count node break topology
spread otherwise (`docs/phase0`, finding 6). At 17k/s the applier is nowhere near busy; the
dominant cost is the ~10 KB pod copy-on-write, about 170 MB/s.

**Phase 0 shape (2026-10-24, `karavel-gateway::sched`,
`phase0/scheduler-live`):** the scheduler runs in the gateway's process
beside the applier. One coordinator thread keeps the columnar node table
and the unbound-pod queue current from the store's watch cursors and runs
the proposer threads over the queue in cycles. The capacity assertion is
made under the binder's lock against the table, then the binding is a
conditional `Put` of the pod with `spec.nodeName` set, through the same
queue, log and fsync as every other write; a conflicting write (the pod
changed or was deleted) releases the reservation. The table is derived
state: rebuilt from the published objects at start and after a lagged
watch. Moving the assertion into `apply()` itself, with the free columns
as log-derived state, is the step this design still owes; it changes
nothing a client sees.

### Plugin scope for the benchmark

In: resource fit (LeastAllocated and Balanced scoring), `nodeSelector` and
required node affinity, preferred node affinity, taints and tolerations, pod
topology spread, and inter-pod affinity. Out for v1: preemption (k8s-1M did
not distribute evictions either), `namespaceSelector` on affinity terms.

Inter-pod affinity was the plugin whose read set resists columnar layout
(it depends on pods, not nodes). It is implemented on the same counters as
topology spread: a matching group per (namespaces, selector, key) answers
the pod's own terms, a carrier group per distinct term answers the
symmetric case (existing pods' anti-affinity terms the incoming pod
matches), and required anti-affinity is re-checked by the applier. Phase 0
measured it at 50–300× upstream's thresholds (`docs/phase0`, increment 4).

### Benchmarks

Three, at three layers. The harness is a standalone crate that can drive each.

1. **`scheduler_perf`** (`kubernetes/test/integration/scheduler_perf`), the
   SIG Scheduling benchmark, for the scheduler in isolation. Its YAML workloads
   (SchedulingBasic, SchedulingNodeAffinity, TopologySpreading,
   SchedulingPodAntiAffinity, Preemption, and the rest) are adopted **verbatim**
   — node and pod templates included — so there is no argument about workload
   shape, plus one Karavel-specific variant at 1M nodes. Metric: scheduling
   throughput in pods/s and scheduler-side latency histograms. Each variant is
   reported as supported or unsupported; the anti-affinity and preemption
   variants are the plugin-scope question made concrete rather than decided
   up front.
2. **ClusterLoader2** (`kubernetes/perf-tests`), the SIG Scalability tool
   behind the official 5k-node tests, for the whole control plane. The density
   and load suites and their published SLOs (pod startup p99 < 5 s, mutating
   API p99 < 1 s, large non-mutating lists < 30 s) are the Phase 2b acceptance
   test. It drives Deployments through the north door, which is the intent
   path, and the engine does the rest.
3. **k8s-1M**, the headline: 1M simulated nodes, 1M pods, against the
   published ~14k pods/s on ~8,700 cores, using the kwok setup from that
   write-up's RUNNING page as the reference for node and pod shape.

Placement quality for 1 is checked by running the same `scheduler_perf`
workload through stock `kube-scheduler` with identical sampling knobs and
comparing resource balance and spread skew. The open questions above are
closed against these workloads, not in the abstract.

**What the k8s-1M run has to show** (pinned 2026-10-24, so "achieved" has
a definition). Same node and pod shape as k8s-1M, stock kwok, durability
on, one core box of the class k8s-1M used for *one* of its five
apiservers (c4d-highmem-192 or equivalent), gateways on the same box or a
few small ones, kwok on its own hosts as k8s-1M did:

| criterion | k8s-1M got | pass |
|---|---|---|
| nodes registered and Ready | 1M | 1M, all renewing |
| Lease renewals sustained | ~100k/s across 5 apiservers | 100k/s on the one box, routed holder-only delivery |
| pods created, scheduled, reported Running by kwok | 1M at ~14k pods/s on ~8,700 scheduler cores | 1M at ≥ 17k pods/s end to end, scheduler on the core box only |
| placement | not reported | no overcommit, spread invariants hold, skew within upstream's on the same knobs |
| control-plane cores (core + gateways) | 5 × 192 + etcd | ≤ 192 |
| behaviour after a core restart mid-run | not tested | nodes stay Ready from the wheel rebuild, no pod is rescheduled, kwok reconnects |

Where the numbers come from today: 100k leases/s is measured at 117k/s on
3.5 laptop cores; 17k pods/s is a *projection* from 15 ms per attempt at
1M nodes on a throttled laptop (`phase0/sched`), unmeasured at server
clock; the 1M-pod state machine is measured flat over ten minutes on the
NAS. The kwok fleet is the cost item, not the control plane: 0.6–1.6 ms
of kwok CPU per request puts 100k renewals/s plus pod status at 150–300
kwok cores, the 7 × 32 k8s-1M used.

2026-11-08, measured on the cloud up to 100k nodes (`RESULTS.md`): nodes
and Leases pass at every size run; 18.1k pods/s at 50k and 15.6–16.4k at
100k against the 17k bar, the 100k shortfall traced to the gateway's
dynamic conversion path and fixed after the last fleet; control plane 2.8
cores at 100k; kwok 9.4 cores per 100k nodes, so ~95 at 1M. The 1M stage
was not run (quota); the scheduler's thread count at 1M is the next
thing it would show (`RESULTS.md`, "What the 1M run would still need").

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

## 6b. The south door: kubelet-facing API in Rust

This is the path a million nodes use, so it is the one that has to be right.
Stock `kubelet` and `kwok` speak the Kubernetes API, so the south door is a
**Rust implementation of the subset of that API a node uses**, served from the
arena and the log, not from `k8s.io/apiserver`.

### The whitelist

Served natively by the gateway, in both protobuf and JSON content types:

| Kind | Verbs a node uses | Rate at 1M nodes | Handling |
|---|---|---|---|
| `Lease` (`kube-node-lease`) | create, get, update; list, watch (kwok only) | 100k/s | **heartbeat**: a renewal is never a log entry; it updates the leader's timer wheel (§4). Lease is virtual; get synthesizes it. kwok's Lease informer has no selector, so a renewal event is delivered only to the principal that last wrote the Lease; creates and deletes to all (implemented; 8 kwok processes: 8.3 → 1.3 events per renewal, `docs/phase0/kwok-2026-10-22.md`) |
| `Node` | create, get, watch (own), patch/update status | status ~1.65k/s (kwok), on change (kubelet) | log entry; `status.images` to the slow-path blob |
| `Pod` | list, watch (`spec.nodeName=` field selector), get, create/delete (mirror pods), patch status | status: one per transition; watch: per binding | status patches coalesced by the applier; watch served from the `spec.nodeName` index as a log cursor |
| `ServiceAccount` token subresource | create | one per pod with a projected token (kubelet only; kwok never) | proxied to the north door initially; it is a JWT signature and moves into the gateway if the proxy rate matters |
| `ConfigMap`, `Secret` | get, list, watch (by `metadata.name` field selector) | kubelet's config-change strategy is Watch; kwok none | slow-path bytes; watch served via the reference index |
| `Service`, `Endpoints`/`EndpointSlice` (kubelet env vars, kube-proxy) | list, watch | one stream per node | slow-path bytes; log cursor. Open: whether kube-proxy is in scope |
| `Namespace`, `RuntimeClass`, `CSIDriver`, `NetworkPolicy` | list, watch | one stream per node | slow-path bytes; log cursor |
| `Event` | create, patch | bursty | slow-path, no durability, TTL (§5) |

Everything else — CSR bootstrap, `TokenReview`, `SubjectAccessReview`,
discovery, anything not on the list — is **proxied to the north door**. The
whitelist is a hard-coded table, not a guess at runtime, so the gateway's
compatibility surface is enumerable and testable.

Semantics the gateway must get right, because stock clients depend on them:
`resourceVersion` on list, watch-from-RV, bookmarks, `410 Gone` beyond
truncation, `409 Conflict` on stale update, strategic-merge patch on
`Pod.status` and `Node.status` (kubelet) and JSON-merge patch (kwok), both
wire encodings (kubelet speaks protobuf in the Kubernetes `Unknown` envelope;
kwok speaks JSON), the streaming-list request (`sendInitialEvents`) either
implemented or rejected the way client-go falls back from, and HTTP/2 with
the kubelet's standard mTLS client certs and bootstrap flow.

Sizing: none of the expensive apiserver machinery applies — no OpenAPI,
admission, CRDs, conversion, or server-side apply — so this is a REST server
with two encodings, two patch formats and watch semantics, comparable to what
kine implements on the etcd side. Rust has the pieces (hyper, rustls, prost,
`k8s-openapi` for exact JSON). Estimate two to three months for a version
that passes stock kubelet and kwok; Phase 0 needs only the Lease and Pod
watch paths. The compatibility oracle is free: real kubelet, real kwok, and
the node conformance e2e suite. Auth is
ordinary Kubernetes node auth: the Node authorizer's rules (a node may only
read pods bound to it, secrets those pods reference, etc.) are implemented in
the gateway for the whitelisted verbs.

### Watches as cursors

Watches are the fan-out problem. kubelet opens ~18; kwok opens a handful per
controller process. The gateway serves each from the log: a watch on pods for
node X is a cursor over the log filtered through the `spec.nodeName → pods`
index, so delivering a binding is an index lookup followed by a copy of the
already-encoded protobuf bytes to the socket. No per-watcher
re-serialization, no Go heap, no watch cache.

### How the gateway sees the log

**Core routes per-node deltas to gateways; gateways are not replicas.**
(Decided 2026-10-21 by recommendation, revisit if measurement disagrees.) The
alternative — every gateway machine tailing a full local read-only replica —
works for 3–5 machines and breaks beyond: each replica receives the full log,
~1 GB/s at k8s-1M churn, so 20 gateway machines would be 20 GB/s of leader
egress. Instead core keeps a soft-state map of node → gateway (from the
node's current connection), and the applier, having already looked up
`spec.nodeName` for a binding, routes the delta to the owning gateway's
outbound ring. Delta traffic is bounded by the real change rate (~170 MB/s
at 17k pods/s), split across gateways. Gateways on control-plane machines use
a shared-memory ring; remote gateways use the `Transport` trait over TCP.
Cluster-scoped watches (Services, RuntimeClass) are low-churn broadcasts.

A gateway can hold ~200k TLS connections in ~10 GB, so 5–10 gateway
processes cover 1M kubelets. kwok needs far fewer connections (100 processes)
but the same request rate.

### Phase 0 status

`crates/karavel-gateway` serves the whitelist from the state machine
(since 2026-10-24: one applier thread, reads from the published snapshot,
watches as ring cursors, Leases as gateway soft state; `phase0/gateway-state`).
Protobuf clients get the arena bytes with no conversion: Pod and Node
creates are decoded on the generated types and stored as sent, and gets,
lists and watch streams are the stored message with the version merged in
and the envelope around it. JSON clients and patches go through a JSON ↔
protobuf conversion, the gateway's remaining per-request cost; since
2026-11-15 the store's kinds convert through static tables generated
from the Go types (`k8s_static`, `hack/protogen`), which write the bytes
the apiserver writes and render the JSON it renders, and only options,
`Status` and lists still go through the descriptors. With a data
directory the store is durable (§4; `phase0/durability`): every batch is
fsynced before it is applied or acknowledged, snapshots are taken after
each GiB of log, and a restart recovers acknowledged writes and continues
the version sequence. Stock kwok v0.8.0 runs against it unchanged with
zero unhandled routes, over plain HTTP or node mTLS. The kubelet protocol
is in place and verified with a kubelet-shaped client-go program
(`hack/kubeletsim`): node mTLS with the certificate CN as principal,
protobuf request bodies decoded dynamically from the vendored descriptors,
strategic merge patches on `nodes/status` and `pods/status`, JSON
responses (kubelet accepts protobuf or JSON), and every kind kubelet
touches at startup. The Lease PUT fast path and routed (holder-only) delivery of
Lease renewals are implemented. The in-process scheduler binds unbound
pods through the store (§6 "Commit path"; `phase0/scheduler-live`). The
ServiceAccount token subresource is a labelled placeholder until the
north-door proxy exists. Stock kubelet
v1.37.1 runs against it on a fake CRI, locally and from another machine
over the LAN: registered, Ready, renewing its Lease, pods bound to
Running and deleted through the graceful flow, with zero unhandled
routes; the store applies Pod
defaulting and graceful deletion because harnesses write pods into it
directly. Measured costs and what the agents actually send are in
`docs/phase0/kwok-2026-10-22.md` and `docs/phase0/kubelet-2026-10-22.md`.

### Upward path

Writes from nodes (status patches, lease updates, events) go into the
gateway's staging ring to its local core, exactly as the north door's do
(§8); a gateway on a follower's machine has its replica forward to the leader.
Lease updates short-circuit before the ring: the gateway batches the slot IDs
of nodes that renewed in the last 100 ms into one heartbeat message, so core
sees ten small messages per second per gateway instead of 100k requests.

### Reconnect storms

A core or gateway restart makes up to 1M kubelets relist and rewatch. Relist
of a node's pods is a few hundred objects from the `spec.nodeName` index;
with bookmarks and watch-from-RV most reconnects resume without a relist at
all. The gateway rate-limits relists per second and returns `429` with
`Retry-After` beyond that, which stock kubelet honours with backoff.

### Backpressure

Per-connection HTTP/2 flow control is the window. A kubelet that stops
reading has its watch events queued at the gateway up to a cap, after which
the watch is closed and the kubelet relists, which is upstream's own
behaviour for a slow watcher.

## 7. Replication and transport

```rust
trait Transport {
    fn append_to_peer_log(&self, peer: PeerId, entries: &[LogEntry]) -> Result<()>;
    fn flush(&self, peer: PeerId) -> Result<()>;
    fn peer_failed(&self, peer: PeerId);
}
```

2026-11-10, as built (`phase2/replication`, `crates/karavel-repl`): the
trait above predates the choice of openraft, whose own network trait
(append, vote, snapshot, per peer) is the seam now; `net.rs` implements
it over TCP and a UCX backend would implement the same. The log is
replicated by Raft's append-entries, not by one-sided writes into a
follower's ring; that mechanism stays the description of what an RDMA
backend would do under the same trait.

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

Completion: the north door cannot return `201` until the entry is committed by
a quorum, so the ring carries a committed-sequence counter that core advances
and the Go side waits on with a futex/eventfd wake (a few µs cross-process,
fine for intent writes). This is where RDMA's commit latency reaches the front
end: the wait is on core's replication, not on this hop. A north door on a
follower's machine submits into that replica's ring and the replica forwards
to the leader over the `Transport` trait.

Read path: the north door **copies** the encoded object out of the arena, then
serves it. Protobuf clients need no conversion beyond that copy — the bytes are
already in the right format. JSON clients additionally pay one
unmarshal/marshal, exactly as they do against Kubernetes today.

2026-11-10, as built (`phase1b/sdk`, `karavel-gateway::sdk`): the segment
is two memfds (arena, watch ring) handed read-only over a unix socket,
plus a staging memfd per connection. The client is a Tier B controller
rather than `karavel-api` (the north door turned out to be the stock
apiserver, §3), and what it reads and writes are the stored bytes the
etcd seam also serves. Completion returns on the socket; the watch wake
is a futex on the ring's head. The index and the interner are not read
from outside: the initial list is a socket request that returns offsets,
not objects.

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
| Pod watch event to a kubelet | arena → gateway → socket, bytes already protobuf |
| Lease renewal from a kubelet | socket → gateway → core timer wheel; never touches the arena or log |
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

**Phase 0 — validate the premise against the k8s-1M workload.** No RDMA, no
Kubernetes compatibility. Four measurements, each isolating one variable, in
this order:

1. **Scheduling.** Synthetic 1M-node columnar index, 1M pods, plugins per §6.
   The number to beat is k8s-1M's ~14k pods/s on ~8,700 cores; the target is
   ~17k pods/s on one 192-core-class box. This is the headline result and is
   measurable with none of the rest built.
2. **State machine.** The single applier at 100k+ entries/s of 10 KB objects
   with CoW, index maintenance and epoch reclamation (§4). Pass criteria:
   `Put` of a 10 KB pod with full index maintenance under 5 µs p50; RSS flat
   over ten minutes at 100k updates/s; left-right flip of a 1000-op batch
   under 100 µs. 2026-10-22: with the copy-on-write index, Put is 3.1 µs
   at 100k objects and 5.7 µs at 400k (status updates; a move of the pod
   to another node adds ~1.5 µs), the flip is under 2 µs and never waits
   on readers, RSS flat over ten minutes at 1M × 10 KB. The 400k miss is
   the 10 KB copy and decode going cold, not the index (`docs/phase0`).
3. **Heartbeats and fan-out.** 100k Lease PUTs/s through a gateway into the
   timer wheel, and pod-watch fan-out to 1M nodes. Driven by stock kwok, so
   the gateway's Lease and Pod watch paths are Phase 0 work. First increment
   done 2026-10-22: stock kwok runs unchanged; kwok itself costs ~4 ms CPU
   per request so a Rust lease flooder stands in for scale; gateway cost is
   ~30 µs per renewal at 2 GHz, 117k renewals/s on 3.5 cores (`docs/phase0`).
4. **The replication hop** over TCP vs. SoftRoCE vs. real hardware. Measures
   the *RDMA* delta. Can slip without affecting the goal. Not run: §1's
   2026-11-08 note says why the delta is bounded by fsync.
5. **Determinism across replicas** (added 2026-10-24). Everything above is
   one process on one box, and the whole replication story rests on
   `apply()` being a pure function of the log (§4). That is cheap to test
   long before Raft exists: two state machines in one process fed the
   same batches from one log, with the published snapshots, the derived
   index contents and the interner tables diffed after every batch, under
   the churn harness and with batch boundaries deliberately chosen
   differently on the two replicas. Pass: zero divergence over a soak,
   including after a simulated crash and replay from a snapshot. Anything
   that leaks into `apply()` (clock, hash order, interner id assignment,
   allocator state) shows up here as a diff, not months later as split
   brain. This runs right after the gateway lands on the state machine and
   before durability work, because it is the single riskiest assumption
   in the design. 2026-10-24: 100k pods, 2M operations (moves, deletes
   and re-creates, 39k deliberate stale-version writes), batches of up to
   64 on one replica and 1500 on the other, independent reader threads
   pinning epochs: 8 full comparisons, zero divergences
   (`phase0/determinism`). Same day, with the log: a third replica
   writes every batch to disk and is rebuilt at each comparison,
   alternately from a fresh snapshot and from an older snapshot plus
   250k replayed operations; 8 rebuilds, 1M operations replayed, zero
   divergences (`phase0/durability`). 2026-10-25: the same check on a
   real proposer stream, six hours on the Synology with the durable
   gateway, the in-process scheduler, 2000 kwok nodes and the box's
   stock kubelet, 50 pods/s churn and a crash-restart every 30 minutes:
   71 replica rebuilds from a checkpoint of the live log, all identical;
   11 restarts, each recovered to exactly the last applied index; no
   node over capacity, no stuck pod (`phase0/soak`).

Target hardware: one large-memory cloud box (c4d-highmem class, as k8s-1M used)
plus a few hundred small VMs for kwok. SoftRoCE for RDMA development
(alive in mainline, actively patched through 2026, one-sided READ/WRITE are
core paths); Azure `Standard_HC44-16rs` ($3.168/hr/node, the only cloud SKU
documenting RC, UD and DCT together; retires 2027-05-31) only for measurement
4, and only after 1–3 have numbers.

If the scheduler is 20× and RDMA is 5%, we want to know in week two. The
architecture survives either result because RDMA is confined behind one trait.

**Phase 1 — single node, no consensus.** WAL + snapshot, full fast-path types,
in-core scheduler, Go north door, `kubectl` works, and **upstream
`kube-controller-manager` running unmodified as a Tier A client** — which is the
phase's real compatibility test. **Deliberately no HA.** Do not write a Raft
until one node is correct. 2026-11-08: started and the compatibility test
passes at small scale (`phase1/north-door`): the stock apiserver over the
gateway's etcd-shaped seam, the controller manager's Deployment, ReplicaSet
and garbage collector controllers driving pods that Karavel schedules and
kwok runs, durable across a restart. 2026-11-09: finished
(`phase1/conformance`). The gateway fronts the apiserver as an
authenticating proxy (what it does not serve is forwarded as the
kubelet's identity; Node,RBAC and the stock admission chain at the
apiserver; a node authorizer on the gateway's own paths); the seam serves
lists at recent revisions exactly, orders progress notifications after
the events they cover and honours `Compact`; the conformance suite's
sig-api-machinery, apps, auth, scheduling, instrumentation and
architecture tests pass on kwok nodes wherever they pass on a stock
control plane with the same nodes, preemption excepted. Still outside
the phase: sig-node, storage and network conformance (real kubelets,
Phase 3) and an ordered index for the opaque kind.

**Phase 1b — the Karavel SDK.** Arena read mapping plus a batched write ring for
Go, and one controller ported to Tier B (ReplicaSet, since it is the pod
production path) measured against its Tier A baseline. This is the phase that
proves the migration path exists before the project depends on it. 2026-11-10: done (`phase1b/sdk`). The gateway's SDK door
(`--sdk-socket`) hands a co-located process the arena and the watch ring
read-only and a staging region for batched writes; `sdk/` is the Go client
(no cgo) and `sdk/replicaset` the controller, which writes pods equal
field for field to the stock controller's. 20,000 pods from one
ReplicaSet on an 8-core machine: 26.8 s through `kube-controller-manager`
and the apiserver (747 pods/s, 7.0 ms of CPU per pod), 2.1 s through the
door (9.6k pods/s, 0.74 ms, a third of that the path itself), durable
or not. What a Tier B write goes around (quota, limit ranges, policy
admission) is COMPATIBILITY §4.

**Phase 2 — replication.** openraft over the `Transport` trait, TCP backend;
UCX only if a measurement asks for it (§1, 2026-11-08). Followers serve reads. 2026-11-10: a first increment (`phase2/replication`).
`karavel-repl` is openraft 0.10 with a RocksDB log (group-committed, and
passing openraft's storage suite), the state machine applying proposed
batches, snapshots as the object set at a log id installed by resetting
the machine in place, and a TCP transport that also forwards a
follower's batches to the leader, so every replica takes writes and
serves reads from its own copy. Leases, the scheduler and the lifecycle
controller follow the leader. Three gateways with the leader killed
twice under writes: 6,643 acknowledged, none missing, replicas
identical, 1.6 s without a leader. 20,000 pods through the SDK door
take the same 2 s on one replica or three. Reads are linearizable on
every replica (ReadIndex: the leader confirms itself with a quorum, a
follower asks it and waits to have applied the position), checked by a
linearizability checker under pauses, kills and loss of quorum. Replicas
compare state while running (2026-11-11): the machine keeps a checksum
of every object's key, version and bytes, the leader logs its own and
each replica compares at the same log position; one that differs stops
and stays stopped. A replica that is not leading passes Lease calls to
the leader (2026-11-11), so nodes and an apiserver can sit beside any
replica; a returning replica no longer unseats the leader (Pre-Vote, no
campaign on restart). Replicas are added, removed and replaced while
the cluster runs, and talk to each other over mutual TLS when given
certificates (2026-11-11). Open: any measurement on separate machines
(`docs/TODO.md` is the list).

**Phase 2b — the south door at scale.** `karavel-gateway` serving the full
kubelet whitelist, stock kwok at 1M nodes against a replicated core. This is
the k8s-1M run.

**Phase 3 — real worker nodes.** Stock kubelet, CRI, real workloads;
ClusterLoader2 density and load.

## 12. Open questions

- Quorum-without-fsync as a later experiment (§4): RDMA's cheap commit makes
  it genuinely tempting and genuinely dangerous. Not a v1 option.
- Networking: Services and EndpointSlices imply a dataplane. kube-proxy
  replacement, eBPF, or delegate to an existing CNI?
- Watch ring size (§4) vs. `410 Gone` tolerance of real controllers and
  kubelets: 10M records is a starting point, not a measurement.
- Staging-region backpressure: the ring is bounded, so a full ring must surface
  as `429` from the north door rather than blocking. Needs specifying.
- Scheduler partition model (§6): partitions as a per-thread preference with
  cross-partition fallback, or strictly independent per-partition instances?
  Also assignment and rebalancing as nodes join and leave. Phase 0 findings
  10 and 11 (`docs/phase0`) show the cost of proposers racing for the same
  node: ~10% rejections when every pod fills a node, >100% when a preferred
  affinity makes every pod want the same node. Candidate fixes: proposers
  share a short-lived view of pending choices, or pods with identical
  constraints route to one proposer.
- Applier budget at scale (§4, §11 item 2): at 400k+ objects the 10 KB
  arena copy and the partial decode are memory-bound (~2 µs each on cold
  slots). Candidates: non-temporal stores for the copy, fusing the decode
  walk with the copy, prefetching the next op's slot.
- Spread-group memory for hostname-keyed constraints at 1M nodes (§6): dense
  counters are 4 MB per group; thousands of ReplicaSets with hostname spread
  would need a sparse representation.
- `resourceVersionMatch=Exact` and list-at-RV: immutable versions make
  historical reads possible until truncation. Serve them, or `410 Gone`?
  Controllers' relist behaviour depends on the answer.
- Staging-ring `429` backpressure must compose with the apiserver's priority
  and fairness rather than fight it.
- Snapshot and follower catch-up transfer policy for a tens-of-GB arena (§4).
- Is kube-proxy in scope for the south door whitelist (§6b)? It adds Service
  and EndpointSlice watches per node, and depends on the networking decision.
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
| Per-node RDMA to every kubelet | Worker nodes do not need the fast path; this is what forced the deleted relay tier and the DC dependency. A relay tier returned as `karavel-gateway` (§6b) for a different reason: terminating 1M TLS streams and fanning out, over TCP |
| Lease renewals as log entries | 100k entries/s spent on the least interesting write in the system, forcing the durability question for the worst case. Heartbeats are soft state; only transitions are logged (§4) |
| UCX between the Go north door and core | For colocated processes mmap is the floor; UCX would add cgo and a progress thread on the data path. UCX is core-to-core only (§8) |
| `redb` for the durable log | Single-writer, per-commit fsync; will not sustain 100k commits/s. RocksDB with group commit (§4) |
| Our own append-only log files instead of RocksDB | Built and measured on 2026-10-24 (500 lines: segments, CRC per frame, fsync per frame, torn-tail truncation), then replaced the same day. The access pattern is purely sequential, so a keyed store buys nothing *functionally*; but a write-ahead log is where silent loss of acknowledged writes hides (fsync error semantics, half-written segment headers, directory durability), and the only cure is field exposure, which RocksDB's WAL has and ours never would. The C++ build and the compaction thread are the price of not being the ones who find those bugs (`phase0/durability`) |
| Cap'n Proto (or FlatBuffers) as the arena format | Would give true zero-copy field access and remove the applier's 1–2 µs partial decode. Costs a schema generator for every Kubernetes kind, conversion at both doors, 1.5–2× memory and replication bandwidth (unpacked), and the etcd-bytes import property. The decode it removes is a minority of a 3–5 µs apply and the scheduler already avoids it via the columnar index. Revisit with Phase 0's decode number or if Tier C controllers beyond the scheduler become a priority; this is a v1-only decision in practice |
| A custom Karavel agent and south protocol | Would have been faster per node, but forfeits stock kubelet and kwok, and with them the apples-to-apples k8s-1M comparison and every existing node-side tool. The kubelet's API subset is small enough to serve natively in Rust (§6b) |
| Serving the kubelet API from the Go north door | Exactly the component k8s-1M measured as the ceiling: watch cache contention, Go GC, 256 GiB heaps. The north door accepts intent; the gateway serves nodes (§6b) |
| Gateways as full read-only replicas | Full-log fan-out to every gateway machine, ~1 GB/s each at k8s-1M churn. Core routes per-node deltas instead (§6b) |
| Nodes connecting to core directly | 1M TLS streams into the applier's process, reconnect storms on restart; contradicts keeping the engine off the cores doing TLS (§6b) |
