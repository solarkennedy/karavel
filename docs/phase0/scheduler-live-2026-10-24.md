# Phase 0: the scheduler on the state machine

Date: 2026-10-24. Code: `crates/karavel-gateway/src/sched.rs`
(`LiveScheduler`), `Store::bind_pods`, the incremental `NodeTable` in
`karavel-core::sched::node`, and `--scheduler` on `karavel-bench cluster`.
Laptop in performance mode.

## What this is

Until today the scheduler (`karavel-core::sched`, `phase0/sched`) ran only
inside `karavel-bench perf`, over node and pod tables the harness built,
with an in-memory binder. This increment attaches it to the real state:
nodes and pods come from the store's watch cursors, and a binding is a
write through the store's queue, into the log, fsynced when durability is
on, published by the applier, and visible to kwok's and kubelet's watches
like any other write. ARCHITECTURE.md §6 "Commit path" describes the
shape; this note records what was built and measured.

## Shape

One coordinator thread, in the gateway's process:

- **Intake.** Two watch cursors (`Store::watch` from version 0: a list,
  then the ring) for nodes and pods, drained between scheduling cycles on
  a small current-thread runtime. A node event decodes the `v1.Node`
  (static prost) into a `NodeSpec` (allocatable, labels, taints,
  `unschedulable`, Ready) and adds, updates or removes it in the
  `NodeTable`, which became incremental for this: slots are reused, label
  bitmaps and topology domain columns are maintained per change, and a
  shrunk allocatable moves the free columns by the change. A pod event
  with `spec.nodeName` set reserves its requests on that node once (bound
  pods are remembered with the node slot and its generation, so a release
  after the node was removed and its slot reused is ignored); a pod
  without one, not being deleted, and naming no other scheduler, joins
  the queue with its version, requests, selector terms and tolerations.
  A lagged cursor rebuilds everything from a fresh list.
- **Cycle.** Queued pods whose back-off has passed (at most 50k) become
  `PodRequest`s with the selector terms resolved to label ids, and the
  existing `Scheduler::run` places them with its proposer threads. The
  binder reserves capacity for a batch under one lock, then submits the
  batch to `Store::bind_pods`: for each pod, read the current bytes,
  require the version the scheduler queued, set `spec.nodeName`, and
  queue the `Put` with that expected version; one applier batch, one
  fsync. A conflict (the pod changed or vanished) releases the reservation
  and the pod is re-read rather than trusted to the cursor's ordering.
  Pods with no feasible node back off for a second, or until the node set
  changes.

No node is ever overcommitted by this scheduler: the reservation precedes
the write and is released if the write fails. Bindings made by anything
else (a harness writing `spec.nodeName`, a pod created already bound) are
recorded as upstream's cache records them, overcommit included, so the
filter sees the node as full.

What it does not do yet is in COMPATIBILITY.md §3: topology spread and
inter-pod affinity are not built from live pods, there is no
`PodScheduled` condition, no `Binding` subresource and no events, and a
node without `Ready=True` is skipped directly rather than through the
not-ready taint. The capacity assertion lives in the binder's lock, not
in `apply()`; moving it there, with the free columns as log-derived
state, is the design's remaining step on this path (§6).

## A bug this found in the store

The first runs with kwok lost three or four pods out of 2000: their
bindings came back `NotFound` although the scheduler had just received
them as `Added` events, and nothing deletes pods in that run. The applier
appends a batch's records to the watch ring before it publishes the
snapshot, and a cursor woken by the previous publish read the ring past
the published index. A watcher could therefore see an object's event
before a get at that version could see the object. That breaks the
list-then-watch contract every client assumes, and would have hit kubelet
and kwok the same way; the scheduler was just the first in-process client
fast enough to notice. The cursor now caps what it reads at the index the
applier has published (`Cursor::recv`). The scheduler also re-reads a pod
whose binding conflicted instead of dropping it, which would have covered
the symptom; the fix in the cursor is the one that matters.

## Results

Stock kwok v0.8.0, 2000 nodes, two kwok processes, mTLS, 2000 pods of
the k8s-1M shape (no requests, the kwok tolerations), laptop in
performance mode. "Harness" is the previous mode, where the bench writes
`spec.nodeName` itself; "scheduler" creates the pods unbound and lets the
in-process scheduler place them. Three scheduler runs in memory gave the
same picture; one is shown.

| | harness binds, in memory | scheduler, in memory | scheduler, durable |
|---|---|---|---|
| pods bound by the scheduler | — | 2000 / 2000 | 2000 / 2000 |
| scheduling cycles / bind batches | — | 2 / 10 | 2 / 10 |
| capacity rejections / conflicted bindings | — | 0 / 0 | 0 / 0 |
| filter + score per attempt | — | 40 µs | 40 µs |
| bind batch round trip (queue, apply, publish) | — | 6–9 ms | 11.6 ms |
| all 2000 pods Running after | 0.70 s | 0.71–0.76 s | 1.26 s |
| pod create → Running p50 / p99 | 409 / 674 ms | 359–459 / 700–746 ms | 635 / 1230 ms |
| gateway CPU per pod | 545 µs | 550 µs | 370 µs |
| kwok CPU per pod | 1495 µs | 1520 µs | 1105 µs |
| synced log writes | — | — | 1083, avg 2.5 ms |

The scheduler adds nothing measurable to the pod's path at this scale:
the whole 2000-pod queue is placed in two cycles, each bind batch of 256
is one applier batch, and the create-to-Running latency is kwok's, as it
was when the harness wrote the binding. With durability on, the binding
is one more fsynced hop in the create → bind → kwok sees it → status
patch chain, which is what the extra 200 ms at the median is. The 40 µs
per attempt is the laptop at 2000 nodes with kwok's two processes
competing for the cores; `phase0/sched` has the scheduler's own numbers
in isolation, and the 1M-node figure is the server-box question.

## Next

- The capacity assertion into `apply()`, with free columns derived from
  the log, so a replica reconstructs them (§6 "Commit path").
- Topology spread and inter-pod affinity from live pods: register groups
  from `topologySpreadConstraints` and affinity terms at intake, count
  bound pods into them.
- `PodScheduled` condition and the `Binding` subresource, so kubectl and
  upstream controllers see what they expect.
- The scheduler against the NAS kubelet (`karavel-bench gateway
  --scheduler` is not wired yet; the cluster harness is).
- Unschedulable pods should wake on the events upstream wakes them on
  (node added, pod deleted) rather than on a fixed back-off.
