# Phase 0: Lease delivery routed by holder (2026-10-26)

Found while asking what in the gateway scales with the number of
watchers before the 1M run. Three things did: the lease broadcast, the
ring cursors' shared decode cache, and per-watcher frame copies. The
first is fixed below; the second and third are fixed for the watchers
that matter (kwok's pod watches) by routing pod events too, at the end.

## The problem

Every kwok process opens one Lease watch with no selector. Holder-only
delivery (`phase0/kwok` finding 3) was a filter in each watch task: one
tokio broadcast channel carried every renewal to every subscriber, and
the task dropped what was not its own. Correct output, wrong amount of
work: at 1M nodes, 224 kwok processes each pop 100k events/s and discard
99.6% of them, 22M channel receives per second on the worker threads.
The broadcast's 65,536-slot buffer made it a feedback loop: a watcher
0.65 s behind got `410`, relisted all 1M Leases under the lease lock,
and stalled every renewal while doing so. The 2000-node runs never saw
it, since 200 renewals/s is nothing to discard.

## The change (`karavel-gateway::store`, commit after 0e0a09b)

- **Routing at publish time.** A registry keyed by identity holds, per
  node principal, its open watch queues and the Lease keys it holds. A
  renewal does one `try_send` to its holder's queues. The version is
  assigned and the sends are done under one short lock, so each queue is
  in version order. A watch from a non-node identity (admin, kubectl,
  nothing) subscribes to a separate firehose, which only keeps a history
  once someone has used it.
- **What a node sees.** Its own Leases only: creates, renewals, deletes.
  Previously it saw everyone's creates and deletes. kwok never uses
  another process's Lease; kubelet does not watch Leases at all. Node
  identity is the `system:nodes` certificate organization (kubelet's;
  the harnesses mint kwok's the same; `karavel-bench gateway` now puts
  other `--client` names in `system:masters`).
- **Resume from keys, not history.** A node's watch at `resourceVersion`
  N replays its own Leases newer than N (all of them at 0) read from the
  map after its queue is registered; it never gets `410`. A queue that
  fills (16k events) has its stream ended, and the client resumes.
- **The holder survives a restart.** Renewals are not logged, so the
  creator is written into the Lease's logged bytes as protobuf field
  65000, unknown to every decoder and absent from the object clients
  see. Recovery restores it. Without this the first run failed outright:
  after a restart kwok's informer re-watches at `resourceVersion=0`,
  takes the replay as the full state, replaced its cache with the empty
  reply, and tried to *create* every Lease (`409 AlreadyExists`,
  forever). The old design passed that point because the full-state
  reply at rv 0 was every Lease.
- **A stale renewal resyncs the renewer.** On a `409`, the current
  version is pushed to the renewer's own queues, so client-go's cache is
  right on the next tick without a GET or a relist.
- **64 shards.** A list, a resume or the lifecycle sweep holds one shard
  while renewals on the other 63 proceed.

## Measured

Laptop (`tlp ac`), `karavel-bench cluster --nodes 2000 --procs 4 --tls`:
192.5 watch events/s at 196 expected renewals/s (one event per renewal,
to one watcher), 0 conflicts, gateway 145 µs per request in the window.

`karavel-bench soak --nodes 1000 --procs 2`, 4 minutes, restarts every
90 s, one kwok process killed at 120 s and revived 40 s later, 20 s
grace: pass, 0 failures. Conflicts per restart 22 and ~250 (the renewals
in flight across the restart), against ~80 per restart in `phase0/soak`
where every node's first renewal conflicted; renewals back at the full
rate within 10 s of each restart.

Not yet measured at the scale that motivated it; the 250k stage of the
server-box climb is where 22M receives/s would have shown.

## Pod events, routed by the same holder map (same day)

Each kwok process watches every bound pod with `spec.nodeName!=` and
keeps the ones on its nodes. From the ring that was one cursor per
process over every pod record (a shared decode cache behind one mutex:
records × watchers lock acquisitions, ~11M/s at 17k pods/s and 224
processes) and one frame copy per process per event, ~16 GB/s of JSON
at the target rate.

Now one router task reads the ring's pod records once and sends each
event to the identity that holds the node's Lease; a pod watch from a
node identity is a queue (64k deep), replayed from the `spec.nodeName`
index at `resourceVersion=0` or from the ring records on its nodes on a
resume. A pod on a node nobody holds goes to every node watcher (counted
as `pod_fallback`). The watcher's own selector still applies, so the
kubelet's `spec.nodeName=X` watch is unchanged in meaning. The scheduler
in-process, admin and the driver keep ring cursors. COMPATIBILITY §1 has
the row.

Measured, laptop, `karavel-bench cluster --nodes 2000 --procs 4 --tls`:

| | filtered per watcher | routed |
|---|---|---|
| watch events delivered, whole run | 28,014 | 14,002 |
| pod bind → Running p50 / p99 (ms) | 453 / 828 | 331 / 688 |
| pods Running/s | 2,121 | 2,505 |

The 4-minute chaos soak (two restarts, one kwok process killed and
revived) passes with 0 failures. kwok's per-node pod list at manage
time (`spec.nodeName=X`, once per node) is unchanged and still served
by the index.
