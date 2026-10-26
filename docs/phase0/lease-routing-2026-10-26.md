# Phase 0: Lease delivery routed by holder (2026-10-26)

Found while asking what in the gateway scales with the number of
watchers before the 1M run; the first of three (the other two, the ring
cursors' shared decode cache and per-watcher frame copies, are still
open).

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
