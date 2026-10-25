# Phase 0: the durable log

Date: 2026-10-24. Code: `crates/karavel-core/src/state/log.rs`, the
`data_dir` option of `karavel-gateway::StoreOpts`, `--data-dir` on
`karavel-bench gateway` and `karavel-bench kwok`, replica C in
`karavel-bench determinism`. Laptop in performance mode; the disk is the
laptop's NVMe, where a 4 KB append plus `fdatasync` costs 2.4 ms on
average and 10 ms at worst (measured before and during these runs).

## What was decided

ARCHITECTURE.md §4 "Durability" (2026-10-24): **etcd's guarantee and
nothing beyond it**. A write is acknowledged, and becomes visible to any
reader, only once it is fsynced; a restart recovers every acknowledged
write; one fsync per applied batch is the group commit. This note
records the implementation and what it costs.

One change from the earlier text: the log is **not RocksDB**. It is an
append-only segmented file, and a snapshot is a file. The log is only
ever read back sequentially and the live object set only ever as a
whole, so a keyed store would have added LSM write amplification, a
compaction thread competing with the applier, and a C++ build, for no
operation we perform. §13 records the reasoning; the group commit, the
snapshot-is-compaction model and the recovery procedure are unchanged.

## What the log holds

The log is the sequence of **proposed batches**, exactly what `apply()`
sees, conflicts included (ARCHITECTURE.md §4 "pure function of the
log"). A frame is one batch: a length, a CRC32 over the payload, the log
index the batch starts at, and the operations with their keys, expected
versions and object bytes. Replaying a frame produces the same results
and the same state the original run did, which recovery checks: every
frame's recorded start index must be where the machine is when it is
replayed, so a restart is a determinism check of the log against itself,
and a frame out of place is reported as corruption rather than applied.

The applier's loop became: drain the queue into a batch (up to 4096
operations), append the frame, `fdatasync`, apply, publish, answer. If
the append fails the batch is dropped unapplied and unacknowledged, the
way an etcd that cannot fsync times out its clients.

Segments roll at 256 MiB and start at the index of their first frame
(the file name). Recovery reads them in order, skips frames at or below
the snapshot, and truncates a torn tail: a final frame that is short or
fails its checksum is cut off and the log reopened for appending in a
new segment, so nothing is ever written after a torn frame. A checksum
failure that is *not* the tail is corruption and recovery stops.

## Snapshots

A snapshot is the live object set at a published index: a reader pins
the epoch, loads the snapshot roots, and walks every object once,
writing (kind, namespace, name, version, bytes) records with a CRC32
each, to a temporary file that is fsynced and renamed into place. The
applier is never waited on; slots retired during the walk are reclaimed
when it ends (ARCHITECTURE.md §4 "Snapshots are free, by construction").
Segments wholly below the snapshot index and older snapshots are then
deleted. The store takes one automatically after a gigabyte of log, on
its own thread; `Store::snapshot()` takes one on demand.

Recovery creates the machine at the snapshot index plus one, loads the
objects at their recorded versions through `Machine::load` (no log index
consumed, no ring record), publishes, and replays the frames above the
snapshot. The watch ring starts at the snapshot index: a client watching
from an older version gets 410 Gone and relists, which is what an
apiserver does after compaction, and what upstream clients handle.

What is **not** in a snapshot, deliberately:

- **Leases.** Soft state (§4 "Heartbeats are soft state"); kubelet and
  kwok recreate theirs on the first renewal that finds none, which is
  also what happens upstream after a Lease is deleted.
- **Dense ids and the interner.** Rebuilt in load order. Nothing
  published depends on either, which the determinism harness now
  checks (below).
- **Watch history.** The ring is in memory; relisting replaces it.

uids were a counter from 1 and would have repeated after a restart; they
now carry a random per-process prefix.

## Results

### Restart under test

`store::tests::durable_restart`: create a node and pods, patch one to
Running, delete another; restart from the log alone; versions continue
from where they were, counts are right, the surviving pod's bytes and
readiness are identical; snapshot, write more, restart from snapshot plus
log; a watch from below the snapshot is Gone and one from the snapshot
streams what followed. `log::tests::replay_snapshot_and_torn_tail` does
the same at the machine level and tears the last frame of the last
segment in half.

### The third replica

`karavel-bench determinism` gained replica C: every batch it applies is
appended to a log on disk first, and at every one of the eight
comparisons it is dropped and rebuilt from disk, alternately from a
snapshot taken just before the "crash" and from the previous snapshot
plus 250k replayed operations. Its objects, versions, index and sets
must equal replica A's (the interner is excluded for C: it never saw
the names of objects deleted before the snapshot).

| | |
|---|---|
| operations | 2,000,000 at 100k pods of 2 KB |
| batches A / B / C (max 64 / 1500 / 400) | 64,723 / 2,816 / ~10,000 |
| rebuilds of C | 8: 4 from a fresh snapshot, 4 from a snapshot + 250k ops |
| operations replayed in total | 1,000,000 |
| rebuild time, snapshot of 98k objects only | 0.5–0.8 s |
| rebuild time, snapshot + 250k ops | 1.8–2.6 s (about 120k ops/s replayed) |
| snapshot write, 98k objects, ~200 MB | 0.6 s each |
| divergences | **0** |

Replay is slower per op than live apply because each frame is decoded
from the file into owned `Op`s first; at 1M pods a snapshot load is a
few seconds and the log above it replays at this rate, so recovery time
is governed by how often snapshots are taken (one per GiB of log).

### Cost under kwok traffic

2000 kwok nodes, two kwok processes, mTLS, laptop in performance mode,
same run in memory and then with the log and fsync on:

| | in memory | durable |
|---|---|---|
| nodes Ready after | 1.67 s | 1.66 s |
| lease writes/s (soft state, never logged) | 199.7 | 200.0 |
| gateway CPU per request in the heartbeat window | 139 µs | 140 µs |
| pods Running/s over the run | 2579 | 1562 |
| pod bind → Running p50 / p99 | 409 / 661 ms | 614 / 1161 ms |
| fsyncs | 0 | 1093, avg 2.4 ms, max 11.7 ms |
| log written | 0 | 5.6 MB |
| conflicts / unknown routes | 0 / 0 | 0 / 0 |

The heartbeat path is untouched, as designed. The pod path pays about
one fsync per hop of the create → kwok sees it → status patch → kwok
sees that chain, 200 ms more at the median on this disk. Node creation
through `create_many` is unaffected because 4096 creates are one frame
and one fsync (28k nodes/s either way). The 1093 fsyncs for 8007 ops
means batches averaged 7 ops: with only two kwok processes the queue is
rarely deeper than that, so the group commit has little to group. At
the k8s-1M rates (17k pod writes/s) a 2.4 ms fsync groups ~40 ops, and a
server NVMe fsyncs in well under a millisecond.

A restart of `karavel-bench gateway --data-dir` on that run's data
replayed all 1093 frames (8007 operations) in 0.15 s.

## What is not done

- **Snapshot transfer.** A snapshot is a file; shipping it to a follower
  is the §12 open question it always was.
- **Log capture for the determinism harness.** The frames the gateway
  writes *are* the "real proposer stream" the determinism note asked
  for; feeding a recorded run's log to two replicas is `recover` on a
  copy of the directory and is not wired into the harness yet.
- **A pipelined applier.** Today one thread appends, fsyncs, applies and
  publishes in series. Applying batch N+1 while batch N's fsync is in
  flight, publishing both only after their fsyncs, would hide the fsync
  behind the apply at high rates. Not needed until a measurement says
  the applier is the limit.
- **Events** still bypass the log (COMPATIBILITY.md §1 "Durable Events").
