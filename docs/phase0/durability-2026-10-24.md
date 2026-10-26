# Phase 0: the durable log

Date: 2026-10-24. Code: `crates/karavel-core/src/state/log.rs`, the
`data_dir` option of `karavel-gateway::StoreOpts`, `--data-dir` on
`karavel-bench gateway` and `karavel-bench cluster`, replica C in
`karavel-bench determinism`. Laptop in performance mode; the disk is the
laptop's NVMe, where a 4 KB append plus `fdatasync` costs 2.4–2.7 ms on
average and 10–12 ms at worst (measured before and during these runs).

## What was decided

ARCHITECTURE.md §4 "Durability" (2026-10-24): **etcd's guarantee and
nothing beyond it**. A write is acknowledged, and becomes visible to any
reader, only once it is fsynced; a restart recovers every acknowledged
write; one fsync per applied batch is the group commit. This note
records the implementation and what it costs.

The log is RocksDB, as §4 said. A first version written the same day
was our own append-only segmented file with a CRC per frame, fsync per
frame and torn-tail truncation (500 lines, the same shape as etcd's WAL
package); it passed every test below and was replaced within hours. The
access pattern is purely sequential, so RocksDB buys nothing
*functionally*. What it buys is field exposure on the one code path
where a bug means silently losing acknowledged writes: fsync error
semantics, half-written segment headers, directory durability. Reviewing
the home-grown version turned up two of those gaps (an fsync failure
that left the file open for further writes; a crash during a segment
roll leaving a header-less file recovery would choke on) before it was
a day old. The project's call, 2026-10-24: "this is historically very
difficult to do correctly"; §13 records it. The price is the C++ build
(16 minutes on this laptop, `clang` and `libclang` required) and a
compaction thread beside the applier.

## What the log holds

The log is the sequence of **proposed batches**, exactly what `apply()`
sees, conflicts included (ARCHITECTURE.md §4 "pure function of the
log"). A frame is one batch: the log index the batch starts at and the
operations with their keys, expected versions and object bytes, stored
in the `log` column family under a frame sequence number (a batch of
nothing but conflicts consumes no log index, so the index alone is not
a key). Replaying a frame produces the same results and the same state
the original run did, which recovery checks: every frame's recorded
start index must be where the machine is when it is replayed, so a
restart is a determinism check of the log against itself, and a frame
out of place is reported as corruption rather than applied.

The applier's loop became: drain the queue into a batch (up to 4096
operations), write the frame with `sync = true`, apply, publish, answer.
If the write fails the process aborts: the frame may or may not be on
disk and a later fsync cannot be trusted to say, which is why etcd and
RocksDB itself stop on a sync failure too. Nothing was applied or
acknowledged, so clients see a dead server, not a lie.

Torn tails, checksums, directory fsyncs and the WAL's own recovery are
RocksDB's (`kPointInTimeRecovery`); a second process on the same
directory is refused by its lock file. Compression is off: the values
are protobuf and the compression libraries would triple the build.

## Snapshots

A snapshot is the live object set at a published index: a reader pins
the epoch, loads the snapshot roots, and walks every object once,
writing (kind, namespace, name) → (version, bytes) into a fresh
`snap-<index>` column family in unsynced 8 MB batches. One synced write
of the `meta` key then makes it current (the WAL sync covers everything
before it), so a crash mid-snapshot leaves a family that recovery drops.
The applier is never waited on; slots retired during the walk are
reclaimed when it ends (ARCHITECTURE.md §4 "Snapshots are free, by
construction"). Frames at or below the snapshot index are deleted with
one `delete_range`, and older snapshot families are dropped. The store
takes one automatically after a gigabyte of frames, on its own thread;
`Store::snapshot()` takes one on demand.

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

There is one `karavel-bench`-visible difference from a file: a snapshot
goes through the memtable and a flush, so writing and reading one is
slower than streaming a file (numbers below).

uids were a counter from 1 and would have repeated after a restart; they
now carry a random per-process prefix.

## Results

### Restart under test

`store::tests::durable_restart`: create a node and pods, patch one to
Running, delete another; restart from the log alone; versions continue
from where they were, counts are right, the surviving pod's bytes and
readiness are identical; snapshot, write more, restart from snapshot plus
log; a watch from below the snapshot is Gone and one from the snapshot
streams what followed. `log::tests::replay_snapshot_and_stale_families`
does the same at the machine level, leaves behind a snapshot family that
never became current, and checks that a second opener is refused.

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
| frames written by C | 4.1 GB over the run |
| rebuild time, snapshot of 98k objects only | 1.9–4.0 s |
| rebuild time, snapshot + 250k ops | 3.0–3.3 s (about 150k ops/s replayed) |
| snapshot write, 98k objects, ~200 MB | 2.3 s each (4 snapshots, 22.9 s with the flushes) |
| divergences | **0** |

For the record, the file-based version of the same morning rebuilt from
a snapshot in 0.5–0.8 s and wrote one in 0.6 s; RocksDB's memtable and
flush cost 3–4× on snapshots at this size. At 1M pods that is tens of
seconds per snapshot on a background thread and a comparable load on
recovery; recovery time is governed by how often snapshots are taken
(one per GiB of frames). Acceptable for the benchmark; a RocksDB
checkpoint or `SstFileWriter` ingestion is the known fix if it is not.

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
| synced writes | 0 | 1156, avg 2.7 ms, max 12.3 ms |
| frames written | 0 | 5 MiB (145 MB on disk with RocksDB's WAL preallocation and files) |
| conflicts / unknown routes | 0 / 0 | 0 / 0 |

The same run logged with `--fsync false` (every frame written, nothing
synced): 2695 frames, 41 µs per write, pods Running in 0.70 s, p50 426
ms. So the whole cost of durability is the fsync, exactly as with the
file-based log (2.4 ms per fsync, p50 614 ms, the same 1.20 s to
Running). The heartbeat path is untouched, as designed. The pod path
pays about one fsync per hop of the create → kwok sees it → status
patch → kwok sees that chain, 200 ms more at the median on this disk.
Node creation through `create_many` is unaffected because 4096 creates
are one frame and one fsync (28k nodes/s either way). The 1156 synced
writes for 8007 ops means batches averaged 7 ops: with only two kwok
processes the queue is rarely deeper than that, so the group commit has
little to group. At the k8s-1M rates (17k pod writes/s) a 2.7 ms fsync
groups ~45 ops, and a server NVMe fsyncs in well under a millisecond.

## What is not done

- **Snapshot transfer.** A RocksDB checkpoint ships a snapshot family
  and the frames above it; the §12 transfer-policy question is unchanged.
- **Snapshot write speed.** Via the memtable today; `SstFileWriter` plus
  ingestion would write at disk speed if the 1M-pod number says so.
- **Log capture for the determinism harness.** The frames the gateway
  writes *are* the "real proposer stream" the determinism note asked
  for; feeding a recorded run's log to two replicas is `recover` on a
  copy of the directory and is not wired into the harness yet.
- **A pipelined applier.** Today one thread writes, syncs, applies and
  publishes in series. Applying batch N+1 while batch N's fsync is in
  flight, publishing both only after their fsyncs, would hide the fsync
  behind the apply at high rates. Not needed until a measurement says
  the applier is the limit.
- **Events** still bypass the log (COMPATIBILITY.md §1 "Durable Events").
