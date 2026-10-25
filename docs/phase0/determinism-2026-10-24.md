# Phase 0 measurement 5: determinism across replicas

Date: 2026-10-24. Code: `crates/karavel-bench/src/determinism.rs`
(`karavel-bench determinism`). Laptop in performance mode.

## Why this measurement exists

Everything in Phase 0 is one process on one box, and the whole replication
story (ARCHITECTURE.md §4, §7) rests on one assumption: `apply()` is a pure
function of the log, so replicas that apply the same entries hold the same
state, whatever else differs between them. This was named the riskiest
part of the design ("it's easy to build a correct system on one node"),
and it is cheap to test long before Raft exists. Added to §11 as
measurement 5 on 2026-10-24 and run the same day.

## Method

Two `Machine`s with identical options in one process, fed one log:

- **Different batch boundaries.** Replica A takes batches of a random size
  up to 64, replica B up to 1500, over the same op sequence. Over the run
  A applied 64,723 batches and B 2,816. Batch boundaries decide when
  snapshots publish, when copy-on-write blocks are owned or copied, and
  when retired slots are freed, so they are the first place a hidden
  dependency would show.
- **Different reader timing.** Each replica has its own reader thread doing
  random gets and full scans that hold an epoch pin for up to 2 ms, on its
  own random schedule. Epoch retirement, free-list order and therefore
  arena offsets differ between the replicas: A finished at 448 MiB of
  arena, B at 320 MiB.
- **A workload with every op kind.** 100k pods on 2000 nodes, 2 KB each,
  then 2M operations: unconditional updates (5% move the pod to another
  node and change a label, touching the sets), 2% deletes with later
  re-creation (`expected_rv: Some(0)`), and 2% puts with a version that
  can never be current, so both replicas must reject them. Proposals are
  made against replica A's published view, as a leader's would be; the
  resulting op list, rejections included, is the log.
- **A full comparison every 250k ops**, with the readers running: the
  per-op results (`Ok(rv)` or the error), the published log index, every
  object's (kind, namespace, name) → (version, bytes) with the interned
  ids resolved to strings, the node sets and label sets as sorted name
  lists, and the two interner tables id by id.

## Result

| | |
|---|---|
| operations after preload | 2,000,000 |
| batches A / B | 64,723 / 2,816 |
| deliberate stale-version writes, rejected on A / on B | 39,209 / 39,209 |
| arena committed at the end, A / B | 448 MiB / 320 MiB |
| bytes read by the two readers during the run | 461 GB / 466 GB |
| full comparisons | 8 |
| divergences | **0** |
| wall time | 30 s |

The 20k-pod smoke run before it (200k ops, 4 comparisons) was also clean.

## What this does and does not show

It shows that nothing in today's `apply()` depends on batch boundaries,
reader timing, allocation order or epoch reclamation: the index contents,
the sets, the interner assignments and the conflict decisions are a
function of the op sequence alone. The interner is the piece that was most
worth checking (ids are handed out by the applier in op order and read
back by name; a replica-local id would have broken every set).

It does not yet show:

- ~~**Replay from a snapshot.**~~ Done the same day, once the log
  existed: replica C writes every batch to disk and is rebuilt at every
  comparison, alternately from a fresh snapshot and from an older
  snapshot plus 250k replayed operations. 8 rebuilds, 1M operations
  replayed, zero divergences (`durability-2026-10-24.md`). That is the
  case that finds state kept outside the arena; the dense ids and the
  interner are rebuilt in load order and nothing published depends on
  them.
- **A real proposer stream.** The ops are synthetic. The gateway's log
  frames are exactly that stream now; feeding a recorded run to two
  replicas is `recover` on a copy of the directory, not yet wired in.
- **Different binaries or machines.** Both replicas are the same code in
  one process. Platform-dependent behaviour (hash seeds, float
  formatting) is not exercised; `apply()` uses neither by design (§4).

## Next

- Keep this in the churn harness: every soak run feeds two replicas.
- Feed a recorded gateway log (a kwok or kubelet run) to the replicas.
