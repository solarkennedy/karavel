# Phase 2: replication

Date: 2026-11-10. Code: `crates/karavel-repl` (`logstore.rs`, `sm.rs`,
`net.rs`, `node.rs`; `tests/cluster.rs`), `crates/karavel-core/src/state`
(`Ring::reset`, `Machine::reset_to`, `MachineStats::live`),
`crates/karavel-gateway/src/store.rs` (`StoreOpts::repl`, `applier_repl`,
`leadership`, `reload_leases`), `leader.rs` (`Controllers`),
`hack/repl/` (`cluster.sh`, `kill-test.sh`), `hack/north/control-plane.sh`
(`REPLICAS`). openraft 0.10.0; everything else as in `phase1b/`.

## What the phase asks

§11: "openraft over the `Transport` trait, TCP backend; UCX only if a
measurement asks for it. Followers serve reads." Behind it, §4's
durability rule: a write is acknowledged only after it is fsynced on a
quorum, a restart recovers every acknowledged write, and nothing
acknowledged is lost by a quorum of healthy replicas. And the reason
measurement 5 of Phase 0 existed: all of this rests on `apply()` being a
pure function of the log.

This is a first increment. It does what the sentence says and the kill
test at the end holds; the section "Still open" is long and is the part
to read before depending on it.

## What was built

**Consensus is bought** (§4). `karavel-repl` is openraft with the three
things it asks an application for, and nothing of Raft itself.

- **The log** (`logstore.rs`): entries by index, the vote, the purge
  point and the committed index, in RocksDB, the same database the
  snapshots are in. An append is written unsynced, which makes it
  readable at once, so replication to the followers starts while the
  local disk is still busy; a flusher thread then syncs the WAL and only
  then reports the entries durable. Appends that arrive during a sync
  share the next one. A vote is written synced. RocksDB's WAL is one
  sequence, so votes and appends reach the disk in the order issued,
  which is the ordering Raft needs. A failed sync aborts the process, as
  on the single node. The store passes openraft's own conformance suite
  for log stores and state machines (`logstore::tests::storage_suite`).

- **The state machine** (`sm.rs`): a committed entry is a batch of
  operations exactly as a proposer submitted it, conflicts included, in
  the encoding the single-node log's frames use; applying it is
  `Machine::apply`, the call the single-node applier makes. One batch is
  one entry, so replicas publish the same index snapshots at the same
  boundaries. The machine is in memory and the *snapshot* is what
  persists: the live object set as of a log id, in a column family of its
  own, written by a thread that pins the epoch between two applies and
  then walks the index while applying goes on. The log is purged behind
  it (2000 entries are kept, so a follower slightly behind catches up
  from the log).

- **Installing a snapshot resets the machine in place**
  (`Machine::reset_to`): every object is removed, slots retired through
  the epoch so readers on an older index snapshot finish undisturbed; the
  watch ring is re-based (`Ring::reset`, its first index now in the
  header) so every cursor is behind it and its owner lists again; the
  object set is loaded at its versions. Nothing is unmapped, which is
  what lets the SDK door's clients (mapped in another process) live
  through it: they see the ring's first index change and relist. This is
  also how a replica *starts*: openraft installs the current snapshot
  into the empty machine and re-applies the log to the saved committed
  index. One way of rebuilding state, exercised on every start.

- **The transport** (`net.rs`) is TCP: a handshake naming the node being
  called (an address can come to belong to another node), then
  length-prefixed frames. A snapshot is streamed from the sender's column
  family into a fresh one in the receiver's database. §7's `Transport`
  trait was written before openraft was chosen; openraft's own network
  trait is the seam now, and a UCX backend would implement that.

- **Every replica takes writes.** Besides Raft's calls the transport
  carries one of Karavel's: a follower's applier forwards its batch to
  the leader and returns once its *own* machine has applied the result,
  so a client reads its own write on whichever replica it wrote through.
  This is §8's "a north door on a follower's machine submits into that
  replica's ring and the replica forwards to the leader".

In the gateway, a replicated store (`karavel-bench gateway --raft-id N
--raft-listen ADDR --raft-peers 1=ADDR,2=ADDR,...`, `--data-dir`
required) differs from a single one in two places. The applier thread
proposes its batches instead of logging and applying them. And what only
the leader has follows the leader:

- **Leases.** Renewals are soft state and never logged (§4), so only one
  replica can hold them. A replica that becomes leader proposes an empty
  batch (when it returns, everything committed before is applied here),
  rebuilds the Lease map from the Leases in its machine with every one
  counted as renewed now (the code a restart runs, and §4's "a new leader
  starts a fresh grace period for every node"), and only then reports
  itself leading. Lease writes anywhere else are refused with 503.
- **The scheduler and the lifecycle controller** are started where the
  store leads and stopped where it stops (`leader::Controllers`). Each
  start builds its state from the store as it then is.

Everything else is the same code on every replica: the south door's
reads and watches come from the local machine, the etcd seam and the SDK
door serve from it, and their writes go wherever the applier sends them.
Object counts moved into the machine (`MachineStats::live`) because a
follower has no proposers' results to count from.

**A write that cannot be answered.** With no leader for 10 s, or a
leader that changed while a batch was in flight, every waiter gets
`Unavailable`: 503 at the API, `etcdserver: ...` at the seam (what etcd
says, and what the apiserver already retries), a status of its own at
the SDK door. In the second case the batch may or may not come to be
applied; the store does not retry it, because only the client knows
whether its write is safe to repeat. A Kubernetes client reads and
retries, and its creates and versioned updates are safe either way.

## Tests

- **openraft's storage suite** on the RocksDB log store and the state
  machine adapter: passes.
- **`tests/cluster.rs`**: three replicas in one process over loopback TCP
  and real directories, every replica's full object set (key, version,
  bytes) compared at each step.
  - Writes through the leader and through a follower, with a version
    conflict in the batch; the follower reads its own write on return.
  - The leader stopped: another elected, nothing missing, 50 more writes
    through leader and follower alternately.
  - The old leader back with its directory; then all three restarted.
  - A replica away while 1000 objects are written and 10 deleted, the
    others snapshotted and purged (no log kept): it is caught up by
    snapshot onto a machine that already held 20 objects, its indexes
    and counts are right, a watch cursor from before gets `Gone`, and
    the next write goes through it.
- **`hack/north/smoke.sh` on the Raft path** (one replica, fsync on,
  `SDK=1`): the stock apiserver on the etcd seam, the controller manager,
  kwok nodes with Lease heartbeats, the scheduler, the SDK's ReplicaSet
  controller. Passes; nothing above the applier noticed. The same with
  `REPLICAS=3` (the stack beside replica 1, two follower gateways)
  passes too, as does the plain single-node path it started from.

### The kill test

`hack/repl/kill-test.sh`: three gateway processes as one store
(`hack/repl/cluster.sh`), fsync on, a writer on each creating ConfigMaps
through its own replica and recording every 201. The leader is killed
with SIGKILL, brought back 6 s later, and then whoever leads next is
killed and brought back. Run of 2026-11-10 (8 cores, one SSD):

| | |
|---|---|
| Writes acknowledged | 6,643 |
| Acknowledged and missing afterwards | **0** |
| Replicas identical at the end (name and resourceVersion, 6,645 objects) | **yes**, all three, two of them restarted from disk |
| Not acknowledged but applied | 2 (in flight at a kill: the client got no answer and the write was committed, which is what "outcome unknown" means) |
| Refused or unanswered | 284: 280 connections to the dead replica, 4 × 503 |
| New leader after a kill | 1.6–1.7 s (election timeout 0.5–1 s, then the barrier and the Lease rebuild) |
| Longest stall in acknowledgements, any writer | 1.61 s |
| A pod created right after each failover | bound, by the new leader's scheduler |

## What replication costs

`hack/sdk/bench.sh b 20000 200` (Phase 1b's measurement: 20,000 pods
from one ReplicaSet through the SDK door, then kwok runs them), durable
in all three columns. `REPLICAS=3` puts the full stack beside replica 1,
which is asked to lead (`--raft-campaign`), and two more gateways as
followers **on the same machine and the same disk**.

| | Single node (`state/log.rs`) | 1 replica (Raft) | 3 replicas, one disk |
|---|---|---|---|
| 20,000 pods created | 1.85–2.39 s | 1.97 s | 1.88 s |
| All 20,000 Ready | 51–67 s | 57 s | 121 s |
| Log entries (batches) | 24,065 | 19,933 | 23,351 |
| Average sync | 2.3 ms | 2.3 ms | 4.4 ms |

- **Raft itself costs nothing measurable on one node.** The single-replica
  column is the same work as the single-node log with openraft in the
  path.
- **Large batches do not feel replication.** Pod production is 11
  batches; a batch of 2000 pods is one entry and one sync per replica.
- **Small ones feel the commit.** The Ready phase is some 20,000 small
  batches (binds, kwok's status patches), each waiting for its own
  commit, and a commit is a sync on a quorum. With three logs syncing to
  one SSD the average sync doubles and so does the phase. That is this
  machine, not three machines: with a disk each, a commit is the slower
  of the leader's sync and one follower's sync plus a round trip, which
  is what §1's 2026-11-08 note predicts (about 2 ms where one node pays
  1). It has not been measured on separate machines.

## Still open

Correctness of what is there:

- **Reads on a follower are not linearizable.** They are the follower's
  own applied state, behind the leader by the replication lag
  (milliseconds). A client reads its own writes on the replica it wrote
  through, and that is the only guarantee; a `GET` on another replica
  right after can miss the write. etcd's default, and what the
  apiserver's consistent reads assume, is a quorum read. openraft has the
  mechanism (`get_read_linearizer`); it is not wired to the etcd seam.
  Until it is, the apiserver belongs beside the leader.
- **Nothing checks determinism while running.** Phase 0 measured it and
  the tests here compare replicas, but a production cluster has no
  continuous check (a state hash carried in the log, compared on apply).
  A divergence would be silent.
- **Leases are leader-only and not forwarded.** A kubelet connected to a
  follower gets 503 on its heartbeat. Nodes must reach the leader; so
  must the apiserver, whose own Leases (leader election of the stock
  controllers, its identity) are writes like any other Lease. A gateway
  tier that forwards heartbeats is Phase 2b's.
- **Membership is fixed at first start.** The peer list forms the
  cluster; there is no way to add, remove or replace a replica. openraft
  supports it; no door exposes it.
- **The transport is neither encrypted nor authenticated** beyond the
  node id in the handshake (§10: trusted network only).

Not measured:

- **Separate machines.** Every number here is loopback and one disk.
- **Restart time.** A replica rebuilds its machine from its snapshot and
  log on every start (snapshot by default after 1 GiB of log); at 1M
  objects that is the single-node recovery measured in `phase0/soak`,
  75–90k ops/s, plus the snapshot load. A leader change needs none of
  that; a full-cluster restart does.
- **Snapshot transfer of a large store** (always the full object set).
- **Failure modes other than a clean kill**: a partitioned leader, a
  slow disk on one replica, a full disk.

Loose ends:

- The single-node durable path (`state/log.rs`) and the Raft path are two
  formats in one directory layout; a store cannot move from one to the
  other. The single node should become a cluster of one.
- A failover restarts the scheduler from the store. Bindings in flight
  at the kill are proposed again by the new one; nothing is lost, the
  pods wait an election longer.
- `Unavailable` at the south door is a 503 without `Retry-After`.
- The etcd seam's per-connection state (its Lease table for Event TTLs,
  retained snapshots for paginated lists) is each replica's own.
