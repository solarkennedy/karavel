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

This is a first increment. It does what the sentence says, the kill
test holds, and reads are linearizable on every replica under the
faults the checker injects; the section "Still open" is long and is the
part to read before depending on it.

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
  itself leading. Lease calls anywhere else go to it ("Leases from a
  follower", 2026-11-11; until then they were refused with 503).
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

## Linearizable reads

Added the same day, after the first increment: until then a follower
answered from its own copy, a few entries behind as often as not, and a
leader that had been paused answered from the past.

**The barrier.** `Node::read_barrier` returns once this replica's
machine holds every write that was acknowledged, on any replica, before
the call; the caller then reads the local machine as before. It is
Raft's ReadIndex (§6.4 of the dissertation), through openraft:

- The leader takes its commit position (no lower than the first entry
  of its own term) and confirms with a quorum, by a fresh round of
  heartbeats, that it still leads: no other leader can have committed
  past that position. It then waits to have applied it.
- A follower asks the leader for that position over the transport
  (`ReadIndex`, beside `Forward`) and waits to have applied it itself.
  Comparing indexes is enough: a replica applies only committed entries
  and the committed prefix is one.
- A replica that finds no leader with a quorum within 5 s answers
  `NoQuorum`. That is the replica that was cut off, or paused, and does
  not know it; it still holds data and must not serve it as current.

Readers share rounds: everyone waiting when a round starts rides it, and
one that arrives during a round waits for the next, because a read index
is only good for reads that began before it was taken. The position
waited on is the state machine's own (`sm.rs`, published after the
machine is), not Raft's metrics.

**Where it is.** `Store::read_barrier`, a no-op on a store that is not a
replica:

| Read | Barrier |
|---|---|
| South door `GET` / `LIST` / `WATCH` without `resourceVersion` | yes: "as of now" is the cluster's now |
| ... with `resourceVersion=N` | only if this replica is not at `N` yet |
| ... with `resourceVersion=0` | no: "whatever you have", as in Kubernetes |
| Seam `Range` (the apiserver's reads) | yes, unless `serializable` |
| Seam progress notification on request | yes: the revision it carries is a promise that nothing below is still to come, and the apiserver serves its consistent reads from its cache on the strength of it |
| A write's own re-read after a conflict | no round: a forwarded batch's answer carries the leader's applied index and the replica waits for its machine to reach it, so the retry sees the write that beat it |
| SDK door list, ring | no: the client's stores are its own copy and its writes carry versions |

Two more things came out of the same audit:

- **Leading is re-proved.** A paused or partitioned leader goes on
  believing it leads. What it would do meanwhile (take heartbeats, run
  the scheduler) is the real leader's to do, so the leadership thread
  confirms against a quorum five times a second and gives up `leading`
  when it cannot (within 1 s).
- **A follower refused Lease reads** (503), as it refused writes: it has
  no Leases, and "not found" would be a wrong answer, not an old one.
  (Since 2026-11-11 it asks the leader instead: next section but one.)

### The checker

`hack/repl/lincheck.sh` runs three gateways, nine clients (three bound
to each replica) writing, reading and listing three registers
(ConfigMaps) as fast as they can, a watcher on each replica, and a
nemesis injecting one fault at a time: pause the leader for 2.5 s
(SIGSTOP: it wakes still believing it leads, with clients waiting on
it), kill the leader, pause a follower, kill a follower, pause both
followers (a leader that cannot prove it leads), kill the leader and a
follower (no quorum until they return).

`hack/repl/lincheck` then checks the history. Every write is one
operation in one log and its `resourceVersion` is its position; a read
returns the version of what it saw. So every operation has a place in
one order, and the history is linearizable exactly when that order
agrees with real time: if A returned before B was called, B is not
before A (strictly after, if B is a write); a list's own version is not
before any write that had returned; a version always carries the value
its writer wrote. A write with no answer is placed where a reader saw
it, if one did. Watches are checked against what Karavel promises of
them (COMPATIBILITY §3): in log order, each event once, each somebody's
write, and a write left out only when a later write to the same object
supersedes it.

| Run, 2026-11-10 | Operations | Faults | Result |
|---|---|---|---|
| Before the barrier, no faults | 7,553 | none | **280 violations**, all stale reads on followers, 2–7 versions behind a write already acknowledged elsewhere |
| Barrier, no faults | 7,503 | none | linearizable |
| Barrier, all six faults | 27,410 | 12 | linearizable; watches complete |
| Barrier, snapshot every 256 KiB of log, 50 entries kept | 28,433 | 12 | linearizable; watches complete; every replica built snapshots and installed one, a watcher was told `410` and listed again |
| `--unsafe-local-reads` (the barrier off, kept for this) | about 6,000 | none | **197 violations**: the negative control |

The first row is the checker's own test: a check that cannot fail
proves nothing, and `--unsafe-local-reads` keeps that reproducible.
`tests/cluster.rs` has the same in one process: 900 reads right after
a write elsewhere, 237 of them behind without the barrier and none with
it; 1,280 concurrent reads sharing rounds; a leader whose followers are
stopped answering `NoQuorum` while still holding the data.

**What it costs** (loopback, three replicas on one machine, the
checker's workload): a read's median goes from 0.33 ms to 1.06 ms on
the leader and 1.3 ms on a follower, p99 from 0.8 ms to 3–8 ms. That
is one heartbeat round, shared. Writes are unchanged.

One more, 2026-11-11, in the 150,000 or so operations checked since:
"list on replica 1 at version 4405 holds reg-1 at the later version
4406". Not replication: `Store::list` took its version from one load
of the published snapshot and its items from another, and a batch
published between the two made the list newer than it said (a client
listing and then watching from that version is handed the write again).
A single node does it too: a test listing under writes
(`a_list_is_no_newer_than_its_version`) fails after some 100,000
lists. The list now takes one snapshot for both (`Reader::view_at`),
and the seam's point read takes its header revision after the value.

**Partitions and a slow disk (2026-11-11).** A pause or a kill takes a
whole replica away; a partition leaves it running, serving its
clients, and cut off, which is where a stale leader does its damage.
The transport takes faults on request (`karavel-repl/src/faults.rs`,
off unless `KARAVEL_FAULTS` names a directory, which the harness's
gateways are started with): requests from one named replica to another
go nowhere, in one direction or both, and a replica's log waits before
each sync. Five more faults for the nemesis: the leader cut off from
both followers (which elect one of themselves while the old leader goes
on being asked), a follower cut off, the one link between the leader
and a follower cut, the leader heard by nobody while it still hears,
and the leader's log taking 300 ms a sync.

| Run | Operations | Result |
|---|---|---|
| The five new faults | 21,070 | linearizable; watches complete |
| All eleven, snapshots forced, checksums every 200 ms | 42,662 | linearizable; watches complete; no replica differed |
| `--unsafe-local-reads` under the two partitions | about 5,000 | NOT linearizable, 180 violations (the control) |

The gateways' logs show what the checker cannot: a cut-off leader
giving up ("no longer leading (no leader with a quorum)") and another
taking over, each time.

What the checker does not show: a network that loses or delays some
packets and not others (the cuts are whole, per direction), clock
trouble (nothing here reads a clock for correctness: ReadIndex, not
leases), a disk that fails or fills and not merely slows, and anything
on more than one machine. And passing runs are evidence, not proof.

## A replica that differs

Added 2026-11-11. Raft makes the logs agree. That the *states* agree
rests on `Machine::apply` being deterministic and on memory holding what
was put in it, and until now nothing looked: a replica that went wrong
would have gone on answering.

**The checksum.** The machine keeps a 128-bit digest of everything it
holds: the wrapping sum, over live objects, of a hash of each object's
kind, namespace, name, version and bytes (XXH3, a specified function, so
builds agree). A sum is kept current in place: a write adds the new
object's term; a replace or delete subtracts the old one's, computed
from the bytes in the arena at that moment and not from anything
remembered, so an object that changed in memory since it was written
leaves the digest wrong when it goes. It is the same value whatever
order the objects arrived in, so a machine loaded from a snapshot holds
the digest of the machine that wrote it.

**The comparison** goes through the log, because the log is the only
place two replicas are at the same point. A `Check` entry does two
things on every replica that applies it: it *records* that replica's
checksum under the entry's log index, and it *compares* the checksum the
entry carries, which is what the leader recorded at the previous `Check`,
with what this replica recorded there. No clock, no pause, no extra
round trip; a replica that started or installed a snapshot since the
previous entry has nothing recorded and skips one. The leader logs one
every 5 s (`--raft-check-ms`) when the state has moved, and once more
after it stops moving so the final state is compared too; an idle
cluster logs nothing.

**Snapshots are a second check.** Building one re-reads every object,
so the snapshot thread sums what it writes and compares the total with
the digest the machine held at that position. That catches what the
first check cannot until the object is next written: bytes that changed
under an object nobody is touching.

**A replica that differs stops.** The apply fails, which stops its
Raft: it no longer applies, votes or answers a barrier. It writes
`DIVERGED` into its data directory with both checksums and the log
position, and the gateway exits (code 70) rather than go on serving
watches, `resourceVersion=0` reads and the SDK door from a state known
to be wrong. It will not start while the file is there. The other
replicas are not involved: a three-replica cluster goes on with two.
Removing the file by hand lets the replica rebuild from its own
snapshot and log and be checked again; if what was wrong is on its
disk, it stops again at the second check.

What this does not do:

- **It cannot say who is right.** The comparison is against the leader.
  If the leader is the one that is wrong, both followers stop, the
  leader loses its quorum and nothing is served: loud and safe, but an
  outage that a vote among three checksums would have turned into one
  replica stopping. The marker files hold the checksums an operator
  needs to see which replica was the odd one.
- **Between the fault and the check, the replica answers.** Up to two
  intervals (10 s by default) for a difference in what was applied;
  until the next write to the object or the next snapshot for bytes
  that changed in memory.
- **A snapshot is not compared on arrival.** The receiver sums what it
  loads, and that sum is compared at the second `Check` after the
  install, not before the replica starts serving.
- **Leases are not in it.** They are the leader's soft state (§4), not
  the machine's.
- The log's entry type changed (a batch or a check), so a replica
  directory written before 2026-11-11 does not open.

**Cost.** One term of the digest is 52 ns for a 256-byte object,
90 ns at 1 KB, 275 ns at 4 KB and 1.3 µs at 16 KB (8-core laptop,
`cargo test --release -p karavel-core digest_cost -- --ignored`); a
create pays one, a replace two, against an apply of a few microseconds.
A `Check` is one 40-byte log entry at most every interval. The snapshot
scrub hashes what the snapshot was reading anyway.

No false alarms (2026-11-11, checks every 200 ms): the kill test with
the leader killed twice, 190 comparisons per replica; the linearizability
run under all six faults with snapshots forced (`--snapshot-log-kib 256
--raft-keep-entries 50`), 24,958 operations, 18 snapshots scrubbed, 2
installed, 64 to 220 comparisons per replica, still linearizable; the
in-process cluster tests 100 times over at 40 ms.

`hack/repl/diverge-test.sh` shows it end to end: three gateways under
writes, checks every 200 ms, one follower's machine given an object no
log entry created. Run of 2026-11-11: the replica stopped itself 0.58 s
later with both checksums in its log, the other two went on
acknowledging writes and comparing, the stopped replica refused to
start beside the marker, and with the marker removed it rebuilt from
disk, caught up and passed 32 comparisons; all three listed the same
116 objects at the same versions, none acknowledged missing.

## Leases from a follower

Added 2026-11-11. Leases are the leader's soft state and stay that way
(§4), which left a kubelet or an apiserver beside any other replica
with 503 on every heartbeat. Now a replica that is not leading passes
each Lease call to the one that is (`karavel-gateway/src/forward.rs`),
over two calls the replication transport gained for whatever the
application above it wants to say to another replica (`Node::
app_call_start`: bytes in, bytes out; `Node::app_stream`: frames until
either side closes; `karavel-repl` does not know what a Lease is).

- **A request at the API** goes whole: method, path, headers, body, and
  the caller's certificate identity as this replica verified it. The
  leader runs it through its own router, so the node authorizer, the
  version check, and the routing of a renewal to its holder's watches
  are the leader's, unchanged, and the answer comes back as it was.
- **A request at the etcd seam** on a `/registry/leases` key (range,
  put, delete, txn) goes whole as well, to a seam the leader keeps for
  the purpose whether or not an apiserver is connected to it.
- **A watch**, from either door, is the leader's watch relayed as a
  stream of events. It ends when the leader stops leading or is lost,
  and the client opens it again, at whoever leads then.

A call that reaches a replica that turns out not to lead is refused
there (503), never passed on a second time. A forwarded call that gets
no answer is a 503 whose outcome is unknown, like any write through a
leader change.

Three things this turned up, fixed with it:

- **Lease versions went backwards over a failover.** They started from
  each process's start time, so a replica that started earlier and came
  to lead later handed out lower versions than its predecessor had,
  which a watch cache takes for the past. They now start from the
  leader's term (term × 2^44, a counter below): forward across leaders
  with no clock read.
- **A returning replica deposed the leader.** openraft restarts a former
  leader with an immediate campaign in a higher term (and a follower
  whose timer fires raises its term before asking). Either unseats a
  healthy leader: writes stall for an election, the scheduler restarts,
  and every Lease's renew time is reset. Every `start-one` in the kill
  test had been costing that, unnoticed. A former leader now comes back
  as a follower (`enable_leader_restore` off: it never resumes its old
  term either way) and elections are preceded by Pre-Vote. The cost is a
  slower failover: about 2 s without a leader after a kill (1.9 and
  2.2 s measured), where it was 1.6–1.8 s.
- **A replica that stopped leading kept its Lease watchers**, attached
  to a map nothing would update again. They are let go when it stops
  leading. A PATCH of a Lease on a follower answered 404; it is passed
  on like the rest.

`hack/repl/lease-test.sh` is the check, written first (30 of its checks
failed on the build before): through followers, create, get, list,
renew, a stale renewal's 409, patch, delete, each read back through the
other replicas at the same version; a watch through one follower seeing
renewals made through the other and through the leader, in order; a
node identity's watch seeing its own Lease only; the leader killed (the
relayed watches end, the Leases are on the new leader, versions go
forward, the old version is refused and the new one taken, the old
leader returns as a follower and does not reset anything); the leader
paused until another leads (its own watchers end, and it answers with
the new leader's Leases once awake). 41 checks, passing.
`REPLICAS=3 LEADER=2 hack/north/smoke.sh` runs the whole control plane
(stock apiserver on the seam, controller manager with its
leader-election Leases, kwok's node heartbeats) beside a follower:
passes, as it does beside the leader.

What it costs and does not do:

- **A round trip per call.** A renewal through the leader takes 0.9 ms
  and through a follower 1.6 ms (loopback, `curl`'s own measure, 400
  each). Nothing is batched: a million nodes heartbeating through
  followers is a hundred thousand calls a second to one leader, which
  is what Phase 2b's gateway tier is for.
- **A list is one frame.** Every Lease in one message, through the
  leader's memory and the follower's.
- **A leader change still resets renew times** (§4: a fresh grace
  period for every node) and ends every Lease watch.
- **A deposed leader that does not know it yet** answers Lease calls
  from its own map for up to about a second (the leadership re-proof);
  a renewal it takes in that second is lost, which costs a node one
  heartbeat.
- **The identity a follower passes on is believed**, as everything on
  the replication transport is (§10; TLS between replicas is not done).
- Lease reads are not covered by the linearizability checker: they are
  not in the log, and their versions restart with each leader.

## Changing the replicas

Added 2026-11-11. The replicas were the list given at first start;
now they are whatever the cluster's own membership says, which is in
the log and changes through the leader.

- **Adding.** A new replica is started blank with `--raft-join`: it
  forms nothing and waits. `POST /karavel/replicas {"id", "addr"}` on
  the leader (`Node::add_replica`) adds it as a learner, which is sent
  the state like any replica that is behind (a snapshot if the log has
  been purged, then the log), and makes it a voter once it has caught
  up, so a quorum never comes to depend on a replica that holds
  nothing. The call returns when it votes.
- **Removing.** `DELETE /karavel/replicas/<id>` (`Node::
  remove_replica`). The leader can remove itself: it hands over and the
  rest elect one of themselves. The last voter cannot be removed.
- **Replacing a lost replica** is adding one under a *new* id and then
  removing the old. Never the old id on an empty disk: what that
  replica had promised (its vote, entries it acknowledged) went with
  the disk, and a blank node answering to its name can promise the
  opposite. `hack/repl/cluster.sh add` refuses a number that has been
  used.
- **Where a replica is** (for forwarding a batch, a read index, a Lease
  call) is looked up in the membership, not in the start-up list, which
  now only forms the cluster the first time.

openraft does the consensus part (joint configurations when the old and
new quorums do not overlap); this is the door to it. On the plain-HTTP
door anyone who can reach it may call it, like everything on that door;
with a client certificate the caller must be in `system:masters`.

`tests/cluster.rs`: a fourth replica added under writes and voting; a
follower refusing to be the one asked; a replica lost, replaced under a
new id and removed; the leader removed, another elected; the three left
restarted from disk and still the cluster; a cluster of one grown to
three and surviving the loss of the first. States and checksums
compared at every step.

`hack/repl/member-test.sh`, the same on gateways under three writers
that use whichever replicas exist: from one replica to three, replica 3
killed and replaced by 4, a fifth added, the leader removed. Run of
2026-11-11: 1,494 writes acknowledged, none missing, the three replicas
left (2, 4, 5) agreeing on the voters and listing the same 1,494
objects at the same versions, 104 checksum comparisons each without a
difference, 1.65 s the longest gap in acknowledgements (the leader's
removal).

Not done: nothing notices a dead replica and replaces it (an operator,
or something above, calls the door); a removed replica is not told and
keeps running until stopped, answering `resourceVersion=0` reads from
what it had; there is no learner-only (non-voting) replica as a
supported mode; the calls are not idempotent across a leader change in
the middle (ask again: both are no-ops when already done).

## TLS between replicas

Added 2026-11-11 (`karavel-repl/src/tls.rs`, `--raft-tls-ca`,
`--raft-tls-cert`, `--raft-tls-key`). The transport carries the log,
the snapshots, forwarded writes, and since "Leases from a follower" a
caller's identity as another replica vouches for it; until now anything
that could reach the port could speak it.

With TLS every connection is mutually authenticated against the
cluster's CA: the callee requires the caller's certificate (no
anonymous fallback, unlike the south door), and the caller requires the
callee's to carry the name of the replica it meant to reach
(`replica-<id>.karavel`), so holding one replica's key does not let its
holder answer as another. rustls, TLS 1.3 or 1.2; one certificate per
replica, used as both server's and client's. `karavel-bench certs
--replica 1,2,3` mints a set from the dev CA; any CA that issues the
name works.

`tests/cluster.rs`, `replicas_speak_tls`: a cluster over TLS does what
it did without (writes through leader and follower, a read barrier, a
failover, the old leader's return, a fourth replica sent the state and
given a vote, checksums compared); then four strangers call the leader:
one with a certificate from another CA and one with no TLS are refused,
one with a certificate from the cluster's CA is answered, and one told
that the leader's number lives at a follower's address finds the
follower's certificate there and stops. `TLS=1` runs any of the
`hack/repl` tests on gateways that way: the kill test, the membership
test and the Lease test pass.

On loopback it costs nothing measurable beside the sync: a ConfigMap
create through the leader has a median of 6.1 ms without and 6.8 ms
with, through a follower 7.2 ms either way (400 each, `curl`).

Not done: every replica has TLS or none (a replica without cannot talk
to one with, so turning it on is a restart of the whole cluster, not a
rolling one); certificates are read at start (rotation is a restart of
each replica in turn); the caller's certificate is checked against the
CA but not against the id it claims (any replica's certificate admits
the caller as a peer); the SDK door and the etcd seam are unix sockets
guarded by file mode, as before.

## From one node to a cluster

Added 2026-11-11. A gateway with a data directory and no `--raft-*`
flags keeps its store in the single-node format (`state/log.rs`: its
own log frames and snapshots), which a replica could not read: a
deployment that started on one node had no way to become three.

A replica started on such a directory, as the one replica of a new
cluster (`--raft-id 1 --raft-listen A --raft-peers 1=A`), takes the
store over (`Node::start`):

1. The single-node store is recovered as it would recover itself
   (snapshot, then frames) and its live objects are written out as an
   object set, keys with their versions.
2. The replica forms its cluster of one and puts that set through its
   own log as `Load` entries of about 4 MB: the first empties the
   machine and moves it to the store's index, each loads its objects at
   the versions they have and publishes. So every object keeps its
   `resourceVersion`, the next write gets the next one, and clients
   that watched the single node resume as after any restart.
3. One synced write records that it is done, and the single-node log,
   its snapshot and the exported set are dropped.

Because the contents went through the log, a replica added afterwards
receives them like anything else, and the checksum covers them. Until
step 3 the old store is untouched: a start that dies on the way begins
again from it (the first `Load` of the new attempt empties whatever the
last one loaded). A directory in the old format refuses to start as
part of a larger cluster or as a joiner, since two stores cannot both
be the beginning.

Also here: a cluster of one stands for election as soon as it starts,
instead of sitting out an election timeout nobody else will answer.

`tests/cluster.rs`, `a_single_node_store_becomes_a_replica`: a store
written through the single-node log (creates, replaces, deletes, a
snapshot in the middle, 8 MB of large objects after it) and its
directory started as a replica: refused as one of two; stopped by the
test after the first chunk and started again; then every key, version
and byte the same, the next write at the next version, the same again
after a restart with the old families gone, and the same on two
replicas added to it, which carry on when the first is stopped.

`hack/repl/import-test.sh`, on gateways: a plain durable gateway given
400 ConfigMaps (58 replaced, 37 deleted), a node with its Lease and a
pod the scheduler binds, then killed with SIGKILL; its directory
started with `SIZE=1 hack/repl/cluster.sh start`. Run of 2026-11-11:
"took over the single-node store ... at resourceVersion 504", the same
365 objects at the same versions, the Lease and the bound pod there,
the next write at 505; replicas 2 and 3 added and holding the same;
replica 1 killed, another leading, nothing missing. With `TLS=1` too.

Writing that test turned up a bug of the south door's that has nothing
to do with replication: a `PUT` whose body leaves out
`metadata.namespace` (the URL has it; `curl` does this, client-go does
not) stored the object without one, and it vanished from its
namespace's list while still answering by name. A replace now keeps the
stored object's name and namespace, and refuses a body that names
another (`a_replace_keeps_the_objects_identity`).

Not done: the single-node path is still what a gateway without
`--raft-*` runs, so "one node" is two things until it is retired; the
import holds the store twice in memory while it runs (the recovered
machine, then the replica's); the replica's address is what it was
started with (`--raft-listen`), and changing it later is not supported,
so the one node should be given the address its future peers will
reach it at.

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
  - The old leader's return leaves the replica that leads leading, in
    the same term.
  - The application's calls between replicas: a request answered by
    the callee's handler, eight callers at once; a stream that ends
    when the handler ends it; one the caller hangs up on, which the
    handler sees.
  - Checksums compared every 40 ms through all of the above, so a
    replica stopping itself without cause (after an election, a restart
    from disk, a snapshot install) fails the test it happens in.
  - A follower given an object nobody proposed: it stops at the second
    `Check`, refuses writes and barriers, leaves the marker, will not
    start beside it, and without it rebuilds and passes; the other two
    never notice.
  - A byte flipped in an object in one follower's arena: found by that
    replica's own snapshot; in the other follower, found against the
    leader as soon as the object is replaced.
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
| New leader after a kill | 1.6–1.7 s (election timeout 0.5–1 s, then the barrier and the Lease rebuild); about 2 s since 2026-11-11, with Pre-Vote before the election |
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

- **The divergence check compares against the leader** ("A replica that
  differs"): a leader that is wrong takes the cluster down rather than
  itself. A vote among the replicas' checksums would not.
- **Lease calls from a follower are one round trip each**, unbatched
  ("Leases from a follower"). A gateway tier that forwards heartbeats
  in bulk is Phase 2b's.
- **Membership changes are an operator's calls, one at a time**
  ("Changing the replicas"): nothing replaces a dead replica by itself,
  a removed replica is not told and has to be stopped, and a replica
  that lost its disk must come back under a new id.
- **TLS between replicas is all or nothing and by hand** ("TLS between
  replicas"): no rotation without restarting each replica, no mixed
  cluster to migrate through, and the certificates are files someone
  mints.

Not measured:

- **Separate machines.** Every number here is loopback and one disk.
- **Restart time.** A replica rebuilds its machine from its snapshot and
  log on every start (snapshot by default after 1 GiB of log); at 1M
  objects that is the single-node recovery measured in `phase0/soak`,
  75–90k ops/s, plus the snapshot load. A leader change needs none of
  that; a full-cluster restart does.
- **Snapshot transfer of a large store** (always the full object set).
- **Failure modes of real hardware**: a disk that returns errors or
  fills (a slow one is in the checker), a network that drops some
  packets (whole cuts are).

Loose ends:

- Fixed 2026-11-11: per-kind object counts follow the published state
  (the applier keeps its own and writes them out when it publishes, so
  a snapshot being loaded no longer shows through them); a write that
  pins no version is retried against other writers for 10 s, not eight
  times (sixty-four writers on one object had 1,827 of 3,840 replaces
  refused; now none); a 503 carries `Retry-After: 1`, without which
  client-go surfaces it instead of waiting out an election.

- The single-node durable path (`state/log.rs`) is still there, for the
  measurements built on it, and is a different format from a replica's.
  A store in it is taken over by a replica started on its directory
  ("From one node to a cluster"); nothing goes the other way.
- A failover restarts the scheduler from the store. Bindings in flight
  at the kill are proposed again by the new one; nothing is lost, the
  pods wait an election longer.
- The etcd seam's per-connection state (its Lease table for Event TTLs,
  retained snapshots for paginated lists) is each replica's own.
