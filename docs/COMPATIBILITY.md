# What Karavel does not do, and why

A running list of Kubernetes behaviour Karavel leaves out, limits, or
changes. Five sections, by reason: things left out **on purpose for
performance** (a stance, revisited only with a measurement that says
otherwise), things **deferred** (wanted, not yet justified), the
**current gaps** of the Phase 0 code, which are just unfinished work,
what a **Tier B controller on the SDK door** goes around by not
writing through the apiserver, and what a **replicated store** does
differently from etcd behind an apiserver.
Sources: `ARCHITECTURE.md` (section numbers below), `docs/phase0/`,
`docs/phase1/`, `docs/phase1b/`, `docs/phase2/`.

## 1. Left out for performance

| Feature | What Karavel does instead | Why |
|---|---|---|
| **HTTP admission webhooks** (mutating and validating) on the node path | Not called on the gateway's own paths (Lease renewals, node and pod status, everything else the gateway serves from memory) or through the SDK door (§4). A write through the north door is admitted by the stock kube-apiserver, whose default plugins include `MutatingAdmissionWebhook` and `ValidatingAdmissionWebhook`, so a webhook registered there is called as upstream calls it, and so are the CEL admission policies (`ValidatingAdmissionPolicy`, `MutatingAdmissionPolicy`). The design's "no webhooks, ever" (ARCHITECTURE §2) predates the stock apiserver as the north door. | A webhook is a synchronous HTTP round trip on every write, which dwarfs every latency win in the design (§2); the node path is where the writes are. The webhooks people write in practice (defaulting, label and sidecar injection, policy checks) are expressible in CEL, which costs no round trip. |
| **Lease renewals as writes** | A Lease write that changes only `renewTime` (and the apiserver's `managedFields`) is a heartbeat into the leader's timer wheel, never a log entry; the Lease object is synthesized on read. Its creation, its deletion and every other change, such as a new holder, are logged, so it survives a restart or a failover with a stale `renewTime`; the renewals since are lost with the process. A Lease watch from a **node identity** (a `system:nodes` certificate: kubelet, or kwok as the harnesses mint it) delivers only the Leases that identity holds (its own creates, renewals and deletes), routed to that watcher's queue at publish time; a watch from any other identity, or none, sees every event. The holder is the last writer, persisted with each logged change so it survives a restart. A stale renewal gets 409 plus the current version on the renewer's own watch, so client-go recovers without a relist. (Measured 2026-10-22: fan-out 8.3 → 1.3 events per renewal, kwok CPU halved; 2026-10-26: the receive-side filter made every lease watcher pop every renewal, 22M channel receives/s at 1M nodes, replaced by routing: `phase0/lease-routing`.) | 1M nodes renewing every 10 s is 100k writes/s, the single number that sets upstream's cluster-size limit (§4). **Consequence:** a controller cannot learn liveness by watching Leases; node-lifecycle logic reads the wheel. |
| **Pod watch events for node identities** | A pod watch from a node identity delivers only the pods on the nodes whose Lease that identity holds, plus pods on nodes nobody holds; routed to the watcher's queue by one router task that decodes each pod record once. The watcher's own selector still applies. Any other identity gets the full stream from a ring cursor, as before. | Stock kwok watches every bound pod in the cluster (`spec.nodeName!=`) from each of its processes and keeps its own: 224 processes at 17k pods/s is ~11M event copies/s and ~16 GB/s of JSON, the k8s-1M "watch fan-out" ceiling. Routing makes it one copy. **Consequence:** a kubelet or kwok cannot observe pods on nodes it does not hold; it never needed to (`phase0/lease-routing`). |
| **Every node status report as a version** | Pod status patches from nodes are coalesced by the applier: versions are proportional to transitions, not reports. | Status churn is the second largest write source; intermediate reports that change nothing observable cost entries for nothing (§4). **Consequence:** a watcher is not guaranteed to see every intermediate status a kubelet sent, only every change. |
| **Node traffic through the Kubernetes API server** | Kubelets and kwok talk to `karavel-gateway`, a Rust server for the kubelet's API subset; the north door (stock apiserver code, Go) accepts top-level intent from hundreds of clients, not millions. | Everything k8s-1M measured as the ceiling (watch cache contention, Go GC, 256 GiB heaps) lives in the apiserver's node-facing paths (§2, §6b). |
| **Scoring every feasible node** | Upstream's own sampling knobs (`percentageOfNodesToScore`, `minFeasibleNodesToFind`) with the same semantics and the same defaults, so comparisons use identical values on both sides. | Scoring 1M nodes per pod would put the per-pod cost back into milliseconds. Upstream does not do it either (§6). |
| **Inter-pod affinity in full** | Implemented on the spread-group counters: own affinity/anti-affinity terms, the symmetric check against existing pods' anti-affinity terms, preferred terms scored by weight × count, required anti-affinity re-checked by the applier. Explicit `namespaces` lists are honoured, and every selector operator (`In`, `NotIn`, `Exists`, `DoesNotExist`), `matchLabelKeys` and `mismatchLabelKeys`, `namespaceSelector` (resolved against the namespaces there are when the pod is tried; a term a bound pod carries keeps the namespaces it had at its binding), and `minDomains` on a spread constraint. A selector the scheduler cannot read keeps the pod Pending and says why (`FailedScheduling`: "... is not supported by this scheduler") rather than mis-scheduling it. | The plugin's read set is pods, not nodes, which resists the columnar layout; the counter form keeps it O(domains) per pod. `namespaceSelector` would need a namespace-label index on every counter group. Measured 50–300× upstream's `scheduler_perf` thresholds (§6; `phase0/sched`). |
| **Preemption in full** | A pod that fits nowhere makes room for itself among pods of lower priority (2026-11-11; out before): on a node its taints and node affinity allow, the lower-priority pods go lowest first until it fits; the node whose highest victim ranks lowest is chosen, then the one losing fewest; victims are deleted with their grace period and a `Preempted` event, the pod gets `status.nominatedNodeName`, and pods are placed highest priority first. `preemptionPolicy: Never` is honoured. **Not:** PodDisruptionBudgets are not consulted in choosing victims; a pod that asks something of other pods (required pod affinity or anti-affinity, a DoNotSchedule spread) does not preempt; the room made is not reserved for the pod (it is first in line by priority, which is the same thing unless a pod of equal or higher priority arrives meanwhile). | Upstream's preemption simulates every filter with each candidate set of victims removed, a second scheduling pass per victim set. Here the decision is arithmetic on what the node table already holds, which covers the case preemption exists for: no room. `hack/north/constraints.sh` shows it through the stock apiserver. |
| **Per-shard or per-kind `resourceVersion`** | One global monotonic version from a single applier. | Deliberately *kept* for compatibility: controllers list at an RV and watch from it across resources, which per-shard versions would break. The consequence is that the applier is the bottleneck to make cheaper, never to shard (§13). |
| **Weaker durability than etcd** | Not done: an acknowledged write is fsynced on a quorum before the response and survives restart, exactly etcd's guarantee, no more and no less. The one fsync is per applied batch (group commit), so the cost is amortized rather than skipped. | Deliberately *kept*: controllers and kubelets assume an acknowledged write stays. Stronger guarantees are unobservable to a client; weaker ones (k8s-1M's `mem_etcd` had none) make the benchmark comparison dishonest (§4 "Durability"). |
| **Durable Events** | `Event` objects are slow-path, never fsynced, expire by TTL. | Bursty, high volume, and nobody relies on them surviving a crash (§5, §6b). |
| **Interpreting CRDs and everything off the fast path** | Stored as opaque bytes with extracted index keys (namespace, name, labels), served by the north door, never decoded by the engine. | Only Pod, Node, and the kubelet's kinds have hand-built partial decoders and columnar indexes; everything else costs nothing in the applier (§5). This is a compatibility *win*, listed here because it bounds what the engine can ever filter on. |
| **One-sided RDMA reads by external clients** | Local read-only replicas instead. | RDMA rkeys carry ~2.85 bits of entropy; unsafe for untrusted tenants (§10). |
| **Zero-copy reads for the north door** | The Go north door copies objects out of a read-only mapping (optimistic copy, re-checked on the sequence number). | A cross-process epoch table with reader leases would be the hardest concurrency in the system on a path that is not latency-critical (§8, §13). |
| **A Cap'n Proto / FlatBuffers arena format** | Protobuf as the kubelet sends it, with a partial decode of 1–2 µs per 10 KB pod. | True zero-copy would cost 1.5–2× memory and replication bandwidth, a schema generator per kind, and the etcd-bytes import property (§13). Revisit only if the decode becomes the dominant applier cost. |

## 2. Deferred: wanted, not yet justified

| Feature | Status |
|---|---|
| `nodeAffinityPolicy` and `nodeTaintsPolicy` on spread constraints; preferred node affinity terms of more than one expression | The two policies are ignored: every node's domain counts toward the skew, whatever the pod's node affinity or the node's taints (upstream's default honours node affinity). A preferred node affinity term is scored when it is one `In` expression, and not otherwise. |
| Scheduling of pods with volumes | Karavel's scheduler does not implement volume binding, volume zones or attach limits, and does not place a pod that has a PersistentVolumeClaim (or a generic ephemeral volume): the pod stays Pending and says so. Such pods are handed to a stock kube-scheduler instead: `hack/north/volume-handoff.yaml` is an admission policy (CEL, §1) that gives them the schedulerName `karavel-volume-scheduler` as they are created, and a kube-scheduler with a profile of that name binds their claims and places them (`VOLUME_SCHEDULER=1 hack/north/control-plane.sh`, `hack/north/volumes.sh`). Until 2026-11-11 such a pod was placed as if it had no volume. |
| Node allocatable scoring strategies, `NodeResourcesBalancedAllocation` and the other score plugins' weights as configured | One scoring function; `scheduler_perf` workloads needing a configured strategy are reported unsupported. |
| Owner-reference garbage collection in core | Tier A (`kube-controller-manager`) does it first; in-core only if the graph traversal proves to need pointer access (§6a). |
| kube-proxy and `EndpointSlice` on the gateway | Open whether kube-proxy is in scope (§6b). |

## 3. Current gaps in the Phase 0 code

These are unfinished, not decided. The gateway serves stock kwok v0.8.0 and
stock kubelet v1.37.1 with the following known holes (`phase0/kubelet`,
`phase0/kwok`):

- Durability is implemented (§1 "Weaker durability than etcd": not
  weaker, etcd's guarantee) but only when the store is given a data
  directory; the harnesses default to in-memory, where a restart loses
  the cluster. Recovery replays every frame since the last snapshot, and
  a snapshot is taken only after a GiB of frames by default
  (`StoreOpts::snapshot_log_bytes`, `karavel-bench soak
  --snapshot-log-mib`), so a restart can replay up to that much at
  75–90k ops/s on the Synology's cores (`phase0/soak`); a smaller
  threshold trades snapshot I/O for faster restarts. On slow storage
  the synced batch write dominates write latency (30 ms average, 7.9 s
  worst over six hours on the NAS's volume) but not throughput: all
  writers in flight share one fsync. Snapshot transfer to a follower
  does not exist yet (`phase0/durability`).
- Protobuf clients (kubelet) are served the arena bytes with no
  conversion: creates of Pods and Nodes, gets, lists, watch streams.
  JSON clients (kwok, kubectl) and patches of any kind convert between
  JSON and protobuf. Since 2026-11-15 every kind the store keeps does so
  through static tables generated from the Go types of `k8s.io/api`
  (`karavel-gateway/src/k8s_static`, `hack/protogen`), which know what
  the protobuf descriptors do not: whether a Go field is a pointer, and
  its `omitempty` / `omitzero`. The bytes written are the ones Go
  marshals for the same object (every plain field, zero or not, in
  field order, map keys sorted), so the arena holds one form whichever
  client wrote it (about 4–10% larger than before for objects created
  over JSON), and the JSON served is the apiserver's: `priority: 0` and
  `"imageID": ""` where Go renders them, nothing where `omitempty` drops
  a zero, `"status": {}` for an empty struct. Checked on 16 fixtures
  against Go itself and by diffing a running pod and node from the
  gateway against the same objects from the stock apiserver: identical.
  Until then a dynamic conversion kept numeric zeros and `false` and
  dropped every empty string, so a reader saw `hostNetwork: false`,
  `generation: 0` and no `lastProbeTime: null` (13 lines of a running
  pod apart from the apiserver's). A `Quantity` written as JSON is stored
  in the form Go prints it (`0.1` is `100m`, `1000` is `1k`, `0.5Gi` is
  `512Mi`) and one Go refuses is refused, since 2026-11-15; the rules,
  oddities included (`+1` and `01` are kept, `1000E` becomes `1`), are
  checked against Go on 2,800 quantities
  (`k8s_static/fixtures/quantities.json`). Departures that remain: a
  quantity that arrives as protobuf is kept as its client wrote it (a Go
  client writes the canonical form); a quantity given as a JSON number in
  exponent notation loses the notation (`1e3` is `1k`, `"1e3"` stays); and
  a time of exactly the Unix epoch reads as unset, as a zero time does.
  A time a Go client left unset (it sends a zero, not nothing: an
  Event's `eventTime`, the `creationTimestamp` of everything a kubelet
  creates) is `null` in JSON and, for a creation time, is set by the
  store, as the apiserver does; until 2026-11-11 both read as 1970
  (`kubectl` showed a kubelet's node as 56 years old).
- A watch record whose arena slot was recycled before the cursor read it is
  skipped; the later record for the key carries the current state. Counted
  as `watch_skipped`; it is the §1 "status reports are coalesced" stance
  seen from the watch side.
- The live scheduler (`karavel-gateway::sched`) feeds the in-process
  scheduler with resource requests, `nodeSelector`, required node affinity
  (every term, all six operators, `matchFields` on the node's name;
  2026-11-11, until then the first term's `In` expressions only),
  preferred node affinity of one `In` expression per term, tolerations,
  `unschedulable` and the
  Ready condition, and, since 2026-11-11, with what pods ask of each
  other: `topologySpreadConstraints` and `podAffinity` /
  `podAntiAffinity`, required and preferred, counted from the pods that
  are bound (by this scheduler or anyone) and given back when they go
  (`hack/north/constraints.sh`). The counts follow binds and deletes
  only: a bound pod whose labels are changed afterwards, a node moved to
  another zone by relabelling, and the pods of a node that was deleted
  go on being counted as they were until those pods go. `hostPort`: a
  node gives a port, protocol and address once (upstream's NodePorts),
  counted the same way. Resources beyond CPU, memory and pod count
  (extended resources such as GPUs, `hugepages-*`,
  `ephemeral-storage`) are counted per node from what the node reports
  and what its pods ask, checked again under the binder's lock, and
  freed by preemption like the rest (2026-11-11; until then they were
  not looked at, and a node's two GPUs could be promised to any number
  of pods). A pod naming another `schedulerName` is left
  alone. A binding writes `spec.nodeName` and the
  `PodScheduled=True` condition (what the Binding subresource sets
  upstream); a pod no node fits gets `PodScheduled=False`, reason
  `Unschedulable`, on its first attempt (2026-11-09), with the Events
  upstream's scheduler records (`Scheduled` on a bind, `FailedScheduling`
  on that first attempt; `karavel-bench gateway --sched-events=false`
  for a measurement that does not want one Event per bind). The
  `Binding` subresource, for a scheduler other than this one, is the
  apiserver's with a north door, and the gateway's own
  (`POST .../pods/<name>/binding`) without one. A cordoned node and a
  node that is not ready are closed by the taints upstream closes them
  with (`node.kubernetes.io/unschedulable`, `.../not-ready`,
  NoSchedule), so a pod that tolerates one is placed there, as a
  DaemonSet's pods are on a cordoned node (2026-11-11; until then such
  nodes were skipped for every pod).
- The node lifecycle controller runs in the gateway's process
  (`karavel-gateway::lifecycle`, 2026-10-25): liveness is read from Lease
  renewals (never the log), a node silent for the grace period (50 s)
  gets `Ready=Unknown` and the `node.kubernetes.io/unreachable`
  NoSchedule/NoExecute taints, pods are evicted (graceful delete) when
  their NoExecute toleration runs out (`defaults::pod` adds the
  DefaultTolerationSeconds 300 s tolerations), and the taints are removed
  once the node renews and reports `Ready=True` again. The
  `node.kubernetes.io/not-ready` taints follow the node's own `Ready`
  report from a node watch (2026-11-08: `True` removes them, which is
  what lets a Node the apiserver's TaintNodesByCondition plugin tainted
  at creation schedule anything; `False` adds them). Evictions are paced
  and can be held as upstream's are (2026-11-11): a quiet node is marked
  and closed to new pods at once, with its pressure conditions set to
  Unknown beside `Ready`, but the NoExecute taint that starts the clock
  on its pods is given to one node at a time per zone at
  `--node-eviction-rate` (0.1/s), at the secondary rate (0.01/s) in a
  large zone where 55% or more are quiet, to none in a small such zone,
  and to none at all, with those already given taken back, when every
  node of every zone is quiet: then it is the control plane that cannot
  hear, and until that day's change every pod in the cluster would have
  been evicted five minutes later. The pods of a node whose object is
  deleted are removed outright after 40 s, as upstream's pod garbage
  collector does. Not done: the same pacing for the `not-ready`
  NoExecute taint (it follows the node's own report); the garbage
  collector's other duties (terminated pods beyond a threshold, pods
  bound to a node that never existed) are the stock controller
  manager's when there is one. The sweep
  walks the Lease map under its lock every 5 s; at 1M nodes that is a few
  milliseconds of stalled renewals per sweep, the timer wheel of §4 is
  the fix if it shows.
- **The north door's seam** (`karavel-gateway::etcd`, 2026-11-08: the
  stock kube-apiserver over the etcd v3 API served from the store;
  `phase1/north-door`) departs from etcd in ways the apiserver's watch
  cache does not notice and a bare etcd client would: a list at a
  revision (`WithRev`: continued pages, the cache consistency check,
  `Exact`) is exact when a snapshot the keeper retained is quiet for the
  kind around that revision (snapshots once a second while the log
  moves and at every revision a caller learned, kept a minute, 128 at
  most, dropped 500k records back), otherwise it is etcd's "required
  revision has been compacted", which the apiserver turns into the
  `410` and inconsistent-continue token clients handle; the previous
  value on an update event is the current value (read by the apiserver
  only for deletes and for watches with a filter it could not push
  down, which the watch cache never opens: `--watch-cache=false` is
  unsupported); a delete's previous value is the metadata the store
  kept when the arena slot is already recycled, or for opaque kinds the
  last value the seam remembered, for a minute; `version` is 1 or 2 and
  `create_revision` is exact only for creates; etcd lease TTLs (Events)
  are a sweep in the seam's memory while it runs, and the lifecycle
  controller deletes Events last written more than an hour ago
  (`--event-ttl`'s default) on either door, so a restart loses nothing
  but the exact per-lease deadline; every kind the gateway does not
  serve is one opaque kind keyed by the etcd key, listed as every kind
  is, by a scan of the table with a prefix filter (control-plane
  objects, not a tenant's million custom resources; an ordered index is
  the fix if it shows). Objects created through the north door keep
  the uid and creationTimestamp the apiserver gave them; the store sets
  them only when absent. etcd's `RangeStream` is not implemented; the
  apiserver falls back to paged `Range`.
- **One endpoint for a node** (2026-11-09): with a north door configured
  (`karavel-bench gateway --apiserver`), everything the gateway does not
  serve (TokenRequest, CSRs, `SubjectAccessReview`, discovery, the whole
  rest of the API) is forwarded to the apiserver as the caller through
  the front-proxy headers the apiserver trusts from kube-aggregator, so
  Node, RBAC and the admission chain apply to the kubelet's own identity
  there. Without one, the gateway describes its own subset in discovery
  and answers a TokenRequest with a placeholder token (the Phase 0
  harnesses). Connection upgrades (exec, attach, port-forward) are not
  forwarded through the gateway; those are not node paths.
- **The node authorizer** (`karavel-gateway::nodeauth`, 2026-11-09) is
  enforced on the paths the gateway serves itself for `system:node:<name>`
  certificate identities, after upstream's node authorizer and
  `system:node` role with NodeRestriction's name checks folded in (the
  gateway has no admission chain): own Node and Lease and CSINode, pods
  by `spec.nodeName`, mirror pods, ConfigMaps/Secrets/ServiceAccounts a
  pod on the node references, Events, ResourceSlices and
  PodCertificateRequests for the node. kwok's fleet identities (`kwok-<g>`
  in `system:nodes`, managing many nodes) and the plain-HTTP harness
  identities (bearer token, `Impersonate-User`) are not restricted.
- Field selectors are upstream's for each kind the gateway serves
  (a pod's `status.phase`, `spec.schedulerName` and the rest, an
  Event's `involvedObject.*`, `reason`, `type`, ...); a field the kind
  does not have is refused with 400, not ignored. Name, namespace,
  `spec.nodeName` and `spec.clusterIP` come from the indexes; the
  others decode each object they are checked against (2026-11-11;
  until then those four were all there was).
- A list at an exact version (`resourceVersionMatch=Exact`) is served
  when the version is the store's own and is `410 Gone` otherwise: the
  store keeps one state. `limit` is not honoured: a list is whole, and
  no `continue` token is ever given.
- Watch bookmarks are sent to a watch that asks (`allowWatchBookmarks`):
  about once a minute and once more as the watch reaches its timeout,
  at the version the store had published with every event the watch
  selects delivered. A node identity's routed watches (its pods, its
  Leases) have no position in the ring and get none while they run.
  A streaming list (`sendInitialEvents`) is served: what exists as
  ADDED events, then the bookmark annotated
  `k8s.io/initial-events-end`, on routed watches too (2026-11-11;
  until then it was refused and client-go fell back to list and
  watch).
- A watch cursor that falls behind the ring is answered `410 Gone`, as
  upstream; the ring size is the truncation policy.

## 4. The SDK door and Tier B controllers

Off unless asked for (`karavel-bench gateway --sdk-socket`, and
`karavel-controllers` in place of a `kube-controller-manager` controller;
`SDK=1` in `hack/north/control-plane.sh`). With it off nothing in this
section applies. With it on, the ReplicaSet controller writes pods
straight into the store (`phase1b/sdk`), and a write that does not pass
through the apiserver does not pass through anything the apiserver does.
The controller reproduces what shapes every pod; it does not reproduce
what a cluster's owner configures. `hack/sdk/compare.sh` shows a Tier B
pod equal to the Tier A one field for field on a cluster with none of
the following in play.

| The apiserver would have | Tier B (`sdk/replicaset`) |
|---|---|
| Defaulted and validated the pod | The template was defaulted and validated when the ReplicaSet was written; the controller adds only what a create adds (name from `generateName`, uid, creation time, generation, owner reference, `Pending` and the QoS class). |
| ServiceAccount admission | The account name (`default` if unset) and the projected token volume with its mounts. **Not:** the check that the account exists, its `imagePullSecrets`, an account's own `automountServiceAccountToken: false`. |
| DefaultTolerationSeconds, Priority | The two 300 s tolerations; priority 0 and `PreemptLowerPriority` for a pod without a class. **Not:** resolving a `priorityClassName` to its value (the pod is stored without `spec.priority`, which the scheduler reads as priority 0: such a pod preempts nothing and anything of higher priority may preempt it, §1). |
| NamespaceLifecycle | No creates in a namespace that is missing or terminating (surfaced as the `ReplicaFailure` condition). |
| **ResourceQuota** | **Not enforced.** A ReplicaSet can exceed its namespace's pod and resource quota, and quota usage is recomputed by the quota controller only afterwards. No conformance test catches this (the suite's quota test is ReplicationController's, still Tier A). |
| **LimitRanger** | **Not applied**: no default requests or limits from a LimitRange, no min/max check. |
| **PodSecurity**, **admission webhooks**, **ValidatingAdmissionPolicy / MutatingAdmissionPolicy** | **Not consulted.** A policy that would have rejected or mutated the pod does neither. |
| RuntimeClass (pod overhead), other mutating plugins enabled by flag | Not applied. |
| RBAC, audit, API priority and fairness | Not involved: access is the socket's file mode (0600, the gateway's user); there is no audit event for a write through the door. |
| `metadata.managedFields` | Not written, on pods or on the ReplicaSet status update. Server-side apply by another manager still works (a field without an owner is simply unowned). |
| Events with client-go's correlation | Rate limited the same (25, then one per five minutes per ReplicaSet), not aggregated into "combined from similar events". |

Also:

- **One instance.** No leader election; two `karavel-controllers` would
  each undo the other's work.
- **Same machine, same build, same user.** The door's layouts are the
  build's (`sdk::ABI`, checked at connect). The read-only descriptors
  guard against bugs; the security boundary is the user (§9, §10).
- Objects over 64 KB are read by copy over the socket, not in place.
- ReplicationController is still Tier A.

## 5. Replication

Off unless asked for (`karavel-bench gateway --raft-id ...`,
`REPLICAS=N` in `hack/north/control-plane.sh`); without it the store is
one node with a durable log, as before. With it (`phase2/replication`)
a write is acknowledged once a quorum of replicas has it on disk, which
is etcd's guarantee (§4), and these are the differences a client can
see.

| With etcd behind an apiserver | Karavel, replicated |
|---|---|
| A read is linearizable by default (a quorum read) | The same, on every replica: a read without `resourceVersion` (south door) or not `serializable` (seam) waits for a read index from the leader, confirmed by a quorum, and for this replica to have applied it (`phase2`, "Linearizable reads"). `resourceVersion=0` is served from the replica's own copy, as Kubernetes allows. A replica that cannot reach a leader with a quorum answers 503 instead of what it has. The SDK door's clients follow a replica's own copy. |
| A Lease is an object like any other, on every member | Lease renewals are the leader's soft state (§4). A replica that is not leading passes every Lease call (API or seam; reads, writes, watches) to the leader and returns its answer, so a kubelet or an apiserver can sit beside any replica; each call costs a round trip to the leader (0.9 ms → 1.6 ms on loopback). A Lease watch ends when the leader changes and is opened again. One that starts from a version whose later events were not kept is sent each Lease that has changed since, as it is now; if it sees all Leases and one may have been deleted since, as on another leader, it is answered `410 Gone` and the client lists again. Lease versions go forward across leaders (term in the high bits). A leader re-proves itself against a quorum five times a second and stops serving Leases within about a second of losing it; a renewal it took in that second is lost. After a failover every node's grace period starts afresh, so a node that died just before one is noticed a grace period after it, not before. With no leader, 503 (`phase2`, "Leases from a follower"). |
| A write during a leader change times out or fails with "leader changed"; the apiserver retries | The same, as `503 ServiceUnavailable` with `Retry-After: 1` at the gateway (client-go waits and retries) and `etcdserver: no leader` / `leader changed` at the seam. The write may have been applied: the store does not retry it. Writes stall for an election (about 2 s measured with the defaults: 100 ms heartbeat, 0.5–1 s election timeout, Pre-Vote first). A replica that restarts or reconnects rejoins as a follower and does not cause one. |
| Members can be compared on demand (`etcdctl endpoint hashkv`, the optional periodic corruption check, which raises an alarm) | Always on: the leader logs a checksum of its whole state (every object's key, version and bytes) every 5 s while it changes, and every replica compares its own at the same log position. A replica that differs from the leader stops, exits, leaves `DIVERGED` in its data directory and will not start beside it; clients of that replica see connection refused, the rest of the cluster goes on. A wrong *leader* stops the followers instead, and with them the cluster (`phase2`, "A replica that differs"). |
| Members are added and removed at run time (`etcdctl member add/remove`) | The same, through the leader's gateway: `POST /karavel/replicas {"id","addr"}` for a replica started with `--raft-join` (it is sent the state, then given a vote), `DELETE /karavel/replicas/<id>`. A lost replica is replaced under a new id, never its old one on an empty disk. A removed replica is not told; stop it (`phase2`, "Changing the replicas"). |
| Peer traffic can be TLS with client certificates | The same, optional: `--raft-tls-ca/-cert/-key` on every replica. Both ends present a certificate from the cluster CA and the callee's must name the replica asked for (`replica-<id>.karavel`). All replicas or none; certificates are read at start. Without it, plain TCP with a node id in the handshake: trusted network only (§10). |
| A single member is a cluster of one and grows by `member add` | A gateway started without `--raft-*` keeps a single-node store in a format of its own. Started again on the same directory with `--raft-id 1 --raft-listen A --raft-peers 1=A` it takes that store over (every object at its `resourceVersion`) and is a cluster of one that grows (`phase2`, "From one node to a cluster"). Not the other way. |
| The scheduler is a separate process with its own leader election | The scheduler and the node lifecycle controller run in the leading replica and move with leadership; a failover restarts them from the store. |
