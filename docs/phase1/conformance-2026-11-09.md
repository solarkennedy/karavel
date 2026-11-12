# Phase 1: finishing the north door, and the conformance suite

Date: 2026-11-09. Code: `crates/karavel-gateway/src/proxy.rs` (the
gateway as a front proxy), `nodeauth.rs` (the node authorizer),
`store.rs` (`Keeper`, finalizers, `PodScheduled`, `mark_unschedulable`),
`etcd.rs` (lists at a revision, progress ordering), `lifecycle.rs`
(Event TTL), `sched.rs` (`matchFields`), `hack/north/control-plane.sh`
(Node,RBAC, stock admission, `BACKEND=stock`), `hack/north/e2e.sh`.
Tools: kube-apiserver, kube-controller-manager, kube-scheduler, kubectl,
`e2e.test` v1.37.1, etcd 3.6.16, kwok v0.8.0, all stock.

## What "finish Phase 1" meant

§11's Phase 1 is "`kubectl` works, upstream `kube-controller-manager`
unmodified", and the ask was that the result be a drop-in Kubernetes
control plane, compatibility gotchas allowed, surprises not. Three
things were missing on 2026-11-08: the calls the gateway still answered
with placeholders, the seam's departures from etcd that a stock
apiserver can notice, and any test of the claim beyond the smoke. This
document is the third; the first two are in the commits and in
COMPATIBILITY §3.

## The gateway as the node's one endpoint

The gateway terminates node mTLS itself, so forwarding what it does not
serve uses the mechanism the apiserver already trusts from
kube-aggregator: the gateway presents a front-proxy client certificate
(`--requestheader-client-ca-file`, `--requestheader-allowed-names`) and
puts the node's certificate identity in `X-Remote-User` /
`X-Remote-Group`. The apiserver authenticates the request as the kubelet
itself, and its Node and RBAC authorizers and its admission chain (the
stock set plus NodeRestriction) apply unchanged. A caller without a
certificate keeps its bearer token for the apiserver to check. Watches
stream through; connection upgrades (exec, attach, port-forward) do
not, since nodes never make those.

The control plane now runs the way a production one would:
`--authorization-mode=Node,RBAC`, the default admission plugins, the
controller manager on per-controller service-account credentials (its
own identity has only the minimal `system:kube-controller-manager`
role, which the first run under RBAC showed: the TTL and root-CA
publishers were forbidden until the stock arrangement was used).

The smoke (`hack/north/smoke.sh`) checks the forwarding end to end: pods
listed from the store and a Deployment's status forwarded through the
same gateway endpoint, discovery forwarded (71 API resources), and a
TokenRequest as `system:node:kwok-node-0`: a real JWT for a pod bound to
that node, `forbidden: node requested token bound to a pod scheduled on
a different node` for another node's pod. That last line is the Node
authorizer seeing the kubelet's identity through the proxy.

The gateway's own paths got a node authorizer too (`nodeauth.rs`),
after upstream's `plugin/pkg/auth/authorizer/node` and the
`system:node` role with NodeRestriction's name checks folded in, since
the gateway has no admission chain. COMPATIBILITY §3 lists what a node
may do and who is not restricted (kwok's fleet identities, the
plain-HTTP harness identities).

## The seam, made exact where the apiserver looks

- **Lists at a revision.** etcd keeps every revision until compaction;
  the apiserver reads at recent ones for the continued pages of a
  paginated list, for its cache consistency check and for `Exact`
  lists. The machine has no history, but a snapshot stays readable
  while an epoch pin taken with it is held, and a pin cannot cross
  threads: a keeper thread takes one snapshot a second while the log
  moves and one at every revision a caller just learned (a paged list,
  a count-only probe), keeps each a minute (128 at most, dropped 500k
  records back under a flood), and serves kind `k` at revision `R` from
  a retained snapshot `S` when the ring shows no write to `k` between
  `S` and `R`. Anything else is etcd's exact "required revision has
  been compacted", which the apiserver turns into the `410` and
  inconsistent-continue token clients already handle. `etcdctl`: a
  count probe at R1, writes to another kind, a widget rewritten, then
  widgets at R1 and R2 show the old value, at the write's own revision
  the new one once a snapshot follows it.
- **Progress notifications after the events they cover.** etcd sends a
  progress notification for a watch only after every event at or below
  its revision. The seam answered a `ProgressRequest` at once with the
  current revision while the watch task still had events below it to
  send, and the periodic notification did the same. The apiserver's
  consistent reads from its watch cache take a progress revision as
  "the cache is fresh here", so an object whose Added event was still
  in flight went missing from the cache for as long as nothing else
  moved its kind. This was the suite's `wait for service account
  "default" ... timed out` (9 tests in the first run, 14 in the second
  under heavier load): the tracing run showed the ServiceAccount's
  Txn create reaching the seam and no GET for it ever arriving, every
  one answered from the cache. Each watch task now drains its cursor to
  the published index, sends those events, then notifies at that index.
- **Finalizers on the south door.** A delete of an object carrying
  `metadata.finalizers` marks it (deletionTimestamp, grace 0) and keeps
  it; the update clearing the last finalizer removes it. kwok's grace-0
  delete of a terminating pod with a finalizer had removed it outright,
  and a namespace the suite expected to hang on that pod was gone in six
  seconds (`OrderedNamespaceDeletion`).
- **Events expire** by age (the apiserver's `--event-ttl` default, an
  hour) on either door, once a minute, since the seam's lease TTLs lived
  in memory and the south door's Events had nothing.
- **`PodScheduled`**: a bind sets it `True` (the Binding subresource
  does upstream); a pod no node fits gets `False`/`Unschedulable` on its
  first attempt (`SchedulerPredicates` waits for it).
- **`matchFields: metadata.name`** in required node affinity, what the
  DaemonSet controller pins its pods with, is one more required term.

## The conformance suite on kwok nodes

`hack/north/e2e.sh karavel` runs the Conformance tests of the SIGs a
control plane can answer with fake nodes (sig-api-machinery, apps,
auth, scheduling, instrumentation, architecture: 203 of the 462), four
ginkgo workers, ten untainted kwok nodes, on this laptop. kwok cannot
exec, serve logs, fail a container, run a webhook's pod or carry
traffic, so many of those tests cannot pass here on any control plane;
`hack/north/e2e.sh stock` runs the same suite against the same
apiserver flags over a real etcd on the same socket with the stock
kube-scheduler, and a test counts as Karavel's failure only if it
passes stock.

| run | binary | passed | failed | only here | note |
|---|---|---|---|---|---|
| stock baseline | etcd 3.6.16, kube-scheduler | 145 | 58 | 1 (a CronJob timing test) | 80 min |
| Karavel 1 | before the fixes above, kubectl off PATH | 119 | 84 | 27 | 117 min |
| Karavel 2 | keeper, finalizers, `PodScheduled`, `matchFields`; tracing on | 105 | 98 | 40 | the progress bug, worse under load |
| Karavel 3 | plus the progress ordering | 66 | 137 | 80 | the finalizer write loop (below) |
| Karavel 4 | plus repeated deletes as no-ops | 139 | 64 | 7 | 76 min |
| **Karavel 5** | plus the `Compact` floor and the scheduler's Events | **141** | **62** | **4: preemption** | 79 min; the stock-only CronJob timing test passed here |

What the 27 of run 1 were: 9 the progress-notification bug (`wait for
service account`), 5 the harness (kubectl not on the suite's PATH:
`CustomResourcePublishOpenAPI`; the chunking test on a binary without
the keeper), 6 DaemonSet and ControllerRevision (`matchFields`), 2
`SchedulerPredicates` (`PodScheduled`), 1 `OrderedNamespaceDeletion`
(finalizers), 4 `SchedulerPreemption`. Run 2's 40 were the same
families with the progress bug hitting more tests (every `[Serial]`
test waits for the suite's namespace and its service account first).

Run 3 found a bug the fixes had introduced: the finalizer change made
a repeated delete of a terminating object a write, and kwok deletes a
terminating pod on every event it sees of it, so a pod with a finalizer
became a write loop at the gateway's full rate (266k requests, 295k
version conflicts in one run, the apiserver timing out behind it;
`conflicts=` in the gateway's statistics line is the tell). Upstream's
`BeforeDelete` makes such repeats no-ops, and so does the store now.
Run 4's seven: the chunking test waited ten minutes for a `410` that
never came, because the keeper served the first page's revision for as
long as the kind was quiet, more faithfully than etcd, which the
apiserver compacts every five minutes: `Compact` is now a floor below
which nothing is served. Two `SchedulerPredicates` tests wait for the
scheduler's `FailedScheduling` Event, not the condition: the scheduler
now records `Scheduled` and `FailedScheduling` Events as upstream's
does (`--sched-events=false` for a measurement that does not want one
Event per bind).

Run 5's 62 failures are the stock baseline's 58 and the four
`SchedulerPreemption` tests. Every test that passes on the stock control
plane with these nodes passes on Karavel.

Preemption stays out, as COMPATIBILITY §1 says: pods with priority
classes schedule normally and nothing is evicted; the four
`SchedulerPreemption` tests fail here by design.

**2026-11-11: preemption is in, and those four pass.** The scheduler
now places pods by priority, preempts, counts resources beyond CPU,
memory and pods (the tests fill their nodes with an extended resource,
which the scheduler had not been looking at: every node always had
room), and marks a preempted pod with the `DisruptionTarget` condition.
`hack/north/e2e.sh karavel 'Conformance && sig-scheduling'`: 11 of 11
(7 of 11 the same morning, before extended resources were counted; the
four that failed were the four `SchedulerPreemption` tests). The whole
203-test run has not been repeated since; on the numbers above it
would leave the stock baseline's 58, which need real kubelets.

## Latency

A write-to-watch probe (`etcdctl watch` timestamped per event against
timestamped puts) shows the seam and a real etcd on the same unix
socket within a few milliseconds of each other, both near 45 ms, which
is the probe's own cost (an `etcdctl` process and a `date` per event).
The controller manager's "read version is not as new as written
version" requeue messages, an informer-lag symptom, appeared 462 times
against Karavel and 84 against stock in the first pair of runs, when
the progress bug was live and builds overlapped the Karavel run; 37
times in run 5.

## Still open

- `--watch-cache=false`: the previous value on an update event is the
  current value, which only a filtered watch straight from storage
  reads.
- Lease TTL deadlines are not persisted; Events expire by age instead,
  which is the same thing for the only user.
- Preemption, as COMPATIBILITY §1 says.
- One Event per bind now rides the pod-creation path; the Phase 0
  pods/s figures predate it (`--sched-events=false` reproduces them).
- The opaque kind, like every kind, is listed by a table scan with a
  prefix filter; the keeper serves paged lists from one snapshot but
  each page is a scan. An ordered index is the fix when a tenant's
  custom resources are counted in millions.
- The node authorizer on the gateway does not cover the plain-HTTP
  harness identities or kwok's fleet identities.
- sig-node, sig-storage and sig-network conformance need real kubelets:
  Phase 3.
- `RangeStream` (etcd 3.6) is not implemented; the apiserver falls back
  to paged `Range`.
