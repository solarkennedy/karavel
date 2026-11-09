# Phase 1: the north door

Date: 2026-11-08. Code: `crates/karavel-gateway/src/etcd.rs` (the seam),
`store.rs` ("The north door's seam" block, the opaque kind),
`lifecycle.rs` (not-ready taints), `karavel-bench gateway --etcd-socket`,
`hack/north/control-plane.sh`, `hack/north/smoke.sh`,
`hack/vendor-etcd-protos.sh`. Tools: `kube-apiserver`,
`kube-controller-manager`, `kubectl` v1.37.1, kwok v0.8.0, all stock.

## What the north door is

ARCHITECTURE.md §3 planned `karavel-api`: a Go process on
`k8s.io/apiserver` with a custom `storage.Interface` over the arena. What
was built is one step more conservative and a great deal smaller: the
gateway serves the **etcd v3 gRPC API on a unix socket** from its store,
and the **stock `kube-apiserver` binary** is pointed at it with
`--etcd-servers=unix://etcd.sock`. The north door is kube-apiserver itself.

Why this seam and not `storage.Interface`:

- The custom-storage route means wiring every built-in resource's REST
  storage by hand (what `cmd/kube-apiserver` does for ~60 kinds) against
  a `k8s.io/kubernetes` import, before any compatibility can be tested.
  The etcd seam needs no Go: the whole semantic surface (server-side
  apply, admission, conversion, discovery, RBAC, aggregation) comes with
  the binary, and `kube-controller-manager` and `kubectl` are exercised on
  day one, which §11 calls the phase's real compatibility test.
- It is the same seam k3s runs in production (kine), so the contract the
  apiserver expects of it is known and stable: `Range`, `Txn` with a
  compare on one key's `mod_revision`, `Watch` from a revision with
  `prev_kv`, progress notifications, `Lease` for TTLs, `Status`.
- §13 rejected "an embedded KV behind an etcd-shaped seam" because every
  read through the apiserver re-serializes and the node path would run
  through the Go apiserver. Neither applies here: nodes still talk to the
  gateway, and the apiserver is off the scale path by design (§2). What
  the seam costs is paid only by the hundreds of north-door clients.

The arena format makes it nearly free: objects are stored as the
Kubernetes protobuf message, which is exactly what the apiserver writes
inside its `runtime.Unknown` envelope. The seam strips the envelope on
the way in and puts it back on the way out; the bytes in the arena are
the apiserver's own, and the scheduler, the lifecycle controller and the
gateway's kubelet API read them as they read anything else.

## What is mapped

| etcd key | store kind | notes |
|---|---|---|
| `/registry/pods/<ns>/<name>` | Pod | scheduled by the in-process scheduler, served to kwok and kubelet |
| `/registry/minions/<name>` | Node | the apiserver's historical path |
| `/registry/leases/<ns>/<name>` | Lease | soft state; converted to and from the store's JSON representation; own revision space |
| `/registry/events/`, `namespaces/`, `services/specs/`, `configmaps/`, `secrets/`, `serviceaccounts/`, `runtimeclasses/`, `csidrivers/`, `csinodes/`, `podcertificaterequests/`, `resourceslices/` | the gateway's kinds | |
| everything else (`deployments`, `replicasets`, RBAC, `endpointslices`, CRDs, `compact_rev_key`…) | **opaque**: bytes keyed by the etcd key, never decoded, not served by the gateway's API | a new kind code with a no-op partial decoder |

Revisions are the applier's log index, the same number the gateway
returns as `resourceVersion`, so a pod written by the apiserver and
bound by the scheduler is one object with one version history seen from
both doors. The apiserver's create/update/delete transactions become the
applier's own conditional `Put`/`Delete`, so the compare and the write
are atomic in the one place that orders writes.

## What the smoke test shows

`hack/north/smoke.sh 20 50` on the laptop (8 threads, performance mode),
everything on one box: the gateway with the seam, kube-apiserver on
:6444, kube-controller-manager with its default controller set minus
node lifecycle and taint eviction (the gateway does those), two kwok
processes against the gateway on :6443, in-memory store.

| step | time from start |
|---|---|
| control plane up (gateway, apiserver `/readyz` ok, controller manager) | 9.6 s |
| 20 Nodes created with `kubectl apply` through the apiserver | +1.6 s |
| all 20 Ready (kwok heartbeats and status through the gateway; the not-ready taint removed by the gateway's lifecycle controller) | +0.4 s |
| Deployment of 50 replicas applied; ReplicaSet and 50 pods by the controller manager; 50 pods scheduled by Karavel and reported Running by kwok | +0.9 s |
| `kubectl scale --replicas=5`: 45 pods gone | +1.7 s |
| `kubectl delete deployment`: ReplicaSet and the last 5 pods gone through the garbage collector's owner references | +0.8 s |

(The last run of the day; the first passing run took 26 s for the delete
because of item 7 below, and 2 minutes for the scale-down because of
item 2.)

Also verified the same day: a durable run (`DATA=`) stopped and restarted
with namespace, ConfigMap, Deployment, ReplicaSet, pods and a ClusterRole
present; everything was back with the same uids, the store replaying 89
operations from its log in 0.6 s and the apiserver coming up on them.
`etcdctl` against the socket works for `get`, `--prefix`, `endpoint
status` and interactive `watch` with progress requests.

## What was found on the way

Each of these was a real incompatibility between the apiserver's
expectations of etcd and the store's stance, fixed in the order found:

1. **An update without `prev_kv` is rejected** by the apiserver's watcher
   ("etcd event received with PrevKv=nil"), and it then resumes from the
   same revision forever. The store's ring does not keep the previous
   version's slot, so the seam sends the current value as the previous
   one. The apiserver reads the previous value only for deletes and for
   watches with a filter it could not push down, and the watch cache
   opens neither; `--watch-cache=false` would notice (COMPATIBILITY §3).
2. **A delete needs the previous object.** The store's Deleted event
   carries the last state only while its arena slot is intact, which at
   the apiserver's pace it often is not (the event then carries the key
   alone). For the gateway's kinds the seam re-encodes the metadata the
   store kept; for opaque kinds it remembers the last value per key for a
   minute after the delete. Without this, a deleted pod stayed in the
   apiserver's cache until the next relist (one of fifty lingered for
   minutes in the first scale-down).
3. **The store overwrote the apiserver's uid on create**, so the
   apiserver's own identity Lease failed its uid precondition on every
   renewal. A supplied uid or creationTimestamp is now kept.
4. **The `not-ready` taint.** The TaintNodesByCondition admission plugin
   puts `node.kubernetes.io/not-ready:NoSchedule` on every new Node, and
   upstream's node lifecycle controller removes it at the first
   `Ready=True`. Nothing created through the apiserver would schedule
   until the gateway's lifecycle controller learned to do the same
   (event-driven from a node watch; `Ready=False` adds the taints back).
5. **The apiserver's preflight dials `unix://<host>`** with the URL's
   host part, so the socket path must be relative and the apiserver
   started in the run directory (as k3s does); and it refuses a loopback
   `--advertise-address`, so the first host address is advertised.
6. **Progress notifications per watch.** etcd answers a progress request
   with one broadcast carrying one revision; here Leases have their own
   revision space, so the seam answers with one notification per watch
   in that watch's space. Each kind's cache sees a consistent clock.
7. **The current-revision probe is a Get on the bare prefix.** The
   apiserver asks for a resource's current revision with a single-key
   Get on `/registry/leases` (no trailing slash, no range end), which is
   not an object key; answered in the log's revision space it made the
   Lease cache wait for a revision it could never reach (`Too large
   resource version`, every minute from the storage statistics
   collector). The seam now answers any key in the revision space of the
   kind the key is about.

## Still open
- Lists at an older revision (`WithRev`) are served at the current one;
  a continued page may therefore see objects changed since the first
  page. The apiserver's watch cache serves most lists itself.
- The opaque kind is listed by a scan of all opaque objects with a key
  prefix filter; fine for the hundreds of control-plane objects it holds
  today, not for a tenant's million custom resources.
- etcd lease TTLs (Events) are a best-effort sweep in the seam's memory,
  lost on restart.
- `version` and `create_revision` are approximations (1/2 and "same as
  mod_revision for creates"); the apiserver reads only the latter, and
  only to tell an add from an update.
- Kubelet's TokenRequest and the other north-door calls the gateway
  answers with placeholders (COMPATIBILITY §3) can now be proxied to the
  apiserver; not done yet.
