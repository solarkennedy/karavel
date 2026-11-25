# Phase 0: the stock Kubernetes comparison harness

Date: 2026-10-25. Code: `hack/stock/control-plane.sh`,
`hack/stock/driver` (Go, client-go), `hack/stock/kwok-local.sh`,
`karavel-bench certs`, `karavel-bench gateway --scheduler`.

## Why a separate driver

The cluster harness (`karavel-bench cluster`) creates nodes and pods inside the
gateway's process and reads its counters. That measures the gateway, not
a cluster, and it cannot run against stock Kubernetes at all. The
comparison needs one driver that treats both control planes as a black
box behind `https://host:6443`: `hack/stock/driver` is that, with
client-go, protobuf on the wire as kubelet and kwok use it, the k8s-1M
node and pod templates (from the [k8s-1M write-up](https://bchess.github.io/k8s-1m/)),
and every latency measured from the outside through watches: create →
Ready for nodes, create → bound (`spec.nodeName` set) and create →
Running for pods, plus which Leases were renewed within a window.

The stock side is the pinned release (v1.37.1, etcd 3.6.16, fetched by
`hack/fetch-tools.sh`): etcd, kube-apiserver, kube-scheduler and
kube-controller-manager started by `control-plane.sh` with a dev CA from
`karavel-bench certs`, `AlwaysAllow` authorization, only the
node-lifecycle and garbage-collector controllers, and the knobs listed
at the top of the script with their upstream defaults and k8s-1M's
choices. Both sides serve the same kwok processes from the same
kubeconfig layout, so `hack/cloud/kwok-fleet.sh` runs the fleet for
either.

| knob | stock (here) | Karavel |
|---|---|---|
| durability | etcd, fsync (k8s-1M used mem_etcd) | RocksDB log, fsync per batch |
| scheduler | kube-scheduler, `percentageOfNodesToScore: 5`, QPS 5000 (upstream default 50 would be the benchmark) | in-process, binds through the log |
| node lifecycle | kube-controller-manager, grace 50 s | `karavel-gateway::lifecycle`, grace 50 s |
| apiserver inflight limits | 3000 / 1000 (upstream 400 / 200; k8s-1M raised them, value unpublished) | n/a |
| admission | NamespaceLifecycle, DefaultTolerationSeconds, TaintNodesByCondition | the store's defaulting (`defaults::pod`) |

## Smoke on the laptop (200 nodes, one kwok process, 200 pods)

Not a performance result: 200 nodes on a laptop with the kwok process on
the same cores. It shows the two pipelines run the same driver end to
end and what each step costs at trivial scale (performance mode, same
binaries, same run).

| | stock v1.37.1 | Karavel gateway |
|---|---|---|
| node create → Ready p50 / p99 (ms) | 607 / 712 | 138 / 211 |
| Leases renewed in a 15 s window | 200 / 200 | 200 / 200 |
| pod create → bound p50 / p99 (ms) | 167 / 236 | 16 / 18 |
| pod create → Running p50 / p99 (ms) | 367 / 593 | 51 / 73 |
| all 200 pods Running after (s) | 0.76 | 0.12 |

At 2000 nodes in two kwok processes, 2000 pods, same laptop and mode
(the kwok processes now cost more than either control plane; "pods
Running/s" is kwok's reporting rate, which is why the gateway's figure
is exactly the batch):

| | stock v1.37.1 | Karavel gateway |
|---|---|---|
| all nodes Ready after (s) | 6.57 | 1.43 |
| node create → Ready p50 / p99 (ms) | 3280 / 5120 | 584 / 949 |
| Leases renewed in a 30 s window | 2000 / 2000 | 2000 / 2000 |
| pod create → bound p50 / p99 (ms) | 2043 / 4313 | 26 / 40 |
| pod create → Running p50 / p99 (ms) | 2478 / 5174 | 355 / 480 |
| all 2000 pods Running after (s) | 6.0 | 0.88 |
| pods Running/s over the run | 332 | 2275 |

The stock scheduler's 2 s to bind at 2000 pods on a laptop is the
default-scheduler at QPS 5000 with `percentageOfNodesToScore: 5`,
sharing four cores with kwok, the apiserver and etcd; it is not the
number k8s-1M got from 8,670 cores, and the server box is where the
comparison means something.

## What the driver found

Pods created by the driver were bound but never reported Running by
kwok. client-go's protobuf marshalling writes every scalar field, so a
pod the driver never set a phase on arrived with `status.phase: ""`,
the store's defaulting filled only absent fields, and kwok's `pod-ready`
stage, which matches `phase In [Pending]`, never fired. Nothing in the
earlier tests had created pods over protobuf and then read them from a
JSON client. Two changes (`defaults::or_default`, `proto::to_json`):
a Go zero value counts as unset for defaulting, and empty strings are
dropped when a protobuf-stored object is rendered as JSON, which is what
the apiserver's `omitempty` marshalling shows. Numeric zeros and `false`
are kept: protobuf cannot tell a pointer field set to zero
(`tolerationSeconds: 0`, `priority: 0`, both meaningful) from a plain
field never set, so a JSON reader may see `hostNetwork: false` where the
apiserver shows nothing. Recorded in COMPATIBILITY §3.

## Next

- The server-box run with both sides (`hack/cloud/README.md`).
- The driver does not read server-side rates; the stock apiserver's
  `/metrics` (`apiserver_request_total{resource="leases",verb="PUT"}`)
  and the gateway's `lease_writes` are read by hand.
- The soak's checks (overcommit, orphan, stale Lease) against the stock
  side, to compare placement and lifecycle behaviour, not only speed.
