<p align="center">
  <img src="docs/assets/logo.svg" alt="Karavel" width="160">
</p>

<h1 align="center">Karavel</h1>

<p align="center">
  A Kubernetes control plane built to run a million nodes.
</p>

---

Karavel keeps the Kubernetes API and replaces what sits under it. The
store, the watch log, the scheduler and the node lifecycle controller run
together in one Rust process. Nodes connect to that process directly.
The stock `kube-apiserver` and `kube-controller-manager` run unmodified on
top of it for everything else. Existing manifests, `kubectl`, controllers
and unmodified kubelets work against it.

It was built to answer the [k8s-1M](https://bchess.github.io/k8s-1m/)
problem: run a working Kubernetes cluster with one million nodes. That
write-up pushed upstream Kubernetes to 1M fake nodes and recorded where
it broke: Lease writes, watch fan-out in the apiserver's cache and Go
garbage collector, scheduling throughput and fsync. Karavel moves each of
those off the general-purpose path.

> **Status: research prototype.** It runs the Kubernetes conformance
> tests that fake nodes can answer, replicates its store with Raft, and
> has been measured to 100,000 nodes. It has not yet been run at 1M
> nodes, across several machines, or with real containers.
> [What is left](docs/TODO.md).

## Results so far

Measured at 100,000 nodes and 100,000 pods on one 32-vCPU cloud machine,
with a fleet of [kwok](https://kwok.sigs.k8s.io/) fake nodes on two other
hosts and every write synced to disk:

|  | Karavel | Stock Kubernetes, same machines |
|---|---|---|
| 100k nodes Ready | 18–20 s | 71 s with etcd fsync **off**; with fsync on, 50k nodes had not registered after 22 min |
| Pods scheduled and Running | 15.6–16.4k pods/s | 156 pods/s |
| Control-plane CPU | 2.8 cores | 25.5 cores in `kube-apiserver` alone |
| Lease renewals | every Lease renewed, 0.42 cores | 4M renewals rate-limited |

The goal at 1M is 17k pods/s. The 8% shortfall was traced to two
bottlenecks, both fixed, but the fix has not been measured on the cloud
machine yet. The whole cloud programme cost about $13. Full write-up:
[`docs/RESULTS.md`](docs/RESULTS.md). The registration and CPU figures
were re-confirmed on 2026-12-02 (`docs/RESULTS.md`, last section).

The same three numbers, at 100,000 nodes on one 32-vCPU machine:

```mermaid
xychart-beta
    title "Time to 100,000 nodes Ready (seconds, lower is better)"
    x-axis ["Karavel", "Stock Kubernetes"]
    y-axis "Seconds" 0 --> 80
    bar [20, 71]
```

```mermaid
xychart-beta
    title "Pods scheduled and Running (pods/s, higher is better)"
    x-axis ["Karavel", "k8s-1M", "Stock Kubernetes"]
    y-axis "Pods per second" 0 --> 17000
    bar [16000, 14000, 156]
```

```mermaid
xychart-beta
    title "Control-plane CPU at 100k nodes (peak cores, lower is better)"
    x-axis ["Karavel", "Stock Kubernetes"]
    y-axis "Peak cores" 0 --> 28
    bar [2.8, 25.5]
```

```mermaid
xychart-beta
    title "Scheduling efficiency (pods/s per core, higher is better)"
    x-axis ["Karavel", "Stock Kubernetes", "k8s-1M"]
    y-axis "Pods/s per core" 0 --> 6000
    bar [5714, 6, 1.6]
```

The k8s-1M bars are [bchess's original run](https://bchess.github.io/k8s-1m/):
about the same pod rate as Karavel, but from 8,670 scheduler cores (289
replicas: 256 schedulers and 29 relays) at 1M nodes, before counting its
five apiservers and etcd. Per core, Karavel schedules ~5,700 pods/s
against stock's ~6 and k8s-1M's ~1.6.
Karavel and stock are measured at 100k nodes, k8s-1M at 1M, where its
sharding overhead is highest.

Also measured:

- **Conformance.** Of the 203 Kubernetes conformance tests in the SIGs
  that fake nodes can answer, Karavel passes every one that a stock
  control plane passes with the same nodes
  ([`docs/phase1/`](docs/phase1/)).
- **Controller path.** A ReplicaSet controller running beside the
  engine, with the engine's memory mapped in, produced 20,000 pods in 2 s.
  Through `kube-controller-manager` and the apiserver the same pods take
  27 s ([`docs/phase1b/`](docs/phase1b/)).
- **Replication.** The store runs as a Raft cluster. Reads are
  linearizable on every replica, checked over 42,662 operations under
  partitions, kills, pauses and a slow disk. Replicas compare checksums of
  their whole state while running, and one that differs stops itself
  ([`docs/phase2/`](docs/phase2/)).

## How it works

```
   kubectl, controllers, CRDs              kubelet / kwok (stock, unmodified)
              │                                          │
              ▼                                          ▼
   ┌─────────────────────┐   proxied as    ┌──────────────────────────────┐
   │ kube-apiserver      │◀── the caller ──│ karavel-gateway              │
   │ (stock, unmodified) │                 │ kubelet-facing API, served   │
   │ kube-controller-    │  etcd v3 API    │ from memory; node authorizer │
   │ manager (stock)     │──── on a ──────▶│                              │
   └─────────────────────┘  unix socket    │ ── one process ───────────── │
                                           │ store: arena + log + indexes │
                                           │ scheduler, node lifecycle    │
                                           │ Raft replication (openraft)  │
                                           └──────────────────────────────┘
```

- **One process owns the state.** Objects live in an arena in their
  Kubernetes protobuf encoding. A read is a pointer dereference. A watch
  is a cursor into the log, sending bytes that were encoded once. The
  scheduler reads live objects without deserializing them.
- **Nodes talk to the gateway, not the apiserver.** Heartbeats, pod
  status and pod watches never go through Go. Anything the gateway does
  not serve itself is forwarded to the apiserver as the calling node, so
  a node needs only the gateway's address.
- **The apiserver is stock.** It stores into Karavel through the etcd v3
  API, the same seam k3s uses. Admission, RBAC, CRDs, aggregation and
  validation are upstream's own code. No Kubernetes component is forked.
- **The scheduler is built in.** It implements upstream's filters and
  scores over a columnar node index: resources, node affinity, taints,
  topology spread, pod (anti-)affinity, host ports, priority and
  preemption. Pods with volumes can be handed to a stock
  `kube-scheduler` ([`COMPATIBILITY.md`](docs/COMPATIBILITY.md) §2).

Design, open questions and rejected alternatives:
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).
Everything Karavel leaves out, limits or does differently:
[`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md).

## Quick start

Linux x86-64. You need the Rust toolchain (pinned in `rust-toolchain.toml`,
installed by `rustup`), `protoc`, `clang` with `libclang` for RocksDB
(set `LIBCLANG_PATH` if bindgen cannot find it), `curl`, `jq` and `bc`. Go 1.26
is needed only for `sdk/` and the test helpers.

```sh
hack/fetch-tools.sh                      # pinned stock binaries into target/tools:
                                         # kube-apiserver, kube-controller-manager,
                                         # kubectl, kubelet, kwok, etcd
cargo build --release

# The whole path in five seconds: 20 kwok nodes and a 50-replica Deployment
# through kubectl, scheduled, Running, scaled down and garbage-collected.
hack/north/smoke.sh

# Or start a control plane with 2 kwok processes and use it yourself:
hack/north/control-plane.sh start target/north-run 2
export KUBECONFIG=$PWD/target/north-run/apiserver/kubeconfig-admin
target/tools/kubectl get --raw /readyz
hack/north/control-plane.sh stop target/north-run
```

The gateway listens on `:6443` for nodes and the apiserver on `:6444`.
[`hack/north/README.md`](hack/north/README.md) covers durable storage,
replicas, the conformance run and the stock baseline.

Other entry points:

| | |
|---|---|
| `hack/north/e2e.sh karavel` / `stock` | Kubernetes conformance against Karavel, and against stock on the same nodes |
| `hack/repl/` | Raft cluster tests: leader kills, linearizability under faults, membership changes, divergence ([README](hack/repl/README.md)) |
| `karavel-bench perf` | upstream `scheduler_perf` workloads, from upstream's own files |
| `karavel-bench cluster` | the k8s-1M shape against the gateway alone, in-process or against a remote kwok fleet |
| `hack/cloud/` | runbook for the 100k-node cloud runs |

## Repository

```
crates/karavel-core        the engine: arena, log, indexes, scheduler, liveness
crates/karavel-gateway     the kubelet-facing API, the etcd seam, the authenticating proxy
crates/karavel-repl        Raft replication (openraft over TCP, log in RocksDB)
crates/karavel-k8s-proto   prost types from the vendored Kubernetes protos
crates/karavel-bench       the binary: gateway, benchmarks, soak, determinism checks
crates/karavel-rdma        placeholder for an RDMA transport (empty; replication uses TCP)
sdk/                       Go SDK for controllers that run beside the engine
hack/                      run scripts, test harnesses, fake CRI, cloud runbook
docs/                      architecture, compatibility, results, per-phase write-ups
```

## Documents

- [`docs/RESULTS.md`](docs/RESULTS.md): the 100k-node results, the
  stock comparison, and what the 1M run still needs
- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md): the design and why
- [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md): differences from
  Kubernetes, performance stances first
- [`docs/TODO.md`](docs/TODO.md): the work list towards a drop-in
  replacement
- [`docs/HISTORY.md`](docs/HISTORY.md): how it got here, phase by phase

## License

Apache License 2.0. See [`LICENSE`](LICENSE). Files vendored from other
projects keep their own licenses: [`THIRD_PARTY.md`](THIRD_PARTY.md).

The name is the caravel, the small fast ship of the age of exploration,
in keeping with Kubernetes' nautical names.
