# Karavel against k8s-1M: where it ended up

Date: 2026-11-08. This is the closing write-up of Phase 0: what was
built, what was measured, how far up the k8s-1M climb it got, and what
the 1M run itself would still need. The pass criteria are the ones
pinned in `ARCHITECTURE.md` §6 ("What the k8s-1M run has to show") on
2026-10-24, before any cloud run. Every number below is from a run whose
raw output is in the repo (`docs/phase0/`) or in `target/gcp/results/`
on the laptop; the cloud runbook (`hack/cloud/README.md`) has the
per-session detail.

## Summary

- **The 1M run did not happen.** The core box it needs (c4d-highmem-192)
  is gated by GCP's per-family CPU quota, which a new paid account would
  not raise past 36 C4D vCPUs (all-regions 64) over two weeks of
  requests. The largest stage run is **100,000 nodes and 100,000 pods**
  on a 32-vCPU core with a two-host kwok fleet.
- **At 100k, Karavel passes two of the three measurable criteria and
  misses the third by 4–8%**: 100k nodes Ready in 18–20 s, every Lease
  renewed at the expected rate, 15.6–16.4k pods/s against the 17k bar.
  The miss was traced (profiles on the core) to a false-sharing bug in
  prost-reflect and to the harness's single encoding thread, both fixed;
  the fixes have not been measured on the cloud.
- **Stock Kubernetes on the same box, same fleet, same knobs**: with
  etcd fsync on, 50k nodes never finished registering (19.5k Ready at
  the 22-minute timeout). With fsync off, as k8s-1M ran it, 100k nodes
  went Ready in 71 s and the pods landed at **156/s** with kube-apiserver
  at 25.5 cores and four million rate-limited Lease renewals. Karavel
  did the same work at 2.8 cores.
- The whole cloud programme cost about **$13**.

## The pass table, scored at 100k nodes

Core: c4d-standard-32 (EPYC 9B45, 32 vCPU, 122 GiB), Hyperdisk Balanced
data disk (fdatasync p50 1.2 ms, p99 2.6 ms at 4k). Fleet: two spot
n2-standard-16 hosts, 32 kwok v0.8.0 processes, GOMAXPROCS 4, 40 s Leases.
Durability on (one synced RocksDB write per applied batch). Harness
in-process on the core (`karavel-bench cluster --external --tls
--scheduler --data-dir`). The row figures are from the collected patched
run (2026-11-03 07:05 UTC, revision 38ed02a built on the laptop); the
two other patched runs that session gave 16.3k and 16.4k pods/s, and the
full table of the thirteen runs is in the runbook.

| criterion | pass at 1M | at 100k | result |
|---|---|---|---|
| nodes registered and Ready | 1M, all renewing | 100k Ready after 18–20 s; node create→Ready p99 19.5 s (the fleet's start-up is inside it) | yes |
| Lease renewals sustained | 100k/s on one box | 9,822/s measured of 9,804/s expected; gateway 42 µs CPU per request, 0.42 cores | yes, at a tenth of the rate; 100k/s extrapolates to ~4.2 cores |
| pods created, scheduled, Running | 1M at ≥ 17k pods/s end to end | 15.6k/s (16.5k/s perf-sampler average, p50 17.2k in 1 s buckets); 100k pods all Running 0.75 s after the last create | **no**, 8% short; see below |
| placement | no overcommit, spread holds | checked by the soak's invariants at 2000 nodes, every check for six hours; not re-checked at 100k | yes at soak scale |
| control-plane cores | ≤ 192 | harness peak 2.8 cores, whole box 3.1 | yes |
| behaviour after a core restart mid-run | nodes stay Ready, no pod rescheduled, kwok reconnects | 11 restarts over six hours on the NAS at 2000 nodes, each recovered to the last applied index, 0 failures; `karavel-bench soak --external` for a fleet exists since 2026-11-08 and has not run on the cloud | yes at soak scale |

Measured from the outside instead, with the client-go driver against
`karavel-bench gateway` on the same box and fleet (gateway-100000,
2026-10-28, before the prost-reflect fix): nodes Ready in 9.2 s, 100,000
of 100,000 Leases renewed in the window, 16,399 pods/s, pod create→Running
p50 1.76 s and p99 2.48 s, gateway peak 7.3 cores.

### The pod rate

Three things set the pod number at 100k, found in this order:

1. **The harness's encoding thread.** `pod create (store, /s)` sat at
   17–19k on one thread and the pods/s figure tracked it one to one. From
   43858ef the harness encodes on `--create-threads` threads (default 4).
2. **prost-reflect false sharing.** Runs landed in one of two modes,
   10.7k or 16k pods/s, the slow one always first after a reboot. Perf on
   the core put the difference in the dynamic JSON↔protobuf conversion of
   kwok's pod status PATCH: `Kind::new` clones the descriptor pool's `Arc`
   on every field lookup and the counters shared a cache line with the
   pool's lookup tables, so 24 gateway workers across the box's two L3
   domains invalidated the line every field. `vendor/prost-reflect`
   (0.16.5, `#[repr(align(128))]` on `DescriptorPoolInner`) made cold and
   warm runs identical at 16.3k.
3. **The `Arc` clones themselves.** Pinning the whole harness to one L3
   domain still beat the patched build (293 against 420 µs of gateway CPU
   per pod). 938e3b0 gives each thread its own `DescriptorPool`, so no
   counter crosses a domain.

Items 1 and 3 landed on 2026-11-03, after the last fleet, and are the
"unmeasured on the cloud" rows in the runbook. On the laptop they were
run under load on 2026-11-08 (below).

## The climb

Every stage: fresh data directory, same knobs on both sides
(`hack/cloud/stage.sh`), fleet on its own hosts.

| date | core | fleet | stage | nodes Ready | Lease renewals | pods Running/s | notes |
|---|---|---|---|---|---|---|---|
| 10-27 | c4d-standard-8 | 1 × c4d-standard-4, 4 procs | karavel-5000 | 7.7 s | all | 3,225 | shakedown, ~$1 |
| | | | gateway-5000 | 1.9 s | all | 3,648 | |
| | | | stock-5000 | 5.1 s | all | 862 | |
| 10-28 | c4d-standard-16 | 3 × n2-standard-16, 48 procs | karavel-50000 | 17.4 s | 4,742/s of 4,902 | 18,079 | all criteria pass |
| | | | gateway-50000 | 3.6 s | 50,000 / 50,000 | 18,611 | all criteria pass |
| | | | stock-50000 | 19,532 of 50,000 at 22 min | | not reached | etcd fsync on; every etcd call timing out |
| 10-28 | c4d-standard-32 | 2 × n2-standard-16, 32 procs | karavel-100000 ×3 | 17.8–18.1 s | 9,894/s of 9,804 | 10,328 / 10,413 / 15,411 | the two-mode variance |
| | | | gateway-100000 | 9.2 s | 100,000 / 100,000 | 16,399 | |
| | | | stock-100000 | 71 s | 100,000 / 100,000 | 156 | `ETCD_FSYNC=false`, all 32 cores |
| 11-02 | c4d-standard-32 | same | karavel-100000 ×13 | 17.9–19.5 s | 9,822/s of 9,804 | 10.6–10.9k (unpatched, cold) / 14.7–16.4k (warm) / 16.3–16.4k (patched) | the fix, ~$5 |

Where the fleet's cost stands: 9.4 kwok cores on average at 100k nodes
(peak 12.8), so 1M nodes needs ~95 kwok cores on average and ~130 at
peak, inside the 7 × 32 the runbook's shape provisions. k8s-1M used the
same 7 × 32.

## The stock side, read carefully

The stock stage runs the pinned release (v1.37.1, etcd 3.6.16) with the
knobs in `hack/stock/control-plane.sh`: inflight limits raised to
3000/1000, `percentageOfNodesToScore: 5`, scheduler QPS 5000, only the
node-lifecycle and GC controllers. The deliverable was where it stops on
the same box, not a tuned stock cluster:

- **On the fsyncing disk, stock stops before 50k nodes.** kube-apiserver
  created nodes at 310/s and every etcd client call timed out while etcd
  itself sat at 0.2 cores: the Hyperdisk's fdatasync p99.9 of 6–43 ms is
  what etcd's WAL sees on every commit. Karavel on the same disk fsyncs
  once per applied batch, so its write rate is bounded by batches, not
  writes (`synced_write_avg` 1.4–1.7 ms, 12.7k frames for the whole 100k
  stage).
- **With fsync off, as k8s-1M ran it, 100k is where the apiserver
  saturates one box.** kube-apiserver peaked at 25.5 of 32 cores and
  13.4 GiB; the fleet's Lease PUTs saw 4.07M 429s against 2.94M
  successes; etcd logged "apply request took too long" throughout; the
  scheduler bound pods at 156/s with p50 create→bound of 311 s. k8s-1M's
  five apiservers and mem_etcd is the configuration that gets past this.
- The stock numbers before 2026-10-28 21:40 UTC were invalid (the stock
  control plane inherited the fleet's `GOMAXPROCS=4`) and are not in
  the table above except the 5000-node shakedown, where it did not bind.

## What Phase 0 settled before the cloud

Each is a dated document in `docs/phase0/`:

| measurement | result | doc |
|---|---|---|
| scheduler on upstream `scheduler_perf` workloads, verbatim YAML | 50–300× upstream's thresholds; 160k pods/s on SchedulingBasic at 5000 nodes, 8 laptop threads | `sched` |
| scheduler at 1M nodes, k8s-1M shape, upstream's 5% sampling rule | 1,236 pods/s on 8 laptop threads, 5.9 ms p50 per attempt: 50k node visits per pod, memory-bandwidth bound | `sched` |
| state machine, single applier | Put of a 10 KB pod with index maintenance 3.1 µs at 100k objects, 5.7 µs at 400k; 100k updates/s with flat RSS over ten minutes at 1M pods | `state`, `gateway-state` |
| heartbeats | 117k Lease renewals/s on 3.5 laptop cores through the gateway; routed holder-only delivery (fan-out 8.3 → 1.3 events per renewal, then 1) | `kwok`, `lease-routing` |
| stock kubelet v1.37.1 and stock kwok v0.8.0 unmodified against the gateway | both run pods; 19-step kubelet protocol check passes over mTLS | `kubelet`, `kwok` |
| determinism across replicas | two replicas, one log, different batching: 2M operations, zero divergences; a third rebuilt from snapshot + log at every comparison, zero | `determinism`, `durability` |
| durability | etcd's guarantee (fsync before ack, recovery to the last acknowledged write) on RocksDB with group commit | `durability` |
| soak | six hours on the Synology with stock kubelet and 2000 kwok nodes, 50 pods/s churn, restart every 30 min: 71 checks, 0 failures | `soak` |
| stock comparison harness | client-go driver, both control planes as black boxes behind :6443 | `stock-comparison` |

## What the 1M run would still need

In order of how likely each is to be the thing that fails:

1. **Quota.** 192 + 224 C4D vCPUs (or 192 C4D plus 224 N2 for the fleet)
   in one region. The account's history is in the runbook: automatic
   denials for "account too new", one CLI request per day, partial
   grants. Someone with an established account runs `gcp.sh climb` as
   written; the shape, prices and disk settings were verified by the
   smaller sessions.
2. **Scheduler threads.** At 1M nodes upstream's sampling rule makes
   every attempt visit 50,000 nodes. On the core, filter+score cost
   60 µs per attempt at 50k nodes (2,500 visits) and 110 µs at 100k
   (5,000 visits), about 22 ns per visit, so expect 1.1 ms per attempt
   at 1M and more once the 60 MB table leaves cache (the laptop measured
   120–370 ns per visit). `SCHED_THREADS=8`, the stage default, would
   then bind 2–7k pods/s. The 1M stage needs 32–64 scheduler threads,
   and §12's per-partition sampling question becomes the lever if memory
   bandwidth caps that.
3. **The gateway's conversion path.** 420 µs of gateway CPU per pod at
   100k is the dynamic JSON↔protobuf conversion of kwok's status PATCH
   (kwok speaks JSON). At 17k pods/s that is 7 cores, fine on 192; a
   static converter for Pod and Node (COMPATIBILITY §3) is the next 10×
   if it matters. *2026-11-15:* built (`k8s_static`). Per pod object on
   the laptop, JSON → protobuf 85 → 8 µs and protobuf → JSON text
   67 → 19.5 µs (node: 34 → 2.6 and 34 → 10 µs); a patch still parses
   and rebuilds a `serde_json::Value`, so the whole path is 2× rather
   than 10×: gateway CPU per pod in the laptop cluster run below was
   573–592 µs against 1,196–1,212 µs for the same build without it on
   the same day (and 719 µs on 2026-11-08). Not measured on the cloud.
4. **Memory.** The harness held 5.7 GiB at 100k nodes + 100k pods, so
   ~60 GiB at 1M, against a 512 GiB arena setting and 1.5 TB on the box.
   The index is sized by `--capacity` (2 × (nodes + pods)); whether the
   label-set and name tables fit at 2M objects is the one thing the
   climb's 250k step was meant to show first.
5. **The single applier.** 33k node creates/s and 17–19k pod creates/s
   per harness thread at 100k; node creation at 1M takes ~30 s of the
   one-hour phase budget. The 1M-pod state machine ran flat on the NAS.
6. **The restart criterion** has a fleet-capable harness now
   (`karavel-bench soak --external`, `stage.sh soak`) but has only run
   with local kwok.

## Laptop check of the two post-fleet changes (2026-11-08)

Not a cloud measurement, but the first time 43858ef and 938e3b0 ran under
load: `karavel-bench cluster --nodes 20000 --procs 4 --tls --scheduler
--data-dir`, laptop in performance mode (8 threads, one L3), kwok on the
same cores, once with `--create-threads 1` and once with `4`.

| | 1 create thread | 4 create threads |
|---|---|---|
| pod create (store, /s) | 13,847 | 37,023 |
| nodes Ready after (s) | 14.2 | 18.3 |
| Lease renewals | 1,963/s of 1,961 | 1,962/s of 1,961 |
| gateway CPU µs per request (heartbeat window) | 142 | 138 |
| pods Running/s over run | 1,745 | 2,041 |
| gateway / kwok CPU µs per pod | 852 / 2,211 | 719 / 1,902 |
| filter+score µs per attempt | 75.8 | 74.5 |

The create path is 2.7× faster with four threads and the applier's
ordering is unchanged (0 conflicts, every check the harness makes
passes). Pods Running/s on the laptop is kwok's reporting rate (four kwok
processes at ~2 ms of CPU per pod on the same eight threads), so neither
change can show in that row here; the cloud core is where it would.
The per-thread descriptor pool cannot show on one L3 domain either; the
µs-per-request and µs-per-pod columns say only that it costs nothing.
Raw output: the laptop run logs from 2026-11-08 (not committed).

## The RDMA thesis, revisited

The README's second sentence (the thesis is kept in `HISTORY.md` since the README was rewritten), "RDMA is what makes the monolith's high
availability nearly free", did not survive Phase 0's durability decision.
With etcd's guarantee kept (fsync on a quorum before the ack), a quorum
commit waits ~1.2 ms on the disk whichever way the log crosses the wire,
so RDMA replication would take a ~2.2 ms commit to ~1.2 ms and change
nothing on the k8s-1M path, where the limits turned out to be watch
fan-out, conversion cost and the scheduler's node visits. The same holds
for node traffic: the
costs there are architectural (per-watcher ring scans, relist storms,
1M TLS connections), and apply-time routing over TCP removes them.
Replication, when it is built, goes over TCP first behind the `Transport`
trait; `crates/karavel-rdma` is an empty placeholder. The monolith half
of the thesis is what the numbers above are about.

## Afterwards

Phase 1 started the same day the climb was closed and finished the next:
the north door is the stock kube-apiserver over an etcd-shaped seam in
the gateway, the gateway fronts it for the nodes, and the Kubernetes
conformance suite passes on kwok nodes wherever a stock control plane
passes it, preemption excepted (`phase1/north-door-2026-11-08.md`,
`phase1/conformance-2026-11-09.md`). The scheduler now records one Event
per bind, which the pods/s figures above predate
(`--sched-events=false` reproduces them).

## 2026-12-02 re-run (on-demand fleet, rev 369a8ee)

A cheaper re-run on the quota this account has today. Same
`c4d-standard-32` core, but the kwok fleet on two `n2-standard-16`
**on-demand** hosts (the project's preemptible quota is 0), via a new
`KWOK_SPOT=0` switch in `gcp.sh`. `PROCS=32`, 900 s/phase, durability on.

It re-confirmed the Phase 0 headline on the registration and CPU axes:

| | 2026-12-02 | Phase 0 (2026-10/11) |
|---|---|---|
| 100k nodes Ready (cluster harness) | 19.3 s | 18–20 s |
| 100k nodes Ready (gateway, client-go driver) | 9.1 s | 9.2 s |
| Lease renewals | 9,922/s of 9,804, gateway 0.40 cores | 9,822/s, 0.42 cores |
| control-plane peak cores | 3.3 | 2.8 |
| stock 100k nodes Ready | 74.8 s | 71 s |
| stock kube-apiserver peak cores | 25.3 | 25.5 |
| stock pods | 182/s | 156/s |

The pod-throughput axis is **not** representative in this re-run: two
on-demand hosts cap kwok's Running-status reporting, so the fleet never
left ~7 of its 32 cores and Karavel sustained only ~1,550 pods/s (and
committed ~50k of 100k binds before the phase window closed) against
stock's 182/s. Both are bottlenecked by the small fleet, Karavel still
~8× stock on identical hardware; the representative pod rate remains
Phase 0's 15.6k/s on the seven-host fleet. Node registration on the same
fleet was unaffected (19.3 s), which is why the registration and CPU
numbers above stand.

## Reproducing

- Laptop or any Linux box: `cargo build --release -p karavel-bench`
  (`clang`/`libclang` for RocksDB, `protoc`), `hack/fetch-tools.sh`, then
  `target/release/karavel-bench cluster --nodes 20000 --procs 4 --tls
  --scheduler --kwok-bin target/tools/kwok --data-dir target/d`.
- The cloud: `hack/cloud/README.md`, from `gcp.sh up` to `gcp.sh down`.
- Stock side alone: `hack/stock/control-plane.sh` and
  `target/tools/stock-driver`, as `stage.sh stock` runs them.
