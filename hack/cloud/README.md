# The server-box run

The k8s-1M shape (ARCHITECTURE.md §6 "What the k8s-1M run has to show"),
on one core box plus a kwok fleet, with the harness that already runs on
the laptop and the NAS, and the stock comparison on the same boxes.
`hack/cloud/gcp.sh` takes it from an empty GCP project to results and
back to nothing billing; `hack/cloud/stage.sh` (one stage, run on the
core box) and `hack/cloud/kwok-fleet.sh` (the fleet) need only Linux
hosts reachable by ssh, so they also run off GCP.

Status 2026-11-08: the lifecycle and every stage kind have run on GCP up
to 100,000 nodes (the dated sections below; `docs/RESULTS.md` has the
scored result); the 1M shape has not, for want of quota. What was checked
before the first cloud session:

- The pieces (external kwok mode, the fleet script, the plain release
  build) were tested with the laptop as the core box and the Synology as
  the one kwok host: 2000 nodes in two kwok processes on the NAS went
  Ready against the laptop's gateway over the LAN, renewed at the
  expected rate (194/s measured, 196 expected), and 2000 pods were
  scheduled in-process and reported Running by the remote kwok.
- `stage.sh` ran all three stage kinds (`karavel`, `gateway`, `stock`)
  end to end on the laptop at 300 nodes, with a stand-in `ssh` that runs
  the "remote" command locally: fleet start, samplers, driver, log
  collection, stop. `gcp.sh up / status / up` after a simulated spot
  reclaim `/ cost / down`, the bundle, and the summaries ran against a
  stand-in `gcloud` that records its arguments. `bash -n` and
  `shellcheck -S warning` are clean on all three scripts.
- gcloud flags, the image family, C4D shapes, disks, zones, prices and
  quota names were checked against the GCP docs on 2026-10-25 (list
  under "Unverified" for what the docs did not settle).

The largest kwok end-to-end run so far is 50k nodes on the laptop. Take
the climb in stages.

## Shape

| | k8s-1M | here |
|---|---|---|
| control plane | 5 × c4d-highmem-192 apiservers + etcd hosts | 1 × c4d-highmem-192 (or the largest available), `karavel-bench cluster --external --scheduler --data-dir` |
| kwok | 7 hosts × 32 cores, GOMAXPROCS 4 per process | 7 × c4d-standard-32 (spot), 32 processes per host (224 groups), GOMAXPROCS 4 |
| nodes / pods | 1M / 1M, 32 pods per node capacity | same, `--nodes 1000000 --pods-per-node 32` |
| lease | 40 s, renewed every 10 s | same |
| durability | mem_etcd (none) | fsync per batch (`--data-dir`, `--fsync true`) |

kwok CPU is the cost item: ~1.6 ms per request on the NAS's Ryzen, so
100k renewals/s plus pod status is 150–300 cores of kwok. The fleet size
is set by that, not by the control plane.

What gcp.sh creates (all labelled `purpose=karavel-bench`, zone
`us-central1-a` unless `ZONE=`):

| instance | type | vCPU / memory | model | disks |
|---|---|---|---|---|
| `karavel-core` | c4d-highmem-192 | 192 / 1,512 GB | on demand (it holds the durable log) | 100 GB hyperdisk-balanced boot; 300 GB hyperdisk-balanced data at `/data`, 20k IOPS, 600 MiB/s |
| `karavel-kwok-0..6` | c4d-standard-32 | 32 / 124 GB | spot, termination action DELETE | 50 GB hyperdisk-balanced boot |

Ubuntu 24.04 (`ubuntu-2404-lts-amd64` from `ubuntu-os-cloud`, glibc 2.39,
the same as the laptop, so the plain `cargo build --release` binary runs;
setup checks and stops if the image's glibc is older). C4D takes only
Hyperdisk (no Persistent Disk) and only gVNIC, both set explicitly. The
default VPC's `default-allow-internal` (10.128.0.0/9, all ports) carries
6443 from the kwok hosts; if a project lacks it or `default-allow-ssh`,
`up` creates `karavel-allow-internal` / `karavel-allow-ssh` (from
`SSH_SOURCE`, default 0.0.0.0/0) and `down` deletes them.

## Before the first run (once per account)

1. **Account and billing.** A free-trial account cannot request quota
   increases: upgrade it to a paid billing account first (the trial
   credit still applies).
2. **Project and gcloud.** Install the gcloud CLI, then
   ```
   gcloud auth login
   gcloud projects create <id>        # or use an existing one; link billing in the console
   gcloud config set project <id>
   ```
   `gcp.sh up` enables the Compute Engine API itself
   (`gcloud services enable compute.googleapis.com`).
3. **Quotas.** A new project's defaults will not fit 192 + 224 C4D vCPUs.
   `hack/cloud/gcp.sh quota` prints the rows that gate the run from the
   Cloud Quotas API (the only place the per-family quota shows) and
   `hack/cloud/gcp.sh quota-request` files the increases from the CLI
   (`gcloud beta quotas preferences create`; the beta component installs
   itself on first use). What a fresh paid account had on 2026-10-26 and
   what was requested:

   | quota id (compute.googleapis.com) | dimensions | default | need | requested |
   |---|---|---|---|---|
   | `CPUS-ALL-REGIONS-per-project` | global | 12 | 416 | 448 |
   | `CPUS-per-project-region` | region=us-central1 | 200 | 416 | 448 |
   | `CPUS-PER-VM-FAMILY-per-project-region` | region=us-central1, vm_family=C4D | 24 | 416 | 448 |
   | `PREEMPTIBLE-CPUS-per-project-region` | region=us-central1 | 0 | 224 | 256 (once a region has it, Spot VMs draw from it and only from it) |
   | `IN-USE-ADDRESSES-per-project-region` | region=us-central1 | 8 | 8 | not needed |
   | `HDB-TOTAL-GB-per-project-region` | region=us-central1 | 500 | 750 (300 data + 100 core boot + 7 × 50; C4D boot disks are Hyperdisk) | 800 |

   The Hyperdisk IOPS and throughput quotas report no regional row on
   this account; the first `up` will show whether the 20k IOPS / 600
   MiB/s data disk needs one. Watch for grants with
   `gcloud beta quotas preferences list`; increases on a new account can
   take a day or get a support follow-up, so file them before the
   session, not during it.
4. **Local tools.** `cargo`, `go` (to build `stock-driver`), `ssh`,
   `ssh-keygen`, `strip`. Nothing else: the stock binaries are fetched on
   the core box by `hack/fetch-tools.sh` (`TOOLS_FROM=local` uploads the
   laptop's `target/tools` instead).

## Cost

us-central1 list prices, USD per hour, fetched 2026-10-25 (spot prices
move up to daily; check the pricing page before a long session):

| item | on demand | spot |
|---|---|---|
| c4d-highmem-192 (core) | 11.95 | 5.06 |
| c4d-standard-32 (one kwok host) | 1.51 | 0.64 |
| 7 kwok hosts | 10.58 | 4.48 |
| core data disk (300 GB, 20k IOPS, 600 MiB/s) + boot disks | ~0.23 | |
| external IPv4 | 0.005 each | 0.0025 each |
| **this shape (core on demand, kwok spot)** | | **~$16.7/h** |
| everything on demand | ~$22.8/h | |
| everything spot (`CORE_SPOT=1`, not recommended: a reclaim takes the log) | | ~$9.8/h |

The core box is the cost, not the fleet (the earlier "~$7/h with spot
kwok" note was wrong). A session of setup, disk check and the three-stage
climb on both sides is a few hours: budget **$50–100**, and run `down`
the moment it is over; nothing is worth leaving up overnight.
`gcp.sh cost` gives a rough running figure from a local ledger of
creates and deletes; the billing console is the truth.

## Steps

All from the laptop, in the repo:

```
hack/cloud/gcp.sh up            # core + 7 spot kwok hosts, ssh key target/gcp/id_ed25519, waits for ssh
hack/cloud/gcp.sh setup         # build, ship, limits, /data, fetch the stock release on the core; prints glibc/nproc/memory/nofile
hack/cloud/gcp.sh disk-check    # fdatasync latency of /data (fio at 4k/64k/1m + dd); saved to target/gcp/disk-check.txt
hack/cloud/gcp.sh run-karavel 100000
hack/cloud/gcp.sh run-driver 100000     # gateway-100000 then stock-100000
...                                     # the climb below
hack/cloud/gcp.sh down          # asks, deletes, verifies nothing is left
```

- **up** is idempotent: it creates only what is missing (a reclaimed
  spot host), starts a stopped core, and rewrites `target/gcp/ssh_config`
  (aliases `core`, `kwok-0..6` → external IPs). Instances get the key
  through `ssh-keys` metadata and `enable-oslogin=FALSE`, so plain
  `ssh -F target/gcp/ssh_config core` works; `gcp.sh ssh core` is that.
  A spot capacity error can create some kwok hosts and not others: run
  `up` again, or another zone (`ZONE=`, C4D is in us-central1-a/b/c/f,
  us-east1/4/5, us-west1/3/4, europe-west1/2/3/4 and more).
- **setup** copies the repo layout `stage.sh` expects to `~/karavel` on
  the core (karavel-bench with debug info stripped but symbols kept,
  stock-driver, the scripts, the kwok stages: ~60 MB; skipped when
  unchanged), raises `nofile` to 1048576 on every host
  (`/etc/security/limits.d/90-karavel.conf`, applies to new ssh
  sessions) plus `vm.max_map_count` and the listen backlog, formats and
  mounts the data disk at `/data`, and gives the core an ssh key and
  `~/.ssh/config` for the kwok hosts' internal addresses: the fleet is
  started from the core, so kwok (87 MB per host) crosses the VPC, not
  the laptop's uplink. Run it again after `up` recreated a host.
- **disk-check** before any stage: Karavel fsyncs once per applier batch
  and etcd once per commit, so the fdatasync latency at 4k–1m bounds
  both sides' write rate. Put the number in the write-up next to the
  stage results. If it is poor (≫ 1 ms), `DATA_DISK=lssd
  CORE_TYPE=c4d-highmem-192-lssd` puts `/data` on the first of the
  machine type's local Titanium SSDs (lost when the VM stops; fine for a
  benchmark, say so in the write-up; set `PRICE_CORE` for `cost`, the
  -lssd price was not looked up).
- **run-\*** start `stage.sh` on the core under `nohup setsid` and follow
  it; Ctrl-C or a sleeping laptop stops the following, not the stage.
  `gcp.sh wait <stage>` reattaches, and the stage is collected into
  `target/gcp/results/<stage>/` with a `summary.md` when it ends.
  `WAIT=0` only starts it. One stage at a time (a lock on the core).

### The stages

Each stage starts from an empty `/data`, runs all 224 kwok processes over
the 7 hosts, and leaves `~/results/<stage>` on the core:

| command | what runs on the core | measured by |
|---|---|---|
| `run-karavel <n>` | `karavel-bench cluster --external --tls --scheduler --data-dir /data/karavel --fsync true`, nodes and pods created in-process | the harness (its usual output: Ready latency, heartbeat window, pods to Running, scheduler, log stats) |
| `run-gateway <n>` | `karavel-bench gateway --scheduler`, kubeconfigs for kwok-0..223 and admin | `stock-driver` on the core (client-go, protobuf, watches) |
| `run-stock <n>` | `hack/stock/control-plane.sh`: etcd 3.6.16 (fsync, 8 GiB quota, `/data/etcd`), kube-apiserver, kube-scheduler, kube-controller-manager v1.37.1 | the same `stock-driver` |
| `run-driver <n>` | `run-gateway` then `run-stock` | |
| `run-soak <n>` | `karavel-bench soak --external`: nodes created in-process, pods churned at `SOAK_CHURN`/s with `SOAK_RESIDENT` resident, the gateway stopped, recovered from the log and restarted every `SOAK_RESTART_SECS` for `SOAK_SECS`, the soak's invariants (placement, stuck pods, replica rebuilt from the log, conflicts) checked every `SOAK_CHECK_SECS` | the soak's own pass/fail (its exit code and `pass` line); the fleet renewing across every restart is the k8s-1M restart row |

Knobs are identical for every kind and recorded in each stage's
`meta.txt`: `PROCS` 224, `GOMAXPROCS` 4, `LEASE_SECONDS` 40,
`PODS_PER_NODE` 32, `PODS` = nodes, `WORKERS` 32, `SCHED_THREADS` 8,
`HEARTBEAT_SECS` 60, `TIMEOUT_SECS` 3600 per phase, `DRIVER_CONCURRENCY`
256, `DRIVER_QPS` 20000, plus control-plane.sh's KNOBS for the stock
side; set any of them in the environment of `gcp.sh run-*` and they are
passed through. The driver runs on the core box for both sides, so it
costs both the same. Karavel's store is sized for the stage
(`--capacity` 2 × (nodes + pods), `--arena-gib 512`,
`--snapshot-log-mib 1024`): at 1M nodes + 1M pods the default index size
(1Mi objects, 2Mi slots) is too small for the ~2M objects and ~2M label
sets, and the 64 GiB default arena may be.

Every stage also records `samples.tsv` every 15 s (RSS and CPU of
karavel-bench / etcd / kube-* / stock-driver, whole-box CPU, free memory;
stock: etcd db size, stored nodes/pods, Lease PUTs from `/metrics`),
`kwok-cpu.log` every 30 s (CPU seconds and process count per kwok host:
the fleet's cores, which the harness cannot see), the tail of every kwok
log, `dmesg` OOM lines, and for stock the four component logs, the end
`/metrics`, `etcdctl endpoint status` and which processes were still up.
A watchdog (`2 × TIMEOUT_SECS + HEARTBEAT_SECS + 30 min`) kills a driver
stuck on a wedged apiserver. At the end everything is stopped (`KEEP=1`
leaves it up for poking with the admin kubeconfig).

### The climb

`hack/cloud/gcp.sh climb` runs, for each of `CLIMB` (default `100000
250000 1000000`): `karavel-<n>`, `gateway-<n>`, `stock-<n>`, collecting
each. It stops if a Karavel stage fails or times out (read that summary
before spending on the next size), and skips the stock stages after the
first stock failure (`STOCK_ALWAYS=1` runs them anyway). Running the
stages by hand is the same thing with a look in between, which is the
better first session:

1. **100k.** Shakes out the cloud setup at a size the laptop nearly
   reached. Expected: everything passes on both sides; compare Ready
   latency, the lease window and pods/s. kwok cores tell whether 7 hosts
   are enough for 1M (×10).
2. **250k.** First size nobody has run here. Watch the core's
   `samples.tsv` (RSS growth, cores) and the stock side's etcd size.
3. **1M.** The run the pass table is about.

**The stock side at 1M.** One kube-apiserver and one real etcd with the
8 GiB quota, on one box, is expected to stop somewhere between 100k and
1M (k8s-1M needed five apiservers and replaced etcd with mem_etcd).
Do not tune it to survive: the deliverable is where it stops, with the
same knobs as the Karavel side. The stock stage's summary shows the
driver phase that did not finish, the peak etcd size against the quota,
stored objects, which components were still running, notable log lines
(`database space exceeded`, `apply request took too long`, OOM), and the
full logs are in `logs/`. If the core box has to be rebooted after a
stock stage, `up` starts it again and `setup` remounts `/data`.

### Reading a stage against the pass table

`summary.md` starts with the measurable rows. From the full output:

| criterion | from |
|---|---|
| 1M nodes Ready, all renewing | harness: `nodes Ready after (s)`, `lease writes/s measured` ≈ `expected`; driver: `leases renewed in 60s window` N / N |
| 100k renewals/s on one box | harness heartbeat window: `lease writes/s measured` at 1M, with `gateway / kwok cores (window)`; stock: `Lease PUT 2xx peak` in the summary |
| 1M pods Running at ≥ 17k pods/s | harness: `pods Running/s over run`, `pod create→Running` p50/p99; driver: the same rows, measured from outside |
| placement | `karavel-bench soak`'s checks, or `kubectl` with the admin kubeconfig (`KEEP=1`) |
| ≤ 192 control-plane cores | `gateway / kwok cores (window)` plus the scheduler threads; `karavel-bench peak cores` in the summary (whole process) |
| core restart mid-run | `run-soak <n>`: the soak's `pass` line and `checks / restarts`; added 2026-11-08, run on the laptop with a stand-in `ssh` only |

Also read: the kwok fleet section (avg/peak kwok cores; a host whose
process count dropped or that went UNREACHABLE spoils the stage), and
the log line (`synced_write_avg`) next to the disk check.

## Spot reclaim

Spot kwok hosts can be reclaimed at any time; with termination action
DELETE they disappear with their disks. `gcp.sh status` lists any
missing host and the preemption operations, and `run-*` refuses to start
with fewer than 7 hosts (`ALLOW_PARTIAL=1` overrides). The harness and
both control planes tolerate kwok dying (its nodes go Unknown after the
grace period, see `docs/phase0/soak`), the measurement does not: a stage
during which a host vanished (UNREACHABLE in `kwok-cpu.log`, a process
count that fell) is void. `up`, `setup`, rerun that stage.

## Tear down

```
hack/cloud/gcp.sh down          # or down --yes
```

Deletes every instance labelled `purpose=karavel-bench` in any zone with
all its disks, the `karavel-allow-*` firewall rules and a network it
created, then verifies: no `karavel-*` instances, no `karavel-*` disks,
and prints any unattached disk, reserved address or snapshot left in the
project (none are created by the script, but they bill). It exits
non-zero if anything of ours is left. Then check the billing console's
report for the day; ephemeral external IPs go with their instances.

## Off GCP

`stage.sh` needs only the `~/karavel` layout `gcp.sh setup` builds (or a
checkout with `target/release/karavel-bench` and `target/tools`), a
`hack/cloud/kwok-hosts` file naming the kwok hosts as ssh knows them,
and a writable `DATA`. For a glibc older than the build machine's, build
with `cargo zigbuild --release -p karavel-bench --target
x86_64-unknown-linux-gnu.<glibc>` (as `hack/nas-soak.sh` does). The fleet
alone: `GOMAXPROCS=4 hack/cloud/kwok-fleet.sh start <run-dir> 224
<hosts...>` (host *h* runs groups `g ≡ h (mod H)`), `stop <hosts>`, `cpu
<hosts>` (`<hostname> <kwok CPU seconds> <kwok processes>`).

## Verified on 2026-10-27 (shakedown, 12 vCPUs)

Before any quota increase was granted, the whole lifecycle ran on what a
new account allows: a c4d-standard-8 core (on demand, 300 GB Hyperdisk at
20k IOPS / 600 MiB/s) and one spot c4d-standard-4 kwok host in
us-central1-a, PROCS=4, 5,000 nodes and pods, all three stage kinds, then
`down`. About $1 all in. What it settled:

- `up`, `setup`, `disk-check`, `run-karavel`, `run-driver`, `wait`,
  `collect`, `cost` and `down` work as written; the `instances create`
  flag combination, the Hyperdisk provisioned IOPS/throughput, the
  metadata ssh key with passwordless sudo, the `/dev/disk/by-id/google-karavel-data`
  name and the fio fdatasync field are all as the docs said.
- Hyperdisk Balanced fdatasync on that core: p50 1.2 ms, p99 2.6 ms at
  4k (`target/gcp/disk-check.txt`): about 800 synced batches/s.
- **c4d-highmem-8 was out of stock in all four us-central1 zones** while
  c4d-standard-4/8 created at once; the -highmem shapes are the ones to
  watch for stockouts (the script tries one zone; set `ZONE=`).
- The two bugs found: `stage.sh` still called the renamed `kwok`
  subcommand (now `cluster`), and `ldd | head -1` under `pipefail`
  killed `setup` intermittently with SIGPIPE.
- 5,000 nodes on an 8-vCPU core, for scale: nodes Ready in 7.7 s
  (Karavel), 1.9 s (gateway + stock driver), 5.1 s (stock); pods Running
  at 3,225/s, 3,648/s and 862/s. Below the fleet's and the core's
  capacity on every side; it says nothing about 1M.

Small-fleet overrides used: `CORE_TYPE=c4d-standard-8 KWOK_TYPE=c4d-standard-4
KWOK_HOSTS=1 PROCS=4 ARENA_GIB=8 WORKERS=6 SCHED_THREADS=2 TIMEOUT_SECS=900`.

### 64 vCPUs, 50,000 nodes (2026-10-28)

Once the all-regions quota reached 64 (the C4D family row stayed at 24):
a c4d-standard-16 core and three spot **n2-standard-16** kwok hosts (the
kwok hosts need no C4D; N2 draws from the regional quota, and it boots
from pd-balanced, which `up` now picks by family), PROCS=48, with
`ARENA_GIB=16 WORKERS=12 SCHED_THREADS=4 TIMEOUT_SECS=1200`. About $3.

| stage | nodes Ready | lease renewals | pods Running/s |
|---|---|---|---|
| karavel-50000 | 17.4 s | 4,742/s of 4,902 expected | 18,079 |
| gateway-50000 (stock driver) | 3.6 s | 50,000 / 50,000 | 18,611 |
| stock-50000 | 19,532 of 50,000 Ready at the 22 min timeout | | not reached |

Stock on the same box and the same fsyncing Hyperdisk: the driver
created nodes at 310/s, kube-apiserver sat at 4.2 cores with 98
notable log lines, all etcd client calls timing out ("context deadline
exceeded", "retrying of unary invoker failed") while etcd itself used
0.2 cores and 770 MB. The disk's fdatasync p99.9 of 6–43 ms is what
etcd's WAL sees; k8s-1M ran etcd in memory. `ETCD_FSYNC=false` is the
knob for that comparison and has not been run yet. The gateway peaked at
1.9 cores and 991 MiB; the in-process harness at 0.7 cores and 3.1 GiB.

Two more script bugs from this run: `run-driver` chained the stock stage
before the gateway stage had released its lock (`stage.sh` now waits up
to 120 s for it), and the kwok-host boot disk type.

### 64 vCPUs, 100,000 nodes (2026-10-28, later)

The C4D row reached 36, so: c4d-standard-32 core (stocked out in zones a
and b that day, found in c) and two spot n2-standard-16 kwok hosts,
PROCS=32, `ARENA_GIB=32 WORKERS=24 SCHED_THREADS=6 TIMEOUT_SECS=1800`.
About $4.

| stage | nodes Ready | lease renewals | pods Running/s |
|---|---|---|---|
| karavel-100000 (three runs) | 17.8 / 17.9 / 18.1 s | 9,894 / 9,877 / 9,843 of 9,804 | 10,328 / 10,413 / 15,411 |
| gateway-100000 (stock driver) | 9.2 s | 100,000 / 100,000 | 16,399 |
| stock-100000, `ETCD_FSYNC=false` | 71 s | 100,000 / 100,000 | 156 (all after 640 s) |

- **The stock numbers from before this run were invalid**: `stage.sh`
  exports `GOMAXPROCS=4` for the kwok fleet and the stock control plane
  inherited it, so kube-apiserver and kube-scheduler ran on 4 cores
  (both peaked at 4.1–4.2). `control-plane.sh` now unsets it. With all
  32 cores, kube-apiserver peaked at 25.5 cores and 13.4 GiB, the
  scheduler at 8 cores; the kwok fleet's Lease PUTs saw 4.07M errors
  (429s) against 2.94M successes, and etcd logged "apply request took
  too long" throughout. That is the stock side at 100k on 32 cores with
  the knobs in `hack/stock/control-plane.sh`; the fsync-on run from
  earlier in the day timed out at 19.5k/50k Ready and is not
  comparable to anything.
- **Karavel's pod rate is the open question.** Three runs on the same
  fleet gave 10.3k, 10.4k and 15.4k pods/s against the 17k bar, with
  pod creation itself (`pod create (store, /s)`: 10.5k / 10.5k /
  16.0k) tracking it one to one and gateway CPU per pod at 1,379 /
  1,379 / 463 µs. The scheduler's filter+score stayed at ~110 µs per
  attempt (60 µs at 50k) and the bind round trip at 10–12 ms, so it is
  not the scheduler; something per pod varied between runs. The box
  never passed 10.5 cores of 32. Needs a profile:
  `hack/cloud/perf-stage.sh` (shipped with the bundle) is armed on the
  core before `run-karavel` and records the pod phase; the one attempt
  this day fired on the previous stage's directory and got nothing
  (fixed: it now waits for a stage started after it was armed).
- `wait` read the previous run's `done` file and reported the old
  summary while the new stage was starting; `start_stage` now removes
  the old results directory first.

### 64 vCPUs, 100,000 nodes: the pod-rate variance, found (2026-11-02)

Same fleet (c4d-standard-32, this day only in stock in us-central1-f;
two spot n2-standard-16), same knobs. Quotas unchanged: all-regions 64,
C4D 36; the 192 and 64 requests were denied, 128 and 48 hit the CLI's
daily cap. Thirteen Karavel 100k runs, about $5.

**Two modes, not noise.** Every run lands in one of two states: ~10.7k
pods/s with the box at 9–9.5 cores and ~280 CPU-seconds, or 14.7–16.4k
pods/s at 3 cores and ~105 CPU-seconds. The first stage after a reboot
of the core was the slow one six times out of six; later stages were
usually fast but not always. Request mix (`gateway totals`) is identical
in both.

**What the profiles say.** `perf-stage.sh` now waits out the heartbeat
window so it samples the pod phase (the first captures were the lease
phase). The scheduler costs the same number of samples in both modes;
the whole difference is in the 24 gateway workers, in the pod status
PATCH kwok sends once per pod, and inside that in prost-reflect's
dynamic JSON↔protobuf conversion: `FieldDescriptor::kind`, `is_map`,
`has`, `get_field_by_json_name` are 3–5× the samples, `malloc` is 1.0×
(so the same number of conversions, each slower), and `perf annotate`
puts the time on compares right after loads: cache misses. Cause, in
prost-reflect 0.16.5: `Kind::new` clones the pool's `Arc` on every
field-type lookup, and `ArcInner` puts the strong/weak counters in the
same cache line as the first lookup tables of `DescriptorPoolInner`, so
24 threads' atomic increments invalidate the line every thread reads
per field. Whether that bites depends on how the threads land across
the core's two L3 domains (EPYC 9B45: 0-7,16-23 and 8-15,24-31).

**Proof.** Pinning the harness to one L3 domain (`taskset -a -cp
0-7,16-23`) on an unpatched build: 15.8k pods/s, 293 µs gateway CPU per
pod, 81 CPU-seconds, status-PATCH samples 6× fewer than a slow run.

**Fix.** `vendor/prost-reflect` (0.16.5 via `[patch.crates-io]`) with
`#[repr(align(128))]` on `DescriptorPoolInner`, which moves the tables
off the counters' line. With it, cold and warm are the same run:

| run | pods Running/s | gateway CPU µs/pod | harness CPU s | box peak cores |
|---|---|---|---|---|
| unpatched, slow mode (6 cold + 1 warm) | 10.6–10.9k | 1,270–1,330 | 271–298 | 8.8–9.6 |
| unpatched, fast mode (5 warm) | 14.7–16.4k | 421–437 | 104–110 | 2.8–3.2 |
| unpatched, pinned to one L3 | 15.8k | 293 | 81 | 2.4 |
| patched, first run after reboot | 16.4k | 429 | 106 | 2.9 |
| patched, second run | 16.3k | 426 | 109 | 3.2 |
| patched, laptop build of 38ed02a, after reboot | 15.6k | 420 | 102 | 2.8 |

The last row is a separate build of the same commit (the bundle `setup`
ships), so the fix is not an artifact of one binary. The pinned run is still better than the patched one: the `Arc` clones
themselves still bounce a line between domains. The next step there is
to stop cloning (an internal non-cloning `kind` in the vendored crate,
or generated prost types in the hot path); that also lifts the harness's
own ceiling, which is now the bar: `pod create (store, /s)` is one
thread doing the same dynamic conversion at 17–19k/s, and the 17k pass
criterion is measured against it. Below 192 cores this is now the thing
to fix; at 192 vCPUs (8+ L3 domains) the unpatched behaviour would have
been the headline.

**The harness ceiling, lifted (2026-11-03, unmeasured on the cloud).**
`karavel-bench cluster` now creates nodes and pods on `--create-threads`
threads (default 4; stage.sh passes `CREATE_THREADS`, default 4): the
4096-object batches are dealt round-robin to the threads, each of which
builds the JSON, encodes and calls `create_many` as before, so the
applier sees several batches in flight instead of one. The applier's own
ordering and fsync cadence are unchanged. From this change on, `pod
create (store, /s)` is a multi-threaded number and not comparable with
the single-thread figures above; the next 100k run says what the
gateway absorbs when the harness is not the limit.

**The `Arc` clones, stopped bouncing (2026-11-03, unmeasured on the
cloud).** `proto.rs` now keeps one `DescriptorPool` per thread
(`thread_local!`, the 870 KiB descriptor set decoded once per thread)
instead of one in a `OnceLock`. Every handle prost-reflect hands out
clones the pool's `Arc`, so with one pool the counters were written by
all 24 workers across both L3 domains; with a pool per thread each
thread's counters live on its own lines and nothing crosses a domain.
This is what the pinned run (293 µs/pod against 420–429) should become
without pinning; the next 100k run measures it, together with the
harness threads above.

**Profiling on the core, what finally worked.** The release build now
carries frame pointers (`bundle` in gcp.sh sets `-C force-frame-pointers=yes`;
put the same in your gitignored `.cargo/config.toml` to share the cache), because `perf record
--call-graph dwarf` on the shipped (debug-stripped) binary returned one
frame per sample on the 7.0 GCP kernel (`children == self` throughout).
`perf-stage.sh` arms before `run-karavel`, waits for the next stage's
pid file, for "nodes Ready", then for the heartbeat window, and writes
`/tmp/perf-{sym,comm,children,callers}.txt`. `gcp.sh ssh` does not pass
stdin, so ship helpers with `scp -F target/gcp/ssh_config`, and start
them with `setsid nohup … < /dev/null & disown` (plain `nohup … &` from
the ssh command died with the session). `setup` reships the bundle when
any shipped script changes, which overwrites a hand-installed binary:
install after `setup`. A reboot takes ~15 s to actually drop ssh; wait
for the connection to fail before waiting for it to return.

## Unverified

Checked against the docs but not by running:

- That a 7-name `instances create` with SPOT behaves per name on a
  capacity error (the script tolerates partial creation either way).
- The `NOT users:*` filter in `down`'s orphan-disk listing (the listing
  ran; nothing was there to match).
- That an org policy does not force OS Login (then metadata keys are
  ignored; use `gcloud compute ssh` or the OS Login user instead).
- The `google-local-nvme-ssd-0` name for the -lssd shapes.
- How long a quota increase takes on a new paid account: the automatic
  check denied all four CPU rows within seconds on 2026-10-26 ("account
  too new") and approved Hyperdisk; the CLI also caps quota requests per
  day (HTTP 429), and a resubmission is a `preferences update`, not a
  `create`.
- Prices for the -lssd machine types.
- Whether 512 GiB arena and 2 × (nodes + pods) index capacity are
  enough at 1M, and how the gateway's single applier and the kwok fleet
  behave past 100k: that is what the climb is for.
- The `soak` stage kind against a remote fleet: on 2026-11-08
  `karavel-bench soak --external` ran with kwok started locally by
  `hack/stock/kwok-local.sh`, and `stage.sh soak 300` ran end to end on
  the laptop with the stand-in `ssh` (fleet start, samplers, two
  restarts, four checks, pass, `summary.md`); no kwok host was remote.
- The two 2026-11-03 changes (`--create-threads`, one descriptor pool
  per thread) under load on the core; the laptop check is in
  `docs/RESULTS.md`.
