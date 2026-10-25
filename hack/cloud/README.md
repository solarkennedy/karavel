# The server-box run

The k8s-1M shape (ARCHITECTURE.md §6 "What the k8s-1M run has to show"),
on one core box plus a kwok fleet, with the harness that already runs on
the laptop and the NAS. Nothing here is specific to a cloud: it needs
Linux hosts reachable by ssh with passwordless sudo-free execution, and
the binaries built for their glibc.

Status 2026-10-25: the pieces (external kwok mode, the fleet script, the
cross-build) are tested with the laptop as the core box and the Synology
as the one kwok host: 2000 nodes in two kwok processes on the NAS went
Ready against the laptop's gateway over the LAN, renewed at the expected
rate (194/s measured, 196 expected), and 2000 pods were scheduled
in-process and reported Running by the remote kwok. The provisioning
commands below are written from the k8s-1M write-up and the GCP docs and
have **not been run**; the first real run will correct them.

## Shape

| | k8s-1M | here |
|---|---|---|
| control plane | 5 × c4d-highmem-192 apiservers + etcd hosts | 1 × c4d-highmem-192 (or the largest available), `karavel-bench kwok --external --scheduler --data-dir` |
| kwok | 7 hosts × 32 cores, GOMAXPROCS 4 per process | 7 × c4d-standard-32 (spot), 32 processes per host (224 groups), GOMAXPROCS 4 |
| nodes / pods | 1M / 1M, 32 pods per node capacity | same, `--nodes 1000000 --pods-per-node 32` |
| lease | 40 s, renewed every 10 s | same |
| durability | mem_etcd (none) | fsync per batch (`--data-dir`, `--fsync true`) |

kwok CPU is the cost item: ~1.6 ms per request on the NAS's Ryzen, so
100k renewals/s plus pod status is 150–300 cores of kwok. The fleet size
is set by that, not by the control plane.

## Steps

1. **Build for the hosts' glibc.** `cargo zigbuild --release -p
   karavel-bench --target x86_64-unknown-linux-gnu.2.36` (or whatever
   `ldd --version` says on the image; Ubuntu 24.04 is 2.39 and the plain
   build works). `hack/fetch-tools.sh` for kwok.
2. **Provision** (GCP, untested):
   ```
   gcloud compute instances create core --machine-type c4d-highmem-192 \
     --zone us-central1-a --image-family ubuntu-2404-lts-amd64 --image-project ubuntu-os-cloud \
     --boot-disk-size 200GB --boot-disk-type hyperdisk-balanced
   for i in 0 1 2 3 4 5 6; do
     gcloud compute instances create kwok-$i --machine-type c4d-standard-32 \
       --zone us-central1-a --provisioning-model SPOT \
       --image-family ubuntu-2404-lts-amd64 --image-project ubuntu-os-cloud
   done
   ```
   The core box needs port 6443 open to the kwok hosts (same VPC: default
   allow-internal). Note the core box's internal IP.
3. **Core box:** copy `karavel-bench` and start the harness in external
   mode. It creates the nodes, writes `run/kubeconfig-<g>` for each group,
   then waits for every node to report Ready:
   ```
   ./karavel-bench kwok --external --tls --scheduler \
     --nodes 1000000 --procs 224 --pods-per-node 32 \
     --listen 0.0.0.0:6443 --advertise <core-internal-ip>:6443 \
     --workers 32 --sched-threads 8 \
     --data-dir /data/karavel --fsync true \
     --heartbeat-secs 300 --timeout-secs 3600 --run-dir run
   ```
   `--procs` is the number of kwok processes in the whole fleet; the
   harness only mints that many identities.
4. **Fleet** (from the laptop, or the core box):
   ```
   GOMAXPROCS=4 hack/cloud/kwok-fleet.sh start run 224 kwok-0 kwok-1 ... kwok-6
   ```
   Host *h* runs the groups `g ≡ h (mod 7)`. `kwok-fleet.sh cpu <hosts>`
   reads kwok CPU seconds per host (the harness cannot see them).
5. **Read the result.** The harness prints, as today: node Ready latency,
   the heartbeat window (lease renewals/s against the expected rate,
   gateway µs per request, cores), pod creation → Running latency and
   throughput, scheduler stats, log stats. Against the pass table:

   | criterion | from |
   |---|---|
   | 1M nodes Ready, all renewing | `all N nodes Ready after`, `lease renewals/s` ≈ expected |
   | 100k renewals/s on one box | the heartbeat window, with `gateway cores (window)` |
   | 1M pods Running at ≥ 17k pods/s | the pod section's rate and p50/p99 to Running |
   | placement | `karavel-bench soak`'s checks, or `kubectl` against the gateway |
   | ≤ 192 control-plane cores | `gateway cores (window)` plus the scheduler threads |
   | core restart mid-run | `karavel-bench soak --external` (to do: the soak does not have the external mode yet) |

6. **Tear down.** `kwok-fleet.sh stop <hosts>`, then `gcloud compute
   instances delete ...`. Spot kwok hosts can be reclaimed mid-run; the
   harness tolerates kwok dying (nodes go Unknown, see
   `docs/phase0/soak`), the measurement does not.

## The comparison run

Stock Kubernetes with the same knobs, on the same boxes, is the other
half of the deliverable: `hack/stock/control-plane.sh start <run-dir>
<core-ip> <procs>` brings up etcd, kube-apiserver, kube-scheduler and
kube-controller-manager from the pinned release on the core box, the
same `kwok-fleet.sh` runs the fleet against it, and `hack/stock/driver`
(client-go) drives the k8s-1M shape against either side and measures
from the outside (`docs/phase0/stock-comparison-2026-10-25.md`). For the
Karavel side of that run use `karavel-bench gateway --scheduler
--client kwok-0,...,admin` rather than the kwok harness, so both are
measured by the same driver. k8s-1M's own numbers (14k pods/s on 5
apiservers and ~8,700 scheduler cores) stand beside both.

## Cost

Order of $20/h on demand, ~$7/h with spot kwok hosts (memory note,
2026-10-24): a run with setup is tens of dollars. The operator provisions.
