#!/usr/bin/env bash
# The server-box run on GCP, from an empty project to results and back to
# nothing billing. Runbook: hack/cloud/README.md. Everything goes through
# plain ssh with a key generated for this purpose (target/gcp/id_ed25519)
# to the instances' external IPs, written into target/gcp/ssh_config, so
# kwok-fleet.sh and stage.sh work unchanged; gcloud is used only to create,
# list and delete resources.
#
# Usage: hack/cloud/gcp.sh <command> [args]
#   up                 create the core box and the spot kwok hosts that are missing; wait for ssh
#   setup              ship the binaries, raise limits, mount the data disk, print the hosts' facts
#   disk-check         fsync latency of the core's data disk (fio, plus a dd cross-check)
#   run-karavel <n>    cluster harness, --external: Karavel measured by the harness
#   run-gateway <n>    karavel-bench gateway --scheduler, measured by stock-driver
#   run-stock <n>      stock control plane (etcd, kube-*), measured by stock-driver
#   run-soak <n>       soak harness, --external: churn, invariant checks, core restarts (SOAK_* knobs)
#   run-driver <n>     run-gateway then run-stock: the comparison, one driver for both
#   climb              each of $CLIMB (100000 250000 1000000): run-karavel, run-gateway, run-stock
#   wait <stage>       follow a running stage until it ends, then collect it
#   collect <stage>    pull a stage's results into $RESULTS/<stage> and write summary.md
#   stop-stage         stop whatever stage is running on the core
#   ssh <host> [cmd]   ssh to core or kwok-<i>
#   status             instances, missing or preempted hosts, the stage running on the core
#   quota              the quotas that gate this run (Cloud Quotas API)
#   quota-request      file increase requests for the CPU quotas that are short
#   cost               rough spend so far and the hourly rate
#   down [--yes]       delete everything this script created and verify nothing is left
#
# Config (env): PROJECT (gcloud config's project), ZONE (us-central1-a),
#   PREFIX (karavel: instances are $PREFIX-core, $PREFIX-kwok-<i>),
#   KWOK_HOSTS (7), CORE_TYPE (c4d-highmem-192), KWOK_TYPE (c4d-standard-32),
#   CORE_SPOT (0: the core holds the durable log, keep it on demand),
#   IMAGE_FAMILY (ubuntu-2404-lts-amd64), IMAGE_PROJECT (ubuntu-os-cloud),
#   CORE_BOOT_GB (100), KWOK_BOOT_GB (50), DATA_DISK (hyperdisk: a separate
#   hyperdisk-balanced volume; lssd: the first Titanium SSD of a *-lssd
#   CORE_TYPE), DATA_GB (300), DATA_IOPS (20000), DATA_MIBPS (600),
#   NETWORK (default), SSH_SOURCE (0.0.0.0/0, only if a rule has to be
#   created), GCP_USER (karavel), RESULTS (target/gcp/results), CLIMB,
#   WAIT (1: run-* follows the stage and collects it), ALLOW_PARTIAL (0),
#   TOOLS_FROM (remote: fetch-tools.sh runs on the core; local: upload
#   target/tools). Stage knobs are passed through to stage.sh (see there).
set -euo pipefail
cd "$(dirname "$0")/../.."
REPO=$(pwd)

PROJECT=${PROJECT:-$(gcloud config get-value project 2>/dev/null || true)}
ZONE=${ZONE:-us-central1-a}
REGION=${ZONE%-*}
PREFIX=${PREFIX:-karavel}
KWOK_HOSTS=${KWOK_HOSTS:-7}
CORE_TYPE=${CORE_TYPE:-c4d-highmem-192}
KWOK_TYPE=${KWOK_TYPE:-c4d-standard-32}
CORE_SPOT=${CORE_SPOT:-0}
KWOK_SPOT=${KWOK_SPOT:-1}   # 1: spot load generators (needs PREEMPTIBLE-CPUS quota); 0: on demand
IMAGE_FAMILY=${IMAGE_FAMILY:-ubuntu-2404-lts-amd64}
IMAGE_PROJECT=${IMAGE_PROJECT:-ubuntu-os-cloud}
CORE_BOOT_GB=${CORE_BOOT_GB:-100}
KWOK_BOOT_GB=${KWOK_BOOT_GB:-50}
DATA_DISK=${DATA_DISK:-hyperdisk}
DATA_GB=${DATA_GB:-300}
DATA_IOPS=${DATA_IOPS:-20000}
DATA_MIBPS=${DATA_MIBPS:-600}
NETWORK=${NETWORK:-default}
SSH_SOURCE=${SSH_SOURCE:-0.0.0.0/0}
GCP_USER=${GCP_USER:-karavel}
STATE=${STATE:-$REPO/target/gcp}
RESULTS=${RESULTS:-$STATE/results}
CLIMB=${CLIMB:-100000 250000 1000000}
WAIT=${WAIT:-1}
ALLOW_PARTIAL=${ALLOW_PARTIAL:-0}
TOOLS_FROM=${TOOLS_FROM:-remote}
LABEL=purpose=karavel-bench

# us-central1 list prices fetched 2026-10-25 (cloud.google.com pricing
# pages, USD/hour); spot prices move up to daily. Override for other
# regions or the -lssd types (not looked up).
PRICE_CORE=${PRICE_CORE:-11.954135}        # c4d-highmem-192 on demand
PRICE_CORE_SPOT=${PRICE_CORE_SPOT:-5.058137}
PRICE_KWOK=${PRICE_KWOK:-1.511927}         # c4d-standard-32 on demand
PRICE_KWOK_SPOT=${PRICE_KWOK_SPOT:-0.639613}
PRICE_HDB_GIB_H=0.000109589                # hyperdisk-balanced capacity
PRICE_HDB_IOPS_H=0.000006849               # per provisioned IOPS above 3000
PRICE_HDB_MIBPS_H=0.000054795              # per provisioned MiB/s above 140
PRICE_IP=0.005 PRICE_IP_SPOT=0.0025        # in-use external IPv4

CORE=$PREFIX-core
kwok_name() { echo "$PREFIX-kwok-$1"; }
SSHCFG=$STATE/ssh_config
KEY=$STATE/id_ed25519
LEDGER=$STATE/ledger.tsv

die() { echo "gcp.sh: $*" >&2; exit 1; }
say() { echo "== $*" >&2; }
G() { gcloud --project "$PROJECT" "$@"; }
S() { ssh -F "$SSHCFG" "$@"; }
need_project() {
  command -v gcloud >/dev/null || die "gcloud not installed (https://cloud.google.com/sdk/docs/install)"
  [ -n "$PROJECT" ] || die "no project: gcloud config set project <id>, or PROJECT=<id>"
}

# name zone status external-ip internal-ip machine-type provisioning-model, one line
# per instance, space-separated, "-" for an empty field (no external IP yet).
list_instances() {
  G compute instances list --filter="labels.${LABEL%%=*}=${LABEL#*=}" \
    --format="value(name,zone.basename(),status,networkInterfaces[0].accessConfigs[0].natIP,networkInterfaces[0].networkIP,machineType.basename(),scheduling.provisioningModel)" \
    | awk -F'\t' '{for (i = 1; i <= 7; i++) printf "%s%s", ($i == "" ? "-" : $i), (i < 7 ? " " : "\n")}'
}

ledger() { mkdir -p "$STATE"; echo -e "$*" >> "$LEDGER"; }
ledger_reconcile() { # close ledger entries for instances that are gone ($1: current names)
  [ -f "$LEDGER" ] || return 0
  local open name now
  now=$(date +%s)
  open=$(awk -F'\t' '$1=="start"{o[$2]=1} $1=="end"{delete o[$2]} END{for (n in o) print n}' "$LEDGER")
  for name in $open; do
    grep -qx "$name" <<<"$1" || ledger "end\t$name\t$now"
  done
}

write_ssh_config() { # from list_instances output on stdin
  mkdir -p "$STATE"
  {
    echo "# generated by hack/cloud/gcp.sh; do not edit"
    echo "Host core kwok-*"
    echo "  User $GCP_USER"
    echo "  IdentityFile $KEY"
    echo "  IdentitiesOnly yes"
    echo "  UserKnownHostsFile $STATE/known_hosts"
    echo "  StrictHostKeyChecking accept-new"
    echo "  ServerAliveInterval 15"
    echo "  ConnectTimeout 10"
    echo "  BatchMode yes"
    while read -r name _ status ext _; do
      [ "$status" = RUNNING ] && [ "$ext" != - ] || continue
      echo "Host ${name#"$PREFIX"-}"
      echo "  HostName $ext"
    done
  } > "$SSHCFG"
}

wait_ssh() { # alias...
  local h i
  for h in "$@"; do
    for i in $(seq 1 60); do
      S -o ConnectTimeout=5 "$h" true 2>/dev/null </dev/null && break
      [ "$i" = 60 ] && die "$h: no ssh after 5 minutes"
      sleep 5
    done
    echo "$h: ssh ok"
  done
}

ensure_network() {
  if ! G compute networks describe "$NETWORK" >/dev/null 2>&1; then
    say "network $NETWORK missing: creating it (auto mode)"
    G compute networks create "$NETWORK" --subnet-mode=auto --quiet
    echo "$NETWORK" > "$STATE/created-network"
  fi
  # A new project's default network has default-allow-internal (10.128.0.0/9,
  # all ports: 6443 from the kwok hosts) and default-allow-ssh.
  if ! G compute firewall-rules describe default-allow-internal >/dev/null 2>&1 \
     && ! G compute firewall-rules describe "$PREFIX-allow-internal" >/dev/null 2>&1; then
    G compute firewall-rules create "$PREFIX-allow-internal" --network "$NETWORK" \
      --allow tcp,udp,icmp --source-ranges 10.128.0.0/9 --quiet
  fi
  if ! G compute firewall-rules describe default-allow-ssh >/dev/null 2>&1 \
     && ! G compute firewall-rules describe "$PREFIX-allow-ssh" >/dev/null 2>&1; then
    G compute firewall-rules create "$PREFIX-allow-ssh" --network "$NETWORK" \
      --allow tcp:22 --source-ranges "$SSH_SOURCE" --quiet
  fi
}

# Boot disk type by machine family: C3/C4/C4D/... boot only from Hyperdisk,
# N2/N2D/E2/C2D only from persistent disk.
boot_disk_type() { case "${1%%-*}" in c3|c3d|c4|c4a|c4d|h3|m3|n4|x4|z3) echo hyperdisk-balanced;; *) echo pd-balanced;; esac; }

create_args() { # common flags for instances create; $1: machine type
  echo --zone="$ZONE"
  echo --image-family="$IMAGE_FAMILY"
  echo --image-project="$IMAGE_PROJECT"
  echo --boot-disk-type="$(boot_disk_type "$1")"
  echo --network-interface=network="$NETWORK",nic-type=GVNIC
  echo --metadata=enable-oslogin=FALSE
  echo --metadata-from-file=ssh-keys="$STATE/ssh-keys"
  echo --labels="$LABEL"
  echo --no-service-account
  echo --no-scopes
  echo --quiet
}

cmd_up() {
  need_project
  mkdir -p "$STATE"
  [ -f "$KEY" ] || ssh-keygen -q -t ed25519 -N '' -C "karavel-bench" -f "$KEY"
  echo "$GCP_USER:$(cat "$KEY.pub")" > "$STATE/ssh-keys"
  say "project $PROJECT, zone $ZONE"
  G services enable compute.googleapis.com
  G compute machine-types describe "$CORE_TYPE" --zone "$ZONE" --format="value(name,guestCpus,memoryMb)" \
    || die "$CORE_TYPE not offered in $ZONE"
  G compute machine-types describe "$KWOK_TYPE" --zone "$ZONE" --format="value(name,guestCpus,memoryMb)" \
    || die "$KWOK_TYPE not offered in $ZONE"
  ensure_network
  local have; have=$(list_instances)
  ledger_reconcile "$(awk '{print $1}' <<<"$have")"
  mapfile -t common < <(create_args "$CORE_TYPE")
  mapfile -t common_kwok < <(create_args "$KWOK_TYPE")
  local now; now=$(date +%s)
  status_of() { awk -v n="$1" '$1==n{print $3}' <<<"$have"; }

  case "$(status_of "$CORE")" in
  "")
    local spot=() data=()
    [ "$CORE_SPOT" = 1 ] && spot=(--provisioning-model=SPOT --instance-termination-action=STOP)
    if [ "$DATA_DISK" = hyperdisk ]; then
      data=(--create-disk="name=$CORE-data,device-name=karavel-data,size=${DATA_GB}GB,type=hyperdisk-balanced,provisioned-iops=$DATA_IOPS,provisioned-throughput=$DATA_MIBPS,auto-delete=yes")
    fi
    say "creating $CORE ($CORE_TYPE, $([ "$CORE_SPOT" = 1 ] && echo spot || echo on demand), data: $DATA_DISK)"
    G compute instances create "$CORE" --machine-type="$CORE_TYPE" --boot-disk-size="${CORE_BOOT_GB}GB" \
      "${spot[@]}" "${data[@]}" "${common[@]}"
    ledger "start\t$CORE\t$CORE_TYPE\t$([ "$CORE_SPOT" = 1 ] && echo SPOT || echo STANDARD)\t$now\t$DATA_DISK"
    ;;
  TERMINATED|STOPPED|SUSPENDED)
    say "starting $CORE"; G compute instances start "$CORE" --zone "$ZONE" --quiet
    ledger "start\t$CORE\t$CORE_TYPE\t$([ "$CORE_SPOT" = 1 ] && echo SPOT || echo STANDARD)\t$now\t$DATA_DISK";;
  *) echo "$CORE: $(status_of "$CORE")";;
  esac

  local missing=() i n
  for i in $(seq 0 $((KWOK_HOSTS - 1))); do
    n=$(kwok_name "$i")
    case "$(status_of "$n")" in
    "") missing+=("$n");;
    TERMINATED|STOPPED) G compute instances start "$n" --zone "$ZONE" --quiet
       ledger "start\t$n\t$KWOK_TYPE\t$([ "$KWOK_SPOT" = 1 ] && echo SPOT || echo STANDARD)\t$now";;
    *) echo "$n: $(status_of "$n")";;
    esac
  done
  if [ ${#missing[@]} -gt 0 ]; then
    local kspot=()
    [ "$KWOK_SPOT" = 1 ] && kspot=(--provisioning-model=SPOT --instance-termination-action=DELETE)
    say "creating ${#missing[@]} $([ "$KWOK_SPOT" = 1 ] && echo spot || echo 'on demand') kwok host(s): ${missing[*]} ($KWOK_TYPE)"
    # One call for all of them; a spot capacity error can create some and
    # not others: run `up` again.
    G compute instances create "${missing[@]}" --machine-type="$KWOK_TYPE" --boot-disk-size="${KWOK_BOOT_GB}GB" \
      "${kspot[@]}" "${common_kwok[@]}" \
      || echo "some kwok hosts were not created (spot capacity?); run up again" >&2
    for n in "${missing[@]}"; do ledger "start\t$n\t$KWOK_TYPE\t$([ "$KWOK_SPOT" = 1 ] && echo SPOT || echo STANDARD)\t$now"; done
  fi
  have=$(list_instances)
  ledger_reconcile "$(awk '{print $1}' <<<"$have")"
  # A recreated host has a new host key and maybe an old address.
  while read -r _ _ _ ext _; do [ "${ext:--}" != - ] && ssh-keygen -R "$ext" -f "$STATE/known_hosts" >/dev/null 2>&1 || true; done <<<"$have"
  write_ssh_config <<<"$have"
  # shellcheck disable=SC2046
  wait_ssh $(awk '/^Host (core|kwok-)/{print $2}' "$SSHCFG")
  echo "$have" | column -t
  say "next: hack/cloud/gcp.sh setup"
}

# Hosts by alias: core and the kwok hosts that are RUNNING, from ssh_config.
kwok_aliases() { awk '/^Host kwok-[0-9]/{print $2}' "$SSHCFG" | sort -t- -k2 -n; }

bundle() { # the repo layout stage.sh expects, under target/gcp/bundle
  local B=$STATE/bundle
  rm -rf "$B"; mkdir -p "$B/hack/cloud" "$B/hack/stock" "$B/target/release" "$B/target/tools" "$B/crates/karavel-bench/kwok-stages"
  say "building karavel-bench (release) and stock-driver"
  # Frame pointers so perf -g on the core gives call graphs (DWARF unwinding
# of the stripped binary gave one frame per sample there). Put the same
# flag in your .cargo/config.toml (gitignored) to share the build cache.
RUSTFLAGS="${RUSTFLAGS:-} -C force-frame-pointers=yes" cargo build --release -p karavel-bench >/dev/null
  if [ ! -x target/tools/stock-driver ] || [ -n "$(find hack/stock/driver -newer target/tools/stock-driver -name '*.go' -o -newer target/tools/stock-driver -name go.mod)" ]; then
    (cd hack/stock/driver && CGO_ENABLED=0 go build -o ../../../target/tools/stock-driver .)
  fi
  # Keep the symbol table (backtraces), drop the debug info (size).
  strip --strip-debug -o "$B/target/release/karavel-bench" target/release/karavel-bench
  cp target/tools/stock-driver "$B/target/tools/"
  cp hack/cloud/kwok-fleet.sh hack/cloud/stage.sh hack/cloud/perf-stage.sh "$B/hack/cloud/"
  cp hack/stock/control-plane.sh "$B/hack/stock/"
  cp hack/fetch-tools.sh "$B/hack/"
  cp crates/karavel-bench/kwok-stages/*.yaml "$B/crates/karavel-bench/kwok-stages/"
  if [ "$TOOLS_FROM" = local ]; then
    [ -x target/tools/kube-apiserver ] || hack/fetch-tools.sh
    cp target/tools/{kwok,etcd,etcdctl,kube-apiserver,kube-scheduler,kube-controller-manager} target/tools/*.version "$B/target/tools/"
  fi
  git describe --always --dirty > "$B/REVISION" 2>/dev/null || echo unknown > "$B/REVISION"
  (cd "$B" && find . -type f ! -name MANIFEST -print0 | sort -z | xargs -0 sha256sum > MANIFEST)
  echo "$B"
}

REMOTE_LIMITS='set -e
sudo tee /etc/security/limits.d/90-karavel.conf >/dev/null <<EOF
* soft nofile 1048576
* hard nofile 1048576
EOF
sudo tee /etc/sysctl.d/90-karavel.conf >/dev/null <<EOF
vm.max_map_count = 1048576
net.core.somaxconn = 65535
net.ipv4.tcp_max_syn_backlog = 65535
EOF
sudo sysctl -q --system'

REMOTE_DATA_HYPERDISK='set -e
dev=/dev/disk/by-id/google-karavel-data'
REMOTE_DATA_LSSD='set -e
dev=/dev/disk/by-id/google-local-nvme-ssd-0'
REMOTE_DATA_MOUNT='
if ! mountpoint -q /data; then
  for i in $(seq 1 30); do [ -e "$dev" ] && break; sleep 2; done
  [ -e "$dev" ] || { echo "data disk $dev not found"; ls -l /dev/disk/by-id/; exit 1; }
  sudo blkid "$dev" >/dev/null 2>&1 || sudo mkfs.ext4 -q -F -E lazy_itable_init=0,lazy_journal_init=0 "$dev"
  sudo mkdir -p /data
  sudo mount -o noatime "$dev" /data
fi
sudo chown "$(id -u):$(id -g)" /data'

REMOTE_FACTS='echo "$(hostname): $(ldd --version 2>/dev/null | awk "NR==1{print \$NF}") glibc, $(nproc) cpus, $(free -g | awk "/^Mem/{print \$2}") GiB, nofile $(ulimit -n), $(uname -r)"'

cmd_setup() {
  need_project
  [ -f "$SSHCFG" ] || die "no $SSHCFG: run up first"
  local B; B=$(bundle)
  local kw; mapfile -t kw < <(kwok_aliases)
  [ ${#kw[@]} -gt 0 ] || die "no running kwok hosts in $SSHCFG"
  local local_glibc; local_glibc=$(ldd --version 2>/dev/null | awk 'NR==1{print $NF}')
  say "limits on core and ${#kw[@]} kwok host(s)"
  for h in core "${kw[@]}"; do S "$h" "$REMOTE_LIMITS" </dev/null & done; wait
  say "data disk on core ($DATA_DISK) at /data"
  if [ "$DATA_DISK" = lssd ]; then S core "$REMOTE_DATA_LSSD$REMOTE_DATA_MOUNT" </dev/null
  else S core "$REMOTE_DATA_HYPERDISK$REMOTE_DATA_MOUNT" </dev/null; fi
  local remote_glibc; remote_glibc=$(S core 'ldd --version 2>/dev/null | awk "NR==1{print \$NF}"' </dev/null)
  [ "$(printf '%s\n%s\n' "$local_glibc" "$remote_glibc" | sort -V | head -1)" = "$local_glibc" ] \
    || die "core glibc $remote_glibc < build glibc $local_glibc: build with cargo zigbuild --target x86_64-unknown-linux-gnu.$remote_glibc (README step 1)"
  if [ "$(S core 'cat ~/karavel/MANIFEST 2>/dev/null | sha256sum' </dev/null)" = "$(sha256sum < "$B/MANIFEST")" ]; then
    say "core already has this bundle"
  else
    say "shipping $(du -sh "$B" | cut -f1) to core"
    S core 'mkdir -p ~/karavel' </dev/null
    tar -C "$B" -czf - . | S core 'tar -C ~/karavel -xzf -'
  fi
  if [ "$TOOLS_FROM" != local ]; then
    say "fetching kwok and the stock release on the core (hack/fetch-tools.sh)"
    S core 'cd ~/karavel && hack/fetch-tools.sh' </dev/null | tail -4
  fi
  say "core -> kwok ssh (internal addresses)"
  scp -q -F "$SSHCFG" "$KEY" core:.ssh/karavel_fleet
  local cfg
  cfg=$(
    echo "Host kwok-*"
    echo "  User $GCP_USER"
    echo "  IdentityFile ~/.ssh/karavel_fleet"
    echo "  UserKnownHostsFile ~/.ssh/known_hosts_fleet"
    echo "  StrictHostKeyChecking accept-new"
    echo "  ServerAliveInterval 15"
    echo "  BatchMode yes"
    list_instances | while read -r name _ status _ int _; do
      [ "$status" = RUNNING ] && [[ $name == "$PREFIX"-kwok-* ]] || continue
      echo "Host ${name#"$PREFIX"-}"
      echo "  HostName $int"
    done
  )
  S core "chmod 600 ~/.ssh/karavel_fleet; : > ~/.ssh/known_hosts_fleet; cat > ~/.ssh/config; chmod 600 ~/.ssh/config" <<<"$cfg"
  printf '%s\n' "${kw[@]}" | S core 'cat > ~/karavel/hack/cloud/kwok-hosts'
  S core 'for h in $(cat ~/karavel/hack/cloud/kwok-hosts); do ssh -n "$h" true && echo "core -> $h ok" || echo "core -> $h FAILED"; done' </dev/null
  say "facts"
  for h in core "${kw[@]}"; do S "$h" "$REMOTE_FACTS" </dev/null; done
  S core 'df -h /data | tail -1; cat ~/karavel/REVISION' </dev/null
  echo "local build: glibc $local_glibc"
  say "next: hack/cloud/gcp.sh disk-check, then run-karavel 100000"
}

cmd_disk_check() {
  S core 'set -e
command -v fio >/dev/null || { sudo apt-get -qq update >/dev/null; sudo DEBIAN_FRONTEND=noninteractive apt-get -qq install -y fio >/dev/null; }
cd /data
for bs in 4k 64k 1m; do
  fio --name=fdatasync-$bs --filename=/data/fio.test --rw=write --bs=$bs --size=1g --ioengine=sync \
      --fdatasync=1 --runtime=20 --time_based --output-format=json > /tmp/fio-$bs.json
  python3 - /tmp/fio-$bs.json $bs <<"PY"
import json, sys
j = json.load(open(sys.argv[1]))["jobs"][0]
s = j.get("sync", {}).get("lat_ns", {})
p = s.get("percentile", {})
if not p: print("no sync latency in fio json (fio version?); job keys:", sorted(j))
def ms(k): return "%.3f" % (p.get(k, 0) / 1e6)
print("fio write+fdatasync bs=%-4s %8.0f writes/s  fdatasync p50 %s ms  p99 %s ms  p99.9 %s ms  mean %.3f ms"
      % (sys.argv[2], j["write"]["iops"], ms("50.000000"), ms("99.000000"), ms("99.900000"), s.get("mean", 0) / 1e6))
PY
done
rm -f /data/fio.test
t0=$(date +%s.%N); dd if=/dev/zero of=/data/dd.test bs=4k count=2000 oflag=dsync status=none; t1=$(date +%s.%N)
rm -f /data/dd.test
awk -v a="$t0" -v b="$t1" "BEGIN{printf \"dd 4k oflag=dsync: %.3f ms per synced write (2000 writes)\n\", (b-a)*1000/2000}"
df -h /data | tail -1' </dev/null | tee "$STATE/disk-check.txt"
  echo "(saved to $STATE/disk-check.txt; the log fsyncs once per batch, so batches/s <= 1 / fdatasync latency)"
}

STAGE_VARS="PROCS WORKERS SCHED_THREADS CREATE_THREADS HEARTBEAT_SECS TIMEOUT_SECS PODS PODS_PER_NODE FSYNC CAPACITY ARENA_GIB SNAPSHOT_LOG_MIB DRIVER_CONCURRENCY DRIVER_QPS SAMPLE_SECS KWOK_CPU_SECS KEEP GOMAXPROCS LEASE_SECONDS KWOK_V MAX_INFLIGHT MAX_MUTATING_INFLIGHT WATCH_CACHE FEATURE_GATES PERCENTAGE_NODES_TO_SCORE NODE_MONITOR_GRACE ETCD_FSYNC SCHEDULER_QPS SCHEDULER_BURST SCHEDULER_PARALLELISM"

preflight() {
  [ -f "$SSHCFG" ] || die "no $SSHCFG: run up and setup first"
  [ "$ALLOW_PARTIAL" = 1 ] && return 0
  local have want i n
  have=$(list_instances)
  want=$KWOK_HOSTS
  n=0
  for i in $(seq 0 $((want - 1))); do
    awk -v x="$(kwok_name "$i")" '$1==x && $3=="RUNNING"{f=1} END{exit !f}' <<<"$have" && n=$((n + 1))
  done
  [ "$n" = "$want" ] || die "$n of $want kwok hosts running (spot reclaim?): up, then setup, then rerun; or ALLOW_PARTIAL=1"
  [ "$(S core 'wc -l < ~/karavel/hack/cloud/kwok-hosts' </dev/null)" = "$want" ] || die "core's kwok-hosts is stale: run setup"
}

start_stage() { # kind nodes -> prints stage name
  local kind=$1 n=$2 name=${STAGE_NAME:-$1-$2} env="" v
  for v in $STAGE_VARS; do [ -n "${!v+x}" ] && env+="$v=$(printf %q "${!v}") "; done
  # The previous run's `done` file would satisfy `wait` before the new
  # stage has replaced the directory: clear it first.
  S core "mkdir -p ~/results && rm -rf ~/results/$name ~/results/$name.out && cd ~/karavel && { $env nohup setsid hack/cloud/stage.sh $kind $n $name > ~/results/$name.out 2>&1 < /dev/null & echo \$! > ~/results/$name.pid; }" </dev/null >&2
  say "stage $name started on core${env:+ with $env}"
  echo "$name"
}

cmd_wait() {
  local name=$1 last="" line i
  say "following $name (Ctrl-C stops following, not the stage; resume with: gcp.sh wait $name)"
  while :; do
    line=$(S core "n=$name; d=~/results/\$n
      if [ -e \$d/done ]; then echo DONE \$(cat \$d/rc 2>/dev/null)
      elif ! kill -0 \$(cat ~/results/\$n.pid 2>/dev/null) 2>/dev/null; then echo DEAD; tail -5 ~/results/\$n.out
      else tail -n 1 \$d/stage.log 2>/dev/null; for f in harness.log driver.log soak.log; do [ -f \$d/\$f ] && tail -n 1 \$d/\$f; done; fi" </dev/null 2>/dev/null) || line="(core unreachable, retrying)"
    case "$line" in
    DONE*) echo "$name ended, rc ${line#DONE }"; break;;
    DEAD*) echo "$line"; die "stage $name died without finishing (see above)";;
    esac
    [ "$line" != "$last" ] && echo "$line" | sed "s/^/  [$(date +%H:%M:%S)] /"
    last=$line
    for i in 1 2 3 4 5 6; do sleep 5; done
  done
  cmd_collect "$name"
}

run_stage() { # kind nodes
  preflight
  local name; name=$(start_stage "$1" "$2")
  [ "$WAIT" = 1 ] && cmd_wait "$name" || echo "detached; gcp.sh wait $name"
}

# --- results ---------------------------------------------------------------

# Stock log lines worth reading when it falls over.
NOTABLE='database space exceeded|out of memory|panic|fatal|too many requests|deadline exceeded|apply request took too long|etcdserver: (request timed out|too many)'

pass_table() { # stage dir: the measurable rows of ARCHITECTURE.md's k8s-1M pass table
  local d=$1 f
  if [ -f "$d/soak.log" ]; then
    # The soak's criteria are its own checks; the restart row of the pass table.
    awk '
      /^pass / {p=$NF}
      /^checks \/ restarts/ {c=$(NF-2); r=$NF}
      /^failures / {fl=$NF}
      END {
        print "| criterion | here | pass |"; print "|---|---|---|"
        printf "| core restart mid-run: invariants hold across restarts | %s checks, %s restarts, %s failures | %s |\n", c, r, fl, (p=="yes"?"yes":(p==""?"not finished":"NO")) }' "$d/soak.log"
    return 0
  fi
  if [ -f "$d/harness.log" ]; then f=$d/harness.log; elif [ -f "$d/driver.txt" ]; then f=$d/driver.txt; else return 0; fi
  local nodes; nodes=$(awk '/^nodes:/{print $2}' "$d/meta.txt")
  awk -v nodes="$nodes" '
    function last() { return $NF }
    /^nodes Ready after/ {ready=last()}
    /^lease writes\/s measured/ {lm=last()}
    /^lease writes\/s expected/ {le=last()}
    /^leases renewed in/ {lr=$(NF-2); lt=$NF}
    /^pods Running\/s over run/ {pr=last()}
    /^all pods Running after/ {pa=last()}
    /^pods Running +timeout/ {pt=1}
    END {
      print "| criterion | here | pass |"; print "|---|---|---|"
      printf "| %s nodes Ready | %s | %s |\n", nodes, (ready!=""?"after " ready " s":"no"), (ready!=""?"yes":"NO")
      if (lm!="") printf "| Lease renewals | %s/s of %s/s expected | %s |\n", lm, le, (lm>=0.95*le?"yes":"NO")
      if (lr!="") printf "| Lease renewals | %s / %s renewed in the window | %s |\n", lr, lt, (lr==lt?"yes":"NO")
      if (lm!="" && nodes>=1000000) printf "| 100k renewals/s | %s/s | %s |\n", lm, (lm>=100000?"yes":"NO")
      printf "| pods Running at >= 17k/s | %s | %s |\n", (pr!=""?pr "/s, all after " pa " s":(pt?"timeout":"not reached")), (pr>=17000?"yes":"NO") }' "$f"
}

summarize() { # stage dir -> summary.md
  local d=$1 name; name=$(basename "$d")
  {
    echo "# $name"
    echo
    echo '```'
    cat "$d/meta.txt" 2>/dev/null
    echo "rc: $(cat "$d/rc" 2>/dev/null || echo '?')"
    echo '```'
    echo; pass_table "$d"
    if [ -f "$d/harness.log" ]; then
      echo; echo "## Harness (karavel-bench cluster --external)"; echo; echo '```'
      sed -n '/^kwok against karavel-gateway/,$p' "$d/harness.log"
      grep -E '^timeout|panicked|^recovered' "$d/harness.log" || true
      echo '```'
    fi
    if [ -f "$d/soak.log" ]; then
      echo; echo "## Soak (karavel-bench soak --external)"; echo; echo '```'
      grep -E '^soak:|^recovered|^  check |^  RESTART |^  CHAOS|^timeout|panicked' "$d/soak.log" | tail -n 40
      sed -n '/^pods created \/ deleted/,$p' "$d/soak.log"
      echo '```'
    fi
    if [ -f "$d/driver.txt" ]; then
      echo; echo "## Driver (stock-driver)"; echo; echo '```'
      sed '/^$/d' "$d/driver.txt"
      grep -i -E 'timeout|error' "$d/driver.log" | tail -n 15 || true
      echo '```'
    fi
    if [ -f "$d/gateway.log" ]; then
      echo; echo "## Gateway counters (last two reports)"; echo; echo '```'
      grep '^requests=' "$d/gateway.log" | tail -n 2; grep '^  log:' "$d/gateway.log" | tail -n 1 || true
      echo '```'
    fi
    if [ -f "$d/kwok-cpu.log" ]; then
      echo; echo "## kwok fleet (CPU from ps, every KWOK_CPU_SECS)"; echo; echo '```'
      awk '
        $4=="UNREACHABLE" {un[$2]++; next}
        { t=$1; h=$2; c=$4; p=$5
          if (!(h in c0)) {c0[h]=c; t0[h]=t; pmin[h]=p}
          c1[h]=c; t1[h]=t; if (p<pmin[h]) pmin[h]=p; pmax[h]=(p>pmax[h]?p:pmax[h])
          if (!(t in sum)) order[++nt]=t
          sum[t]+=c }
        END {
          for (h in c0) { dt=t1[h]-t0[h]; printf "%-10s kwok cores avg %6.1f  procs %d..%d%s\n", h, (dt>0?(c1[h]-c0[h])/dt:0), pmin[h], pmax[h], (h in un?"  UNREACHABLE x"un[h]:"") ; tot+= (dt>0?(c1[h]-c0[h])/dt:0) }
          for (h in un) if (!(h in c0)) printf "%-10s UNREACHABLE x%d (never answered)\n", h, un[h]
          peak=0
          for (i=2;i<=nt;i++) { a=order[i-1]; b=order[i]; if (b>a) { r=(sum[b]-sum[a])/(b-a); if (r>peak) peak=r } }
          printf "fleet      kwok cores avg %6.1f  peak %.1f (between samples)\n", tot, peak }' "$d/kwok-cpu.log"
      echo '```'
    fi
    if [ -f "$d/samples.tsv" ]; then
      echo; echo "## Core box processes (samples.tsv)"; echo; echo '```'
      awk -F'\t' 'NR>1 && $3!=0 {
          k=$2; if ($4>rss[k]) rss[k]=$4
          if (!(k in c0)) {c0[k]=$5; t0[k]=$1}
          if (k in lt && $1>lt[k]) { r=($5-lc[k])/($1-lt[k]); if (r>pk[k]) pk[k]=r }
          lt[k]=$1; lc[k]=$5 }
        NR>1 && $3==0 { if ($4!="-" && $4>m[$2]) m[$2]=$4; if ($2=="mem_available" && (!("x" in mn) || $4<mn["x"])) mn["x"]=$4
                        if ($2=="lease_puts") { if (lp_t!="" && $1>lp_t) { r=($4-lp_v)/($1-lp_t); if (r>lpk) lpk=r }; lp_t=$1; lp_v=$4 }
                        if ($2=="system") { if (st!="" && $1>st) { r=($5-sv)/($1-st); if (r>spk) spk=r }; st=$1; sv=$5 } }
        END {
          for (k in rss) printf "%-16s peak RSS %8d MiB  peak cores %6.1f  CPU %8.0f s\n", k, rss[k], pk[k], lc[k]-c0[k]
          printf "%-16s peak cores %6.1f (whole box)\n", "system", spk
          if ("x" in mn) printf "%-16s min %d MiB\n", "mem_available", mn["x"]
          if ("etcd_db_mib" in m) printf "etcd db peak %d MiB (quota 8192)\n", m["etcd_db_mib"]
          if ("stored_nodes" in m) printf "stored nodes / pods peak %d / %d\n", m["stored_nodes"], m["stored_pods"]
          if ("lease_puts" in m) printf "Lease PUT 2xx peak %.0f/s, total %d, errors %d\n", lpk, m["lease_puts"], m["lease_put_errors"] }' "$d/samples.tsv"
      echo '```'
    fi
    if [ -d "$d/logs" ]; then
      echo; echo "## Stock control plane"; echo; echo '```'
      cat "$d/control-plane-status.txt" 2>/dev/null
      sed -n '2,4p' "$d/etcd-status.txt" 2>/dev/null | cut -c1-200
      for f in "$d"/logs/*.log; do
        printf '%-28s %s\n' "$(basename "$f")" "$(grep -c -i -E "$NOTABLE" "$f") notable lines"
      done
      echo '```'
      echo; echo "Last notable lines:"; echo; echo '```'
      grep -h -i -E "$NOTABLE" "$d"/logs/*.log | tail -n 15 | cut -c1-300 || true
      echo '```'
    fi
    if [ -s "$d/oom.txt" ]; then echo; echo "## OOM"; echo; echo '```'; cat "$d/oom.txt"; echo '```'; fi
    echo; echo "Files: $(cd "$d" && ls | tr '\n' ' ')"
  } > "$d/summary.md"
}

cmd_collect() {
  local name=$1
  mkdir -p "$RESULTS"
  S core "cd ~/results && tar -czf - $name $name.out" </dev/null | tar -C "$RESULTS" -xzf -
  mv "$RESULTS/$name.out" "$RESULTS/$name/stage.out" 2>/dev/null || true
  summarize "$RESULTS/$name"
  cat "$RESULTS/$name/summary.md"
  echo; echo "-> $RESULTS/$name/summary.md"
}

cmd_climb() {
  local n stock_failed=0 name rc
  for n in $CLIMB; do
    for kind in karavel gateway stock; do
      if [ "$kind" = stock ] && [ "$stock_failed" = 1 ] && [ "${STOCK_ALWAYS:-0}" != 1 ]; then
        echo "skipping stock-$n: stock already failed at a smaller stage (STOCK_ALWAYS=1 runs it anyway)"; continue
      fi
      preflight
      name=$(STAGE_NAME="$kind-$n" start_stage "$kind" "$n")
      cmd_wait "$name"
      rc=$(cat "$RESULTS/$name/rc" 2>/dev/null || echo 1)
      echo "$name: rc $rc -> $RESULTS/$name/summary.md"
      if [ "$rc" != 0 ] || grep -q -E 'timeout|panicked' "$RESULTS/$name/summary.md"; then
        case "$kind" in
        stock) stock_failed=1;;
        *) die "$name did not finish cleanly: read $RESULTS/$name/summary.md before going bigger";;
        esac
      fi
    done
  done
}

# --- status, cost, teardown ------------------------------------------------

cmd_status() {
  need_project
  local have; have=$(list_instances)
  ledger_reconcile "$(awk '{print $1}' <<<"$have")"
  if [ -n "$have" ]; then { echo "NAME ZONE STATUS EXTERNAL INTERNAL TYPE MODEL"; echo "$have"; } | column -t; else echo "no instances"; fi
  local i n
  for n in "$CORE" $(for i in $(seq 0 $((KWOK_HOSTS - 1))); do kwok_name "$i"; done); do
    awk -v x="$n" '$1==x{f=1} END{exit !f}' <<<"$have" \
      || echo "MISSING $n: preempted spot hosts are deleted (termination action DELETE). up recreates it, then setup; rerun the stage that was running: the harness survives kwok dying, the measurement does not."
  done
  G compute operations list --filter="operationType=compute.instances.preempted AND targetLink~/$PREFIX-" \
    --format="value(insertTime,targetLink.basename())" 2>/dev/null | sed 's/^/preempted: /' || true
  if [ -f "$SSHCFG" ] && grep -q '^Host core' "$SSHCFG"; then
    S core 'uptime; if [ -e ~/karavel/target/.stage.lock ] && ! flock -n ~/karavel/target/.stage.lock true; then echo "stage running:"; ls -t ~/results/*.pid 2>/dev/null | head -1; else echo "no stage running"; fi
      for d in $(ls -td ~/results/*/ 2>/dev/null | head -5); do echo "  $(basename "$d") rc=$(cat "$d/rc" 2>/dev/null || echo running)"; done' </dev/null 2>/dev/null || echo "core: no ssh"
  fi
  cmd_cost
}

cmd_cost() {
  [ -f "$LEDGER" ] || { echo "cost: no ledger yet"; return 0; }
  awk -F'\t' -v now="$(date +%s)" \
      -v pc="$PRICE_CORE" -v pcs="$PRICE_CORE_SPOT" -v pk="$PRICE_KWOK" -v pks="$PRICE_KWOK_SPOT" \
      -v core="$CORE" -v gib="$PRICE_HDB_GIB_H" -v iops="$PRICE_HDB_IOPS_H" -v mibps="$PRICE_HDB_MIBPS_H" \
      -v ip="$PRICE_IP" -v ips="$PRICE_IP_SPOT" \
      -v dct="c4d-highmem-192" -v dkt="c4d-standard-32" \
      -v dgb="$DATA_GB" -v diops="$DATA_IOPS" -v dmib="$DATA_MIBPS" -v cb="$CORE_BOOT_GB" -v kb="$KWOK_BOOT_GB" '
    # Prices are for the default shapes; the shape recorded in the ledger is
    # pro-rated by vCPU count from its name (c4d-standard-8 -> 8/192 of the core price).
    function vcpus(t,   n) { n=split(t, a, "-"); return a[n]+0 }
    function rate(name, type, model, data,   r, f) {
      if (name==core) { f=vcpus(type)/vcpus(dct); r=(model=="SPOT"?pcs:pc)*f + cb*gib + ip
        if (data=="hyperdisk") r+= dgb*gib + (diops>3000?(diops-3000)*iops:0) + (dmib>140?(dmib-140)*mibps:0) }
      else { f=vcpus(type)/vcpus(dkt); r=(model=="SPOT"?pks:pk)*f + kb*gib + (model=="SPOT"?ips:ip) }
      return r }
    $1=="start" { s[$2]=$5; t[$2]=$3; m[$2]=$4; dd[$2]=$6 }
    $1=="end" && ($2 in s) { h=($3-s[$2])/3600; tot+=h*rate($2,t[$2],m[$2],dd[$2]); hrs+=h; delete s[$2] }
    END { for (n in s) { h=(now-s[n])/3600; tot+=h*rate(n,t[n],m[n],dd[n]); hrs+=h; hr+=rate(n,t[n],m[n],dd[n]); up++ }
          printf "cost: ~$%.2f so far (%.1f instance-hours, list prices, us-central1); now %d instance(s) at ~$%.2f/h\n", tot, hrs, up, hr }' "$LEDGER"
  echo "      (rough: from this machine's ledger; the billing console is the truth)"
}

# Quota ids and dimensions in the Cloud Quotas API (gcloud beta quotas),
# which is where the per-VM-family quota lives; the legacy
# `compute regions describe` listing does not show it. Spot VMs draw from
# PREEMPTIBLE-CPUS once a region has any, otherwise from the family quota.
quota_rows() {
  local need=$(( ${CORE_TYPE##*-} + KWOK_HOSTS * ${KWOK_TYPE##*-} ))
  local fam; fam=$(echo "${CORE_TYPE%%-*}" | tr a-z A-Z)
  printf '%s\n' \
    "CPUS-ALL-REGIONS-per-project||$need" \
    "CPUS-per-project-region|region=$REGION|$need" \
    "CPUS-PER-VM-FAMILY-per-project-region|region=$REGION,vm_family=$fam|$need" \
    "PREEMPTIBLE-CPUS-per-project-region|region=$REGION|$(( KWOK_HOSTS * ${KWOK_TYPE##*-} ))" \
    "IN-USE-ADDRESSES-per-project-region|region=$REGION|$(( KWOK_HOSTS + 1 ))" \
    "HDB-TOTAL-GB-per-project-region|region=$REGION|$(( DATA_GB + CORE_BOOT_GB + KWOK_HOSTS * KWOK_BOOT_GB ))"
}

cmd_quota() {
  need_project
  say "quotas gating this run (Cloud Quotas API; value = limit, blank = default 0)"
  printf '%-45s %-36s %8s %8s\n' quota dimensions limit need
  while IFS='|' read -r id dims need; do
    local val
    val=$(G beta quotas info describe "$id" --service=compute.googleapis.com --format=json 2>/dev/null \
      | python3 -c '
import json,sys
want=dict(kv.split("=") for kv in sys.argv[1].split(",") if kv)
for d in json.load(sys.stdin).get("dimensionsInfos",[]):
    if d.get("dimensions",{})==want: print(d.get("details",{}).get("value","")); break
' "$dims" 2>/dev/null)
    printf '%-45s %-36s %8s %8s\n' "$id" "${dims:-global}" "${val:-0}" "$need"
  done < <(quota_rows)
  echo "Increase requests: $0 quota-request; pending ones: gcloud beta quotas preferences list"
}

# File increase requests for the CPU and Hyperdisk rows above (preferred =
# need rounded up to 32 so a second run does not need another ticket).
# Filed 2026-10-26 on a fresh paid account: defaults were 12 CPUs all
# regions, 200 regional, 24 C4D, 0 preemptible, 500 GB Hyperdisk.
cmd_quota_request() {
  need_project
  local email; email=$(G config get-value account 2>/dev/null)
  local just="Kubernetes control-plane scalability benchmark: one $CORE_TYPE server plus $KWOK_HOSTS $KWOK_TYPE spot load generators in $REGION for a few hours per run, deleted afterwards."
  while IFS='|' read -r id dims need; do
    local want=$(( (need + 31) / 32 * 32 ))
    say "$id ${dims:-global} -> $want"
    G beta quotas preferences create --service=compute.googleapis.com --quota-id="$id" \
      --preferred-value="$want" ${dims:+--dimensions="$dims"} --email="$email" --justification="$just" \
      --format='value(name,quotaConfig.preferredValue,quotaConfig.grantedValue)' || true
  done < <(quota_rows | awk -F'|' '$1 !~ /IN-USE/')
  echo "Granted values update in the console (IAM & Admin > Quotas) and in: $0 quota"
}

cmd_down() {
  need_project
  local have names
  have=$(list_instances)
  names=$(awk '{print $1" "$2}' <<<"$have")
  if [ -n "$have" ]; then
    echo "$have" | column -t
    if [ "${1:-}" != --yes ] && [ "${YES:-0}" != 1 ]; then
      read -r -p "delete these $(wc -l <<<"$have") instance(s) and their disks? [yes/N] " a
      [ "$a" = yes ] || die "not deleted"
    fi
    local zone
    for zone in $(awk '{print $2}' <<<"$names" | sort -u); do
      # shellcheck disable=SC2046
      G compute instances delete $(awk -v z="$zone" '$2==z{print $1}' <<<"$names") --zone "$zone" --delete-disks=all --quiet
    done
  fi
  local fw
  for fw in $(G compute firewall-rules list --filter="name~^$PREFIX-allow-" --format="value(name)"); do
    G compute firewall-rules delete "$fw" --quiet
  done
  if [ -f "$STATE/created-network" ]; then
    G compute networks delete "$(cat "$STATE/created-network")" --quiet && rm -f "$STATE/created-network"
  fi
  ledger_reconcile ""
  say "verifying nothing is left"
  local left=0 x
  x=$(list_instances); [ -z "$x" ] || { echo "instances left:"; echo "$x"; left=1; }
  x=$(G compute disks list --filter="name~^$PREFIX-" --format="value(name,zone.basename(),sizeGb,users.basename())")
  [ -z "$x" ] || { echo "disks left:"; echo "$x"; left=1; }
  x=$(G compute disks list --filter="NOT users:*" --format="value(name,zone.basename(),sizeGb)")
  [ -z "$x" ] || echo "unattached disks in the project (billing, maybe not ours): $x"
  x=$(G compute addresses list --format="value(name,region.basename(),status)")
  [ -z "$x" ] || echo "reserved addresses in the project (billing, not created by this script): $x"
  x=$(G compute snapshots list --format="value(name)" 2>/dev/null)
  [ -z "$x" ] || echo "snapshots in the project: $x"
  rm -f "$SSHCFG"
  [ "$left" = 0 ] && echo "nothing of $PREFIX-* left: no instances, no disks" || die "something is left (above)"
  cmd_cost
}

cmd=${1:-}; shift || true
case "$cmd" in
up) cmd_up;;
setup) cmd_setup;;
disk-check|fio) cmd_disk_check;;
run-karavel) run_stage karavel "${1:?nodes}";;
run-gateway) run_stage gateway "${1:?nodes}";;
run-stock) run_stage stock "${1:?nodes}";;
run-soak) run_stage soak "${1:?nodes}";;
run-driver) run_stage gateway "${1:?nodes}"; run_stage stock "$1";;
climb) cmd_climb;;
wait) cmd_wait "${1:?stage}";;
collect) cmd_collect "${1:?stage}";;
stop-stage) S core 'cd ~/karavel && hack/cloud/stage.sh stop' </dev/null;;
ssh) h=${1:?host}; shift; S "$h" "$@";;
status) cmd_status;;
quota) cmd_quota;;
quota-request) cmd_quota_request;;
cost) cmd_cost;;
down) cmd_down "${1:-}";;
*) sed -n '/^# Usage/,/^#   down/p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2;;
esac
