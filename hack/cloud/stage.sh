#!/usr/bin/env bash
# One stage of the server-box run, executed on the core box. hack/cloud/gcp.sh
# ships a copy of the repo's layout to ~/karavel (this script, kwok-fleet.sh,
# control-plane.sh, karavel-bench, target/tools/*, the kwok stages) and starts
# it there detached, so a laptop going to sleep does not end a stage. Works
# on any Linux box with that layout and ssh access to the kwok hosts.
#
# Usage: hack/cloud/stage.sh karavel <nodes> [name]  # cluster harness, --external (harness-measured)
#        hack/cloud/stage.sh gateway <nodes> [name]  # karavel-bench gateway + stock-driver
#        hack/cloud/stage.sh stock   <nodes> [name]  # stock control plane + stock-driver
#        hack/cloud/stage.sh soak    <nodes> [name]  # soak harness, --external: churn, checks, restarts
#        hack/cloud/stage.sh stop                    # stop whatever a stage left running
#
# Each stage starts from an empty data dir, runs the kwok fleet on every
# host in HOSTS_FILE, samples the control plane's processes, and leaves
# everything under $RESULTS/<name>: harness.log or driver.txt/driver.log,
# samples.tsv (RSS, CPU per process; stock: etcd size, objects, Lease PUTs),
# kwok-cpu.log (CPU seconds and process count per kwok host), the stock
# logs, kwok log tails, meta.txt, rc. `gcp.sh collect <name>` pulls it.
#
# Env (identical for all three kinds; that is the point):
#   HOSTS_FILE (hack/cloud/kwok-hosts, one ssh host per line), PROCS (224),
#   ADVERTISE_IP (first address of `hostname -I`), DATA (/data),
#   RESULTS ($HOME/results), PODS (= nodes), PODS_PER_NODE (32),
#   WORKERS (32), SCHED_THREADS (8), CREATE_THREADS (4, harness threads
#   creating nodes and pods), HEARTBEAT_SECS (60), TIMEOUT_SECS
#   (3600, per phase), FSYNC (true), CAPACITY (2 x (nodes + pods)),
#   ARENA_GIB (512), SNAPSHOT_LOG_MIB (1024), DRIVER_CONCURRENCY (256),
#   DRIVER_QPS (20000), SAMPLE_SECS (15), KWOK_CPU_SECS (30), KEEP (0: stop
#   everything at the end; 1 leaves it running), plus kwok-fleet.sh's
#   GOMAXPROCS (4) / LEASE_SECONDS (40) / KWOK_V / SSH_OPTS and
#   control-plane.sh's KNOBS for the stock side. The soak kind adds
#   SOAK_SECS (3600), SOAK_RESIDENT (16 x nodes, capped at PODS),
#   SOAK_CHURN (pods/s, 1000), SOAK_CHECK_SECS (120), SOAK_RESTART_SECS
#   (900), SOAK_GRACE_SECS (50): the k8s-1M "core restart mid-run" row.
set -euo pipefail
cd "$(dirname "$0")/../.."
ROOT=$(pwd)
KB=$ROOT/target/release/karavel-bench
DRIVER=$ROOT/target/tools/stock-driver
FLEET=$ROOT/hack/cloud/kwok-fleet.sh
CP=$ROOT/hack/stock/control-plane.sh
HOSTS_FILE=${HOSTS_FILE:-$ROOT/hack/cloud/kwok-hosts}
PROCS=${PROCS:-224}
DATA=${DATA:-/data}
RESULTS=${RESULTS:-$HOME/results}
WORKERS=${WORKERS:-32}
SCHED_THREADS=${SCHED_THREADS:-8}
CREATE_THREADS=${CREATE_THREADS:-4}
HEARTBEAT_SECS=${HEARTBEAT_SECS:-60}
TIMEOUT_SECS=${TIMEOUT_SECS:-3600}
PODS_PER_NODE=${PODS_PER_NODE:-32}
FSYNC=${FSYNC:-true}
ARENA_GIB=${ARENA_GIB:-512}
SNAPSHOT_LOG_MIB=${SNAPSHOT_LOG_MIB:-1024}
DRIVER_CONCURRENCY=${DRIVER_CONCURRENCY:-256}
DRIVER_QPS=${DRIVER_QPS:-20000}
SAMPLE_SECS=${SAMPLE_SECS:-15}
KWOK_CPU_SECS=${KWOK_CPU_SECS:-30}
KEEP=${KEEP:-0}
SOAK_SECS=${SOAK_SECS:-3600}
SOAK_CHURN=${SOAK_CHURN:-1000}
SOAK_CHECK_SECS=${SOAK_CHECK_SECS:-120}
SOAK_RESTART_SECS=${SOAK_RESTART_SECS:-900}
SOAK_GRACE_SECS=${SOAK_GRACE_SECS:-50}
export LEASE_SECONDS=${LEASE_SECONDS:-40}
export GOMAXPROCS=${GOMAXPROCS:-4}

hosts() { grep -v -e '^#' -e '^$' "$HOSTS_FILE"; }

stop_all() {
  local p hs
  for p in $(pgrep -x karavel-bench || true) $(pgrep -x stock-driver || true); do kill "$p" 2>/dev/null || true; done
  [ -d "$ROOT/target/run-stock" ] && "$CP" stop "$ROOT/target/run-stock" >/dev/null 2>&1 || true
  # Anything the pid files missed (a crashed start, a stale run dir).
  for p in etcd kube-apiserver kube-scheduler kube-controller; do pkill -x "$p" 2>/dev/null || true; done
  mapfile -t hs < <(hosts)
  [ ${#hs[@]} -gt 0 ] && "$FLEET" stop "${hs[@]}" 2>&1 | sed 's/^/  /' || true
}

case "${1:-}" in
stop) stop_all; exit 0;;
karavel|gateway|stock|soak) ;;
*) sed -n '/^# Usage/,/^#$/p' "$0" >&2; exit 2;;
esac

KIND=$1; N=$2; NAME=${3:-$KIND-$N}
PODS=${PODS:-$N}
SOAK_RESIDENT=${SOAK_RESIDENT:-$(( 16 * N < PODS ? 16 * N : PODS ))}
CAPACITY=${CAPACITY:-$(( 2 * (N + PODS) + 4096 ))}
IP=${ADVERTISE_IP:-$(hostname -I | awk '{print $1}')}
OUT=$RESULTS/$NAME
mapfile -t HOSTS < <(hosts)
[ ${#HOSTS[@]} -gt 0 ] || { echo "no kwok hosts in $HOSTS_FILE" >&2; exit 2; }

exec 9>"$ROOT/target/.stage.lock"
flock -w 120 9 || { echo "another stage is running (lock $ROOT/target/.stage.lock)" >&2; exit 3; }

ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
rm -rf "$OUT"; mkdir -p "$OUT"
log() { echo "$(date -u +%FT%TZ) $*" | tee -a "$OUT/stage.log"; }

stop_all >/dev/null 2>&1 || true
rm -rf "${DATA:?}/karavel" "${DATA:?}/etcd" "$ROOT/target/run-karavel" "$ROOT/target/run-gateway" "$ROOT/target/run-stock" "$ROOT/target/run-soak"
mkdir -p "$DATA"

{
  echo "stage: $NAME"
  echo "kind: $KIND"
  echo "nodes: $N"
  echo "pods: $PODS"
  echo "started: $(date -u +%FT%TZ)"
  echo "revision: $(cat "$ROOT/REVISION" 2>/dev/null || echo unknown)"
  echo "core: $(hostname) $IP, $(nproc) cpus, $(awk '/MemTotal/{printf "%.0f GiB", $2/1048576}' /proc/meminfo), $(uname -r)"
  echo "kwok hosts (${#HOSTS[@]}): ${HOSTS[*]}"
  echo "procs: $PROCS  GOMAXPROCS: $GOMAXPROCS  lease: ${LEASE_SECONDS}s  pods/node: $PODS_PER_NODE"
  echo "workers: $WORKERS  sched-threads: $SCHED_THREADS  create-threads: $CREATE_THREADS  heartbeat: ${HEARTBEAT_SECS}s  timeout: ${TIMEOUT_SECS}s/phase  fsync: $FSYNC"
  echo "capacity: $CAPACITY  arena: ${ARENA_GIB}GiB  snapshot-log: ${SNAPSHOT_LOG_MIB}MiB"
  echo "driver: concurrency $DRIVER_CONCURRENCY  qps $DRIVER_QPS"
  [ "$KIND" = soak ] && echo "soak: ${SOAK_SECS}s  resident $SOAK_RESIDENT  churn ${SOAK_CHURN}/s  check ${SOAK_CHECK_SECS}s  restart ${SOAK_RESTART_SECS}s  grace ${SOAK_GRACE_SECS}s"
  echo "data: $DATA ($(df -h --output=source,fstype,size "$DATA" | tail -1 | tr -s ' '))"
  echo "nofile: $(ulimit -n)"
} > "$OUT/meta.txt"
if [ "$KIND" = stock ]; then
  env | grep -E '^(MAX_INFLIGHT|MAX_MUTATING_INFLIGHT|WATCH_CACHE|FEATURE_GATES|PERCENTAGE_NODES_TO_SCORE|NODE_MONITOR_GRACE|ETCD_FSYNC|SCHEDULER_QPS|SCHEDULER_BURST|SCHEDULER_PARALLELISM)=' \
    | sed 's/^/stock knob: /' >> "$OUT/meta.txt" || true
  echo "stock knobs not listed are control-plane.sh's defaults" >> "$OUT/meta.txt"
fi

# Samplers: control-plane processes every SAMPLE_SECS, kwok CPU per host
# every KWOK_CPU_SECS. The kwok hosts' CPU is the fleet's cost and the
# harness cannot see it; a host that stops answering is a spot reclaim.
TCK=$(getconf CLK_TCK)
sampler() {
  local admin=$1 ts pid p cpu rss
  echo -e "ts\tname\tpid\trss_mib\tcpu_s\tthreads" > "$OUT/samples.tsv"
  while :; do
    ts=$(date +%s)
    for p in karavel-bench etcd kube-apiserver kube-scheduler kube-controller stock-driver; do
      for pid in $(pgrep -x "$p" || true); do
        cpu=$(awk -v t="$TCK" '{printf "%.1f", ($14+$15)/t}' "/proc/$pid/stat" 2>/dev/null) || continue
        rss=$(awk '/^VmRSS/{printf "%.0f", $2/1024}' "/proc/$pid/status" 2>/dev/null) || continue
        echo -e "$ts\t$p\t$pid\t$rss\t$cpu\t$(ls "/proc/$pid/task" 2>/dev/null | wc -l)"
      done
    done >> "$OUT/samples.tsv"
    awk -v ts="$ts" '/^cpu /{print ts"\tsystem\t0\t-\t"($2+$3+$4+$7+$8)/'"$TCK"'"\t-"}' /proc/stat >> "$OUT/samples.tsv"
    awk -v ts="$ts" '/^MemAvailable/{print ts"\tmem_available\t0\t"int($2/1024)"\t-\t-"}' /proc/meminfo >> "$OUT/samples.tsv"
    if [ "$KIND" = stock ] && [ -n "$admin" ]; then
      {
        curl -s --max-time 10 http://127.0.0.1:2379/metrics 2>/dev/null \
          | awk -v ts="$ts" '/^etcd_mvcc_db_total_size_in_bytes /{print ts"\tetcd_db_mib\t0\t"int($2/1048576)"\t-\t-"}'
        curl -sk --max-time 20 --cert "$admin.pem" --key "$admin-key.pem" https://127.0.0.1:6443/metrics 2>/dev/null \
          | awk -v ts="$ts" '
              /^apiserver_request_total\{/ && /resource="leases"/ && /verb="PUT"/ { if ($0 ~ /code="2/) l+=$NF; else le+=$NF }
              /^apiserver_(storage|resource)_objects\{/ && /resource="nodes"/ {n=$NF}
              /^apiserver_(storage|resource)_objects\{/ && /resource="pods"/ {p=$NF}
              END {print ts"\tlease_puts\t0\t"l+0"\t-\t-"; print ts"\tlease_put_errors\t0\t"le+0"\t-\t-"
                   print ts"\tstored_nodes\t0\t"n+0"\t-\t-"; print ts"\tstored_pods\t0\t"p+0"\t-\t-"}'
      } >> "$OUT/samples.tsv" || true
    fi
    sleep "$SAMPLE_SECS"
  done
}
kwok_cpu() {
  local h ts
  while :; do
    ts=$(date +%s)
    for h in "${HOSTS[@]}"; do
      line=$(timeout 20 "$FLEET" cpu "$h" 2>/dev/null) || line="$h UNREACHABLE"
      echo "$ts $h $line"
    done >> "$OUT/kwok-cpu.log"
    sleep "$KWOK_CPU_SECS"
  done
}

PIDS=()
finish() {
  local rc=$?
  set +e
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
  log "stage ended rc=$rc"
  echo "$rc" > "$OUT/rc"
  # kwok log tails (errors and the end of each process's log) per host.
  for h in "${HOSTS[@]}"; do
    # shellcheck disable=SC2086,SC2016 # SSH_OPTS splits; the remote shell expands.
    timeout 60 ssh ${SSH_OPTS:-} "$h" 'cd ${REMOTE_DIR:-$HOME/karavel-kwok} 2>/dev/null && for f in kwok-*.log; do [ -f "$f" ] || continue; echo "== $f"; tail -n 20 "$f"; done' \
      > "$OUT/kwok-logs-$h.txt" 2>&1 </dev/null
  done
  if [ "$KIND" = stock ]; then
    "$CP" status "$ROOT/target/run-stock" > "$OUT/control-plane-status.txt" 2>&1
    "$ROOT/target/tools/etcdctl" --endpoints=http://127.0.0.1:2379 endpoint status -w table > "$OUT/etcd-status.txt" 2>&1
    curl -sk --max-time 60 --cert "$ROOT/target/run-stock/client-admin.pem" --key "$ROOT/target/run-stock/client-admin-key.pem" \
      https://127.0.0.1:6443/metrics 2>/dev/null | gzip > "$OUT/apiserver-metrics-end.txt.gz"
    mkdir -p "$OUT/logs"; cp "$ROOT"/target/run-stock/logs/*.log "$OUT/logs/" 2>/dev/null
  fi
  sudo -n dmesg -T 2>/dev/null | grep -i -E 'out of memory|oom-kill|killed process' > "$OUT/oom.txt"
  df -h "$DATA" > "$OUT/df.txt"; du -sh "$DATA"/* >> "$OUT/df.txt" 2>/dev/null
  if [ "$KEEP" = 1 ]; then log "KEEP=1: leaving the control plane and fleet running"; else stop_all >> "$OUT/stage.log" 2>&1; fi
  touch "$OUT/done"
}
trap finish EXIT

# Watchdog for everything that could hang without a timeout of its own
# (client-go creates against a wedged apiserver).
WATCHDOG=$(( 2 * TIMEOUT_SECS + HEARTBEAT_SECS + 1800 ))
[ "$KIND" = soak ] && WATCHDOG=$(( SOAK_SECS + TIMEOUT_SECS + 1800 ))

fleet_start() {
  log "starting kwok fleet: $PROCS process(es) on ${#HOSTS[@]} host(s)"
  "$FLEET" start "$1" "$PROCS" "${HOSTS[@]}" > "$OUT/fleet.log" 2>&1
  log "fleet started: $(grep -c 'started' "$OUT/fleet.log") host(s) report"
}

wait_file() { # file pid secs: until file exists or pid exits
  local _
  for _ in $(seq 1 "$3"); do
    [ -e "$1" ] && return 0
    kill -0 "$2" 2>/dev/null || return 1
    sleep 1
  done
  return 1
}

driver() { # admin-kubeconfig
  log "driver: $N nodes, $PODS pods"
  set +e
  timeout -k 30 "$WATCHDOG" "$DRIVER" --kubeconfig "$1" --nodes "$N" --procs "$PROCS" --pods "$PODS" \
    --pods-per-node "$PODS_PER_NODE" --heartbeat-secs "$HEARTBEAT_SECS" --timeout-secs "$TIMEOUT_SECS" \
    --concurrency "$DRIVER_CONCURRENCY" --qps "$DRIVER_QPS" --keep \
    > "$OUT/driver.txt" 2> "$OUT/driver.log"
  local rc=$?
  set -e
  log "driver exited rc=$rc"
  return $rc
}

log "stage $NAME: $KIND, $N nodes, $PODS pods, ${#HOSTS[@]} kwok host(s), advertise $IP:6443"
case "$KIND" in
karavel)
  RUN=$ROOT/target/run-karavel
  sampler "" & PIDS+=($!)
  timeout -k 30 "$WATCHDOG" "$KB" cluster --external --tls --scheduler \
    --nodes "$N" --pods "$PODS" --procs "$PROCS" --pods-per-node "$PODS_PER_NODE" \
    --listen 0.0.0.0:6443 --advertise "$IP:6443" --lease-seconds "$LEASE_SECONDS" \
    --workers "$WORKERS" --sched-threads "$SCHED_THREADS" --create-threads "$CREATE_THREADS" \
    --data-dir "$DATA/karavel" --fsync "$FSYNC" \
    --capacity "$CAPACITY" --arena-gib "$ARENA_GIB" --snapshot-log-mib "$SNAPSHOT_LOG_MIB" \
    --heartbeat-secs "$HEARTBEAT_SECS" --timeout-secs "$TIMEOUT_SECS" --run-dir "$RUN" \
    > "$OUT/harness.log" 2>&1 &
  HPID=$!
  # The kubeconfigs are written before the nodes are created; start the
  # fleet as soon as the last one exists. Node create→Ready latencies
  # therefore include the fleet's start-up; the heartbeat window and the
  # pod phase do not.
  wait_file "$RUN/kubeconfig-$((PROCS - 1))" "$HPID" 300 || { log "harness did not write kubeconfigs"; wait "$HPID"; exit 1; }
  sleep 1
  fleet_start "$RUN"
  kwok_cpu & PIDS+=($!)
  set +e; wait "$HPID"; rc=$?; set -e
  log "harness exited rc=$rc"
  exit $rc
  ;;
soak)
  # The soak's own pass/fail (placement, stuck pods, replica agreement,
  # conflicts) is its exit code; the fleet keeps renewing across every
  # restart, which is the k8s-1M row this stage is for.
  RUN=$ROOT/target/run-soak
  sampler "" & PIDS+=($!)
  timeout -k 30 "$WATCHDOG" "$KB" soak --external \
    --nodes "$N" --procs "$PROCS" --pods-per-node "$PODS_PER_NODE" \
    --resident "$SOAK_RESIDENT" --churn-per-sec "$SOAK_CHURN" --duration-secs "$SOAK_SECS" \
    --check-every-secs "$SOAK_CHECK_SECS" --restart-every-secs "$SOAK_RESTART_SECS" --grace-secs "$SOAK_GRACE_SECS" \
    --listen 0.0.0.0:6443 --advertise "$IP:6443" --lease-seconds "$LEASE_SECONDS" \
    --workers "$WORKERS" --sched-threads "$SCHED_THREADS" \
    --data-dir "$DATA/karavel" --fsync "$FSYNC" \
    --capacity "$CAPACITY" --arena-gib "$ARENA_GIB" --snapshot-log-mib "$SNAPSHOT_LOG_MIB" \
    --run-dir "$RUN" > "$OUT/soak.log" 2>&1 &
  HPID=$!
  wait_file "$RUN/kubeconfig-$((PROCS - 1))" "$HPID" 300 || { log "soak did not write kubeconfigs"; wait "$HPID"; exit 1; }
  sleep 1
  fleet_start "$RUN"
  kwok_cpu & PIDS+=($!)
  set +e; wait "$HPID"; rc=$?; set -e
  log "soak exited rc=$rc"
  exit $rc
  ;;
gateway)
  RUN=$ROOT/target/run-gateway
  CLIENTS=$(seq -s, -f 'kwok-%g' 0 $((PROCS - 1))),admin
  "$KB" gateway --scheduler --tls true --listen 0.0.0.0:6443 --advertise "$IP:6443" \
    --workers "$WORKERS" --sched-threads "$SCHED_THREADS" --client "$CLIENTS" --run-dir "$RUN" \
    --data-dir "$DATA/karavel" --fsync "$FSYNC" --stats-secs 10 \
    --capacity "$CAPACITY" --arena-gib "$ARENA_GIB" --snapshot-log-mib "$SNAPSHOT_LOG_MIB" \
    > "$OUT/gateway.log" 2>&1 &
  G=$!
  for _ in $(seq 1 120); do grep -q '^gateway serving' "$OUT/gateway.log" && break; kill -0 "$G" || break; sleep 1; done
  grep -q '^gateway serving' "$OUT/gateway.log" || { log "gateway did not start"; exit 1; }
  sampler "" & PIDS+=($!)
  # kubeconfig-<i> is the i-th --client: kwok-g is kubeconfig-g, admin is kubeconfig-PROCS.
  fleet_start "$RUN"
  kwok_cpu & PIDS+=($!)
  driver "$RUN/kubeconfig-$PROCS"
  ;;
stock)
  RUN=$ROOT/target/run-stock
  ETCD_DATA=$DATA/etcd "$CP" start "$RUN" "$IP" "$PROCS" > "$OUT/control-plane.log" 2>&1 \
    || { log "stock control plane did not start"; cat "$OUT/control-plane.log"; exit 1; }
  sampler "$RUN/client-admin" & PIDS+=($!)
  fleet_start "$RUN"
  kwok_cpu & PIDS+=($!)
  driver "$RUN/kubeconfig-admin"
  ;;
esac
