#!/usr/bin/env bash
# The north door (ARCHITECTURE.md §3, Phase 1): the stock kube-apiserver
# and kube-controller-manager over the Karavel gateway's store. The
# gateway serves the etcd v3 API on a unix socket (`karavel-bench gateway
# --etcd-socket`), the stock kube-apiserver is pointed at it with
# `--etcd-servers=unix://etcd.sock`, and everything it writes is the same
# store the gateway serves to kubelet and kwok, with the in-process
# scheduler and node lifecycle controller. No etcd, no kube-scheduler.
#
# Ports: the gateway (nodes) on 6443, the apiserver (kubectl, controllers)
# on 6444; each has its own dev CA. What the gateway does not serve it
# forwards to the apiserver as the caller (front-proxy request headers),
# so a node needs only the gateway. The apiserver runs its stock admission
# set plus NodeRestriction, with Node,RBAC authorization.
#
# Usage: hack/north/control-plane.sh start <run-dir> [kwok-procs]
#        hack/north/control-plane.sh stop <run-dir>
#        hack/north/control-plane.sh status <run-dir>
# Env: BACKEND (karavel, the default: the gateway's seam; stock: a real
# etcd on the same socket plus kube-scheduler, the baseline for the
# conformance comparison, every apiserver flag the same),
# TOOLS (target/tools), KARAVEL_BENCH (target/release/karavel-bench),
# DATA (unset: in-memory store; a directory: durable log there),
# CONTROLLERS (the kube-controller-manager set; default below), WORKERS (4),
# EXTRA_CLIENTS (more gateway identities, comma separated),
# SDK (1: the gateway serves the SDK door on <run-dir>/sdk.sock and the
# ReplicaSet controller runs on it, Tier B, target/sdk/karavel-controllers
# built from sdk/, with kube-controller-manager's own turned off),
# SDK_ARGS (more flags for karavel-controllers), KCM_QPS (1000),
# GATEWAY_ARGS (more flags for the gateway),
# REPLICAS (N > 0: the store is a Raft cluster of N (docs/phase2); the
# gateway here is replica 1 and prefers to lead, replicas 2..N are bare
# gateways on 127.0.0.1:646<i>, peers on 746<i>, data in $DATA-<i>;
# DATA defaults to <run-dir>/data), VOLUME_SCHEDULER (1: pods that use
# PersistentVolumeClaims are handed to a stock kube-scheduler, which
# knows volume binding and volume zones and Karavel's scheduler does
# not: an admission policy gives such a pod the schedulerName
# karavel-volume-scheduler as it is created, and a kube-scheduler runs
# under that name), GATEWAY_ADVERTISE (127.0.0.1:6443: the address in
# the gateway's certificate and kubeconfigs, for nodes on other
# machines; hack/north/nas-node.sh), LEADER (which replica asks to lead,
# default 1; another puts the gateway with the north door and the nodes
# beside a follower, its Lease calls passed to the leader).
set -euo pipefail
cd "$(dirname "$0")/../.."
unset GOMAXPROCS
TOOLS=${TOOLS:-target/tools}
KB=${KARAVEL_BENCH:-target/release/karavel-bench}
WORKERS=${WORKERS:-4}
BACKEND=${BACKEND:-karavel}
SDK=${SDK:-0}
KCM_QPS=${KCM_QPS:-1000}
REPLICAS=${REPLICAS:-0}
LEADER=${LEADER:-1}
VOLUME_SCHEDULER=${VOLUME_SCHEDULER:-0}
# Everything upstream runs by default except what Karavel does itself
# (node lifecycle) or what needs a cloud or a CNI.
if [ "$BACKEND" = stock ]; then
  CONTROLLERS=${CONTROLLERS:-*,-node-ipam-controller}
else
  CONTROLLERS=${CONTROLLERS:-*,-node-lifecycle-controller,-taint-eviction-controller,-node-ipam-controller}
  [ "$SDK" = 1 ] && CONTROLLERS="$CONTROLLERS,-replicaset-controller"
fi

# Anything left from an earlier run (a run dir removed before `stop`, a
# killed shell): ours are the only processes with these arguments.
kill_stale() {
  local p
  for p in $(pgrep -f 'kube-apiserver --etcd-servers=unix://etcd.sock' ; pgrep -f 'karavel-bench gateway .*--etcd-socket' ; pgrep -f 'kube-controller-manager --kubeconfig=.*/apiserver/kubeconfig-system_kube-controller-manager' ; pgrep -f 'etcd --name north' ; pgrep -f 'karavel-controllers --sdk-socket' ; pgrep -f 'karavel-bench gateway .*--raft-id' ; pgrep -f 'kube-scheduler --config=.*/apiserver/scheduler-config.yaml'); do
    kill -9 "$p" 2>/dev/null || true
  done
  pkill -x kwok 2>/dev/null || true
}

cmd=$1; shift
case "$cmd" in
start)
  RUN=$1; PROCS=${2:-0}
  kill_stale
  for _ in $(seq 1 20); do ss -ltn 2>/dev/null | grep -q -E ':(6443|6444) ' || break; sleep 0.5; done
  mkdir -p "$RUN/logs" "$RUN/apiserver" "$RUN/front-proxy"
  RUN=$(cd "$RUN" && pwd)
  # Gateway client identities: kwok-0..N-1 (kubeconfig-<g>), admin
  # (kubeconfig-<N>), then EXTRA_CLIENTS (kubeconfig-<N+1>...), e.g.
  # system:node:<name> for a kubelet-shaped caller.
  CLIENTS=admin
  [ "$PROCS" -gt 0 ] && CLIENTS=$(seq -s, -f 'kwok-%g' 0 $((PROCS - 1))),admin
  [ -n "${EXTRA_CLIENTS:-}" ] && CLIENTS="$CLIENTS,$EXTRA_CLIENTS"

  # 1. The apiserver's own CA, serving cert, admin and controller-manager
  # identities; and the front-proxy CA with the gateway's client identity,
  # which the apiserver trusts to assert X-Remote-User/-Group.
  "$KB" certs --dir "$RUN/apiserver" --advertise "127.0.0.1:6444" \
    --client "admin@system:masters,system:kube-controller-manager@system:kube-controller-manager,system:kube-scheduler@system:kube-scheduler" > /dev/null
  "$KB" certs --dir "$RUN/front-proxy" --advertise "127.0.0.1:6444" \
    --client "front-proxy-client@karavel" > /dev/null
  [ -f "$RUN/apiserver/sa.key" ] || openssl genrsa -out "$RUN/apiserver/sa.key" 2048 2>/dev/null
  openssl rsa -in "$RUN/apiserver/sa.key" -pubout -out "$RUN/apiserver/sa.pub" 2>/dev/null

  if [ "$BACKEND" = stock ]; then
    # 2'. The baseline: a real etcd on the same socket, kwok on the
    # apiserver (as system:masters: kwok's identities are not node-shaped).
    KWOK_CLIENTS=""
    [ "$PROCS" -gt 0 ] && KWOK_CLIENTS=$(seq -s, -f 'kwok-%g@system:masters' 0 $((PROCS - 1)))
    "$KB" certs --dir "$RUN/apiserver" --advertise "127.0.0.1:6444" \
      --client "system:kube-scheduler@system:kube-scheduler${KWOK_CLIENTS:+,$KWOK_CLIENTS}" > /dev/null
    for g in $(seq 0 $((PROCS - 1))); do ln -sf "kubeconfig-kwok-$g" "$RUN/apiserver/kubeconfig-$g"; done
    mkdir -p "$RUN/etcd"
    (cd "$RUN" && nohup "$OLDPWD/$TOOLS/etcd" --name north --data-dir "$RUN/etcd" \
      --listen-client-urls unix://etcd.sock --advertise-client-urls http://127.0.0.1:2379 \
      --listen-peer-urls http://127.0.0.1:2380 --quota-backend-bytes 8589934592 --auto-compaction-retention 10m \
      > "$RUN/logs/etcd.log" 2>&1 &
     echo $! > "$RUN/etcd.pid")
    for _ in $(seq 1 60); do [ -S "$RUN/etcd.sock" ] && break; sleep 0.5; done
    [ -S "$RUN/etcd.sock" ] || { echo "etcd did not start; see $RUN/logs/etcd.log" >&2; exit 1; }
  else
  # 2-. The other replicas, if the store is replicated.
  RAFT_ARGS=""
  if [ "$REPLICAS" -gt 0 ]; then
    DATA=${DATA:-$RUN/data}
    PEERS=$(for i in $(seq 1 "$REPLICAS"); do printf '%s=127.0.0.1:746%s,' "$i" "$i"; done); PEERS=${PEERS%,}
    campaign() { [ "$LEADER" != "$1" ] || echo --raft-campaign; }
    RAFT_ARGS="--raft-id 1 --raft-listen 127.0.0.1:7461 --raft-peers $PEERS $(campaign 1)"
    for i in $(seq 2 "$REPLICAS"); do
      nohup "$KB" gateway --scheduler --tls false --listen "127.0.0.1:646$i" --workers 2 \
        --run-dir "$RUN/replica-$i" --data-dir "$DATA-$i" --stats-secs 30 \
        --raft-id "$i" --raft-listen "127.0.0.1:746$i" --raft-peers "$PEERS" $(campaign "$i") ${GATEWAY_ARGS:-} \
        > "$RUN/logs/replica-$i.log" 2>&1 &
      echo $! > "$RUN/replica-$i.pid"
    done
  fi
  # 2. The gateway, with the etcd seam on $RUN/etcd.sock and everything it
  # does not serve forwarded to the apiserver as the caller.
  nohup "$KB" gateway --scheduler --tls true --listen 0.0.0.0:6443 --advertise "${GATEWAY_ADVERTISE:-127.0.0.1:6443}" \
    --workers "$WORKERS" --client "$CLIENTS" --run-dir "$RUN/gateway" \
    --etcd-socket "$RUN/etcd.sock" ${DATA:+--data-dir "$DATA"} --stats-secs "${STATS_SECS:-30}" \
    $([ "$SDK" = 1 ] && echo "--sdk-socket $RUN/sdk.sock") $RAFT_ARGS ${GATEWAY_ARGS:-} \
    --apiserver https://127.0.0.1:6444 --apiserver-ca "$RUN/apiserver/ca.pem" \
    --apiserver-cert "$RUN/front-proxy/client-front-proxy-client.pem" \
    --apiserver-key "$RUN/front-proxy/client-front-proxy-client-key.pem" \
    > "$RUN/logs/gateway.log" 2>&1 &
  echo $! > "$RUN/gateway.pid"
  for _ in $(seq 1 60); do grep -q '^gateway serving' "$RUN/logs/gateway.log" 2>/dev/null && break; sleep 0.5; done
  grep -q '^gateway serving' "$RUN/logs/gateway.log" || { echo "gateway did not start; see $RUN/logs/gateway.log" >&2; exit 1; }
  if [ "$REPLICAS" -gt 0 ]; then
    LLOG=$RUN/logs/gateway.log; [ "$LEADER" = 1 ] || LLOG=$RUN/logs/replica-$LEADER.log
    leads() { [ "$(grep -E "^replica $LEADER: (leading|no longer leading)" "$LLOG" | tail -1)" = "replica $LEADER: leading" ]; }
    for _ in $(seq 1 120); do leads && break; sleep 0.25; done
    leads || { echo "replica $LEADER did not come to lead; see $LLOG" >&2; exit 1; }
  fi
  [ -S "$RUN/etcd.sock" ] || { echo "no etcd socket at $RUN/etcd.sock" >&2; exit 1; }
  fi

  # 3. Stock kube-apiserver. The socket path is relative and the working
  # directory is $RUN: the apiserver's preflight dials `unix://<host>` and
  # takes an absolute path for a host name.
  # The endpoint reconciler refuses a loopback advertise address; the
  # first host address is advertised, everything still listens locally.
  IP=${ADVERTISE_IP:-$(hostname -I | awk '{print $1}')}
  (cd "$RUN" && nohup "$OLDPWD/$TOOLS/kube-apiserver" \
    --etcd-servers=unix://etcd.sock \
    --bind-address=127.0.0.1 --secure-port=6444 --advertise-address="$IP" \
    --tls-cert-file="$RUN/apiserver/server.pem" --tls-private-key-file="$RUN/apiserver/server-key.pem" \
    --client-ca-file="$RUN/apiserver/ca.pem" \
    --kubelet-client-certificate="$RUN/apiserver/client-admin.pem" --kubelet-client-key="$RUN/apiserver/client-admin-key.pem" \
    --kubelet-preferred-address-types=InternalIP,Hostname \
    --requestheader-client-ca-file="$RUN/front-proxy/ca.pem" --requestheader-allowed-names=front-proxy-client \
    --requestheader-username-headers=X-Remote-User --requestheader-group-headers=X-Remote-Group \
    --requestheader-extra-headers-prefix=X-Remote-Extra- \
    --authorization-mode=Node,RBAC \
    --service-account-key-file="$RUN/apiserver/sa.pub" --service-account-signing-key-file="$RUN/apiserver/sa.key" \
    --service-account-issuer=https://kubernetes.default.svc \
    --service-cluster-ip-range=10.96.0.0/12 \
    --enable-admission-plugins=NodeRestriction \
    --enable-priority-and-fairness=false \
    --profiling=false \
    > "$RUN/logs/kube-apiserver.log" 2>&1 &
   echo $! > "$RUN/kube-apiserver.pid")
  for _ in $(seq 1 120); do
    curl -sk --cert "$RUN/apiserver/client-admin.pem" --key "$RUN/apiserver/client-admin-key.pem" \
      "https://127.0.0.1:6444/healthz" 2>/dev/null | grep -q ok && break
    kill -0 "$(cat "$RUN/kube-apiserver.pid")" 2>/dev/null || break
    sleep 1
  done
  curl -sk --cert "$RUN/apiserver/client-admin.pem" --key "$RUN/apiserver/client-admin-key.pem" "https://127.0.0.1:6444/healthz" 2>/dev/null | grep -q ok \
    || { echo "kube-apiserver did not come up; see $RUN/logs/kube-apiserver.log" >&2; tail -20 "$RUN/logs/kube-apiserver.log" >&2; exit 1; }

  # 4. Stock kube-controller-manager against the apiserver.
  nohup "$TOOLS/kube-controller-manager" \
    --kubeconfig="$RUN/apiserver/kubeconfig-system_kube-controller-manager" \
    --authentication-kubeconfig="$RUN/apiserver/kubeconfig-system_kube-controller-manager" \
    --authorization-kubeconfig="$RUN/apiserver/kubeconfig-system_kube-controller-manager" \
    --controllers="$CONTROLLERS" \
    --service-account-private-key-file="$RUN/apiserver/sa.key" --root-ca-file="$RUN/apiserver/ca.pem" \
    --kube-api-qps="$KCM_QPS" --kube-api-burst=$((KCM_QPS * 2)) \
    --leader-elect=false --secure-port=0 --use-service-account-credentials=true \
    > "$RUN/logs/kube-controller-manager.log" 2>&1 &
  echo $! > "$RUN/kube-controller-manager.pid"

  if [ "$BACKEND" = stock ]; then
    # 4'. Stock kube-scheduler, upstream defaults.
    cat > "$RUN/apiserver/scheduler-config.yaml" <<YAML
apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
clientConnection:
  kubeconfig: $RUN/apiserver/kubeconfig-system_kube-scheduler
leaderElection:
  leaderElect: false
YAML
    nohup "$TOOLS/kube-scheduler" --config="$RUN/apiserver/scheduler-config.yaml" \
      --authentication-kubeconfig="$RUN/apiserver/kubeconfig-system_kube-scheduler" \
      --authorization-kubeconfig="$RUN/apiserver/kubeconfig-system_kube-scheduler" \
      --secure-port=0 --v=1 > "$RUN/logs/kube-scheduler.log" 2>&1 &
    echo $! > "$RUN/kube-scheduler.pid"
    [ "$PROCS" -gt 0 ] && hack/stock/kwok-local.sh start "$RUN/apiserver" "$PROCS" > /dev/null
    echo "north door (stock baseline) up: kubectl --kubeconfig $RUN/apiserver/kubeconfig-admin (apiserver https://127.0.0.1:6444 over etcd); kwok procs: $PROCS"
    exit 0
  fi
  # 4a. The hand-off for pods with volumes: the policy that renames
  # their scheduler at admission, and the stock scheduler under that
  # name. It schedules nothing else: no other pod carries the name.
  if [ "$VOLUME_SCHEDULER" = 1 ]; then
    K="$TOOLS/kubectl --kubeconfig $RUN/apiserver/kubeconfig-admin"
    for _ in $(seq 1 60); do $K get --raw /readyz > /dev/null 2>&1 && break; sleep 0.5; done
    $K apply -f hack/north/volume-handoff.yaml > /dev/null
    cat > "$RUN/apiserver/volume-scheduler-config.yaml" <<YAML
apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
clientConnection:
  kubeconfig: $RUN/apiserver/kubeconfig-system_kube-scheduler
leaderElection:
  leaderElect: false
profiles:
- schedulerName: karavel-volume-scheduler
YAML
    nohup "$TOOLS/kube-scheduler" --config="$RUN/apiserver/volume-scheduler-config.yaml" \
      --authentication-kubeconfig="$RUN/apiserver/kubeconfig-system_kube-scheduler" \
      --authorization-kubeconfig="$RUN/apiserver/kubeconfig-system_kube-scheduler" \
      --secure-port=0 --v=1 > "$RUN/logs/kube-scheduler.log" 2>&1 &
    echo $! > "$RUN/kube-scheduler.pid"
  fi
  # 4b. The Tier B controllers on the SDK door.
  if [ "$SDK" = 1 ]; then
    [ -x target/sdk/karavel-controllers ] || (cd sdk && go build -o ../target/sdk/karavel-controllers ./cmd/karavel-controllers)
    nohup target/sdk/karavel-controllers --sdk-socket "$RUN/sdk.sock" ${SDK_ARGS:-} \
      > "$RUN/logs/karavel-controllers.log" 2>&1 &
    echo $! > "$RUN/karavel-controllers.pid"
  fi
  # 5. kwok against the gateway, if asked.
  if [ "$PROCS" -gt 0 ]; then
    hack/stock/kwok-local.sh start "$RUN/gateway" "$PROCS" > /dev/null
  fi
  echo "north door up: kubectl --kubeconfig $RUN/apiserver/kubeconfig-admin (apiserver https://127.0.0.1:6444); gateway https://127.0.0.1:6443 (nodes, kubeconfig-<g> in $RUN/gateway); kwok procs: $PROCS"
  ;;
stop)
  RUN=$1
  hack/stock/kwok-local.sh stop "$RUN/gateway" > /dev/null 2>&1 || true
  hack/stock/kwok-local.sh stop "$RUN/apiserver" > /dev/null 2>&1 || true
  kill_stale
  for p in karavel-controllers kube-controller-manager kube-scheduler kube-apiserver gateway replica-2 replica-3 replica-4 replica-5 etcd; do
    [ -f "$RUN/$p.pid" ] || continue
    pid=$(cat "$RUN/$p.pid")
    kill "$pid" 2>/dev/null || true
    for _ in $(seq 1 20); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
    kill -9 "$pid" 2>/dev/null || true
    rm -f "$RUN/$p.pid"
  done
  echo stopped
  ;;
status)
  RUN=$1
  for p in gateway etcd kube-apiserver kube-scheduler kube-controller-manager karavel-controllers; do
    [ -f "$RUN/$p.pid" ] || continue
    if [ -f "$RUN/$p.pid" ] && kill -0 "$(cat "$RUN/$p.pid")" 2>/dev/null; then echo "$p: running ($(cat "$RUN/$p.pid"))"; else echo "$p: down"; fi
  done
  ;;
*) echo "usage: $0 start <run-dir> [kwok-procs] | stop <run-dir> | status <run-dir>" >&2; exit 2;;
esac
