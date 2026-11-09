#!/usr/bin/env bash
# The Kubernetes conformance suite against the north door, and the same
# suite against a stock control plane (a real etcd behind the same
# kube-apiserver flags, kube-scheduler) with the same kwok nodes, so what
# kwok cannot do (exec, logs, networking) is told apart from what the
# seam gets wrong: a test is Karavel's failure only if it passes stock.
#
# Usage: hack/north/e2e.sh <karavel|stock> [label-filter]
# Env: NODES (10 kwok nodes, untainted so test pods schedule), PROCS (2 kwok
# processes), E2E_PROCS (4 ginkgo workers), RUN (target/e2e-<backend>),
# E2E (target/tools/e2e/kubernetes/test/bin), TIMEOUT (3h).
# Default filter: the Conformance tests of the SIGs a control plane can
# answer with fake nodes; sig-node, sig-storage and sig-network need real
# kubelets.
set -euo pipefail
cd "$(dirname "$0")/../.."
BACKEND=$1
FILTER=${2:-'Conformance && (sig-api-machinery || sig-apps || sig-auth || sig-scheduling || sig-instrumentation || sig-architecture)'}
NODES=${NODES:-10}; PROCS=${PROCS:-2}; E2E_PROCS=${E2E_PROCS:-4}
RUN=${RUN:-target/e2e-$BACKEND}
E2E=${E2E:-target/tools/e2e/kubernetes/test/bin}
TIMEOUT=${TIMEOUT:-3h}
[ -x "$E2E/e2e.test" ] || { echo "no $E2E/e2e.test: hack/fetch-tools.sh e2e" >&2; exit 1; }
K="target/tools/kubectl --kubeconfig $PWD/$RUN/apiserver/kubeconfig-admin"

hack/north/control-plane.sh stop "$RUN" > /dev/null 2>&1 || true
rm -rf "$RUN"; mkdir -p "$RUN/report"
trap '[ "${KEEP:-0}" = 1 ] || hack/north/control-plane.sh stop "$RUN" > /dev/null' EXIT
BACKEND=$BACKEND hack/north/control-plane.sh start "$RUN" "$PROCS"
for _ in $(seq 1 120); do $K get --raw /readyz >/dev/null 2>&1 && break; sleep 0.5; done

# Nodes: the kwok shape without the kwok taint, so the suite's pods land
# on them like on any node.
for i in $(seq 0 $((NODES - 1))); do
cat <<YAML
---
apiVersion: v1
kind: Node
metadata:
  name: kwok-node-$i
  annotations: {node.alpha.kubernetes.io/ttl: "300", kwok.x-k8s.io/node: fake}
  labels: {kubernetes.io/arch: amd64, kubernetes.io/os: linux, kubernetes.io/hostname: kwok-node-$i,
           kubernetes.io/role: agent, node-role.kubernetes.io/agent: "", type: kwok, kwok-group: "$((i % PROCS))"}
status:
  capacity: {cpu: "32", memory: 256Gi, pods: "110"}
  allocatable: {cpu: "32", memory: 256Gi, pods: "110"}
  nodeInfo: {architecture: amd64, operatingSystem: linux, kubeletVersion: fake, kubeProxyVersion: fake}
YAML
done | $K apply -f - > /dev/null
for _ in $(seq 1 120); do
  ready=$($K get nodes --no-headers 2>/dev/null | awk '$2=="Ready"' | wc -l)
  [ "$ready" -ge "$NODES" ] && break
  sleep 0.5
done
echo "$BACKEND: $ready/$NODES nodes Ready; running e2e with filter: $FILTER"
[ "$ready" -ge "$NODES" ] || { $K get nodes; exit 1; }

# The framework reads the kubeconfig's certificate paths against its own
# working directory, so give it absolute ones.
sed "s#: \(ca.pem\|client-[a-z-]*.pem\)#: $PWD/$RUN/apiserver/\1#" "$RUN/apiserver/kubeconfig-admin" > "$RUN/apiserver/kubeconfig-e2e"
# The suite shells out to kubectl (sig-cli, and a few others).
export PATH="$PWD/target/tools:$PATH"
t0=$(date +%s)
"$E2E/ginkgo" --procs="$E2E_PROCS" --no-color --timeout="$TIMEOUT" --label-filter="$FILTER" \
  --junit-report="$RUN/report/junit.xml" --output-dir="$RUN/report" --poll-progress-after=0 \
  "$E2E/e2e.test" -- --provider=skeleton --kubeconfig="$PWD/$RUN/apiserver/kubeconfig-e2e" \
  --minStartupPods=-1 --allowed-not-ready-nodes=-1 --disable-log-dump=true --dump-logs-on-failure=false \
  --report-dir="$PWD/$RUN/report" --e2e-output-dir="$PWD/$RUN/report" --non-blocking-taints=node.kubernetes.io/not-ready \
  > "$RUN/logs/e2e.log" 2>&1 || true
echo "$BACKEND: e2e finished in $(( $(date +%s) - t0 )) s"
grep -E "^Ran [0-9]+ of|Passed \|" "$RUN/logs/e2e.log" | tail -2
# One line per failed test, sorted, for diffing the two backends.
python3 - "$RUN"/report/junit*.xml > "$RUN/report/failed.txt" <<'PY'
import sys, xml.etree.ElementTree as ET
failed = set()
for f in sys.argv[1:]:
    root = ET.parse(f).getroot()
    failed |= {tc.get("name") for tc in root.iter("testcase") if tc.find("failure") is not None}
failed = sorted(failed)
print("\n".join(failed))
PY
echo "$BACKEND: $(grep -c . "$RUN/report/failed.txt") failed; list in $RUN/report/failed.txt"
