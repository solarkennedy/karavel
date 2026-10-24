#!/usr/bin/env bash
# Run stock kubelet against the Karavel gateway with a fake CRI.
# Usage: hack/run-kubelet.sh [kubelet-binary]
# Starts the gateway (TLS, mints a node cert) and the fake CRI in the
# background, writes the kubelet config, then prints the kubelet command,
# which needs root.
set -euo pipefail
cd "$(dirname "$0")/.."
KUBELET=${1:-kubelet}
NODE=${NODE:-$(hostname)}
RUN=$PWD/target/kubelet-run
mkdir -p "$RUN"
cargo build --release -p karavel-bench >/dev/null
(cd hack/fakecri && go build -o ../../target/fakecri .)
pkill -x karavel-bench 2>/dev/null || true
pkill -x fakecri 2>/dev/null || true
./target/release/karavel-bench gateway --listen 127.0.0.1:6443 --client "system:node:$NODE" \
  --run-dir "$RUN/gateway" --stats-secs 10 > "$RUN/gateway.log" 2>&1 &
./target/fakecri --endpoint "unix://$RUN/cri.sock" > "$RUN/fakecri.log" 2>&1 &
sleep 1
cat > "$RUN/kubelet-config.yaml" <<YAML
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
authentication:
  anonymous: {enabled: true}
  webhook: {enabled: false}
authorization: {mode: AlwaysAllow}
containerRuntimeEndpoint: unix://$RUN/cri.sock
cgroupDriver: cgroupfs
cgroupsPerQOS: false
enforceNodeAllocatable: []
failSwapOn: false
failCgroupV1: false
staticPodPath: $RUN/static-pods
nodeLeaseDurationSeconds: 40
healthzPort: 0
readOnlyPort: 0
port: 10250
serializeImagePulls: false
YAML
mkdir -p "$RUN/static-pods"
echo "gateway: https://127.0.0.1:6443  kubeconfig: $RUN/gateway/kubeconfig-0"
echo "fake CRI: unix://$RUN/cri.sock"
echo
echo "Run kubelet (needs root):"
echo "  sudo $KUBELET --config=$RUN/kubelet-config.yaml --kubeconfig=$RUN/gateway/kubeconfig-0 --hostname-override=$NODE --root-dir=$RUN/root --cert-dir=$RUN/root/pki --v=2"
echo
echo "Then watch: tail -f $RUN/gateway.log"
