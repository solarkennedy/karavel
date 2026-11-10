# Shared by the hack/sdk scripts: kwok-shaped nodes through the apiserver.
# $K is kubectl against the apiserver, $PROCS the kwok process count.
make_nodes() {
  local n=$1 pods=${2:-110} i
  for i in $(seq 0 $((n - 1))); do
cat <<YAML
---
apiVersion: v1
kind: Node
metadata:
  name: kwok-node-$i
  annotations: {node.alpha.kubernetes.io/ttl: "300", kwok.x-k8s.io/node: fake}
  labels: {kubernetes.io/arch: amd64, kubernetes.io/os: linux, kubernetes.io/hostname: kwok-node-$i,
           kubernetes.io/role: agent, node-role.kubernetes.io/agent: "", type: kwok, kwok-group: "$((i % PROCS))"}
spec:
  taints: [{key: kwok.x-k8s.io/node, value: fake, effect: NoSchedule}]
status:
  capacity: {cpu: "64", memory: 512Gi, pods: "$pods"}
  allocatable: {cpu: "64", memory: 512Gi, pods: "$pods"}
  nodeInfo: {architecture: amd64, operatingSystem: linux, kubeletVersion: fake, kubeProxyVersion: fake}
  phase: Running
YAML
  done | $K apply -f - > /dev/null
  local ready=0
  for _ in $(seq 1 240); do
    ready=$($K get nodes --no-headers 2>/dev/null | awk '$2=="Ready"' | wc -l)
    [ "$ready" -ge "$n" ] && return 0
    sleep 0.5
  done
  echo "nodes Ready: $ready/$n" >&2; return 1
}
