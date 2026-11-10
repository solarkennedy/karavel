# The north door

Stock `kube-apiserver` and `kube-controller-manager` over the Karavel
gateway's store, through the etcd v3 API the gateway serves on a unix
socket (`karavel-bench gateway --etcd-socket`); the gateway in front of
the apiserver as an authenticating proxy, so a node needs only the
gateway (`--apiserver`, front-proxy request headers). Design and
results: `docs/phase1/`.

```
hack/fetch-tools.sh                       # kube-apiserver, kube-controller-manager, kubectl, kwok, etcd
cargo build --release -p karavel-bench
hack/north/control-plane.sh start target/north-run 2   # gateway :6443, apiserver :6444 (Node,RBAC, stock admission + NodeRestriction), controller manager, 2 kwok procs
export KUBECONFIG=$PWD/target/north-run/apiserver/kubeconfig-admin
target/tools/kubectl get --raw /readyz; target/tools/kubectl get ns
target/tools/kubectl --kubeconfig target/north-run/gateway/kubeconfig-2 get deployments -A   # through the gateway: forwarded
hack/north/control-plane.sh stop target/north-run
```

`hack/north/smoke.sh [nodes] [replicas]` runs the acceptance pass: nodes
and a Deployment through `kubectl`, pods by the controller manager,
scheduling by Karavel, Running by kwok, scale-down, delete through the
garbage collector; pods served by the gateway and Deployments forwarded
through the same gateway endpoint; a TokenRequest as a node identity
(its own pod allowed, another node's forbidden by the apiserver's Node
authorizer); the gateway's own node authorizer. `DATA=<dir>` makes the
store durable (restart with the same directory and everything is back).
`KARAVEL_ETCD_TRACE=1` prints every etcd request the apiserver makes to
the gateway log. `EXTRA_CLIENTS=system:node:<name>` mints more gateway
identities.

`hack/north/e2e.sh karavel` runs the Kubernetes conformance suite
(sig-api-machinery, apps, auth, scheduling, instrumentation,
architecture; the SIGs that do not need a real kubelet) on kwok nodes
against the north door, and `hack/north/e2e.sh stock` the same suite
against the baseline, `BACKEND=stock` in `control-plane.sh`: a real etcd
on the same socket, the same apiserver flags, the stock kube-scheduler.
A test is Karavel's failure only if it passes stock; `report/failed.txt`
on each side is the diff's input. The suite's binaries come from the
release's `kubernetes-test-linux-amd64.tar.gz` unpacked at
`target/tools/e2e/kubernetes/test/bin` (`e2e.test`, `ginkgo`).

`SDK=1 hack/north/control-plane.sh start <run-dir> [kwok-procs]` (and
`SDK=1 hack/north/smoke.sh`, `SDK=1 hack/north/e2e.sh karavel`) runs the
ReplicaSet controller on the gateway's SDK door instead of in
`kube-controller-manager`: the gateway gets `--sdk-socket
<run-dir>/sdk.sock`, the controller manager `-replicaset-controller`,
and `target/sdk/karavel-controllers` (built from `sdk/`, Go 1.26) is
started beside them. `hack/sdk/compare.sh` diffs a pod from each tier;
`hack/sdk/bench.sh <a|b> [replicas] [nodes]` times the pod production
path under each. Design and results: `docs/phase1b/`.
