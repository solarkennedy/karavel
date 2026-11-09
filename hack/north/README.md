# The north door

Stock `kube-apiserver` and `kube-controller-manager` over the Karavel
gateway's store, through the etcd v3 API the gateway serves on a unix
socket (`karavel-bench gateway --etcd-socket`). Design and results:
`docs/phase1/north-door-2026-11-08.md`.

```
hack/fetch-tools.sh                       # kube-apiserver, kube-controller-manager, kubectl, kwok
cargo build --release -p karavel-bench
hack/north/control-plane.sh start target/north-run 2   # gateway :6443, apiserver :6444, controller manager, 2 kwok procs
export KUBECONFIG=$PWD/target/north-run/apiserver/kubeconfig-admin
target/tools/kubectl get --raw /readyz; target/tools/kubectl get ns
hack/north/control-plane.sh stop target/north-run
```

`hack/north/smoke.sh [nodes] [replicas]` runs the acceptance pass: nodes
and a Deployment through `kubectl`, pods by the controller manager,
scheduling by Karavel, Running by kwok, scale-down, delete through the
garbage collector. `DATA=<dir>` makes the store durable (restart with the
same directory and everything is back). `KARAVEL_ETCD_TRACE=1` prints
every etcd request the apiserver makes to the gateway log.
