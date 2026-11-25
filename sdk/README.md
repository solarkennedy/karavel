# The Karavel SDK (Go)

Tier B of `docs/ARCHITECTURE.md` §6a: controllers outside the gateway's
process, in Go, that do not speak HTTP. A client of the gateway's SDK
door (`karavel-bench gateway --sdk-socket <path>`,
`crates/karavel-gateway/src/sdk.rs`) on the same machine: it maps the
store's arena and watch ring read-only and reads objects in place, and
writes batches through a staging region. Standard library only on the
data path; no cgo. Design, the pod comparison and the measurement:
`docs/phase1b/sdk-2026-11-10.md`. What a write through the door skips:
`docs/COMPATIBILITY.md` §4.

| Package | |
|---|---|
| `github.com/solarkennedy/karavel/sdk` | `Client` (`Dial`, `List`, `Read`, `ReadRing`, `Fetch`, `Batch`), and `Follower` / `Store[T]`: typed stores kept current from the ring, with change handlers and `WaitFor(index)` to read your own writes |
| `github.com/solarkennedy/karavel/sdk/kube` | kind codes, stored encodings and keys for Pods, Namespaces, ReplicaSets, Events |
| `github.com/solarkennedy/karavel/sdk/replicaset` | the ReplicaSet controller |
| `github.com/solarkennedy/karavel/sdk/cmd/karavel-controllers` | runs it: `karavel-controllers --sdk-socket <path> [--burst 2000] [--workers 4] [--events=true]` |

```
cd sdk && go test ./... && go build -o ../target/sdk/karavel-controllers ./cmd/karavel-controllers
SDK=1 hack/north/smoke.sh          # the Phase 1 acceptance pass with this controller making the pods
hack/sdk/compare.sh                # a pod from each tier, field by field
hack/sdk/bench.sh b 20000 200      # 20,000 pods from one ReplicaSet; `a` for the stock controller
```

A minimal reader:

```go
c, _ := sdk.Dial("/run/karavel/sdk.sock", 0)
f := sdk.NewFollower(c)
pods := sdk.NewStore(f, kube.Pods)
pods.OnChange(func(old, cur *corev1.Pod) { /* in log order */ })
_ = f.Start()                       // lists, then follows the ring

b := c.NewBatch()
_ = kube.PutPod(b, pod, 0)          // 0: create; a version: update at it; sdk.Any
res, _ := b.Commit()                // one round trip, one group commit
_ = f.WaitFor(res[0].RV)            // the stores now reflect the write
```

The SDK and the gateway are built from the same tree: the layouts are
the build's (`sdk.ABI`), checked at connect.
