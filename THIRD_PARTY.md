# Third-party files

Karavel carries these files from other projects. Each keeps its original
license; none of the projects ships a NOTICE file. The Apache License 2.0
text is in [`LICENSE`](LICENSE).

| Path | From | Version | License |
|---|---|---|---|
| `crates/karavel-k8s-proto/proto/k8s.io/` | [`kubernetes/api`](https://github.com/kubernetes/api), [`kubernetes/apimachinery`](https://github.com/kubernetes/apimachinery) `generated.proto` files | `v0.37.1` | Apache-2.0 |
| `crates/karavel-gateway/proto/etcd/` | [`etcd-io/etcd`](https://github.com/etcd-io/etcd) `api/` protos, with the HTTP and OpenAPI annotations stripped | `v3.6.16` | Apache-2.0 |
| `crates/karavel-bench/scheduler_perf/` | [`kubernetes/kubernetes`](https://github.com/kubernetes/kubernetes) `test/integration/scheduler_perf` workload configs and templates | `f78e7223` | Apache-2.0 |
| `crates/karavel-bench/kwok-stages/` | [`kubernetes-sigs/kwok`](https://github.com/kubernetes-sigs/kwok) `kustomize/stage` files, verbatim | `v0.8.0` | Apache-2.0 |
| `vendor/prost-reflect/` | [`prost-reflect`](https://github.com/andrewhickman/prost-reflect), patched: `DescriptorPoolInner` is cache-line aligned (see the `[patch.crates-io]` comment in `Cargo.toml`) | `0.16.5` | MIT or Apache-2.0 (its own `LICENSE-*` files) |

The `hack/vendor-*.sh` scripts fetch the first four again at the version
named in their `VERSION` or `SHA` file.
