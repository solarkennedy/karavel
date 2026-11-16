# To a drop-in replacement: the work list

Written 2026-11-11 from `COMPATIBILITY.md`, `phase1/conformance` and the
"Still open" list of `phase2/replication`. Worked top to bottom, one
item at a time; an item is ticked when it is committed with its test
and the documents that described the gap are updated. Each item that
fixes behaviour gets a check that fails first.

## 1. Replication: correctness and operation

- [x] 1.1 **Divergence check while running.** Done 2026-11-11
      (`phase2/replication`, "A replica that differs";
      `hack/repl/diverge-test.sh`). Left: the comparison is against the
      leader, so a wrong leader stops the cluster (a vote among the
      checksums would stop only it); a snapshot is checked after it is
      installed, not on arrival.
- [x] 1.2 **Lease forwarding.** Done 2026-11-11 (`phase2/replication`,
      "Leases from a follower"; `hack/repl/lease-test.sh`; the north
      smoke with `LEADER=2`). With it: Lease versions forward across
      leaders, and a returning replica no longer deposes the leader.
      Left: one unbatched round trip per call (Phase 2b's gateway
      tier); Leases are outside the linearizability checker.
- [x] 1.3 **Membership changes.** Done 2026-11-11 (`phase2/replication`,
      "Changing the replicas"; `hack/repl/member-test.sh`). Left:
      nothing replaces a dead replica by itself; a removed replica is
      not told.
- [x] 1.4 **Transport security.** Done 2026-11-11 (`phase2/replication`,
      "TLS between replicas"; `TLS=1` with the `hack/repl` tests). Left:
      all replicas or none (no rolling switch); rotation is a restart;
      the caller's certificate is not tied to the id it claims.
- [x] 1.5 **Single node = cluster of one.** Done 2026-11-11 as an
      import (`phase2/replication`, "From one node to a cluster";
      `hack/repl/import-test.sh`): a single-node directory started as a
      replica is taken over, versions kept, and grows. Left: retire the
      single-node path itself (a gateway without `--raft-*` still runs
      it; the Phase 0 harnesses measure it); changing a replica's
      address.
- [x] 1.6 **Loose ends.** Done 2026-11-11: object counts follow the
      published state; a write that pins no version is retried for
      10 s instead of eight times; `Retry-After` on 503.

## 2. Scheduler

- [x] 2.1 **Topology spread and inter-pod affinity from live pods.**
      Done 2026-11-11 (`karavel-gateway/src/sched.rs`;
      `hack/north/constraints.sh`). Left: counts follow binds and
      deletes, not later label changes on pods or nodes.
- [x] 2.2 **Deferred selectors.** Done 2026-11-11: every selector
      operator, `matchLabelKeys`, `mismatchLabelKeys`, `namespaceSelector`
      and `minDomains` on pod affinity and spread; required node
      affinity in full (every term, six operators, `matchFields`);
      preferred node affinity of one `In` expression. Left:
      `nodeAffinityPolicy` / `nodeTaintsPolicy`; preferred terms of
      several expressions.
- [x] 2.3 **`hostPort` and volume filters.** Done 2026-11-11:
      `hostPort` in the scheduler; pods with claims handed to a stock
      kube-scheduler by an admission policy (`hack/north/volumes.sh`)
      and refused by Karavel's own. Left: volume binding in Karavel's
      scheduler itself, if the hand-off ever costs too much.
- [x] 2.4 **Preemption.** Done 2026-11-11 (priority order, victims
      lowest first, `Preempted` events, `nominatedNodeName`;
      `hack/north/constraints.sh`). Left: PodDisruptionBudgets; pods
      with inter-pod constraints do not preempt; nominated room is not
      reserved.
- [x] 2.5 **`Binding` subresource; not-ready via the taint.** Done
      2026-11-11: `pods/binding` on the bare gateway (the apiserver's
      with a north door); cordoned and not-ready nodes closed by taint,
      so tolerations apply (`hack/north/constraints.sh`).

- [x] 2.6 **Resources beyond CPU, memory and pods** (not on the first
      list: found by the preemption conformance tests, which fill nodes
      with an extended resource). Done 2026-11-11: extended resources,
      hugepages and ephemeral-storage are counted in filtering, binding
      and preemption; a preempted pod gets the `DisruptionTarget`
      condition.

## 3. Watch and list details (south door)

- [x] 3.1 Watch bookmarks. Done 2026-11-11.
- [x] 3.2 Streaming lists (`sendInitialEvents`). Done 2026-11-11.
- [x] 3.3 `resourceVersionMatch=Exact` / list at a version. Done
      2026-11-11: the store's own version or 410. Left: paginated
      lists (`limit` / `continue`) at the south door.
- [x] 3.4 Field selectors: upstream's set per kind. Done 2026-11-11.
- [x] 3.5 Static JSON ↔ protobuf for Pod and Node (zero-value fields
      rendered as the apiserver does). Done 2026-11-15 for every kind the
      store keeps (`karavel-gateway/src/k8s_static`, tables and golden
      fixtures from `hack/protogen/gen.sh`): the bytes are the ones Go
      marshals and the JSON the one Go renders, checked on 16 fixtures
      and by diffing a running pod and node from the gateway against the
      same objects from the stock apiserver (identical; 13 and 10 lines
      apart before). A `Quantity` is written in Go's canonical form
      (`0.1` is `100m`) since 2026-11-15 (`k8s_static/quantity.rs`, 2,800
      cases from Go). A patch no longer copies the object it patches
      (2026-11-15: the patch itself is 4 to 8 times cheaper on a
      two-container pod). Left: a patch still parses the stored JSON
      into a `serde_json::Value` and encodes it back, which is now most
      of its cost (about twice the patch and its encoding together);
      patching the stored bytes needs a merge over the wire format. A
      non-canonical quantity in a protobuf body is kept as written.

## 4. Node lifecycle

- [x] 4.1 Eviction rate limit and the zone disruption modes. Done
      2026-11-11.
- [x] 4.2 Pressure conditions to Unknown; pods of a deleted node
      collected. Done 2026-11-11.

## 5. Real nodes

- [ ] 5.1 exec / attach / port-forward and logs against a real kubelet
      through the north door, checked end to end. Half done
      2026-11-11: a stock kubelet on the NAS joins the full control
      plane (`hack/north/nas-node.sh start|check`): registration, pods,
      graceful deletion, the apiserver reaching the kubelet's API with
      its client certificate checked through the control plane, node
      proxy and metrics. Its runtime there is the fake CRI, so exec,
      logs and port-forward reach the kubelet and stop at a runtime
      with nothing in it. The rest needs real containers, which are
      not to run on the NAS (it carries other services): a cloud VM or
      another machine, as do 5.2 and 5.3.
- [ ] 5.2 kube-proxy and EndpointSlice: decide and do.
- [ ] 5.3 Conformance on real kubelets (not kwok).

## 6. Evidence

- [x] 6.1 Network partitions and a slow disk in the lincheck nemesis.
      Done 2026-11-11 (`hack/repl/lincheck.sh <secs> every`). Left: a
      disk that errors or fills; packet loss short of a cut.
- [ ] 6.2 Three replicas on separate machines: kill test, lincheck,
      the 20k-pod bench.
- [ ] 6.3 Restart time and snapshot transfer at 1M objects.
- [ ] 6.4 The 1M run (`RESULTS.md`, "what the 1M run still needs").

## Staying as they are (documented departures, not on this list)

Lease renewals are not log entries; node status reports are coalesced;
Events are not durable; admission webhooks are not called on the
gateway's own paths; the SDK door bypasses admission (off by default).
`COMPATIBILITY.md` §1 and §4.
