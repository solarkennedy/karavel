# Phase 0: the gateway on the state machine

Date: 2026-10-24. Code: `crates/karavel-gateway/src/store.rs` (rewritten),
`crates/karavel-gateway/src/proto.rs` (encoder added),
`crates/karavel-core/src/state` (reverse id table, checked reads, first
index). Laptop on battery; the numbers are for comparison with the same
day's runs on the old store, not absolute.

## What changed

Until today `karavel-gateway` kept its own JSON store: a hash map per kind
under a mutex, a per-table event history for watches. It is now an adapter
over the state machine (ARCHITECTURE.md §4), which makes the three Phase 0
pieces one system for the first time:

- **One applier thread.** Every write is an `Op` on a channel. The thread
  takes whatever is queued (up to 4096), calls `Machine::apply`, answers
  each request with its log index, which is the object's
  `resourceVersion`, and bumps a `watch` channel that wakes cursors.
  Proposers (request handlers) never touch the arena for writes.
- **Reads from the published snapshot.** `get` is one table lookup and a
  copy under an epoch pin. `list` goes through the indexes for the terms
  node agents use: `spec.nodeName=X` through the node set,
  `key=value` through the label set, `metadata.name=X` through the primary
  table; anything else is a scan of the kind. A **reverse table** (dense id
  → entry) was added to the index so set members resolve to objects
  without a name lookup; it is a second copy-on-write table with its own
  root in the snapshot, one extra insert per put.
- **Watches are ring cursors.** A watch from version V reads ring records
  with index > V, resolves each to an event through a sequence-checked
  copy of the slot (`ArenaShared::copy_checked`: the seqlock protocol the
  design gives external readers, §8), decodes it once into a small cache
  shared by every cursor, and filters. An unversioned watch lists at the
  snapshot and starts the cursor at that snapshot's index, so the list and
  the stream join with no gap and no duplicate. A cursor the ring has
  overrun gets `410 Gone` and the client relists, as upstream. A record
  whose slot was recycled before the cursor reached it is skipped: the
  later record for that key carries the current state. This is the
  "status patches are coalesced" stance in COMPATIBILITY.md made concrete,
  and it is counted (`watch_skipped`).
- **Leases stay out of the log** (§4 "Heartbeats are soft state"): a
  gateway-side map with the same fast path and holder-only delivery as
  before. Everything else, Events included, goes through the machine.
- **Conflicts are the applier's.** A PUT or patch carrying a
  `resourceVersion` is checked by the applier against the current entry;
  a patch without one that races another writer is retried on the new
  state, as the apiserver retries patches. Eight retries, then 409.
- **Restart monotonicity.** `MachineOpts::first_index` starts the log at
  the current epoch millisecond so a client watching from a version it got
  from a previous gateway instance sees new events rather than a silent
  gap, until the log is durable and this is unnecessary.
- **JSON ↔ protobuf at the edge.** The arena holds protobuf (§5). The
  API still speaks JSON internally, so `proto::encode` (new) turns an
  object's JSON into the kind's message using the vendored descriptors,
  with the Kubernetes conventions inverted (`Quantity`, `Time`,
  `MicroTime`, `IntOrString`, `RawExtension`), and `decode_object` goes
  back. `resourceVersion` is never stored; the log index is spliced in on
  read.

Found on the way: Kubernetes inlines some embedded structs in JSON
(`Volume.volumeSource`, `Probe.handler`, every `LocalObjectReference`
embed, three in `resource.k8s.io`) while the proto nests them. The decoder
had this wrong since 2026-10-22; any pod with a volume or a probe from a
real kubelet would have come out with a `volumeSource` key. Both
directions now carry the list of 14 embeds taken from upstream's
`types.go`, and the round-trip test covers volumes and probes.

## Results

Same checks as the 2026-10-22 runs, same machines, new store:

| check | old store | state machine |
|---|---|---|
| `hack/kubeletsim`, 19 steps over mTLS | 19 pass | 19 pass |
| kubelet v1.37.1 on the NAS: Ready, pod (with a volume) Running, graceful delete | 0.55 s / 1.5 s | 0.56 s / 1.4 s, zero unhandled routes |
| kwok v0.8.0, 2000 nodes, 2 procs, mTLS: all Ready | 9.1 s | 10.6 s |
| lease renewals/s measured vs expected | 200 / 196 | 200 / 196 |
| 409 conflicts, unknown routes | 0, 0 | 0, 0 |
| node create into the store, /s | 15,600 | 3,900 |
| gateway CPU µs per pod (bind → Running) | 1,855 | 4,065 |
| pod bind → Running p50 (ms) | 1,678 | 2,878 |

The last three rows are the cost of the edge conversion: a dynamic
(descriptor-walking) JSON → protobuf encode per write, a dynamic decode per
read and per watch event. About 200 µs per 1 KB node on this laptop, which
is 10–20× what static generated types take.

## Findings

1. **The applier is not the cost.** Machine stats over the kwok run: apply
   is microseconds per op; batches are small because a handful of kwok
   processes propose at a time. The gateway's CPU went into
   `prost-reflect`, `serde_json`, and the strategic merge patch on JSON
   values, in that order.
2. **Protobuf for the arena is the right call, JSON is not the right edge
   format for kubelet.** kubelet sends protobuf and accepts protobuf. With
   the arena holding what it sends, its path is a memcpy plus the partial
   decode; nothing in this increment prevents that, the JSON step is only
   where today's handlers live. kwok cannot do this: it uses client-go's
   unstructured client, which is JSON only (it manages arbitrary kinds and
   patches with merge patch), so its path needs a fast JSON converter, not
   no converter.
3. **Lists without an index term are scans of the kind.** kwok's
   `list pods fieldSelector=spec.nodeName!=` is one; at 1M pods it is a
   full decode of everything, once per kwok process. Serving it from the
   snapshot is correct; serving it in reasonable time wants the
   protobuf response path (bytes out, no decode).

## Second increment, same day: the protobuf fast path

kubelet speaks protobuf both ways, so its path now has no JSON in it:

- **Bodies stored as sent.** A protobuf POST of a Pod or Node is decoded
  on the generated `prost` type, given what the apiserver sets (name
  from `generateName`, namespace, uid, creation timestamp) and the pod
  defaults (`defaults::pod_proto`, the same list as the JSON version,
  checked field by field in a test), re-encoded, and stored. Other kinds
  sent as protobuf still go through JSON; none is on the scale path.
- **Responses from arena bytes.** When the client accepts protobuf
  (kubelet does; kwok does not), a get, create, patch or delete response
  is the stored message with `metadata.resourceVersion` *merged in by
  appending an `ObjectMeta { resourceVersion }`* (protobuf merges repeated
  embedded messages), wrapped in the `runtime.Unknown` envelope. A list is
  a `<Kind>List` built the same way. No decode anywhere.
- **Protobuf watch streams.** `application/vnd.kubernetes.protobuf;stream=watch`:
  4-byte length-prefixed `WatchEvent { type, object: RawExtension { raw:
  <envelope> } }` frames, the framing `watch.go` and the protobuf
  `RawSerializer` define. Errors in the stream are a protobuf `Status`.
- **Objects carry bytes, JSON is lazy.** `Obj` holds the arena bytes and
  decodes to JSON only when a JSON client asks, once, cached on the
  object. Index keys and readiness for filtering come from the same
  partial decode the applier uses (`partial::decode` now also reads
  `status.phase` / the `Ready` condition), so a list filters without
  decoding anything, whichever format it is served in.

| check | state machine, JSON | + fast path |
|---|---|---|
| `hack/kubeletsim`: node create (protobuf) | 5.8 ms | 2.3 ms |
| `hack/kubeletsim`: pods list by node | 7.6 ms | 1.2 ms |
| `hack/kubeletsim`: 19 steps | 19 pass | 19 pass |
| kubelet 1.37.1 on the NAS: pod with a volume → Running | 0.56 s | 0.17 s |
| kubelet 1.37.1 on the NAS: graceful delete → gone | 1.4 s | 0.9 s |
| kwok 2000 nodes: gateway CPU µs per pod | 4,065 | 2,745 |
| kwok 2000 nodes: pods Running/s (sampler) | 330 | 446 |
| kwok 2000 nodes: node create into the store, /s | 3,900 | 3,900 |

kubelet's own numbers improved the most because its every read is now
a memcpy. kwok is a JSON client, so it gained only the filter side
(no decode to match a selector); its remaining cost is the dynamic
JSON ↔ protobuf conversion on status patches and watch events, and the
harness's JSON node creates. Both are the next thing to make static.

Where the dynamic conversion's time goes (`proto::timing`, laptop in
performance mode, a 2-container pod of 3.7 KB JSON / 1.6 KB protobuf and a
kwok-shaped node of 1.9 KB / 1.0 KB):

| stage | pod | node |
|---|---|---|
| JSON → proto: `serde_json` parse | 21 µs | 9 µs |
| JSON → proto: walk into `DynamicMessage` | 34 µs | 16 µs |
| JSON → proto: dynamic `encode_to_vec` | 45 µs | 16 µs |
| **JSON → proto total** | **106 µs** | **43 µs** |
| proto → JSON: dynamic decode | 26 µs | 13 µs |
| proto → JSON: build `Value` | 40 µs | 15 µs |
| proto → JSON: `serde_json` serialize | 5 µs | 2 µs |
| **proto → JSON total** | **76 µs** | **35 µs** |
| static `prost` decode + encode | 15 µs | 6 µs |
| applier's partial decode | 0.4 µs | 0.7 µs |

So a schema-driven streaming transcoder (wire format ↔ JSON tokens, no
`DynamicMessage`, no `Value`) should land near the static row: roughly
5–7× on both directions. At the 1M run's kwok rates (17k pod status
patches/s, two watch events per pod to each of 100 kwok processes, decoded
once each) the dynamic path costs about 6 cores of a 192-core box and the
transcoder about 1. Worth doing; not on the critical path to the run.

## Next

- ~~Phase 0 measurement 5~~ done: `determinism-2026-10-24.md`.
- ~~The durable log with group commit~~ done: `durability-2026-10-24.md`.
  `first_index` stays as the recovery hook (snapshot index + 1); the
  epoch-millisecond trick remains only for the in-memory mode and for
  Lease versions, which are soft state.
- The scheduler on the state machine, binding through the log.
- **Static JSON for Pod and Node**, for kwok and the harness: the
  streaming transcoder above, generic over the descriptors so one
  implementation covers every kind.
- Strategic merge patch on the generated types instead of JSON, for
  kubelet's status patches.
