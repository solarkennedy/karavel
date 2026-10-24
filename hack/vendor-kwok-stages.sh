#!/usr/bin/env bash
# Vendor the stock kwok stages, verbatim, that kwok <= v0.6.0 embedded as
# its defaults and that kwok >= v0.7.0 requires on the command line
# (`kwok --config`): node-initialize, node-heartbeat-with-lease, pod-ready,
# pod-complete, pod-delete. karavel-bench passes them to every kwok
# process, so kwok behaves exactly as k8s-1M's did.
set -euo pipefail
TAG="${KWOK_VERSION:-v0.8.0}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$ROOT/crates/karavel-bench/kwok-stages"
BASE="https://raw.githubusercontent.com/kubernetes-sigs/kwok/$TAG/kustomize/stage"
echo "Vendoring kwok stages @ $TAG into $OUT"
rm -rf "$OUT"; mkdir -p "$OUT"
for f in node/fast/node-initialize.yaml node/heartbeat-with-lease/node-heartbeat-with-lease.yaml \
         pod/fast/pod-ready.yaml pod/fast/pod-complete.yaml pod/fast/pod-delete.yaml; do
  curl -fsSL "$BASE/$f" -o "$OUT/$(basename "$f")"
  echo "  $(basename "$f")"
done
echo "$TAG" > "$OUT/VERSION"
echo done
