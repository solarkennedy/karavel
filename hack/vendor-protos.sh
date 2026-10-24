#!/usr/bin/env bash
# Vendor the Kubernetes protobuf definitions used by karavel-k8s-proto.
# Files land under crates/karavel-k8s-proto/proto/ mirroring Go import paths,
# so the generated.proto imports resolve with that directory as the root.
set -euo pipefail

K8S_VERSION="${K8S_VERSION:-v0.37.1}"   # k8s.io/api and k8s.io/apimachinery tag (Kubernetes 1.37.1)
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$ROOT/crates/karavel-k8s-proto/proto"

API_PKGS=(
  core/v1
  apps/v1
  batch/v1
  coordination/v1
  discovery/v1
  events/v1
  networking/v1
  node/v1
  policy/v1
  storage/v1
  authentication/v1
  certificates/v1
  scheduling/v1alpha3
  resource/v1
)
APIMACHINERY_PKGS=(
  pkg/apis/meta/v1
  pkg/runtime
  pkg/runtime/schema
  pkg/api/resource
  pkg/util/intstr
)

fetch() { # repo pkg
  local repo="$1" pkg="$2"
  local dest="$OUT/k8s.io/$repo/$pkg"
  mkdir -p "$dest"
  curl -fsSL "https://raw.githubusercontent.com/kubernetes/$repo/$K8S_VERSION/$pkg/generated.proto" \
    -o "$dest/generated.proto"
  echo "  $repo/$pkg"
}

echo "Vendoring Kubernetes protos at $K8S_VERSION into $OUT"
rm -rf "$OUT"
for p in "${API_PKGS[@]}"; do fetch api "$p"; done
for p in "${APIMACHINERY_PKGS[@]}"; do fetch apimachinery "$p"; done
echo "$K8S_VERSION" > "$OUT/VERSION"
echo "done"
