#!/usr/bin/env bash
# Fetch the pinned stock node binaries Karavel is tested against into
# target/tools: kubelet from the Kubernetes release and kwok from its
# GitHub release. Both are used unmodified (ARCHITECTURE.md §6b).
# Usage: hack/fetch-tools.sh
set -euo pipefail
cd "$(dirname "$0")/.."
K8S_VERSION="${K8S_VERSION:-v1.37.1}"
KWOK_VERSION="${KWOK_VERSION:-v0.8.0}"
ARCH="${ARCH:-amd64}"
OUT=target/tools
mkdir -p "$OUT"
fetch() { # url dest
  if [ ! -x "$2" ] || [ "$(cat "$2.version" 2>/dev/null)" != "$3" ]; then
    echo "fetching $3 -> $2"
    curl -fsSL "$1" -o "$2.tmp" && chmod +x "$2.tmp" && mv "$2.tmp" "$2" && echo "$3" > "$2.version"
  fi
}
fetch "https://dl.k8s.io/release/$K8S_VERSION/bin/linux/$ARCH/kubelet" "$OUT/kubelet" "$K8S_VERSION"
echo "$(curl -fsSL "https://dl.k8s.io/release/$K8S_VERSION/bin/linux/$ARCH/kubelet.sha256")  $OUT/kubelet" | sha256sum -c --quiet
fetch "https://github.com/kubernetes-sigs/kwok/releases/download/$KWOK_VERSION/kwok-linux-$ARCH" "$OUT/kwok" "$KWOK_VERSION"
"$OUT/kubelet" --version
"$OUT/kwok" --version
