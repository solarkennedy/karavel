#!/usr/bin/env bash
# Fetch the pinned stock node binaries Karavel is tested against into
# target/tools: kubelet from the Kubernetes release and kwok from its
# GitHub release. Both are used unmodified (ARCHITECTURE.md §6b).
# Usage: hack/fetch-tools.sh [e2e]   (e2e: also the conformance suite's e2e.test and ginkgo, ~130 MB)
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
# The stock control plane for the comparison run (hack/stock).
ETCD_VERSION="${ETCD_VERSION:-v3.6.16}"
# kubectl for the north door (hack/north).
for b in kube-apiserver kube-scheduler kube-controller-manager kubectl; do
  fetch "https://dl.k8s.io/release/$K8S_VERSION/bin/linux/$ARCH/$b" "$OUT/$b" "$K8S_VERSION"
done
if [ ! -x "$OUT/etcd" ] || [ "$(cat "$OUT/etcd.version" 2>/dev/null)" != "$ETCD_VERSION" ]; then
  echo "fetching etcd $ETCD_VERSION"
  curl -fsSL "https://github.com/etcd-io/etcd/releases/download/$ETCD_VERSION/etcd-$ETCD_VERSION-linux-$ARCH.tar.gz" \
    | tar -xzf - -C "$OUT" --strip-components=1 "etcd-$ETCD_VERSION-linux-$ARCH/etcd" "etcd-$ETCD_VERSION-linux-$ARCH/etcdctl"
  echo "$ETCD_VERSION" > "$OUT/etcd.version"
fi
# The conformance suite (hack/north/e2e.sh), on request: e2e.test and ginkgo
# from the release's test bundle.
if [ "${1:-}" = e2e ]; then
  E2E=$OUT/e2e
  if [ ! -x "$E2E/kubernetes/test/bin/e2e.test" ] || [ "$(cat "$E2E/VERSION" 2>/dev/null)" != "$K8S_VERSION" ]; then
    echo "fetching e2e.test $K8S_VERSION"
    mkdir -p "$E2E"
    curl -fsSL "https://dl.k8s.io/$K8S_VERSION/kubernetes-test-linux-$ARCH.tar.gz" \
      | tar -xzf - -C "$E2E" kubernetes/test/bin/e2e.test kubernetes/test/bin/ginkgo
    echo "$K8S_VERSION" > "$E2E/VERSION"
  fi
  "$E2E/kubernetes/test/bin/e2e.test" --version
fi
"$OUT/kubelet" --version
"$OUT/kwok" --version
"$OUT/kube-apiserver" --version
"$OUT/kubectl" version --client | head -1
"$OUT/etcd" --version | head -1
