#!/usr/bin/env bash
# Vendor the etcd v3 gRPC API (KV, Watch, Lease, Maintenance, Cluster, Auth)
# into crates/karavel-gateway/proto/etcd for the north door's storage seam
# (ARCHITECTURE.md §3 "karavel-api"): the stock kube-apiserver speaks this
# API over a unix socket to the gateway's store. The gogoproto, versionpb,
# google.api.http and openapiv2 annotations are stripped; the messages and
# services are unchanged.
# Usage: hack/vendor-etcd-protos.sh   (ETCD_VERSION, default v3.6.16)
set -euo pipefail
cd "$(dirname "$0")/.."
V=${ETCD_VERSION:-v3.6.16}
OUT=crates/karavel-gateway/proto/etcd
mkdir -p "$OUT"
T=$(mktemp -d)
trap 'rm -rf "$T"' EXIT
for f in etcdserverpb/rpc.proto mvccpb/kv.proto authpb/auth.proto; do
  curl -fsSL "https://raw.githubusercontent.com/etcd-io/etcd/$V/api/$f" -o "$T/$(basename "$f")"
done
for f in rpc kv auth; do
  sed -E \
    -e '/^import "gogoproto\/gogo.proto";/d' \
    -e '/^import "etcd\/api\/versionpb\/version.proto";/d' \
    -e '/^import "google\/api\/annotations.proto";/d' \
    -e '/^import "protoc-gen-openapiv2\/options\/annotations.proto";/d' \
    -e 's#^import "etcd/api/mvccpb/kv.proto";#import "kv.proto";#' \
    -e 's#^import "etcd/api/authpb/auth.proto";#import "auth.proto";#' \
    -e '/^option \(gogoproto\./d' \
    "$T/$f.proto" > "$T/$f.clean"
  python3 - "$T/$f.clean" "$OUT/$f.proto" "$V" <<'PY'
import re, sys
src, dst, v = sys.argv[1:]
s = open(src).read()
s = re.sub(r'\s*\[\s*\((gogoproto|versionpb)\.[^\]]*\]', '', s)
s = re.sub(r'option \(google\.api\.http\) = \{.*?\n\s*\};', '', s, flags=re.S)
s = re.sub(r'option \(grpc\.gateway\.protoc_gen_openapiv2\.options\.[^)]*\) = \{.*?\n\};', '', s, flags=re.S)
s = re.sub(r'option \(versionpb\.[^)]*\) = "[^"]*";\n?', '', s)
s = re.sub(r'\{\s*\n\s*\n\s*\}', '{}', s)
open(dst, 'w').write(f"// Vendored from etcd {v} by hack/vendor-etcd-protos.sh; annotations stripped.\n" + s)
PY
done
protoc -I "$OUT" --descriptor_set_out=/dev/null "$OUT"/rpc.proto "$OUT"/kv.proto "$OUT"/auth.proto
echo "$V" > "$OUT/VERSION"
echo "vendored etcd $V protos into $OUT"
