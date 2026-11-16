#!/usr/bin/env bash
# Regenerate the gateway's static JSON <-> protobuf tables and their golden
# fixtures from the Go types of k8s.io/api (see main.go). Run after bumping
# the vendored protos (hack/vendor-protos.sh) and the version in go.mod.
set -euo pipefail
cd "$(dirname "$0")"
out=../../crates/karavel-gateway/src/k8s_static
go run . tables > "$out/tables.rs.new"
mv "$out/tables.rs.new" "$out/tables.rs"
go run . fixtures "$out/fixtures"
