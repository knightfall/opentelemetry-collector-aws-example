#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/../../.." && pwd)
cd "$root"
export GOMODCACHE="$root/.local/ubuntu/go/mod"
export GOCACHE="$root/.local/ubuntu/go/cache"
export GOTOOLCHAIN=local
export GOMAXPROCS=2
export CGO_ENABLED=0
test "$(go env GOVERSION)" = go1.27.4
mkdir -p .local/bin .local/integration
stage=$(mktemp -d "$root/.local/integration/reader-XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
cp scripts/ubuntu/wal-reader/{main.go,go.mod,go.sum} "$stage"
cp tests/fixtures/wal/reader_test.go "$stage"
go -C "$stage" test -mod=readonly -trimpath -c -o "$stage/reader"
mv "$stage/reader" .local/bin/synthetic-reader
