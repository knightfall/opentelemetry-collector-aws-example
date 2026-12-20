#!/usr/bin/env bash
# Run the exact offline reader beside the pinned public Go queue packages.
# No production disk paths, AWS credentials or external sinks are needed.
set -euo pipefail
cd "$(dirname "$0")/../../.."
export GOMODCACHE="$PWD/.local/queue-go/mod"
export GOCACHE="$PWD/.local/queue-go/cache"
export GOMAXPROCS=1 GOMEMLIMIT=300MiB GOTOOLCHAIN=local CGO_ENABLED=0
test "$(go env GOVERSION)" = go1.27.4
mkdir -p .local/queue-go
stage=$(mktemp -d "$PWD/.local/queue-go/run-XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
cp tests/fixtures/wal/probe/{go.mod,go.sum,queue_test.go} "$stage/"
cp scripts/ubuntu/wal-reader/{main,main_test}.go "$stage/"
go -C "$stage" test -mod=readonly -count=1 -timeout=40s -v .
