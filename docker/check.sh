#!/usr/bin/env bash
set -euo pipefail
profile="${1:-smoke}"
case "$profile" in
  smoke|delivery|ebs|msk) ;;
  *) echo 'Choose smoke, delivery, ebs or msk.' >&2; exit 2 ;;
esac
root=$(cd "$(dirname "$0")/.." && pwd)
test -f "$root/.local/bin/otelcol-contrib"
test -x "$root/.local/components/toxiproxy-server"
test -e "$root/node_modules/vitest/vitest.mjs"
if [[ "$profile" == delivery || "$profile" == ebs ]]; then
  bash "$root/tests/fixtures/wal/build-reader.sh"
fi
project="otel-$(openssl rand -hex 8)"
compose=(docker compose -p "$project" -f "$root/docker/compose.yaml" --profile "$profile")
"${compose[@]}" config --quiet
cleanup() {
  "${compose[@]}" down --volumes --timeout 10
}
trap cleanup EXIT
"${compose[@]}" run --rm -T "$profile"
