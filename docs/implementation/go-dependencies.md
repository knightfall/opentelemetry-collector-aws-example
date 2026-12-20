# Go dependency evidence

The [host build guide](host.md#why-the-host-build-uses-go) explains which binaries use Go. This record covers [Dependabot PR #56](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/56). It records library versions compiled into the ClickHouse writer check. No EC2 instance has been updated or tested in AWS.

## What changed

[PR #55](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/0caf5c0963eee5e2b63167e09610a91d1e7190a1) introduced the [writer](../../collector/schema/writer-check/main.go) and its direct native driver `github.com/ClickHouse/clickhouse-go/v2 v2.47.0`. Its dependencies include `github.com/ClickHouse/ch-go v0.73.0`. Those two driver versions are unchanged. Check the transitive versions against the Go advisory database.

| Advisory | Dependency | Earlier writer | Updated writer | Advisory range |
| --- | --- | --- | --- | --- |
| [GO-2026-6865](https://pkg.go.dev/vuln/GO-2026-6865) · GHSA-fpmh-frq8-7rj8 | `github.com/klauspost/compress` | 1.18.6 | 1.20.2 | Before 1.20.2 |
| [GO-2026-6974](https://pkg.go.dev/vuln/GO-2026-6974) · GHSA-q7gw-24fr-5p69 | `go.opentelemetry.io/otel/trace` | 1.44.0 | 1.47.0 | From 1.35.0 to before 1.47.0 |

The writer's module graph contained both affected versions. This establishes the dependency match. Runtime reachability of each affected symbol was not tested. The replacement also aligns the base OpenTelemetry API at 1.47.0. The verified Contrib 0.167.0 executable independently reported `compress` 1.20.5 and `otel/trace` 1.48.0. The WAL reader and queue fault fixture each list `otel/trace` 1.48.0 and neither lists `klauspost/compress` in its module files.

## Source records

These are SHA-256 digests of tracked files. The [reviewed PR head](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/cf0cc54f37860a2dabebee342c13bb79b299c245) and [merged commit](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/f95d9b89a73f1e7c1100b0c2e6ed2a5e4aaf4ae2) have identical writer module files. The WAL fault fixture entered the [delivery branch](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/e70f21211b54650328a7a34487440452677044c1) independently. No lockfile was rewritten during verification.

| Inventory and revision | `go.mod` | `go.sum` |
| --- | --- | --- |
| [Writer](../../collector/schema/writer-check/) at `0caf5c0` | `64e7798936fc4afb4e91acef69115c74e66283066cb9b28e03d93274a65bd5cd` | `8f52ba6e20ff59eeb108806d72278631e0d0b3e9607dc922fd61df2bb4f13173` |
| Writer at `f95d9b8` | `5c073f22dabe0174ae118d7af2b995a37a053a5c4144af3e677e16cdff056f7d` | `753ad2c74017acaf41926b5a18b19ab1f6f1f8642f08af9979615738afe47393` |
| [WAL reader](../../scripts/ubuntu/wal-reader/) at `f95d9b8` | `d39a5875896ccf4217e4357377b9152d732ac57e6b31f63eb8a39d4d189a432b` | `89a702f045571d6d9c1f3d2dabe889d5229c1648f2ae1e363f7b0ccd842dfafc` |
| [Queue fault fixture](../../tests/fixtures/wal/probe/) at `e70f212` | `5b71364abaa1a16e72204bbccfe1d5929fe7b0583044647a6b25383531e8f569` | `d4ae34ae99d6a66a19f22afb8111c11d61a0219b01cbf82542900a5e4a31f625` |

## Verify a build

Use the [locked builder and preparation steps](host.md#build-and-verify) before checking the packaged writer. The builder requires Go 1.27.4. With modules already downloaded, run these checks from a clean repository root.

```bash
export GOTOOLCHAIN=local CGO_ENABLED=0 GOPROXY=off
go -C collector/schema/writer-check mod verify
go -C collector/schema/writer-check test -mod=readonly -count=1 ./...
go -C scripts/ubuntu/wal-reader mod verify
go -C scripts/ubuntu/wal-reader test -mod=readonly -count=1 ./...
dir=$(mktemp -d)
tar -xOf dist/host/bootstrap.tar.gz otel-writer-check > "$dir/otel-writer-check"
go version -m "$dir/otel-writer-check"
go version -m dist/wal-reader-linux-amd64
git diff --exit-code -- collector/schema/writer-check scripts/ubuntu/wal-reader
```

Read the exact module versions, checksums, Go toolchain, VCS revision and clean worktree flag from each binary. Require a fresh build, review and guest check whenever the shipped bytes change. Qualification of the separately pinned Collector remains subject to the [delivery safety gates](../specifications/durability.md).
