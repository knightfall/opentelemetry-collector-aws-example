# What was checked for blueprint v3.1

These are checks on the **documentation examples** in an isolated Linux amd64 directory. The [implementation scenarios](scenarios.md) remain unverified. No Collector service, broker, EC2 instance, AWS emulator, Lambda or database was started. No Luna or Sol evaluation was performed.

## Collector configuration

The binary reported `otelcol-contrib version 0.167.0`. Its component inventory reported ClickHouse logs and traces as Beta and metrics as Alpha. Preserve that qualification in production reviews.

| Input from the [official release](https://github.com/open-telemetry/opentelemetry-collector-releases/releases/tag/v0.167.0) | SHA-256 |
| --- | --- |
| `otelcol-contrib_0.167.0_linux_amd64.tar.gz` | `d18d46290e760f6bdd3bed1a5d867e3431609532f429976d70082f37418872b8` |
| Extracted `otelcol-contrib` | `febca994f386b476fc8548931f7b0fc1947a6b4f112496af029de0db37d37cc5` |

To repeat, use a clean scratch directory. Verify the archive against the published checksums, extract the binary and check its digest. Save the three [YAML blocks](../specifications/rendered-configs.md) separately as `ebs.yaml`, `producer.yaml` and `consumer.yaml`. The key below is disposable. Keep it outside the repository.

```bash
set -eu
umask 077
mkdir wal
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
  -keyout key.pem -out cert.pem
export OTEL_WAL_DIRECTORY="$PWD/wal" OTEL_PRIVATE_IP=127.0.0.1
export OTEL_TLS_CERT_FILE="$PWD/cert.pem" OTEL_TLS_KEY_FILE="$PWD/key.pem"
export CLICKHOUSE_USERNAME=example CLICKHOUSE_PASSWORD=synthetic
./otelcol-contrib --version
./otelcol-contrib components > inventory.txt
for config in ebs.yaml producer.yaml consumer.yaml
do
  ./otelcol-contrib validate --config="file:$PWD/$config"
done
```

All three original blocks passed. To exercise the [switch table](../specifications/rendered-configs.md#rendering-switch-changes), we loaded fresh copies with PyYAML, applied the documented omissions or header values, serialized them and repeated validation. Every row below passed for all three roles.

| A | B | EBS exporters per signal | Producer flags A,B | Unique MSK egress groups |
| --- | --- | --- | --- | --- |
| Off | Off | main | 0,0 | 3 |
| On | Off | main, a | 1,0 | 6 |
| Off | On | main, b | 0,1 | 6 |
| On | On | main, a, b | 1,1 | 9 |

For the negative check, point `OTEL_WAL_DIRECTORY` at a nonexistent subdirectory and validate `ebs.yaml` again. The command exited 1 with `file_storage/wal: directory must exist`. A directory check alone cannot identify a mounted volume. The host must still verify the [disk and filesystem](../deployment/ubuntu.md).

## CDK declarations and property examples

In another scratch directory, concatenate the five `typescript` blocks in [the CDK contract](../architecture/cdk-contract.md) in document order into `contract.ts`. With Node.js 24.22.3 the following compiler check completed with zero diagnostics.

```bash
npm install --ignore-scripts --no-save --no-audit --no-fund \
  typescript@6.0.3 aws-cdk-lib@2.279.0 constructs@10.8.1 \
  @types/node@24.19.2 cdk-nag@3.0.2
./node_modules/.bin/tsc --target es2022 --module nodenext --types node \
  --strict --noEmit contract.ts
```

This checks the declared types and property names. The factory is declared only. CDK synthesis, Nag findings, deployment behavior and the separate durable handler sketches require implementation tests.

## Document consistency

The review checked relative links and headings, parsed JSON, YAML and INI examples, checked Bash syntax, recalculated sizing examples and checked the dependency graph. Each of the 48 task files must agree with its issue checklist on prerequisites, requirement IDs and scenario IDs. Each prerequisite must be in an earlier wave. The planned `docs:validate` command will automate these checks in CI.

## Evidence still needed

- Real OTLP requests must prove acknowledgements, authenticated forwarding, record eligibility, retries, duplicates and recovery. See the [four-record fixture](../specifications/release-example.md#expected-record-ledger).
- Live faults must prove drain behavior, message marking, WAL persistence and growth, MSK retention, IAM boundaries and 24-hour capacity. Use the [test strategy](strategy.md) and its authorization gates.
- Recheck the current upstream release, binary digests, component maturity and all examples when selecting a new lock. Never silently change a running fleet's binary.
