# What was checked for blueprint v3.2

These are checks on the **documentation examples** in an isolated Linux amd64 directory. The [implementation scenarios](scenarios.md) remain unverified. The local runtime probes below started disposable Collector processes. No real broker, EC2 instance, AWS emulator, Lambda or database was started. No Luna or Sol evaluation was performed.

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
printf '[default]\nregion = ap-southeast-2\n' > aws-config
export AWS_CONFIG_FILE="$PWD/aws-config" AWS_EC2_METADATA_DISABLED=true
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

## Runtime metric probe

The pinned process was started separately for each of the three r0041 roles with synthetic credentials, a throwaway TLS key pair and a disposable empty WAL. In each YAML example substitute loopback addresses on unused ports for every listener, broker, forwarder and ClickHouse. Disable EC2 metadata and leave all downstream ports closed. Scrape the internal Prometheus endpoint before sending anything, then POST a synthetic one-record OTLP/HTTP JSON log to each ingress. Use the same process and scrape again during retry or immediately after the failed broker attempt. This exercises the raw example files without any proposed deployment guard. Stop each process before the next role.

| Observed at normal telemetry level | Idle | After the log request |
| --- | --- | --- |
| `otelcol_process_uptime` | Present in all three roles | Require the same boot ID, PID, process start time and monotone uptime |
| `otelcol_exporter_queue_size` and `otelcol_exporter_queue_capacity` | Nine series each on EBS, none on synchronous MSK paths | EBS exposed 36 queued bytes for each logs route in this probe. Both other signals stayed at zero. |
| `otelcol_exporter_in_flight_requests` | Absent in all three roles | EBS reported 1 for each logs exporter during backoff. Kafka ingress reported 0 after a failed send. |
| `otelcol_receiver_accepted_log_records` and `otelcol_receiver_refused_log_records` | Absent on these idle processes | EBS accepted 1. Kafka ingress accepted 0. Kafka also emitted `otelcol_exporter_send_failed_log_records`. |

Use the exact labels `data_type` and `exporter` on observed queue and in-flight series. Receiver labels included `receiver="otlp"` and `transport="http"`. Do not synthesize zeros for an unreachable scrape, changed process or vanished series. A never-used signal requires a continuous baseline and independent evidence that no work entered that path. Recheck all signal and transport combinations on upgrade. No Kafka egress traffic was generated in this probe.

A separate loopback probe substituted HTTP metadata and a recording exporter for the broker and sink. It exercised both route validators for all three signals. Across 42 cases, a single `1` passed, `0` was excluded, and missing, blank, invalid, duplicate and conflicting values produced an error with no export. Test broker metadata, commits and replay separately under V07 and V10.

## Marker isolation probe

In a disposable all-enabled EBS process using synthetic inputs, temporary loopback addresses and unavailable local sinks, all nine queues started empty. A second local Collector sent one synthetic span, gauge point and log to `otlp/probe` over gRPC. The three main queues grew to 139, 71 and 80 bytes respectively. All six optional queues remained at zero. The same marker-like inputs sent via ordinary client HTTPS grew all nine queues. This checks routing only. V05 and V06 must still verify actual Cloud readback and host access rules.

## ClickHouse Cloud TLS probe

Test the EBS and MSK egress exporter blocks separately with a temporary OTLP logs receiver, synthetic credentials and a disposable loopback TLS listener. Replace the network address and server name for the fixture. Disable exporter queuing and retries to isolate one handshake. Leave TLS enabled and supply no custom CA or root-store overrides. The test listener presented an untrusted self-signed certificate for `localhost`.

Both v0.167.0 runs began with a TLS ClientHello and the expected `localhost` SNI. Both rejected the certificate with an X.509 error before a successful handshake. This establishes negative trust behavior only. Successful native inserts and hostname verification against the selected ClickHouse Cloud service still require V05 and V06.

## HTTP exporter retry probe

With the same verified Linux binary, a disposable OTLP/HTTP logs pipeline enqueued one synthetic log to a temporary fsynced file queue per run. The local sink returned the selected error once and HTTP 200 on a subsequent attempt. The exporter used one consumer, a 100 ms initial retry interval, a 200 ms maximum interval and no elapsed limit. In each 1.5-second observation the sender received HTTP 200.

| First sink response | Requests observed | Collector evidence |
| --- | ---: | --- |
| 408 | 1 | Export error and drop |
| 503 | 2 | Retry and successful second response |
| 400 | 1 | Export error and drop |

These runs tested the pinned exporter's classification directly. V05 and V06 must prove the [forwarder's 408 conversion](../specifications/collector.md#forwarding-boundary), TLS, redaction and end-to-end recovery.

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
