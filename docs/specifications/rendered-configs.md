# Rendered Collector configurations

These three standalone configuration examples target [Collector Contrib v0.167.0](https://github.com/open-telemetry/opentelemetry-collector-releases/releases/tag/v0.167.0) on Ubuntu 24.04. They show the output required from T10–T17 and T20–T23 for one synthetic deployment named `example` in `ap-southeast-2`. **Every YAML block shows revision `r0041` with ClickHouse, A and B enabled.** The [default input](configuration.md#effective-switches) selects only ClickHouse.

| Deployment | Configuration per host | Where the receiver can acknowledge |
| --- | --- | --- |
| EBS | [EBS ingress](#ebs-ingress) | After durable enqueue to each selected exporter |
| MSK ingress fleet | [MSK ingress](#msk-ingress) | After the in-sync replicas acknowledge all produced records |
| MSK export fleet | [MSK egress](#msk-egress) | After processing, the consumer can mark a record for the next offset commit |

Each YAML block is a complete file. Select the one matching the role. Never concatenate the blocks. The hosts under `.invalid` are deliberate placeholders. Replace them with approved endpoints and perform [capacity validation](../sizing/capacity.md) before any deployment.

## Inputs and local ports

For release `r0041`, the host prepares `/run/otelcol/r0041/collector.yaml` and a private `/run/otelcol/r0041/collector.env` on volatile storage. Supply only the variables for that role. Verify the certificate pair, intended hostname and file permissions separately. Each [subsequent release](../deployment/ubuntu.md) stages its own directory while the active revision continues serving.

| Variable | Roles | Value source |
| --- | --- | --- |
| `OTEL_PRIVATE_IP` | Both ingress roles | The private IPv4 address of this instance |
| `OTEL_TLS_CERT_FILE` | Both ingress roles | `/run/otelcol/r0041/tls.crt` with the ingress leaf and intermediate chain |
| `OTEL_TLS_KEY_FILE` | Both ingress roles | `/run/otelcol/r0041/tls.key` readable only by the intended service |
| `OTEL_WAL_DIRECTORY` | EBS | Exactly `/var/lib/otelcol/wal` after verifying the data volume, filesystem UUID and writable mount |
| `CLICKHOUSE_USERNAME`, `CLICKHOUSE_PASSWORD` | EBS and MSK egress | Host-resolved `username` and `password` from `exporters.clickhouse.secretArn` |

Every host exposes Collector liveness at `http://127.0.0.1:13133/healthz` and [internal metrics](https://opentelemetry.io/docs/collector/internal-telemetry/) at `http://127.0.0.1:8888/metrics`. The separate readiness service answers the NLB on the private interface at port 13134 and path `/readyz`. It checks the local role, revision, listeners and required storage. An upstream outage with a usable buffer must not trigger a fleet replacement. Keep all three ports inaccessible to producers.

The [restricted forwarding service](collector.md#forwarding-boundary) terminates the local HTTP hop on ports 14318 and 14319. It resolves A's SSM SecureString URL or B's HTTPS base and Secrets Manager header map. Only the enabled listener's service may read its credentials. Neither secret is an input to the Collector. For A, a POST to `http://127.0.0.1:14318/v1/logs` becomes a verified HTTPS request with `/v1/logs` appended to the authorized base path before its query. For B, the same signal on port 14319 goes to B's path with B's headers. Reject redirects and preserve retry and partial-success semantics.

## EBS ingress

This example uses the [worked capacity calculation](../sizing/capacity.md#worked-example). A logical cap of 36,238,786,560 bytes equals 33.75 GiB for **each** of nine signal and exporter queues. The combined logical cap is 303.75 GiB. The example starts with a 343 GiB volume, reserves space for physical overhead and permits controlled expansion. It does not assume a full set of logical queues fits on the initial disk.

Use the [file storage extension](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.167.0/extension/storage/filestorage) and [exporter queue](https://github.com/open-telemetry/opentelemetry-collector/blob/v0.167.0/exporter/exporterhelper/README.md#persistent-queue). The queue accepts work before batching. A batch flushes at 512 KiB or one second, with a 4 MiB target maximum. Verify the largest individual item, serialized request and wire overhead against the sink's real limits. Each queue has four consumers. Account for up to 36 concurrent export attempts and test that the 2 GiB memory limiter and 512 MiB spike allowance leave enough memory for the other services and filesystem.

```yaml
# r0041 — EBS ingress with ClickHouse, A and B
extensions:
  health_check:
    endpoint: 127.0.0.1:13133
    path: /healthz
  file_storage/wal:
    directory: "${env:OTEL_WAL_DIRECTORY}"
    create_directory: false
    fsync: true
    recreate: false

receivers:
  otlp:
    protocols:
      grpc:
        endpoint: "${env:OTEL_PRIVATE_IP}:4317"
        tls:
          cert_file: "${env:OTEL_TLS_CERT_FILE}"
          key_file: "${env:OTEL_TLS_KEY_FILE}"
          min_version: "1.2"
        include_metadata: false
        max_recv_msg_size_mib: 4
        keepalive:
          server_parameters:
            max_connection_age: 120s
            max_connection_age_grace: 20s
      http:
        endpoint: "${env:OTEL_PRIVATE_IP}:4318"
        tls:
          cert_file: "${env:OTEL_TLS_CERT_FILE}"
          key_file: "${env:OTEL_TLS_KEY_FILE}"
          min_version: "1.2"
        include_metadata: false
        max_request_body_size: 4194304

processors:
  memory_limiter:
    check_interval: 1s
    limit_mib: 2048
    spike_limit_mib: 512

exporters:
  clickhouse/main:
    endpoint: tcp://clickhouse.example.invalid:9440
    tls:
      insecure: false
      insecure_skip_verify: false
    username: "${env:CLICKHOUSE_USERNAME}"
    password: "${env:CLICKHOUSE_PASSWORD}"
    database: otel
    create_schema: false
    async_insert: false
    logs_table_name: otel_logs
    traces_table_name: otel_traces
    metrics_tables:
      gauge: {name: otel_metrics_gauge}
      sum: {name: otel_metrics_sum}
      histogram: {name: otel_metrics_histogram}
      exponential_histogram: {name: otel_metrics_exponential_histogram}
      summary: {name: otel_metrics_summary}
    timeout: 10s
    retry_on_failure:
      enabled: true
      initial_interval: 1s
      max_interval: 30s
      max_elapsed_time: 0s
    sending_queue:
      enabled: true
      storage: file_storage/wal
      sizer: bytes
      queue_size: 36238786560
      num_consumers: 4
      wait_for_result: false
      block_on_overflow: false
      batch:
        sizer: bytes
        min_size: 524288
        max_size: 4194304
        flush_timeout: 1s
  otlp_http/a:
    endpoint: http://127.0.0.1:14318
    encoding: proto
    compression: gzip
    timeout: 10s
    retry_on_failure:
      enabled: true
      initial_interval: 1s
      max_interval: 30s
      max_elapsed_time: 0s
    sending_queue:
      enabled: true
      storage: file_storage/wal
      sizer: bytes
      queue_size: 36238786560
      num_consumers: 4
      wait_for_result: false
      block_on_overflow: false
      batch:
        sizer: bytes
        min_size: 524288
        max_size: 4194304
        flush_timeout: 1s
  otlp_http/b:
    endpoint: http://127.0.0.1:14319
    encoding: proto
    compression: gzip
    timeout: 10s
    retry_on_failure:
      enabled: true
      initial_interval: 1s
      max_interval: 30s
      max_elapsed_time: 0s
    sending_queue:
      enabled: true
      storage: file_storage/wal
      sizer: bytes
      queue_size: 36238786560
      num_consumers: 4
      wait_for_result: false
      block_on_overflow: false
      batch:
        sizer: bytes
        min_size: 524288
        max_size: 4194304
        flush_timeout: 1s

service:
  extensions: [health_check, file_storage/wal]
  telemetry:
    logs:
      level: info
      encoding: json
    metrics:
      level: normal
      readers:
        - pull:
            exporter:
              prometheus:
                host: 127.0.0.1
                port: 8888
  pipelines:
    traces:
      receivers: [otlp]
      processors: [memory_limiter]
      exporters: [clickhouse/main, otlp_http/a, otlp_http/b]
    metrics:
      receivers: [otlp]
      processors: [memory_limiter]
      exporters: [clickhouse/main, otlp_http/a, otlp_http/b]
    logs:
      receivers: [otlp]
      processors: [memory_limiter]
      exporters: [clickhouse/main, otlp_http/a, otlp_http/b]
```

The [ClickHouse exporter](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.167.0/exporter/clickhouseexporter) expects the `otel` database and all mapped tables to exist. Require verified TLS on the native TCP connection. Test retrieval of known IDs and metric values from a real server. Neither table existence nor grants can be verified by parsing YAML.

## MSK ingress

The [Kafka exporter](https://pkg.go.dev/github.com/open-telemetry/opentelemetry-collector-contrib/exporter/kafkaexporter@v0.167.0) writes each signal to one topic. Create the three topics first with replication factor three, minimum in-sync replicas two and the agreed retention settings. Replace the broker list with the cluster's private IAM bootstrap addresses. The 4 MiB intake limit leaves example headroom below the 5 MiB producer limit. Configure [topic, broker, replication and client limits](../architecture/cdk-contract.md#msk-topic-fixture) for the encoded record and batch overhead, then test the boundary.

The sender sees a failed synchronous call if the required replicas cannot acknowledge. The Collector's asynchronous queue and helper retry loop are disabled on this hop. The Kafka client can retry within its request budget. Require retry-capable senders and allow more time than the producer timeout for the complete OTLP call. Pin the two route values as strings even when one is zero.

```yaml
# r0041 — MSK ingress with A and B eligible on every record
extensions:
  health_check:
    endpoint: 127.0.0.1:13133
    path: /healthz

receivers:
  otlp:
    protocols:
      grpc:
        endpoint: "${env:OTEL_PRIVATE_IP}:4317"
        tls:
          cert_file: "${env:OTEL_TLS_CERT_FILE}"
          key_file: "${env:OTEL_TLS_KEY_FILE}"
          min_version: "1.2"
        include_metadata: false
        max_recv_msg_size_mib: 4
        keepalive:
          server_parameters:
            max_connection_age: 120s
            max_connection_age_grace: 20s
      http:
        endpoint: "${env:OTEL_PRIVATE_IP}:4318"
        tls:
          cert_file: "${env:OTEL_TLS_CERT_FILE}"
          key_file: "${env:OTEL_TLS_KEY_FILE}"
          min_version: "1.2"
        include_metadata: false
        max_request_body_size: 4194304

processors:
  memory_limiter:
    check_interval: 1s
    limit_mib: 2048
    spike_limit_mib: 512

exporters:
  kafka/msk:
    brokers:
      - b-1.example.invalid:9098
      - b-2.example.invalid:9098
      - b-3.example.invalid:9098
    tls:
      insecure: false
      insecure_skip_verify: false
    auth:
      sasl:
        mechanism: AWS_MSK_IAM_OAUTHBEARER
        aws_msk:
          region: ap-southeast-2
    traces: {topic: example.traces, encoding: otlp_proto}
    metrics: {topic: example.metrics, encoding: otlp_proto}
    logs: {topic: example.logs, encoding: otlp_proto}
    include_metadata_keys: []
    record_headers:
      - name: otelcol.route.a
        value: "1"
      - name: otelcol.route.b
        value: "1"
    producer:
      required_acks: -1
      allow_auto_topic_creation: false
      max_message_bytes: 5242880
    timeout: 5s
    sending_queue:
      enabled: false
    retry_on_failure:
      enabled: false

service:
  extensions: [health_check]
  telemetry:
    logs:
      level: info
      encoding: json
    metrics:
      level: normal
      readers:
        - pull:
            exporter:
              prometheus:
                host: 127.0.0.1
                port: 8888
  pipelines:
    traces:
      receivers: [otlp]
      processors: [memory_limiter]
      exporters: [kafka/msk]
    metrics:
      receivers: [otlp]
      processors: [memory_limiter]
      exporters: [kafka/msk]
    logs:
      receivers: [otlp]
      processors: [memory_limiter]
      exporters: [kafka/msk]
```

## MSK egress

One worker can receive assignments for any of the nine groups. The YAML merge key `<<` copies the receiver settings for that signal, then the explicit `group_id` supplies the independent offset namespace. A group ID is stable across workers and revisions. The three receiver templates are active ClickHouse consumers. The other six receivers read the same topics independently.

| Topic | ClickHouse group | A group | B group |
| --- | --- | --- | --- |
| `example.traces` | `example.main.traces` | `example.a.traces` | `example.b.traces` |
| `example.metrics` | `example.main.metrics` | `example.a.metrics` | `example.b.metrics` |
| `example.logs` | `example.main.logs` | `example.a.logs` | `example.b.logs` |

Each [receiver](https://pkg.go.dev/github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kafkareceiver@v0.167.0) processes one record at a time per partition. Independent workers need automatic commits. Only marked progress may be committed. A successful synchronous sink call or an intentional filter exclusion permits marking. A crash before the next commit can repeat delivery. The [filters](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.167.0/processor/filterprocessor) read the Kafka metadata in resource context before any records can be combined. The operator must verify the previous group position before allowing a restart with `initial_offset: earliest`.

```yaml
# r0041 — MSK egress with ClickHouse, A and B
extensions:
  health_check:
    endpoint: 127.0.0.1:13133
    path: /healthz

receivers:
  kafka/main_traces: &traces_consumer
    brokers:
      - b-1.example.invalid:9098
      - b-2.example.invalid:9098
      - b-3.example.invalid:9098
    tls:
      insecure: false
      insecure_skip_verify: false
    auth:
      sasl:
        mechanism: AWS_MSK_IAM_OAUTHBEARER
        aws_msk:
          region: ap-southeast-2
    group_id: example.main.traces
    traces:
      topics: [example.traces]
      encoding: otlp_proto
    initial_offset: earliest
    autocommit:
      enable: true
      interval: 1s
    message_marking:
      after: true
      on_error: false
      on_permanent_error: false
    partition_processing:
      independent: true
      max_prefetch: {batches: 1}
      max_in_flight: {records: 1}
    error_backoff:
      enabled: true
      initial_interval: 1s
      max_interval: 5s
      max_elapsed_time: 30s
    header_extraction:
      extract_headers: false
    max_fetch_size: 8388608
  kafka/a_traces:
    <<: *traces_consumer
    group_id: example.a.traces
  kafka/b_traces:
    <<: *traces_consumer
    group_id: example.b.traces

  kafka/main_metrics: &metrics_consumer
    brokers:
      - b-1.example.invalid:9098
      - b-2.example.invalid:9098
      - b-3.example.invalid:9098
    tls:
      insecure: false
      insecure_skip_verify: false
    auth:
      sasl:
        mechanism: AWS_MSK_IAM_OAUTHBEARER
        aws_msk:
          region: ap-southeast-2
    group_id: example.main.metrics
    metrics:
      topics: [example.metrics]
      encoding: otlp_proto
    initial_offset: earliest
    autocommit:
      enable: true
      interval: 1s
    message_marking:
      after: true
      on_error: false
      on_permanent_error: false
    partition_processing:
      independent: true
      max_prefetch: {batches: 1}
      max_in_flight: {records: 1}
    error_backoff:
      enabled: true
      initial_interval: 1s
      max_interval: 5s
      max_elapsed_time: 30s
    header_extraction:
      extract_headers: false
    max_fetch_size: 8388608
  kafka/a_metrics:
    <<: *metrics_consumer
    group_id: example.a.metrics
  kafka/b_metrics:
    <<: *metrics_consumer
    group_id: example.b.metrics

  kafka/main_logs: &logs_consumer
    brokers:
      - b-1.example.invalid:9098
      - b-2.example.invalid:9098
      - b-3.example.invalid:9098
    tls:
      insecure: false
      insecure_skip_verify: false
    auth:
      sasl:
        mechanism: AWS_MSK_IAM_OAUTHBEARER
        aws_msk:
          region: ap-southeast-2
    group_id: example.main.logs
    logs:
      topics: [example.logs]
      encoding: otlp_proto
    initial_offset: earliest
    autocommit:
      enable: true
      interval: 1s
    message_marking:
      after: true
      on_error: false
      on_permanent_error: false
    partition_processing:
      independent: true
      max_prefetch: {batches: 1}
      max_in_flight: {records: 1}
    error_backoff:
      enabled: true
      initial_interval: 1s
      max_interval: 5s
      max_elapsed_time: 30s
    header_extraction:
      extract_headers: false
    max_fetch_size: 8388608
  kafka/a_logs:
    <<: *logs_consumer
    group_id: example.a.logs
  kafka/b_logs:
    <<: *logs_consumer
    group_id: example.b.logs

processors:
  memory_limiter:
    check_interval: 1s
    limit_mib: 2048
    spike_limit_mib: 512
  filter/route_a:
    error_mode: propagate
    trace_conditions: &route_a
      - context: resource
        conditions:
          - >-
            otelcol.client.metadata["otelcol.route.a"] == nil or
            Len(otelcol.client.metadata["otelcol.route.a"]) != 1 or
            otelcol.client.metadata["otelcol.route.a"][0] != "1"
    metric_conditions: *route_a
    log_conditions: *route_a
  filter/route_b:
    error_mode: propagate
    trace_conditions: &route_b
      - context: resource
        conditions:
          - >-
            otelcol.client.metadata["otelcol.route.b"] == nil or
            Len(otelcol.client.metadata["otelcol.route.b"]) != 1 or
            otelcol.client.metadata["otelcol.route.b"][0] != "1"
    metric_conditions: *route_b
    log_conditions: *route_b

exporters:
  clickhouse/main:
    endpoint: tcp://clickhouse.example.invalid:9440
    tls:
      insecure: false
      insecure_skip_verify: false
    username: "${env:CLICKHOUSE_USERNAME}"
    password: "${env:CLICKHOUSE_PASSWORD}"
    database: otel
    create_schema: false
    async_insert: false
    logs_table_name: otel_logs
    traces_table_name: otel_traces
    metrics_tables:
      gauge: {name: otel_metrics_gauge}
      sum: {name: otel_metrics_sum}
      histogram: {name: otel_metrics_histogram}
      exponential_histogram: {name: otel_metrics_exponential_histogram}
      summary: {name: otel_metrics_summary}
    timeout: 10s
    sending_queue:
      enabled: false
    retry_on_failure:
      enabled: false
  otlp_http/a:
    endpoint: http://127.0.0.1:14318
    encoding: proto
    compression: gzip
    timeout: 10s
    sending_queue:
      enabled: false
    retry_on_failure:
      enabled: false
  otlp_http/b:
    endpoint: http://127.0.0.1:14319
    encoding: proto
    compression: gzip
    timeout: 10s
    sending_queue:
      enabled: false
    retry_on_failure:
      enabled: false

service:
  extensions: [health_check]
  telemetry:
    logs:
      level: info
      encoding: json
    metrics:
      level: normal
      readers:
        - pull:
            exporter:
              prometheus:
                host: 127.0.0.1
                port: 8888
  pipelines:
    traces/main:
      receivers: [kafka/main_traces]
      processors: [memory_limiter]
      exporters: [clickhouse/main]
    traces/a:
      receivers: [kafka/a_traces]
      processors: [memory_limiter, filter/route_a]
      exporters: [otlp_http/a]
    traces/b:
      receivers: [kafka/b_traces]
      processors: [memory_limiter, filter/route_b]
      exporters: [otlp_http/b]
    metrics/main:
      receivers: [kafka/main_metrics]
      processors: [memory_limiter]
      exporters: [clickhouse/main]
    metrics/a:
      receivers: [kafka/a_metrics]
      processors: [memory_limiter, filter/route_a]
      exporters: [otlp_http/a]
    metrics/b:
      receivers: [kafka/b_metrics]
      processors: [memory_limiter, filter/route_b]
      exporters: [otlp_http/b]
    logs/main:
      receivers: [kafka/main_logs]
      processors: [memory_limiter]
      exporters: [clickhouse/main]
    logs/a:
      receivers: [kafka/a_logs]
      processors: [memory_limiter, filter/route_a]
      exporters: [otlp_http/a]
    logs/b:
      receivers: [kafka/b_logs]
      processors: [memory_limiter, filter/route_b]
      exporters: [otlp_http/b]
```

The disabled exporter retry loops keep each sink attempt bounded. The receiver backs off retryable failures and keeps the unsuccessful record unmarked. A permanent failure can block its partition. Test this with an unavailable sink and a healthy partition on the same worker. Monitor broker offsets, expired data and partial rejections using the [delivery contract](durability.md#commit-and-resume).

## Rendering switch changes

The same resolver runs for a normal refresh and the SSM fast path. A change is structural. Setting an endpoint to an empty string would leave an active component and can invalidate the configuration.

| A | B | EBS exporters in all three pipelines | MSK header values A, B | Egress group families |
| --- | --- | --- | --- | --- |
| off | off | `clickhouse/main` | `"0"`, `"0"` | main |
| on | off | `clickhouse/main`, `otlp_http/a` | `"1"`, `"0"` | main, a |
| off | on | `clickhouse/main`, `otlp_http/b` | `"0"`, `"1"` | main, b |
| on | on | All three | `"1"`, `"1"` | main, a, b |

### Disable and restore A

| Serving revision | `exporters.otlpUrl.enabled` | Active EBS queues | MSK headers A, B | Active MSK groups | Local forwarding ports |
| --- | --- | --- | --- | --- | --- |
| `r0041` | `true` | 9 across main, A and B | `"1"`, `"1"` | 9 | 14318 and 14319 |
| `r0042` | `false` | 6 across main and B | `"0"`, `"1"` | 6 | 14319 only |
| `r0043` | `true` | 9 across main, A and B | `"1"`, `"1"` | 9 | 14318 and 14319 |

For [the change to `r0042`](../automation/protocol.md), remove `otlp_http/a` and set the EBS exporter list for traces, metrics and logs to `[clickhouse/main, otlp_http/b]`. Preserve A's three queue identities and files. In MSK mode first retire `kafka/a_traces`, `kafka/a_metrics`, `kafka/a_logs`, their pipelines `traces/a`, `metrics/a`, `logs/a`, `filter/route_a` and `otlp_http/a`. Keep the three committed positions. Then publish the ingress revision with `otelcol.route.a` set to `"0"`. Omit A's listener and secret lookup on every host without that route.

For `r0043`, restore the original identities and A's listener. For MSK, restore the filtered consumers before enabling new ingress assignments. Apply [drain and rollback rules](../deployment/rollouts.md#shared-drain-gate) to each host. Keep the previous compatible reader until all parked work is accounted for.

### Follow one log across the change

A client sends [log `s103`](release-example.md#expected-record-ledger) over HTTPS to `/v1/logs` on port 4318. The NLB forwards the connection to an ingress host serving `r0042`. That host's revision determines eligibility even if peers still serve `r0041`.

- **EBS** — The `logs` pipeline persists `s103` for `clickhouse/main` and `otlp_http/b` before acknowledging the sender. ClickHouse inserts into `otel.otel_logs`. B sends to `127.0.0.1:14319/v1/logs` for authenticated forwarding. No A queue contains `s103`.
- **MSK** — The producer writes `s103` to `example.logs` with A set to `"0"` and B to `"1"`. After broker acknowledgement, `example.main.logs` and `example.b.logs` deliver independently. When `r0043` restores `example.a.logs`, its filter skips `s103` and permits the offset to advance. An undelivered `r0041` log with `otelcol.route.a = "1"` remains eligible within retention.

## Validation procedure

1. Save each block separately. Use the official Linux `otelcol-contrib` binary matching v0.167.0 and verify its checksum. Supply a synthetic certificate and key, dummy ClickHouse values, `127.0.0.1` for the fixture address and a pre-existing disposable directory for the fixture WAL. Never point this check at a live queue.
2. Run `otelcol-contrib validate --config=file:collector.yaml` against each file. Repeat after rendering each switch combination. Reject a missing WAL directory. On a live host the mount identity check is an additional prerequisite.
3. Check the [delivery scenarios](../testing/scenarios.md) with real test receivers, ClickHouse, Kafka and the authenticated forwarder. Inspect the two raw routing headers, the actual metadata value type, off-period exclusion, non-advancing failed offsets and replay. Validation cannot establish TLS connectivity, secret isolation, crash durability, routing outcomes or 24-hour capacity.

The three all-enabled examples above passed configuration validation with `otelcol-contrib version 0.167.0` using synthetic local inputs. A separate check parsed the YAML, applied the switch changes in memory and validated all 12 combinations of three roles and four switch states. Each active egress pipeline had a unique group ID. The validator rejected a missing WAL directory as intended.

These checks exercised the example configurations only. They did not run a deployment renderer, start a Collector or contact a broker, destination or AWS service. Recheck the files whenever the [release lock](configuration.md#compatibility-and-migration) changes.
