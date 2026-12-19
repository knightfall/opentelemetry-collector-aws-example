# Collector configuration and delivery paths

See [the three rendered configurations](rendered-configs.md) for complete, versioned examples.

This specification defines the runtime graphs, signal handling and authentication for T10–T17, T21–T23 and T34. The [configuration contract](configuration.md) owns public inputs. The [durability contract](durability.md) owns acknowledgement, persistence, offsets and replay. Both rollout strategies must generate the same graph for a given role and release.

## Release and runtime

Resolve the latest non-prerelease **OpenTelemetry Collector Contrib** distribution from the [official releases](https://github.com/open-telemetry/opentelemetry-collector-releases/releases/latest) when preparing a version update. Select the Linux artifact matching the Ubuntu Server 24.04 LTS instance architecture. Verify its provenance and published checksum before promotion. Record the exact version, architecture, artifact digest and immutable object version. Never resolve a moving tag during boot, a restart or an SSM update.

Lock the binary, renderer, forwarder, configuration templates, component names and compatibility data together. Retain previous builds required by surviving queues. For every version change, review the core and Contrib change logs, capture the actual component inventory and metric names, and test the previous release's queues and Kafka records. Upstream links here explain component behaviour. Release evidence must identify the exact source tag and binary tested.

Generate a complete role-specific configuration from the immutable release and protected runtime inputs. Reject duplicate component IDs, invalid references, unsupported components or a storage layout incompatible with the role. References may be pre-provisioned for future switches. Omit unused secret values from each runtime. Run [`otelcol-contrib validate`](https://opentelemetry.io/docs/collector/configuration/) with the selected binary before activation. Then prove startup, health, authentication and delivery. Validation alone cannot exercise a network call or verify queue recovery.

| Role | Input and processing | Output |
| --- | --- | --- |
| EBS ingress | One OTLP receiver, one pipeline per signal and a memory limiter first | Fan out to ClickHouse and the selected OTLP exporters, each with persistent sending queues |
| MSK ingress | Same receiver and signal pipelines, memory limiter first | Synchronous Kafka producer with trusted route flags. No destination credentials on this host |
| MSK egress | Separate consumer and pipeline per active destination and signal. Apply memory limits and the optional destination's record filter | One synchronous sink per pipeline. No public receiver or NLB registration |
| EBS recovery | Isolated loopback receiver with no senders to construct only approved signal pipelines | Existing eligible queues under their original component IDs. No live traffic |

Set memory limits below the service's host budget, accounting for file-backed mappings, queued work, runtime overhead and concurrent requests. Refuse work during pressure so retry-capable callers can back off. No sampling, signal conversion, pre-admission asynchronous batch processor, debug payload exporter or catch-all destination belongs in these graphs. Preserve OTLP resources, scopes, identifiers, attributes, timestamps and metric temporality through supported encodings.

## Ingress protocol

Expose an internal DNS name backed by a dedicated NLB. Use TCP passthrough to each affected host's [OTLP receiver](https://github.com/open-telemetry/opentelemetry-collector/tree/main/receiver/otlpreceiver). Set the receiver's listen endpoints explicitly on the private interface. Terminate TLS at the Collector with the matching DNS certificate and key. Require clients to verify the chain and hostname. Restrict access to the approved networks and NLB security group. Keep health, metrics and local forwarding ports out of both OTLP listeners.

| Signal | TLS gRPC on 4317 | TLS HTTP on 4318 |
| --- | --- | --- |
| Traces | OTLP TraceService Export | POST `/v1/traces` |
| Metrics | OTLP MetricsService Export | POST `/v1/metrics` |
| Logs | OTLP LogsService Export | POST `/v1/logs` |

Support binary Protobuf over gRPC with HTTP/2. For HTTP accept [OTLP binary Protobuf and OTLP JSON](https://opentelemetry.io/docs/specs/otlp/) with the corresponding `application/x-protobuf` and `application/json` media types. Test gzip and uncompressed requests. Reject unsupported encodings, malformed messages and oversized requests. Align the accepted size with the smallest safe downstream request or record limit. Exclude profiles.

Bound gRPC connection age at 120 seconds with 20 seconds of grace under the receiver's [keepalive server parameters](https://github.com/open-telemetry/opentelemetry-collector/tree/main/config/configgrpc). Clients must reconnect and handle retryable responses or interrupted calls during the [180-second deregistration interval](../deployment/rollouts.md#shared-drain-gate). Keep client metadata propagation disabled. Credentials supplied by a sender must never become downstream authorization or Kafka routing instructions.

## Destination selection

The renderer resolves the switches once per revision. Both optional exporters are disabled by default. ClickHouse remains active. Use stable exporter identities independent of credentials, release number, instance and rollout strategy.

| `exporters.otlpUrl.enabled` (A) | `exporters.otlpHeaders.enabled` (B) | Destinations eligible for each signal |
| --- | --- | --- |
| false | false | `clickhouse/main` |
| true | false | `clickhouse/main`, `otlp_http/a` |
| false | true | `clickhouse/main`, `otlp_http/b` |
| true | true | `clickhouse/main`, `otlp_http/a`, `otlp_http/b` |

For an off destination omit the exporter, outbound listener, consumer and secret fetch. In EBS mode omit its pipeline references. In MSK mode set its ingress record flag to off. An approved revision can disable either destination or both through [instance refresh or SSM](../deployment/rollouts.md). Re-enabling a destination must use its original logical identity before restoring any backlog.

**Off means no new routing and no continued delivery once that path stops.** A call already accepted by a remote service cannot be retracted. During a rolling change, eligibility follows the revision that admitted the request. Record mixed-fleet intervals. An eligible item accepted before disablement stays recoverable within the storage and retention limits. Data admitted while off must never reach that destination through replay, rollback or re-enablement.

### ClickHouse

Use the Contrib [ClickHouse exporter](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/clickhouseexporter) with a verified TLS connection to the consumer's existing service. Set `tls.insecure` and `tls.insecure_skip_verify` to false, including for a native TCP endpoint. Reject conflicting connection parameters. Verify encrypted transport against a test server that rejects plaintext.

Resolve `exporters.clickhouse.secretArn` from [AWS Secrets Manager](https://docs.aws.amazon.com/secretsmanager/latest/userguide/retrieving-secrets.html) on the host that writes to ClickHouse. Require a JSON object with nonempty `username` and `password` strings. Set the corresponding exporter fields using protected runtime inputs. Keep credentials out of the endpoint string. Configure the database and signal tables explicitly. Use the same schema and table mappings in both modes.

- Provision compatible database objects separately using DDL reviewed against the locked version. Set `create_schema = false`. Grant the runtime identity insert access and only the metadata or table access required by that build for schema inspection. Test startup with those grants. The application identity must have no schema administration role.
- Map traces and logs to their respective tables. Cover gauge, sum, histogram, exponential histogram and summary tables for metrics. Confirm representative identifiers, attributes, timestamps, counts and values through queries. The upstream exporter labels logs and traces beta and metrics alpha. Reconfirm maturity and schema compatibility on every upgrade.
- Use confirmed inserts. Set `async_insert = false` and verify that connection parameters and server settings do not override it. In EBS mode batch inside the persistent sending queue. In MSK mode keep the handoff synchronous through the insert. Measure insert throughput, part pressure and catch-up under those settings.
- Test an unreachable database at boot and after startup. A schema probe can behave differently from a failed insert. Detect incompatible schemas and unavailable tables separately. Never enable automatic DDL, discard data or mark the release healthy to work around a failed schema check.

### A and B over OTLP/HTTP

Use separate [`otlp_http` exporter](https://github.com/open-telemetry/opentelemetry-collector/tree/main/exporter/otlphttpexporter) instances with Protobuf encoding. Connect each to its own fixed loopback listener on the host's restricted forwarding service. Each listener serves exactly one destination. The service performs the final authenticated HTTPS request. This keeps secret URLs and headers out of the Collector's configuration, diagnostics and transport redirects. The [upstream exporter](https://github.com/open-telemetry/opentelemetry-collector/blob/main/exporter/otlphttpexporter/otlp.go) can include request URLs and remote status details in errors.

| Property | A, URL authorization | B, header authorization |
| --- | --- | --- |
| Reference | `exporters.otlpUrl.endpointParameter` | `exporters.otlpHeaders.endpoint` and `exporters.otlpHeaders.headersSecretArn` |
| Runtime input | One credential-bearing HTTPS base URL from an SSM [SecureString](https://docs.aws.amazon.com/systems-manager/latest/userguide/secure-string-parameter-kms-encryption.html), fetched with decryption | One non-secret HTTPS base URL and a Secrets Manager JSON object of header names to string values |
| Upstream authentication | Preserve a secret path prefix or query. Convert URL username and password, when present, to HTTP Basic inside the forwarder and remove userinfo from the outbound URL | Inject only the validated secret header map for this destination. Reject credentials in the base URL |

For each destination append exactly one standard signal suffix to the base path **before** any query string. Preserve escaped path segments and query ordering. A base ending in a slash must not introduce a double slash at the join. A full per-signal endpoint, fragment, control character, unsupported scheme or ambiguous authority fails validation. Signed URLs that require re-signing each signal path are outside this contract.

For B reject empty maps, invalid field names, repeated case-insensitive names, empty values, non-string values and embedded line breaks. Prevent overrides of routing, framing, content type, content encoding, proxy and hop-by-hop headers. Support an `Authorization` value or a vendor-specific credential header. Never source an authentication value from inbound OTLP metadata.

### Forwarding boundary

1. Bind only to loopback and restrict local access to the intended service. Bind each listener to one immutable destination identity, method and three signal paths. Reject arbitrary URLs, caller-supplied queries, alternate hosts and proxy requests. No listener may select its destination using request data.
2. Verify the destination against the approved identity before activating a revision. Enforce the [egress and credential controls](../security/controls.md). Verify TLS chain and hostname, disable redirects and avoid ambient proxy settings. Never follow an upstream redirect or return its `Location` header to the Collector. Separate request budgets and connections so a stalled A cannot consume B's entire forwarder capacity.
3. Forward the OTLP body and its required content headers unchanged. Set the upstream host from the validated base and add only that destination's authorization. Bound request size, response size, concurrency and deadlines. The relay owns no durable queue and performs no independent retries. Return success only following a successful upstream response.
4. Preserve the upstream status, valid retry guidance and OTLP partial-success semantics. Retain rejected counts for the correct signal. Scrub untrusted error messages, details, redirect targets and echoed credentials before they reach Collector logs. Report network failures as retryable transport failures. Treat malformed success responses as ambiguous, surface them and avoid blindly resending an acknowledged batch.
5. Respect [OTLP retry rules](https://opentelemetry.io/docs/specs/otlp/). HTTP 429, 502, 503 and 504 are retryable. An authentication rejection such as 401 or 403 needs correction. Never retry the entire payload on OTLP partial success. Emit sanitized counts for rejected items separately from transport failures and intentional routing exclusions.

## Secrets and changes of identity

Resolve only the secrets required by the active role on the instance. Treat every URL component of A as secret. Keep secret-bearing material in protected process memory or service-private volatile files. Do not pass it in command arguments, deployment context, artifacts, workflow history, SSM output, logs, crash reports, metrics or evidence. Validate with synthetic secrets before publication. Fail a candidate if any required reference is missing, denied, malformed or bound to a different logical destination. Never fall back to anonymous delivery.

Track a stable, non-secret identity for each backend and tenant or dataset alongside the queue or group. The credential reference alone cannot establish identity. A parameter value can change behind a stable name. Require explicit reconciliation when a rotation could also change the target. Apply a validated credential rotation under the same controlled activation procedure as a configuration change. Retain the previous working revision during rollback and never use an old credential to bypass revocation.

## Local telemetry and verification

Bind [internal Collector telemetry](https://opentelemetry.io/docs/collector/internal-telemetry/) to loopback on port 8888. Maintain a metric inventory for each pinned build and role, including units, labels and suffixes. Separate local readiness, downstream delivery and durability pressure. A functioning Collector can buffer while a sink is unreachable. A missing WAL mount or invalid configuration must prevent admission.

| Observation | Required interpretation |
| --- | --- |
| `otelcol_receiver_accepted_*`, `otelcol_receiver_refused_*` | Per-signal accepted and refused counts. They cannot prove downstream delivery. |
| `otelcol_exporter_queue_size`, `otelcol_exporter_queue_capacity` | Logical occupancy and fixed capacity of each enabled persistent queue in its configured unit |
| `otelcol_exporter_in_flight_requests` | Exports in progress, including retry backoff. Check synchronous Kafka operations as well as WAL dispatch |
| `otelcol_exporter_sent_*`, `otelcol_exporter_enqueue_failed_*`, `otelcol_exporter_send_failed_*` | Distinguish delivery, admission failure and failed export. Inspect permanent errors and partial rejections separately |
| Process identity, uptime, release, WAL identity or group assignments | Invalidate an observation window spanning a restart, ownership change or revision change |

Pin the expected series using startup and traffic fixtures, including never-used routes. A synchronous exporter has no persistent queue. A deliberately omitted component has no expected live series. A failed scrape or missing expected measurement on an active path is unknown. Never infer a drain from absent data. Use the [shared drain gate](../deployment/rollouts.md#shared-drain-gate) for timing and the [monitoring contract](monitoring.md) for fleet alarms.

Verify with [V04–V08, V10 and V12](../testing/scenarios.md). Exercise all role graphs, both storage modes, every signal and ingress encoding, all four switch combinations, each authentication scheme, credential rotation, redirects, hostile metadata, independent outages, terminal errors and partial success. Compare accepted and observed IDs per destination and search the complete diagnostic trail for synthetic secrets. Record the actual build and any uncovered cases.
