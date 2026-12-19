# Durable acceptance, interruption and replay

This contract covers T17–T23 and T30. Read it alongside the [Collector contract](collector.md), [capacity model](../sizing/capacity.md) and [rollout procedure](../deployment/rollouts.md). It defines what an ingress acknowledgement means, what survives interruption and when a replay is safe.

## Delivery boundary

The design targets **24 hours of downstream unavailability at the measured workload**. The target covers retryable outages with sufficient storage, working dependencies and enough throughput to catch up. Qualify each mode with the declared workload. An unavailable ingress fleet, inaccessible broker quorum, permanently failed volume or rejected credentials can violate those assumptions.

| Question | EBS WAL | Amazon MSK |
| --- | --- | --- |
| What happens before a fully successful ingress response? | Each enabled exporter accepts its copy into its persistent queue for the signal. | Kafka acknowledges every produced record for the request with all in-sync replicas. |
| Where is the pending work? | Separate persistent queues for each exporter and signal on the host's data volume. | Three replicated topics with a routing decision on each record and independent consumer offsets. |
| What ends normal replay? | The exporter reports success and the queue completes the item. Terminal rejection can also remove an item. | The group commits progress after synchronous delivery or intentional exclusion of an ineligible record. |
| What can block recovery? | Inaccessible zone, missing or corrupt volume, incompatible reader, changed destination or exhausted disk. | Expired data or offsets, paused partition, unstable group, insufficient replicas or an incompatible record. |

An [OTLP acknowledgement](https://opentelemetry.io/docs/specs/otlp/) applies to one hop. Track a fully accepted request separately from a refusal, timeout, ambiguous response or partial rejection. The recovery objective is at least one observed delivery for every eligible, accepted item under the tested retryable faults. A repeated export, sender retry or process failure between acceptance and local bookkeeping can produce duplicates. There is no distributed transaction across destinations, no global ordering and no exactly-once guarantee.

Use a sender capable of retrying transient failures with bounded backoff and jitter. Keep request identities stable in delivery tests. If a sender retries across a configuration change, the receiving host evaluates the new attempt under its own revision. Replaying a previously accepted item preserves its original eligibility.

## EBS WAL

### Storage and admission

1. Allocate a dedicated, encrypted gp3 data volume per active host. Set deletion on termination to false. Keep the operating system on another volume. Use one unpartitioned XFS filesystem at `/var/lib/otelcol/wal`. Only initialize a verified, newly allocated empty volume owned by this deployment. Never format a recovered volume.
2. Before Collector startup, match the expected volume ID to its EC2 attachment, local device identity, filesystem UUID and writable mount. Reject the root device, wrong owner, wrong zone, multiple candidates, unexpected filesystem, missing mount or lock conflict. A directory on the root disk cannot substitute for the mount. Require the service to stop if the mount disappears.
3. Register the [file storage extension](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/extension/storage/filestorage) as `file_storage/wal` in `service.extensions`. Use the verified mount, a private directory writable only by the Collector service, `fsync` enabled and automatic database recreation disabled. Keep the directory layout and component identities stable. Treat storage panics, metadata read errors and unexpected initialization on a recovered volume as recovery incidents.
4. On every active destination enable `sending_queue`, select `storage = file_storage/wal` and `sizer = bytes`. Configure a positive `queue_size` for each signal using the capacity model. Use `wait_for_result = false` so the caller waits for the persistent enqueue while delivery runs asynchronously. Use `block_on_overflow = false` so a full queue returns an error to the caller. Set `retry_on_failure.enabled = true` and `max_elapsed_time = 0s` for indefinite retry of transient export errors. Bound each network attempt.
5. Batch only inside the sending queue after durable admission. Set the batch unit explicitly, cap the outgoing batch for the sink and use a flush interval shorter than the drain observation window. If a single exporter configuration is shared across signals, each signal gets its own queue with the same configured limit. Budget the sum of all those limits. A per-process batch processor before the WAL would acknowledge volatile data.

The [Collector's fan-out](https://opentelemetry.io/docs/collector/architecture/) can succeed on one branch and fail on another. While queues have space, an unreachable destination can accumulate work while healthy destinations continue. A saturated queue, failed storage write or memory refusal can fail the whole ingress request after another branch has accepted it. Never mask that refusal to protect apparent availability. Sender retries can duplicate the already accepted copies.

### Growth and interruption

Export queue depth and fixed capacity per destination and signal. Measure filesystem free bytes, used percentage and growth on the verified volume. Database pages, metadata and temporary compaction space consume additional bytes. An emptied database can retain allocated pages for reuse. Its file size cannot prove pending work.

Pre-size logical queue limits for the approved outage budget and check them against the maximum physical budget, including retained queues. [Growing the filesystem](../automation/workflows.md) increases physical capacity only. A low logical limit can reject data on a newly enlarged volume. Alarm on logical exhaustion independently of available disk. Never shrink, purge or automatically recreate a queue to clear an alarm. Require measured free space and recovery tests before enabling compaction.

For a planned change, follow the [shared drain gate](../deployment/rollouts.md#shared-drain-gate). Keep the old process alive after deregistration while active queues empty. Exclude only an explicitly disabled destination whose pending work has a recorded owner and preserved storage. A timed-out or unverified drain pauses the release and preserves the volume. A clean process exit does not prove delivery. The [exporter helper](https://github.com/open-telemetry/opentelemetry-collector/blob/main/exporter/exporterhelper/README.md#persistent-queue) leaves pending persistent work for a compatible restart.

### Recovery ownership

Record deployment, volume ID, zone, filesystem UUID, previous owner, release and binary digests, storage directory and extension ID, signal, exporter ID, logical destination identity and disposition. Keep this inventory outside the failing host. Never store secret values. Mark an unverified queue as pending even when there was no final scrape.

1. Fence the previous writer and obtain exclusive recovery ownership. Confirm the old process has exited and the old attachment has been released before reattachment. Resolve an ambiguous owner or failed detach before taking further action. Never open one database from two Collectors.
2. A validated in-place restart may reopen the original mount. For a retired or failed host, use a dedicated recovery host in the [same Availability Zone](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-attaching-volume.html). Keep it outside ingress target groups. If the zone is unavailable, keep the work pending and alert.
3. Verify the inventory, mount and compatibility before opening any database. Start the known compatible build with the original storage and exporter identities. Use a loopback-only receiver with no senders to instantiate the required signal pipelines. Restore only authorized destinations. A disabled queue stays closed even if another queue on the volume is replaying.
4. Match the logical backend and tenancy before resolving current credentials. A credential rotation may preserve that identity. A new account, dataset, endpoint owner or unverified identity requires an explicit migration decision. Never infer equivalence from a shared exporter name or parameter path. Use the prior compatible build if a binary upgrade cannot read a queue safely.
5. Observe replay progress, errors, duplicates and destination receipts where available. Require a verified empty state for every affected queue, a clean shutdown and reconciliation of the inventory. Leave any parked or uncertain volume retained. Follow the [operator runbook](../runbooks/operations.md) for cleanup decisions.

## Amazon MSK

### One write path per signal

Operate private ingress and export fleets. Only ingress receives NLB traffic. Use private broker addresses, verified TLS, `auth.sasl.mechanism = AWS_MSK_IAM_OAUTHBEARER` and the cluster Region in `auth.sasl.aws_msk.region`. Use the instance role for authentication. Separate permission to produce, consume and administer topics. Only trusted ingress may produce application records.

Provision one deployment-scoped topic for each of traces, metrics and logs. Use three zones, replication factor 3 and `min.insync.replicas = 2` in line with [MSK guidance](https://docs.aws.amazon.com/msk/latest/developerguide/bestpractices.html). Disable automatic topic creation and unclean leader election. Use deletion by retention, with no key compaction of telemetry. Account for byte limits as well as age. Retention must cover the outage, detection, recovery, catch-up and safety margin. A paused destination still consumes this budget.

The [Kafka exporter](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/kafkaexporter) uses explicit signal topics, `otlp_proto` encoding, `producer.required_acks = -1` and `producer.allow_auto_topic_creation = false`. Set `sending_queue.enabled = false` and omit an asynchronous batch processor. Bound synchronous attempts within the sender's request budget. A broker outage or insufficient in-sync replicas must surface as an ingress error. The MSK profile has no local WAL fallback. Size the receiver, producer, broker, topic and fetch limits together, including serialized overhead. Test the largest advertised request and an oversized one.

### Route at ingestion

Every record carries exactly two static `record_headers` set by the serving ingress revision. Use the pinned exporter's schema to encode the following wire values as strings.

| Header | Value when enabled | Value when disabled |
| --- | --- | --- |
| `otelcol.route.a` | `1` | `0` |
| `otelcol.route.b` | `1` | `0` |

ClickHouse is always eligible. Disable metadata propagation from OTLP clients into Kafka record headers. Do not derive headers, topic names or consumer groups from telemetry fields. Keep reserved routing keys out of trace propagator configuration. An untrusted sender supplying matching resource attributes or HTTP headers cannot authorize an export.

The [Kafka receiver](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/receiver/kafkareceiver) attaches record headers to client metadata. In each optional destination's pipeline use a [filter processor](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/processor/filterprocessor) with explicit resource context for `trace_conditions`, `metric_conditions` and `log_conditions`. Read [Collector context](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/pkg/ottl/contexts/ottlotelcol) directly. Apply the filter before any stage that can mix records. Keep `header_extraction` off. No routing metadata belongs in exported telemetry.

Evaluate the header as a [list of metadata values](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/connector/routingconnector/README.md). Drop a record if the relevant key is absent or if its [length](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/pkg/ottl/ottlfuncs/README.md#len) differs from one. Only after these guards, compare the first value with the string `1`. For A, read `otelcol.client.metadata["otelcol.route.a"][0]`. For B, read `otelcol.client.metadata["otelcol.route.b"][0]`. Drop every other value. Comparing a whole list directly to a string can silently exclude every record.

Use `error_mode = propagate` so an evaluation error cannot grant access. Verify missing, malformed, duplicate and conflicting header behaviour on the pinned build. A metadata accessor may collapse duplicate values. Enforce uniqueness at the sole authorized producer and verify raw broker records. Do not rely on the consumer to authenticate a second writer.

### Commit and resume

Use one stable consumer group per destination and signal, shared by workers of that route. Give each receiver exactly its signal topic and `otlp_proto` encoding. Use `initial_offset = earliest` for a new group. Before restoring a previously used group, check every expected committed offset against retained partition bounds. If a previously recorded offset has disappeared, regressed or expired, stop automatic recovery and quantify the affected range. Monitor inactive group offset retention as well as topic retention. A preserved record without its former group position requires explicit reconciliation.

Use [independent partition processing](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/receiver/kafkareceiver/README.md#independent-partition-processing) so one blocked partition does not stall every partition owned by a worker. The [published Kafka receiver configuration](https://pkg.go.dev/github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kafkareceiver@v0.167.0) requires periodic automatic commits for this mode. Revalidate the settings on each version update.

| Receiver settings | Required behaviour |
| --- | --- |
| `partition_processing.independent = true`, `partition_processing.max_in_flight.records = 1` | Each assigned partition processes one record at a time in offset order. Different partitions can progress concurrently. |
| `partition_processing.max_prefetch.batches = 1` | Limit waiting work to one fetched batch per partition. Budget the active batch, waiting batch, decoded records and client buffers separately. |
| `message_marking.after = true`, `message_marking.on_error = false`, `message_marking.on_permanent_error = false` | Mark only successfully processed records. Never mark a failed record or advance beyond it. |
| `autocommit.enable = true`, `autocommit.interval = 1s` | Commit marked progress periodically. Fetching, prefetching and starting a call must never advance the committed offset. |
| `error_backoff.enabled = true` | Back off transient failures with bounded retries per processing attempt. Keep the failed record available for subsequent attempts. |

Set `sending_queue.enabled = false` on every egress exporter and omit asynchronous batch processors. Bound each request and retry interval so the consumer can relinquish work. Commit only the next offset after the contiguous sequence of marked records in each partition. Monitor commit failures separately from successful sink calls.

- **Selected record** — Mark the record only after the downstream pipeline returns success. A crash after delivery or marking and before the periodic commit can repeat delivery. An OTLP partial success may return pipeline success with rejected items. Alert on these separately.
- **Excluded record** — A normal filter exclusion is successful processing for that group. Mark it without delivering that record.
- **Failed record** — Leave it uncommitted. Retry transient failures through the receiver. Permanent errors can pause the partition until intervention and reassignment. Alert on stalled progress and retention runway. Do not silently skip a record, reset offsets to latest or create a replacement group to bypass it.
- **Worker shutdown** — Gracefully close the departing member, account for completed or uncommitted work and confirm partition reassignment and progress on healthy peers. Global lag can remain positive on an active topic. Use broker [committed offsets](https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) for the handoff. [MSK lag metrics](https://docs.aws.amazon.com/msk/latest/developerguide/consumer-lag.html) can disappear during a rebalance.

On disable, stop the relevant consumer groups across all workers before changing ingress flags. Preserve offsets and record the last eligible revisions. Ingress instances still on the old revision can produce eligible records until their cutover. On enable, restore the same groups with their filters before enabling new assignments. Resume eligible retained work and skip records marked off. Neither a rollback nor delayed consumption may reinterpret a record using today's flags.

## Evidence for T34, T36 and T37

Use the [scenario catalogue](../testing/scenarios.md) and [delivery ledger](../testing/strategy.md#measure-delivery). Exercise two healthy destinations while a third fails, a sender retry after partial admission, a change with pending data, interrupted restart and re-enablement after an off interval. Compare eligible record IDs, observed IDs, duplicate counts and recoverable backlog per signal and destination.

For EBS, prove recovery from a retained volume, refusal of an incorrect owner or incompatible reader, and independent alarms for physical and logical capacity.

For Kafka, inspect the actual headers and broker offsets. Block a record at offset N for several commit intervals. Require the committed next offset to stay at or below N while another partition on the same worker keeps delivering and committing. Crash after sink acceptance and marking, before the periodic commit. Verify replay from the last committed offset and measure duplicates. Repeat during rebalance, a lost acknowledgement, insufficient replicas and expired retention. A green health endpoint, an empty queue or a successful workflow alone cannot satisfy the delivery checks.
