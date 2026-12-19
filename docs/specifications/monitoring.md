# Monitoring and response contract

The [host configuration](../deployment/ubuntu.md#inspect-and-extend-xfs) includes the CloudWatch Agent disk block and a worked resize.

T28–T30 and T47 own instrumentation and notifications. V09, V12, V15–V17 and V20–V23 verify thresholds, missing signals, routing and recovery.

## Collect evidence outside the export path

Use the CloudWatch Agent on Ubuntu for host and filesystem metrics, sanitized service logs and collection of the Collector's loopback internal telemetry. Keep monitoring independent of ClickHouse, Kafka and the optional destinations. Use the native NLB, ASG, EC2, EBS, MSK, Lambda and SQS service metrics alongside bounded custom workflow metrics.

Sample filesystem usage every 60 seconds. Collect `disk_used_percent`, `disk_free` and `disk_total` specifically for `/var/lib/otelcol/wal`. Include instance, mount and actual EBS volume ID. The [agent's disk configuration](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-Agent-Configuration-File-Details.html) requires `drop_device=false` for the VolumeId dimension. Discover current device dimensions after reboot. Unrecognized data disks, the root filesystem and vanished mounts cannot authorize resizing.

For Collector metrics, maintain a release-tested translation from [upstream internal telemetry](https://opentelemetry.io/docs/collector/internal-telemetry/) to signal, exporter and unit. Monitor deltas per process. Treat counter resets as new series. Use bounded dimensions for deployment, fleet role, zone, signal, destination and operation class. Restrict individual host and volume series to operational needs. Keep invocation IDs, trace IDs, credentials and raw URLs out of metric dimensions.

## Dashboard and response matrix

| View | Signals and trigger | Required action |
| --- | --- | --- |
| Intake | Accepted and refused spans, log records and metric points, active TLS connections, target health by port and AZ | Page on total loss of a listener or healthy capacity below the rated minimum. Compare with independent synthetic delivery probes. |
| Delivery | Sent, failed, rejected, enqueue failure, dropped, partial success and in-flight requests per sink and signal | Page immediately on observed loss, authentication failure or permanent rejection. Warn on sustained transient failures and rising backlog. Do not restart every host when one sink fails. |
| Queue budget | Logical queue size divided by capacity, trends, storage errors and parked inventory | Warn at 60%, page at 85% or any overflow. Explicitly park inactive queues in inventory. A missing series on an enabled queue is unknown. |
| WAL disk | Per-volume utilization, free space, growth, projection, latency, IOPS, modification state and last successful growth | Use the [growth policy](../sizing/capacity.md). Page on cap, quota, failed extension, unsafe identity or insufficient runway. Recheck sustained pressure every minute. |
| Brokers | Disk usage, broker CPU, under-replicated or offline partitions, ISR, produce errors, group lag and committed progress | Page on quorum risk, stalled eligible partitions or impending expiry. Verify group membership and offsets independently when [lag metrics are absent](https://docs.aws.amazon.com/msk/latest/developerguide/consumer-lag.html). |
| Host capacity | CPU, memory, swap pressure, OOM, disk latency, network, ASG desired versus healthy, SSM status, restarts and failed bootstrap | Investigate the busiest host and remaining AZ headroom. Hold elective changes on insufficient margin. |
| Releases | Active and pending revisions, number of divergent hosts, drain age, heartbeat gaps, time in Standby, rollback outcome and retained instances | Block rollout on missed gates, timeout or unexplained divergence. Track retained resources to resolution even after native refresh succeeds. |
| Automation | Durable execution failures, stops, timeouts, throttling, lease contention, failed event delivery, DLQ depth and age, last reconciliation | Alert on any terminal failure or DLQ entry. After two missed sweeps check dispatcher, permissions, workflow state and effects before redrive. |
| Integrity and cost | Certificate expiry, secret retrieval failures, IAM denials, configuration drift, retained GiB, forecast versus budget | Warn 30 days before certificate expiry and page at 7 days. Notify on unexpected access or resource growth. |

Use deployment-specific throughput and latency thresholds derived from qualification. Start sustained warnings at three consecutive one-minute samples. Immediate critical events trigger on the first confirmed occurrence. Missing required telemetry for three samples produces a dedicated observability alarm. Missing data never proves successful drainage or authorizes a disk mutation. Suppress expected absence only for declared inactive fleets or destinations. Keep retained-storage and recovery alarms active.

## Notifications and proof

Route warnings and critical alarms to an encrypted SNS topic with an explicitly configured operator destination. Verify subscriptions before opening traffic. EventBridge dispatches only the specific automation requests defined by the [workflow contract](../automation/workflows.md). Include deployment, resource identity, affected signal, current value, time, revision, remaining runway and a [runbook link](../runbooks/operations.md) where relevant. Omit secrets and data bodies.

Test warning, critical, recovery and missing-data events. Verify actual receipt, repeated alarm deduplication, stale-event rejection and independent failure handling if the workflow or notification path fails. Store the dashboard snapshot and sanitized timeline with the scenario result. A return to green requires reconciliation of observed records, outstanding work and capacity.
