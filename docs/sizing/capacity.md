# Capacity, runway and operating cost

T06 owns the calculator. T18, T20, T29 and T30 consume its output. V08–V10, V20–V22 test the assumptions. All examples below use synthetic measurements. They must never silently become deployment inputs.

## Measure before deploying

Measure representative traces, metric points and log records separately. Record the sample window, busiest sustained input, peaks, maximum request size, connections, signal mix, downstream performance and available recovery throughput. Measure serialized queue bytes on the pinned Collector and broker bytes under the selected Kafka encoding. Network-compressed bytes alone underestimate some disk workloads.

For each failure scenario record the busiest surviving host's observed share, including sticky connections, loss of an AZ and maintenance. Validate CPU, RSS, open files, network bandwidth, disk latency, gp3 IOPS and throughput with filesystem synchronization enabled. Test the largest allowed message. Reject missing measurements, inconsistent units, incompatible instance limits and a configuration that relies on successful emergency expansion to cover the planned outage.

Use bytes and seconds internally. One MiB is 2²⁰ bytes. One GiB is 2³⁰ bytes. Round requested volume sizes up to integer GiB. Require positive values and bounded fractions. The outage target is 86,400 seconds by default.

## EBS envelope

For each signal and potential destination, estimate backlog on the busiest surviving host.

1. Multiply aggregate measured serialized bytes per second for that signal by the workload share of that host and by the outage duration. Include the measured expansion factor for destination-specific encoding. This is the minimum queue budget for that pair.
2. Count all destinations that can be enabled without changing infrastructure. If a component uses one configuration limit for multiple signal queues, apply the largest required limit to **each** and sum the allocations. Reserve for parked data separately if a new queue can coexist with it.
3. Multiply the summed outage backlog by measured physical bytes per logical byte, including database pages. Add fixed allocations, filesystem metadata, any pre-existing backlog and peak temporary space for the chosen compaction method. Divide by a planning occupancy of 0.60 to calculate initial capacity.
4. Preconfigure logical byte caps with at least the outage budget and additional headroom for expansion. The example uses twice the outage budget per queue. Require the total physical footprint at those caps plus reservations to fit the operator's maximum. Reject an initial size over the maximum. Warn if no first growth step fits. Test each capacity setting against the pinned binary.
5. Use the measured per-volume ingest and replay I/O to select gp3 performance independently of capacity. Confirm instance EBS throughput and concurrent write and recovery load.

### Worked example

Suppose the fleet accepts 1 MiB/s of measured queue payload split equally across three signals. After an AZ failure one host handles 60% of each signal. Three destinations could all be unavailable. Assume identical encoding factors, 1.30 physical overhead and 8 GiB of fixed reserves, with online compaction disabled.

| Calculation | Result |
| --- | ---: |
| One day's fleet ingress | 84.375 GiB |
| One signal and destination on the busiest host | 16.875 GiB |
| Nine queues on that host | 151.875 GiB |
| Physical estimate including reserve | 205.4375 GiB |
| Initial volume at 60% planning occupancy | 343 GiB |
| Example logical limit per queue | 33.75 GiB |
| Estimated footprint at all nine limits | 402.875 GiB |

With an example approved ceiling of 700 GiB, a first 50% growth step from 343 GiB requires at least 515 GiB. A second such step from 515 GiB would need 773 GiB. Alert immediately when another safe step cannot fit. A 700 GiB disk cannot make a 33.75 GiB logical queue accept more data.

## Automatic growth decision

Use fresh one-minute observations of the **same** host, volume, filesystem and mount. Discard mixed identities. Require three consecutive samples at or above 70% usage or less than 12 hours of projected free space. Warn at 60% and page at 85%. Validate observations again under exclusive volume ownership.

- Derive the growth rate in bytes per second from the change in used bytes over 15 minutes of continuous valid samples on an unchanged filesystem. A nonpositive slope produces no predicted exhaustion. A missing window means unknown runway. Report that condition and retain the measured utilization trigger.
- For a positive rate, divide current free bytes by that rate for runway. Treat a sudden spike or pressure beyond rated throughput as a separate alarm. Reset the window after a resize, remount or identity change.
- Request the greater of 1.5 times current provisioned size and enough space for current used bytes plus 24 hours of positive growth and remaining reserves. Round up to GiB. Bound the target by the approved ceiling. If the ceiling precludes a 50% step, block and page. If the ceiling clips the forecast, alert on the remaining gap even when the step can proceed.
- Verify quotas and the [EBS modification budget](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-modify-volume.html). A previous change must reach `completed` before the next. At most four modifications can occur per rolling 24 hours. Modifications can take hours. No automatic shrink is possible. Check both the cloud device size and XFS capacity as described in [the workflow](../automation/workflows.md).

## MSK envelope

Use three private Standard brokers across three AZs as the minimum topology, increasing capacity in balanced increments based on broker measurements. Use a supported, pinned regional Kafka release. Validate partition count against the broker budget and consumer parallelism. Choose enough partitions for throughput and single-zone failure, with balanced distribution. Do not count more active consumers than partitions for a group.

Let `r` be the measured incoming bytes per second for one destination and `c` its measured sustained delivery rate while catching up. With backlog `b` bytes the minimum catch-up time is `b / (c - r)` seconds. If `c <= r`, recovery cannot converge. Increase delivery capacity or resolve throttling. Use equivalent units for the three signals and calculate against the slowest destination.

- Set topic retention above outage plus detection, repair, catch-up and safety margin. Check partition byte retention and group offset retention independently. Document how long a disabled exporter can safely stay off. Do not silently reset expired offsets.
- Size storage from encoded broker ingress × retention × replication factor three. Each signal is produced once. Include segment and index overhead, skew and operational headroom per broker. Account for every active consumer group in read and egress budgets.
- For example, 1 MiB/s aggregate broker ingress over 48 hours uses 168.75 GiB before replication. Three replicas need 506.25 GiB. On three brokers with overhead 1.20, skew 1.15 and 60% target occupancy, round up to 389 GiB per broker. This retention works only when the measured recovery budget fits.
- Configure bounded [MSK storage autoscaling](https://docs.aws.amazon.com/msk/latest/developerguide/msk-autoexpand.html). Allow for its six-hour interval between scaling actions. Reserve enough capacity before an incident. The EC2 WAL workflow must never target broker storage.

## Estimate and control spend

Generate a per-Region worksheet with pricing source, currency, date and stated assumptions. Report steady, one-zone-failure, recovery and maximum-growth cases. Include hours of baseline, surge and retained EC2 capacity, gp3 GiB-months and extra IOPS or throughput, MSK brokers and storage, load balancer and capacity units, NAT and interface endpoints per AZ, transfer by path, telemetry egress, CloudWatch logs and custom metrics, KMS, secrets, S3 versions, Lambda invocations, durable operations and stored state, queues and DynamoDB.

Expose the incremental cost of each growth request and retained volume. Require an owner and maximum spend for sandbox tests. Budget alarms give warning. Enforce independent resource and duration caps. Review real measurements against the estimate after a drill and update the input profile before changing the qualified envelope.
