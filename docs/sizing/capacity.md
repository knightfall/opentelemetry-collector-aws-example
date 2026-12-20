# Capacity, runway and operating cost

T06 owns the calculator. T18, T20, T29 and T30 consume its output. V08–V10, V20–V22 test the assumptions. All examples below use synthetic measurements. They must never silently become deployment inputs.

## Measure before deploying

Measure representative traces, metric points and log records separately. Record the sample window, busiest sustained input, peaks, maximum request size, connections, signal mix, downstream performance and available recovery throughput. Measure serialized queue bytes on the pinned Collector and broker bytes under the selected Kafka encoding. Network-compressed bytes alone underestimate some disk workloads.

For each failure scenario record the busiest surviving host's observed share, including sticky connections, loss of an AZ and maintenance. Validate CPU, RSS, open files, network bandwidth, disk latency, gp3 IOPS and throughput with filesystem synchronization enabled. Test the largest allowed message. Reject missing measurements, inconsistent units, incompatible instance limits and a configuration that relies on successful emergency expansion to cover the planned outage.

Use bytes and seconds internally. One MiB is 2²⁰ bytes. One GiB is 2³⁰ bytes. Round requested volume sizes up to integer GiB. Require positive values and bounded fractions. The outage target is 86,400 seconds by default.

## EBS envelope

For each signal and potential destination, estimate backlog on the busiest surviving host.

1. Normalize the three `sizing.signalWeights` by their sum. For each signal and destination multiply the total input bytes per second by the normalized weight, measured busiest-host share, outage seconds and that destination's measured `sizing.destinationEncodingFactors` ratio. Include all destinations that can be enabled without changing infrastructure. Keep each result in bytes without intermediate rounding.
2. For each live pair add the worst permitted starting occupancy in logical bytes to the outage estimate. Reject unknown starting bounds. For the initial disk, sum these **occupied plus projected** pair estimates. Multiply by measured physical bytes per logical byte, including database pages. Add fixed allocations, filesystem metadata, parked data outside those live caps that must coexist and peak temporary compaction space once. Divide by the planning occupancy of 0.60 and round up to GiB.
3. For the shared `queueBytesPerSignal`, take the **largest occupied plus projected pair estimate across all signals and destinations**, multiply by the headroom factor and round up to a whole byte. The example uses a factor of two. Give every configured queue that same limit. Test the limit against the pinned binary.
4. For the maximum disk check, multiply that uniform limit by the number of possible queues, apply the physical multiplier and add the same fixed, separate parked and temporary reservations. Active starting data already fits inside the limits. Never count it twice. Budget offline sources, snapshots and clones separately. Reject if the initial size or this worst-case footprint exceeds the operator's maximum. Warn if no first growth step fits.
5. Use the measured per-volume ingest and replay I/O to select gp3 performance independently of capacity. Confirm instance EBS throughput and concurrent write and recovery load.

The optional `deployedQueueBytes` input assesses the existing writer. It cannot set a new package limit. For each queue divide its remaining bytes by its measured growth rate. For the same host supply `deployedAvailableBytes` as usable physical space after current occupancy and remaining reservations. Divide by the total physical growth rate. Under `existing`, a missing observation leaves that runway unknown. Reject any supplied bound that falls short of the outage target. Confirm both measurements independently before relying on a deployed writer.

For a new plan, `minimumRunwaySeconds` uses the shorter of the projected logical and initial physical windows. The physical budget excludes the starting occupancy, reserves, parked bytes and temporary space once. Verify the effective limit in the [release manifest](../specifications/release-example.md#release-and-manifest) and on every rendered exporter. Changing the shared limit requires a reviewed replacement release.

### Worked example

Suppose the fleet accepts 1 MiB/s of measured queue payload split equally across three signals. After an AZ failure one host handles 60% of each signal. Three destinations could all be unavailable. Assume empty live queues, no parked data, identical encoding factors, 1.30 physical overhead and 8 GiB of fixed reserves, with online compaction disabled.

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

The 24-hour window is conditional on the starting profile. If one queue already holds 20 GiB, only 13.75 GiB remain at the example limit. That is less than the 16.875 GiB forecast. Reject the unchanged profile even with ample physical space. With the same factor of two the recomputed shared cap is 73.75 GiB and its nine-queue footprint is 870.875 GiB, beyond the 700 GiB ceiling. Recompute and alert on remaining runway as occupancy changes.

For a negative test keep identical destination factors of 1 and change traces, metrics and logs to 15%, 5% and 80%. The busiest host now needs 7.59375, 2.53125 and 40.5 GiB per destination respectively. The summed outage remains 151.875 GiB and the initial disk remains 343 GiB. The shared queue limit becomes 81 GiB. At all nine limits the estimated footprint is `9 × 81 × 1.30 + 8 = 955.7 GiB`. Reject the 700 GiB ceiling.

For an encoding test restore equal weights and set the factors to `{main: 1, a: 1.2, b: 1}`. The sum becomes `50.625 × 3.2 = 162 GiB`. The largest pair needs 20.25 GiB. Expect `ceil((162 × 1.30 + 8) / 0.60) = 365 GiB` initially, a shared cap of 40.5 GiB and a maximum footprint of 481.85 GiB.

### Request rate and EBS I/O

Measure read and write operations, bytes and sync latency on the actual WAL with all destinations enabled. Include enqueue, dispatch, completion, retry and restart recovery. Measure the busiest sustained and burst intervals through catch-up. Account for concurrent replay, host background activity and other volumes sharing the instance EBS channel without double counting. For each of IOPS and MiB/s, require peak demand within the chosen operating fraction of **both** the configured volume limit and the instance's remaining sustained limit. Check tail latency against the sender deadline. Storage in GiB does not establish either rate.

Here is an illustrative small-request rejection test for the [3,000 IOPS and 125 MiB/s launch fixture](../deployment/ubuntu.md). Assume a measured four I/O operations and 16 KiB of total I/O per branch per request including completion, plus 300 IOPS and 20 MiB/s of concurrent recovery work. Use 80% of each provisioned rate for this test. With 1 KiB requests, 0.60 MiB/s on the host is 614.4 requests/s across signals. For three destinations the demand is `614.4 × 3 × 4 + 300 = 7,672.8 IOPS` and `614.4 × 3 × 16 / 1024 + 20 = 48.8 MiB/s`. The throughput fits 100 MiB/s but IOPS exceed 2,400. The IOPS bound for that measured shape is only `(2400 − 300) / (3 × 4) = 175` requests/s. Reject this profile. Requalify with provisioned performance and instance headroom, or a different measured sender batch size. Batching after enqueue cannot remove the original persistence cost.

### EBS evidence journal

Require the operator's [independent append-only journal](../specifications/durability.md#independent-ebs-recovery-evidence) over verified TLS on TCP 443 for all live and replay queues. Block production admission without evidence of durable, idempotent appends, recovery readback after host loss and measured capacity with the journal enabled.

Count an admission intent and confirmation per accepted branch, then a dispatch intent and outcome per branch per attempt. With 100 requests/s, three destinations and one unbatched attempt each, budget `100 × 3 × (2 + 2) = 1,200` entries/s. Twenty additional branch retries/s raise that to 1,240. Include partial admissions, split batches, concurrent replay and reconciliation. Measure actual calls, bytes, bursts and tail latency against service quotas, sender deadlines and catch-up targets. Price writes, readbacks, TLS traffic and retention through authorized disposition. Reject missing or exceeded bounds.

Each route and signal has an independent FIFO with one synchronous remote append outstanding. For the busiest stream require `peakEntries × hottestStreamShare × meanCycleMs / 1000` to fit the operating fraction. Include local saves, signing, the network and receipt verification in the cycle. Also bound the time the single event loop spends in synchronous operations across *all* queues. A small aggregate average can hide a hot signal. Measure the mean under contention, the tail, the largest receipt, memory per active stream and retry latency. Include request splitting at 96 item IDs and any additional events for rebatching or replay. The two admission events and WAL sync must fit inside the sender deadline, including queueing delay.

The [host implementation](../../scripts/ubuntu/sockets.ts) saves a pending item, its receipt and channel evidence. Each save syncs the file and parent directory. At 2,500 events/s that means 15,000 local sync calls/s. Measure the actual root disk IOPS and bytes per entry separately, including filesystem metadata. Add system activity, reserve headroom on the [3,000 IOPS and 125 MiB/s gp3 root](https://docs.aws.amazon.com/ebs/latest/userguide/general-purpose.html), then add WAL and recovery load to check *combined* instance limits. The 100 requests/s per-host calculation above fails these tests with the example's root costs.

The [synthetic input](../../examples/capacity.ts) keeps 1 MiB/s across the fleet and uses 15 requests/s, 60 IDs/s **per signal** and 9 total requests/s on the busiest host. With three destinations the latter has 27 branches/s, two additional retries and 20 extra events for split batches and reconciliation. This gives 132 baseline events/s. Catch-up adds 108 events/s. A 260 events/s burst drives 1,560 syncs/s. At seven measured I/O operations per entry plus 300 background IOPS, the example costs 2,120 root IOPS against 2,400 usable. A 20% busiest stream at 10 ms per cycle uses 52% of that stream. At 20 ms it would require 104% and is rejected. These numbers are arithmetic fixtures. Before authorizing any workload, measure the full process including IPC, local disk and the independent service.

The service quotas apply to the full deployment. Reserve the host peak for each of six maximum serving hosts and one simultaneous recovery writer (`cost.cloneLimit`). For 260 appends and 20 readbacks per writer per second the shared journal must handle 1,820 appends, 140 reads and 32,112,640 bytes/s at 16 KiB per operation. At 80% utilization the synthetic quotas of 3,000 appends, 1,000 reads and 48,000,000 bytes/s leave room for that peak. An 8,000,000 bytes/s allowance fits one writer and fails this fleet. Use the same peak for catch-up costs. Separate operational approvals must limit concurrent recoveries to the funded capacity. If more are needed, resize the service and requalify first.

### V20 synthetic growth fixture

On an otherwise empty disk, one blocked destination can fill three logical queues. At their limits the estimate is `3 × 33.75 × 1.30 + 8 = 139.625 GiB`. That is only about 41% of 343 GiB. Logical saturation alone would fail to exercise the 70% branch. Use the following **separately approved sandbox fixture** for [V20](../testing/scenarios.md#v20-live-ebs-recovery). Keep this allocation out of the outage qualification, production bootstrap and normal sizing inputs.

1. Identify one new disposable 343 GiB gp3 WAL by deployment, volume ID, mount and XFS UUID. Verify the isolated test account, explicit volume allowlist, absence of prior data, ceiling of 700 GiB, controller limits and available budget. On this volume alone, before registering it for monitoring or accepting traffic, allocate a fixed root-owned test file outside the queue directories. Use allocated blocks, measure actual usage including metadata and stop at **69% total used**. The file must never be an exporter input. Reject root, shared, replay, parked or unverified volumes. No test allocation capability belongs to the growth worker.
2. Start a new measurement series for this identity. Verify 16 consecutive one-minute readings spanning 15 minutes at the stable baseline, the expected 60% warning and no growth request. Never count the initial allocation toward the measured slope. Use actual XFS capacity, available bytes and queue increments in the following checks. Recalculate and approve the bounds before traffic if the observed profile differs.
3. Isolate one retryable destination. Use persistent synthetic streams through the test NLB and confirm the selected host's **measured** three accumulating queues each gain 0.20 MiB/s. Leave other destinations healthy. For 342 GiB usable XFS, 69% is 235.98 GiB. The assumed physical slope is `3 × 0.20 × 1.30 = 0.78 MiB/s`, or 2.7421875 GiB/h. Another 3.42 GiB reaches 239.4 GiB (70%) in about 75 minutes. Allow up to three more minutes for three qualifying samples, plus delivery and evaluation latency. At threshold the roughly 102.6 GiB remaining gives over 37 hours of physical runway, so this exercises the utilisation trigger.
4. At the threshold, even reserving all 8 GiB, the 24-hour forecast requires `239.4 + 65.8125 + 8 = 313.2125 GiB`. With fresh input near that value, the minimum step wins. Require exactly one request for `ceil(343 × 1.50) = 515 GiB`. Keep traffic flowing until the filesystem and CloudWatch verify the increase. Reset the 15-minute trend on size change. Verify the alert that a further 773 GiB minimum target exceeds the ceiling.
5. Budget 12 hours for [modification observation](../automation/protocol.md) after submission. End the fault and stop test traffic by 14 hours from isolation even if AWS is still working. At 14 hours with **no** growth, each logical queue would hold 9.84375 GiB of 33.75 GiB and XFS would use about 274.37 GiB of 342 GiB, leaving over 67 GiB. Stop earlier at 82% disk, 60% of any logical queue, unsafe measured runway, missing evidence, an unexpected writer, the approved cost limit or expiry. Restore the sink, preserve evidence, reconcile outstanding modifications and record an interrupted resize check as incomplete. Do not remove the test file to simulate successful growth.

## Automatic growth decision

Use fresh one-minute observations of the **same** host, volume, filesystem and mount. Discard mixed identities. Require three consecutive samples at or above 70% usage or less than 12 hours of projected free space. Warn at 60% and page at 85%. Validate observations again under exclusive volume ownership.

- Derive the growth rate in bytes per second from the change in used bytes over 15 minutes of continuous valid samples on an unchanged filesystem. Use 16 one-minute observations including both endpoints. A nonpositive slope produces no predicted exhaustion. A missing window means unknown runway. Report that condition and retain the measured utilization trigger.
- For a positive rate, divide current free bytes by that rate for runway. Treat a sudden spike or pressure beyond rated throughput as a separate alarm. Reset the window after a resize, remount or identity change.
- Request the greater of 1.5 times current provisioned size and enough space for current used bytes plus 24 hours of positive growth and remaining reserves. Round up to GiB. Apply the lower of the fleet cost ceiling and the limit approved for the host's exact launch template version. During a refresh, a predecessor keeps its own limit. Check both limits at dispatch and again before issuing the modification. If the ceiling precludes a 50% step, block and page. If the ceiling clips the forecast, alert on the remaining gap even when the step can proceed.
- Verify quotas and the [EBS modification budget](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-modify-volume.html). A previous change must reach `completed` before the next. At most four modifications can occur per rolling 24 hours. Modifications can take hours. No automatic shrink is possible. Check both the cloud device size and XFS capacity as described in [the workflow](../automation/workflows.md).

An issued EBS increase cannot be reversed. To lower the approved maximum during service, use a new launch template version and keep the previous version's disk policy until its hosts retire. A ceiling change before a request is issued cancels only a proven unissued resize. The monitor reports the cap and can reconsider a new pressure sample after an approved increase. Missing approval blocks growth. Preserve the reservation and reconcile an uncertain modification before authorizing any further change.

Budget for [preserving a larger predecessor](../implementation/recovery.md#when-a-predecessor-exceeds-the-current-ceiling) after a ceiling reduction. Retain its actual size and locked snapshot. Each new inspection copy, replay copy or Standby replacement must still fit the current ceiling and be at least as large as the source.

## MSK envelope

Use three private Standard brokers across three AZs as the minimum topology, increasing capacity in balanced increments based on broker measurements. Use a supported, pinned regional Kafka release. Validate partition count against the broker budget and consumer parallelism. Choose enough partitions for throughput and single-zone failure, with balanced distribution. Do not count more active consumers than partitions for a group.

Let `r` be the measured incoming bytes per second for one destination and `c` its measured sustained delivery rate while catching up. With backlog `b` bytes the minimum catch-up time is `b / (c - r)` seconds. If `c <= r`, recovery cannot converge. Increase delivery capacity or resolve throttling. Use equivalent units for the three signals and calculate against the slowest destination.

- Set topic retention above outage plus detection, repair, catch-up and safety margin. Check partition byte retention independently. Take the shortest of topic retention, measured offset retention and the [configured broker offset retention](../../lib/constructs/broker-policy.ts) of 10,080 minutes (168 hours). Subtract detection, repair, catch-up and margin to obtain `maxDisabledSeconds`. A planned disablement must be strictly shorter. For the 48-hour example the reserve is 17 hours, leaving a 31-hour cutoff. Re-evaluate live positions and retained bytes before restoring any reader. Do not silently reset expired offsets.
- Size storage from encoded broker ingress × retention × replication factor three. Each signal is produced once. Include segment and index overhead, skew and operational headroom per broker. Account for every active consumer group in read and egress budgets.
- For example, 1 MiB/s aggregate broker ingress over 48 hours uses 168.75 GiB before replication. Three replicas need 506.25 GiB. On three brokers with overhead 1.20, skew 1.15 and 60% target occupancy, round up to 389 GiB per broker. This is a storage calculation only. Qualify the [synchronous disposition budget](#synchronous-disposition-budget) and the complete recovery time separately.
- Configure bounded [MSK storage autoscaling](https://docs.aws.amazon.com/msk/latest/developerguide/msk-autoexpand.html). Allow for its six-hour interval between scaling actions. Reserve enough capacity before an incident. The EC2 WAL workflow must never target broker storage.

### Worker memory and synchronous inserts

Size each [MSK egress worker](../specifications/rendered-configs.md#msk-egress) for all `12 partitions × 9 groups = 108` assignments during loss, skew or reassignment. Count every group that can be enabled. Never divide the bound by the desired fleet size. The [release example](../specifications/release-example.md#environment-fixture) uses a 32 GiB `m7i.2xlarge` for egress with these synthetic upper bounds.

| Concurrent memory on one worker | Calculation | MiB |
| --- | --- | ---: |
| Active and prefetched encoded batches | 108 × 2 × 8 MiB | 1,728 |
| Decompression of both batches, decoded objects, export copies and retry state | 108 × 64 MiB with one record in flight per assignment | 6,912 |
| Shared Collector baseline including Kafka client buffers and runtime overhead | Once per process | 2,048 |
| Total against the limiter | 1,728 + 6,912 + 2,048 | 10,688 |

Require this total strictly below the soft threshold, `16,384 − 4,096 = 12,288 MiB`, leaving 1,600 MiB. Verify that growth between one-second checks fits the 4,096 MiB spike allowance. Check resident and host peaks separately. Budget 4,096 MiB for additional Collector RSS beyond the limiter and 8,192 MiB for agents, forwarders, kernel and filesystem cache. At the hard threshold the plan uses `16,384 + 4,096 + 8,192 = 28,672 MiB` of 32,768 MiB. Measure actual headroom under the host and service limits. A processor threshold cannot cap RSS.

**Rejection fixture.** On the old 8 GiB `m7i.large` egress profile with a 2,048 MiB limiter and 512 MiB spike allowance, encoded batches alone exceed soft (`1,728 > 1,536 MiB`). Reject that profile even if broker storage fits. Both ingress roles retain those smaller limiter settings and require their own measurements.

The [calculator](../../lib/configuration/capacity.ts) and [worker renderer](../../collector/render/receiver.ts) share the deployed hard and spike limits. Reject evidence that changes either value. With 16 partitions per signal the same nine groups require 13,568 MiB. A larger limit in a measurement file cannot authorize that configuration. The [capacity checks](../../tests/unit/msk-capacity.test.ts) compare default and custom plans with the rendered graph. The [broker checks](../../tests/infrastructure/msk.test.ts) compare the disabled interval with the synthesized offset policy.

The limiter runs after fetch and decode. If retained work alone exceeds soft, retries can refuse the same records indefinitely. Require bounded allocations before processing, including extra fetch responses, overlapping assignments during revocation and worst-case expansion of compressed batches and decoded objects. The 8 MiB fetch setting alone proves no such bound. Reject any unverified or exceeded allowance.

Exercise all 108 assignments with the most memory-intensive permitted data. Block one sink, verify healthy partitions still commit and then restore the sink. Require retries to drain without a restart, reassignment or skipped offset. Reject any profile that relies on a refused record completing to free the memory needed to admit it.

Measure synchronous ClickHouse inserts per table and active parts per table partition. MSK egress sends without queue batching. For a synthetic high-request-rate case, suppose each second brings 300 trace records, 300 log records and 300 metric records, each metric record spanning all five metric families. If each record inserts once per applicable table, this requires 300 inserts/s per table, 2,100 inserts/s overall. Clearing a 24-hour backlog in 12 hours with continued arrivals requires **three times** the steady rate, or 900 inserts/s per table and 6,300 total before retries and duplicates. Verify the actual statement counts.

Measure new parts, active and inactive parts, merge backlog, insert latency, throttling and rejected inserts under the real table partitioning. Bound by the sink owner's approved limits. Reject unbounded part growth, stalls or a missed catch-up deadline even if total bytes per second fit. Requalify larger sender batches or additional sink capacity while preserving synchronous confirmation.

### Synchronous disposition budget

Count eligible Kafka records per destination, independently of SQL statement count. Each successful first attempt requires a [claim and settlement](../architecture/cdk-contract.md#msk-record-dispositions). Both operations call the private API Gateway REST endpoint and invoke Lambda synchronously. The claim reads and transactionally writes the ownership, offset and immutable attempt records. Settlement reads and transactionally writes only ownership and offset. The attempt record fences reuse of an attempt ID after a retry. At 900 records/s per signal the lower bound is `900 × 3 signals × eligible destinations × 2 calls` per second.

| Work per second | Main only | Main, A and B catching up together |
| --- | ---: | ---: |
| Eligible attempts across three signals | 2,700 | 8,100 |
| REST requests and matching Lambda invocations, each | 5,400 | 16,200 |
| DynamoDB transactions | 5,400 | 16,200 |
| Write units for up to 1 KiB per item | 27,000 | 81,000 |
| Strongly consistent read units for up to 4 KiB per item | 13,500 | 40,500 |

Budget both actions under [DynamoDB transactional write capacity](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html). Round each item up separately to KiB, using the larger size before or after an update. For this fixture `(3 + 2) × 2 = 10` write units and `3 + 2 = 5` strongly consistent read units per successful first attempt. Include canceled attempts and reserve read capacity separately for lookups, reconciliation and [idempotent retries](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html). Verify both budgets with `ReturnConsumedCapacity` and service metrics.

At 75 records/s per Kafka partition in one group the owner and offset alone use `75 × 8 = 600` write units/s. The attempt keys add 150 units/s. Budget 750 units/s under co-location before overhead. Two such ownership keys on one physical partition need at least 1,200 units/s even with the attempt keys elsewhere, exceeding the [1,000 write units/s partition limit](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html). Reject that distribution even with spare table capacity. Check skew, larger items and the 3,000 read units/s limit independently. Never assume a dedicated physical partition per key.

Require **zero control-table reads or checks per claim or settlement**. Verify the authenticated caller and epoch against the projected ownership row at sort key `-1` in the relevant disposition partition. Block on a missing, stale or mismatched grant. Even one strongly consistent read of up to 4 KiB under `DEPLOY#example` per call would concentrate 5,400–16,200 read units/s on a shared key, above the 3,000 limit. Add measured disposition readbacks, marking checks, exclusions, retries, duplicate calls and conflicts to the record budget.

Check available regional and account quotas after other workloads, including API rate and burst limits, Lambda invocation rate, concurrency and scaling, and DynamoDB throughput per table and hot partition. Measure actual read and write units for the item sizes and transaction mix. Check peak simultaneous calls against available concurrency. Reject missing measurements or quotas, unbounded retry rates or demand above any approved operating limit. For example, a synthetic remaining allowance of 10,000 REST requests/s already rules out the three-destination case.

At 12 equally loaded partitions per signal, each group needs `900 / 12 = 75` records/s per partition. With one record in flight, an 80% operating target allows `0.8 / 75` seconds, about **10.7 ms for the entire mean record cycle**. Use a monotonic clock on the worker to measure fetch and decode, the helper and both synchronous calls including database work, sink confirmation and marking. Include stalls and retry delays. Verify tail latency against deadlines.

Time catch-up through independently verified commits under continuing input. Keep the recovery clock running through rebalances and epoch changes. Reject missing timing evidence or a retention window too short for the measured outage, detection, repair, catch-up and safety margin.

For balanced load require at least `ceil(records per second per signal × measured seconds per record / operating fraction)` partitions per signal for the slowest group. Check the busiest actual partition separately. At a synthetic 20 ms per cycle, `ceil(900 × 0.020 / 0.8) = 23`. Reject the 12-partition plan. Increasing to 23 would require `23 × 9 = 207` assignments and `207 × 80 + 2,048 = 18,608 MiB` against a 12,288 MiB soft threshold. Recompute worker memory, broker limits, assignment costs and throughput together before approving a new profile.

#### Control capacity during reassignment

Budget [assignment, revocation and reconciliation](../automation/workflows.md#assignment-reconciliation) separately. Only these operations verify the live start, slot, route and group control records for ownership. The reconciler transactionally checks them before projecting the [controller epoch and owner](../automation/protocol.md#guarded-partition-ownership) into row `-1`. Count four strongly consistent reads per change, one read unit each up to 4 KiB. Add the four transactional checks at two write units per started KiB **per item**. Budget ownership updates and event receipts separately in the disposition table.

For 108 seals and 108 new grants, even to the same members, allow 864 control read units. With all four rows at most 1 KiB, allow `216 × 4 × 2 = 1,728` control write units. Reject that burst in one second. For example, at 80% of physical partition limits, reserve 400 read and 200 write units/s for locks, hooks and other control traffic. The remaining 2,000 read and 600 write units/s permit at most `min(2,000 / 4, 600 / 8) = 75` changes/s before overhead.

Recompute the limit from measured item sizes, available quotas and peak concurrent control work. Include broker probes, polling, retries, conflicts and sweeps during repeated rebalances. Bound the rate outside the Kafka callback, keep pending partitions paused and verify handoff time, lease renewals, hook heartbeats and catch-up under that limit. Reject missing headroom or missed deadlines.

## Estimate and control spend

Generate a per-Region worksheet with pricing source, currency, date and stated assumptions. Report steady, one-zone-failure, recovery and maximum-growth cases. Include hours of baseline, surge and retained EC2 capacity, gp3 GiB-months and extra IOPS or throughput, MSK brokers and storage, load balancer and capacity units, NAT and interface endpoints per AZ, transfer by path, telemetry egress, CloudWatch logs and custom metrics, KMS, secrets, S3 versions, Lambda invocations, durable operations and stored state, queues and DynamoDB.

Price the MSK disposition path separately from durable orchestration. Over 12 hours the [two catch-up cases](#synchronous-disposition-budget) require at least 233,280,000 or 699,840,000 REST requests respectively, with matching Lambda invocation and transaction counts. At five write units per transaction on average, budget 1,166,400,000 or 3,499,200,000 write units before overhead. The deployed disposition function uses 512 MiB. Include initial stored bytes, owner rows and the larger of the specified retention window and a full billing period of new offset and attempt records. Carry each closing balance into the next estimate. There is no automatic expiry of unresolved records. Price requests, endpoint traffic, Lambda duration and memory, DynamoDB reads and writes under the selected capacity mode, retained rows and point-in-time recovery. Include controller epoch changes, retries and unresolved holds through reconciliation. Count continuing arrivals once during catch-up. Reject an unknown or exceeded cost ceiling.

Expose the incremental cost of each growth request and retained volume. For V20 include 172 additional provisioned GiB after growth. Budget the source throughout retention, encrypted snapshot storage for the full protection period, each full-size gp3 replay clone including failed attempts, attached host hours, any paid restore acceleration, KMS and replay traffic. A single concurrent 515 GiB clone and its 515 GiB source already consume 1,030 provisioned GiB before counting fleet replacements or snapshots. Estimate snapshot charges conservatively from written blocks including test prefill and later changes. Reconcile against billed storage, retention dates and clone lifetimes. Record the approved retry and concurrent clone limits, ownership, key dependencies and evidence of final disposition.

Require an owner and maximum spend for sandbox tests. Budget alarms give warning. Enforce independent resource and duration caps. Review real measurements against the estimate after a drill and update the input profile before changing the qualified envelope.
