# Kafka failure and reassignment checks

[Task T37](../tasks/T37.md) exercises [partition isolation](../testing/scenarios.md#v10-kafka-durability-and-isolation) and [route eligibility](../testing/scenarios.md#v07-destination-switches-and-backlog). **Production MSK starts remain blocked.** The pinned Contrib receiver lacks the pre-dispatch hooks and can reset an established position. Preserve the [runtime gate](../../collector/render/guards.ts). Local failures and counterexamples are useful evidence for a replacement receiver.

## Run the checks

Use Node.js 24, `npm ci`, the verified Collector binary and the [local component setup](delivery.md). Set `OTELCOL_BINARY` to the verified executable or install it at `.local/bin/otelcol-contrib`. Run `bash tools/setup-components.sh` once to obtain the pinned dependencies. Run these checks serially because the test forwarders use fixed loopback ports. The broker tests require memory for a KRaft controller, three brokers, one or two Collectors, the HTTP recorders and the test runner. The integration suite also uses ClickHouse. The sustained outage alone takes at least 90 seconds.

```bash
npm run test:automation -- broker-overlap broker-reconcile partition
npm run test:unit -- msk-startup
npm run test:cdk -- msk-alarms
npm run test:monitoring -- broker
npm run test:integration -- kafka
npm run test:resilience -- kafka
```

The [resilience suite](../../tests/resilience/kafka.test.ts) creates separate disposable topics and groups per scenario. It writes `.local/integration/kafka-resilience.json` or the equivalent under `OTEL_TEST_DIR`. The file contains synthetic probe IDs, headers, broker coordinates, observer samples, fault-listener reply counts, guard marks and sink receipts. A failed or filtered run can produce a partial timeline. Verify the selected test names and exit status.

For each synthetic ID, sum `attempts.data.requests` across its one-second windows. Each window preserves the first and last request timestamps in milliseconds. Accepted and permanently rejected receipts remain separate. Their timestamps record request arrival at the sink. A fault-listener counter records a reply from the broker even when delivery to the client is withheld. Only the explicit guard fixture exposes individual marks.

## How to read a partition timeline

Match each probe's topic, partition and zero-based record offset to the observed topic ID and consumer group. A committed offset is the next record to read. For a failure at offset 0, a commit of 0 still protects the failed record. A commit of 1 passes it. A valid zero differs from a missing offset, which the observer reports as `null`. Compare each destination against the route recorded at admission. A valid exclusion should move the commit without an upstream attempt. Keep a separate count of repeated receipts for an eligible ID.

The [local broker harness](../../tests/fixtures/kafka.ts) uses loopback TLS with synthetic SASL principals, a separate controller, replication factor three and minimum ISR two. The [producer test](../../tests/integration/kafka-producer.test.ts) takes brokers out of service and withholds or disconnects Produce replies. The [consumer test](../../tests/integration/kafka-consumer.test.ts) covers the full graph, disabled data and delayed delivery. The resilience scenarios isolate the rendered A/logs pipeline. The second crash probe widens the periodic commit interval to ten minutes to make a kill between export and commit reproducible. Other stock checks retain the rendered one-second period. The independent [broker observer](../../automation/broker.ts) uses a separate listener from the fault injector.

## Local findings

The 2026-12-20 local checks used synthetic data. The expiry probe was repeated separately after loading partition metadata in its disposable admin client. The reset and duplicate cases deliberately reproduce unsafe behavior in isolation.

| Probe | Observed result | Consequence |
| --- | --- | --- |
| HTTP 503 on offset 0 | The affected partition stayed at 0. The same worker delivered 16 healthy IDs from the other partition and skipped one explicit exclusion. After the fault cleared, it delivered the blocked ID followed by the queued ID and committed 2 without rejoining. | Isolation held. **One ID generated 181,025 upstream attempts in 95.744 seconds** in the repeat run, including the final success. The earlier observation was 138,332 attempts in 95.852 seconds. This run cannot support a bounded retry or throughput claim. |
| Consumer death | With Fetch replies withheld, killing the first process left no export and a commit of 0. Killing its replacement after a confirmed successful export still left 0. The third process delivered the ID again and committed 1. | One duplicate. The stock build exposes no independent proof of the exact marking instant. |
| Deleted established commit | The independent observer saw a prior commit of 1 and then a missing offset. The fixture rejected reseeding. A deliberately started stock consumer replayed the ID and committed 1 again. | One duplicate. A later valid-looking commit can hide the reset. |
| Data expired during reassignment | The group had committed 1. Deleting the failed record on a disposable partition moved log start to 2. An already running worker inherited the partition, exported the retained tail and committed 3. | The gap `[1, 2)` was lost. The independent validator rejected both the invalid starting point and the later commit against the recorded boundary. |
| Explicit guard with two successive consumers | Eight invalid inputs and one HTTP 400 remained at 0 across reassignment. The rejected ID reached the sink once. The healthy record and the valid exclusion each committed 1. | The invalid inputs covered both mixed-case collision orders, spoofed coordinates, missing, empty and malformed flags, empty data and undecodable bytes. No invalid or excluded item reached the sink. |

## Controller and guard evidence

The [startup test](../../tests/unit/msk-startup.test.ts) runs host supervision and inspection with local service doubles. The worker registers its sender and disposition channels while the permit still says `STARTING`. The supervisor reads internal health and metrics directly. SSM reports readiness only after a fresh idle scrape, an uninterrupted sender handshake and a live disposition channel for the same process. The controller requires `RUNNING` before granting work. Retrying the assignment after confirmation lets the fixture deliver one seven-item batch before the next scrape. A sender dispatch count cannot substitute for the receiver's item total. A changed process, stale scrape, unexplained initial activity or lost channel keeps the start blocked.

The [observer](../../automation/broker.ts) checks the topic and complete assignment on both sides of each sample. When a concurrent append and commit overtake the first log end read, it rechecks the end once after the commit. The original five-second budget still applies. A still-out-of-range commit reaches the partition fence. An unstable assignment supplies no observation. Classic group descriptions cannot detect every intervening reassignment to the same member.

The [callback tests](../../tests/automation/broker-reconcile.test.ts) exercise authorized requests, conflicting IDs, unconfirmed writes and a missed notification. A committed callback returns its pending receipt while the minute sweep can still grant or seal it. The handler limits the wake-up request to 750 milliseconds and logs only `ASSIGNMENT_WAKE_UNAVAILABLE` on failure. A pending callback that never received a grant can seal at epoch zero with no ownership history. The [concurrency tests](../../tests/automation/broker-overlap.test.ts) stop a writer before the grant, immediately afterwards and during proof publication. The controller checks the live slot, start, route and partition version in the grant transaction. Failed confirmation closes only that grant and its receipt, leaving a replacement assignment intact. These tests use synthetic broker and ledger responses.

The [rollback checks](offsets.md#rollback-before-the-ingress-change) cover a stopped optional reader while producers still use the original flags. Monitoring continues to account for retained lag, sealed offsets and retention risk through the approved restart window. Those checks use synthetic controller inputs. The broker experiments above concern the live local Kafka clients.

The [overlap tests](../../tests/automation/broker-overlap.test.ts) suspend a broker request while a newer observation, assignment or revocation changes the ledger. Each reconciliation pins the relevant group versions and callback identities before observing Kafka. An assignment wakeup validates the entire membership map and processes just its own partition. The scheduled sweep processes every partition. A delayed observation, including one with the same timestamp, cannot revoke a newer grant, seal a different assignment or replace its proof. The control transaction checks the sampled partition version. A superseded sweep omits lag, trend and any zero-gap report. Genuine gaps remain visible.

The [record gate](../../collector/render/partition-delivery.ts) and [disposition controller](../../automation/dispositions.ts) run together with synthetic identities and an in-memory ledger. The harness supplies callbacks that Contrib 0.167.0 cannot emit. A lost claim response leaves the offset in flight before any upstream attempt. A failed settlement leaves it in flight after one attempt. Both cases prevent a subsequent grant. A recorded success can be marked again on a new epoch without resending. Under a synthetic 75-record concentration the gate made 375 ledger reads and 150 write transactions spanning 375 item changes. The owner and offset partition accounted for 300 reads and 300 changes. The rest used attempt keys. There were zero control-record reads and checks during claim and settlement. These are logical operation counts. Actual request latency, throttling, physical partition placement, contention and billed units still require [capacity qualification](../sizing/capacity.md#synchronous-disposition-budget).

When a stopped writer loses its binding during grant confirmation, re-read the group and control records under their current versions. Retry a conflicting closure at most twice. Close the exact event and epoch, keep any in-flight attempt for reconciliation and hold the callback in the same transaction. The retry applies only to local writer validation. Stale Kafka observations cannot close a newer group.

Use a [transactional update](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis-iam.html) for the granted ownership row. Its condition matches the granted status, caller, assignment event and epoch. Only status, update time and version change. Concurrent record progress cannot overwrite the fence or exhaust its version checks. Only the MSK reconciler receives `UpdateItem` in `TransactWriteItems`, restricted to the disposition table and this deployment's partition prefix with a 64-character suffix. The controller also checks that the sort key is `-1`. Claims and settlements keep their existing partition-local cost.

## Broker alarm checks

The [CDK checks](../../tests/infrastructure/msk-alarms.test.ts) synthesize created and imported VPCs, three and six brokers, provisioning phases and the WAL control. They verify the [replica, storage and coverage alarms](../specifications/monitoring.md#msk-replica-and-disk-alarms), including query scope, thresholds, periods and SNS alarm and recovery actions. They do not execute the queries or deliver notifications.

In an approved sandbox, use [V17](../testing/scenarios.md#v17-monitoring-and-notification) and [V21](../testing/scenarios.md#v21-live-msk-recovery) to verify query results against each broker. Record time to alert and recovery for replica loss, disk pressure, a missing series and a broker replacement. Check the actual operator subscription and storage headroom. Keep live notification and recovery evidence open until observed.

## Respond to a hold or a lost offset

Follow [Restore MSK delivery](../runbooks/operations.md#restore-msk-delivery). Fence the affected membership before any further dispatch. Preserve the original wire evidence, topic ID, group, observed low and high bounds, last proven next offset, observed reset, assignment epoch and outstanding attempt. Keep restricted evidence references outside normal logs. Quantify the missing interval and duplicate exposure independently. A missing historical commit cannot be initialized as first use. Do not change the stored offset, clear a hold or restart a stock receiver to force progress.

An unresolved attempt requires independent outcome evidence bound to the fenced owner and exact attempt. A permanent rejection stays held through reassignment. The controller has no direct human write path to clear it. Verify the correction and obtain an audited resumption decision. Without that authority, retain the hold and escalate to the streaming owner before retention expires. Keep healthy partitions moving where possible and verify each separately.

## Qualification boundary

Local broker replication and synthetic credentials cannot establish [managed MSK recovery](../testing/scenarios.md#v21-live-msk-recovery). Leave V10 and V21 open pending a qualified receiver, enforced callbacks and journal, controlled correction and approved resumption, time-based offset expiry, concentrated load under real throttling, admission pressure, full drain and independent live evidence. Preserve the approved specification and follow the [qualification gates](qualification.md) before any live work.
