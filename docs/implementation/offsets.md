# MSK group inventory and initial offsets

A provisioned destination owns one consumer group for each of metrics, logs and traces. An absent destination has no group grant. A disabled destination keeps its grants and its frozen positions for later verification. The eligible routes in a live release describe the current consumers. They cannot reconstruct the provisioned inventory.

| Provisioned destinations | Required groups | Example with both switches off |
| --- | ---: | --- |
| Main | 3 | Three live groups |
| Main and A | 6 | Three live groups and three frozen groups |
| Main and B | 6 | Three live groups and three frozen groups |
| Main, A and B | 9 | Three live groups and six frozen groups |

The same deployment routes determine the [IAM group resources](../../lib/constructs/broker-grants.ts) and the `MSK_DESTINATIONS` map supplied to inventory discovery, observation and initialization. The registered inventory records these destination IDs in `mskDestinations`. The [deployment controller](../../automation/deployment-state.ts) checks the candidate and any predecessor against this map before starting a change. Keep the IDs stable. A missing or different inventory requires investigation before any further release. Adding a previously absent route needs its own reviewed first-use plan. A switch on an established release cannot create historical offsets.

## Prepare the first-use approval

Follow [release authority and handoff](delivery.md#authority-and-handoff). Obtain a complete independent Admin observation before consumers join. The [offset controller](../../automation/offsets.ts) requires an exact versioned object under `approvals/offsets/` referenced by `initialMsk` on the bootstrap approval. Pin the object key, version ID and SHA-256. The object must be encrypted with KMS. Its JSON body is limited to 512 KiB and accepts only these fields.

| Field | Required evidence |
| --- | --- |
| `schemaVersion` | Integer 1 |
| `deploymentId`, `account`, `region`, `clusterArn` | Exact registered scope |
| `revision` | Approved bootstrap revision |
| `expiresAt` | Future Unix time in seconds, still valid when issuing the change |
| `groups` | Each provisioned role and signal exactly once |

Each group has a `group` string such as `example.main.logs`, the observed `topicId` and a `partitions` array. All readers of one signal must agree on its topic ID. Different signals must have distinct topic IDs. Each array contains exactly the configured count in ascending order, starting at partition zero. Every entry has a numeric `partition` and a canonical decimal string `start` equal to the observed log start offset. Include idle partitions. The settings, release, stack and observer support at most 256 partitions per signal. Capacity checks may impose a stricter limit.

The controller verifies a new, idle group with no commits, checks that no worker or prior position exists and restricts the initializer to one approved group and topic. It reads the next offsets back independently before publishing partition positions. A partial submission can only advance through the remaining approved partitions under the same proof. A missing historical commit, changed topic or conflicting readback requires [operator reconciliation](../runbooks/operations.md#restore-msk-delivery). Never treat a previously used group as empty first-use inventory.

## Re-enable and rollback

When the controller restores a provisioned destination, the [route plan](../../lib/releases/promote.ts) lets egress join first. Ingress continues using the previous flags. A group can legitimately be empty between that policy change and its first verified assignment. The [fence](../../automation/fences.ts) records one deadline in the same transaction as the new route generation. This window authorizes observation only. It grants no start, offset change, delivery, or promotion.

| Strategy | Maximum wait from the first policy transition |
| --- | --- |
| Native refresh | 600 seconds for the first launch |
| SSM | 600 seconds to enter Standby, 240 seconds for isolation, the configured drain of up to 900 seconds, then 600 seconds for activation |

The [monitor](../../automation/broker-joining.ts) requires an open, matching deployment or rollback, its live root work and rollout lease, the registered inventory and any outstanding host grant. A block, invalid phase or expiry invalidates the observation. The deadline is bounded by the original operation, approval and qualification. Neither a polling retry nor a lease renewal buys extra time.

Ordinarily the optional destination is present in the approved egress set and absent from the still-current ingress set. Its last sealed epoch must survive the transition out of the frozen state. The [deployment workflow](../../automation/deployConfiguration.ts) requires group readiness and independent delivery progress before opening ingress.

A reader can make a final accounted commit between a lag sweep and withdrawal. Two empty broker observations at least ten seconds apart must agree on the topic, partitions and committed positions, with a positive sealed epoch for each previously active partition. The [offset controller](../../automation/offsets.ts) verifies them again at the freeze and records the closing route generation, time, epoch, committed offset and version of the existing lag record on each partition. The receipt survives the ingress switch. On a subsequent enable or rollback the [monitor](../../automation/monitor-lag.ts) can reconcile that exact older nonempty lag sample once. The first write replaces the lag version. A changed seal, unrelated generation or further unexplained advance remains a gap. The first verified assignment consumes the closure receipt.

An aborted first enable can leave a partition at its approved seed before ingress ever used the route. Require the bootstrap identity, unchanged log start and commit, epoch zero and no owner history. Freeze that unused position without issuing a final commit receipt. Any previously active route still needs a positive seal.

### Rollback before the ingress change

A rollback can also reverse a removal after the last reader stops and before producers change their flags. In this example A remains on every ingress record throughout the change.

| Policy | Allowed consumers | Ingress flags |
| --- | --- | --- |
| Prior release | Main and A | Main and A |
| Forward `CLOSING` | Main | Main and A |
| Approved rollback | Main and A | Main and A |

The controller leaves the ingress flags intact. It checks the immutable `ORIGINAL` operation record against the approved predecessor, candidate, generation, expiry and immediately preceding `CLOSING` policy. Only the removed destination can use this rollback window. A worker that continued serving still needs a current owner. A stopped reader requires a positive sealed epoch for every partition, proof of earlier ownership, no remaining member or owner, and an independent observation of the sealed committed next offset. The same checks apply if the reversal interrupts the controller before it records the frozen state. An initial epoch of zero cannot prove a stopped reader.

During either wait, lag remains visible as retained work. New records may increase the log end. Committed positions must remain at the seal and within retained bounds. Retention risk and unknown evidence continue to count. The first verified assignment consumes the seal for that wait. Losing that owner, reaching the deadline or changing a sealed offset creates an observation gap. No further wait is authorized by the same seal.

## Local checks

```bash
npm run test:unit -- manifest.test.ts resolve.test.ts
npm run test:cdk -- msk-groups.test.ts
npm run test:automation -- offsets broker-reconcile broker-overlap
npm run test:durable -- offsets.test.ts deployment.test.ts
npm run test:monitoring -- broker
```

The [CDK checks](../../tests/infrastructure/msk-groups.test.ts) synthesize all four route sets. The [durable tests](../../tests/durable/offsets.test.ts) run the bootstrap and reconciliation code with synthetic S3 and broker responses, including a busy partition and an idle partition in each group. They verify exactly one initialization per provisioned group and the independent reads that precede publication. The rollback cases exercise seven simulated minute-by-minute sweeps with lease renewal before and after the controller records the freeze. A missing seal or a different approved predecessor blocks restoration.

The [monitoring checks](../../tests/monitoring/broker.test.ts) cover missing frozen groups and retained rows outside the registered inventory. The [joining checks](../../tests/monitoring/broker-joining.test.ts) exercise both strategies, rollback, a delayed egress launch, retention pressure, missing owners and expired authority. These checks do not establish live IAM, broker, retention or service behavior. See the [local Kafka evidence](kafka.md) and [remaining qualification](qualification.md).
