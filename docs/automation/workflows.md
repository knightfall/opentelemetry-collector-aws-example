# Automation workflow contract

See the [controller protocol](protocol.md) for request fields, the DynamoDB layout, command contracts and lost-response examples.

T42–T48 define the orchestration layer. T19, T23–T27 and T30 supply the host, release and storage operations. The [implementation record](../implementation/status.md) links the acceptance tests and remaining release holds. To follow an event through the deployed interfaces, start with the [worked traces](../implementation/reconciliation.md#trace-the-local-scenarios).

Use **AWS Lambda durable functions** for orchestration, authored in TypeScript on Node.js 24. The Automation stack owns the functions, versioned aliases, event routing, schedules and failure queues. No Step Functions state machines are required. See [stack ownership](../architecture/stacks.md), [rollout gates](../deployment/rollouts.md), [durability](../specifications/durability.md) and [operator recovery](../runbooks/operations.md).

## Entry points and outcomes

Only trusted inputs may select a deployment. Resolve the resource inventory from that deployment and verify account, Region, role, tags and current membership before acting. A CloudWatch alarm or EventBridge notification is a reason to inspect current state. It cannot authorise a target, executable command, release location or volume size.

| Durable entry point | Trigger and required identity | Required work and evidence |
| --- | --- | --- |
| `deployConfiguration` | Authorised release request with deployment, base and candidate manifest references, request ID and strategy | Validate compatibility, acquire the rollout lease, capture predecessor, order changes by role, coordinate one strategy, verify coverage, publish and read back the SSM active pointer. Report fleet convergence or a blocked rollback. |
| `refreshCollectors` | Parent rollout, role, ASG and candidate numbered launch template, or a verified launch hook | Start or adopt the matching native refresh. Observe health, canary, hooks, alarms, bake and final membership. In `observe-launch` mode enrol the active WAL when applicable, coordinate start permits and verify this hook only. Never start a refresh in that mode. |
| `updateCollectors` | Parent rollout, role, ASG and immutable SSM document ARN, version 1 and SHA-256 | Stage one instance at a time, verify any temporary capacity, enter Standby, coordinate drainage, apply and probe or restore the prior revision, then verify re-entry. Persist command IDs and per-instance results. |
| `drainCollector` | Lifecycle action or SSM maintenance with ASG, instance, reason, expected revision and permitted parked destinations | Check deregistration, sample local Collector state, fence the host, preserve queues, check clean shutdown and acknowledge the hook when appropriate. Persist evidence or retain and alert. |
| `expandWalVolume` | CloudWatch alarm or scheduled check with deployment, instance and volume identity | Revalidate pressure, calculate one bounded size target, modify once, extend XFS, verify capacity and publish the outcome. EBS mode only. |
| `recoverWalVolume` | Reconciler or authorised recovery request with volume, original owner, revision and destination identity | Fence the original, retain it and a locked encrypted snapshot. [Inspect and replay](#recover-a-retained-wal) on distinct same-zone clones. Verify eligible queue replay and quarantine uncertain ownership, incompatible versions or damaged stores. EBS mode only. |

Each workflow records a stable operation ID, current phase, start and deadline, generation, resource identities, attempts, last verified state and outcome. Distinguish completed work, a duplicate that joined existing work, no action needed, a blocked operation requiring intervention and a failed operation. A blocked operation is visible to monitoring and prevents a green parent result. Keep delivery receipts, transport acceptance, in-progress work and confirmed recovery separate.

Only an authorised [first deployment](../architecture/cdk-contract.md#first-deployment-without-a-circular-dependency) may enter `deployConfiguration` with a null predecessor. Verify empty groups, absent active pointer and the registered candidate under the rollout lease. Bind launches to the bootstrap `PENDING` and current routes. Promote with a create-only pointer write after convergence and verify readback before admitting clients.

## Execution model

- Declare `durableConfig` when creating each CDK function. Use a 120-second invocation timeout and [short bounded steps](protocol.md#deadlines-and-retries) with checkpoint and heartbeat margin. Set a finite overall timeout large enough for the workflow and its compensation path. Never rely on a Lambda execution timeout as a cleanup action.
- Package pinned versions of `@aws/durable-execution-sdk-js` and the AWS SDK v3 clients used by the function. Wrap handlers in `withDurableExecution`. Invoke published versions through qualified aliases. Keep versions and permissions available while active executions can replay them. Check for active runs before deletion or replacement.
- Grant each role checkpoint and state access for its function plus its own required AWS actions. Restrict invocation to the expected dispatcher, parent or release role. The instance profile cannot promote a release, write to the control table or resize volumes. Apply [partition separation](protocol.md#partition-access) and allow only assigned [immutable document ARNs](protocol.md#ssm-command-contract) and managed targets. Keep plaintext secrets and raw command output out of state, logs, alarms and dead-letter queues.
- A short dispatcher validates event shape, resolves routing, normalises duplicate payloads and starts the qualified function asynchronously. Use an execution name scoped to account, Region, deployment, operation type and request identity. Persist the execution ARN with the operation. On ambiguous delivery, reissue the same name and payload. A new recovery attempt gets a new attempt ID and links to its predecessor.
- Schedule reconciliation every minute. Bound discovery and use pagination. Inspect pending releases, lifecycle wait states, unexpected Standby or retained instances, lost SSM responses, missing metrics, tagged detached WALs, pending modifications, expired leases and recent failed executions. Resume inspection or start fenced recovery from observed state. Never start a second mutation merely because the first notification was lost.

Follow the [Lambda durable function deployment guidance](https://docs.aws.amazon.com/lambda/latest/dg/durable-getting-started-iac.html), [qualified invocation model](https://docs.aws.amazon.com/lambda/latest/dg/durable-invoking.html) and [execution permissions](https://docs.aws.amazon.com/lambda/latest/dg/durable-security.html).

### Match the packaged handlers to a deployment

Run `npm run bundle` before synthesis. The [build](../../tools/bundle.ts) loads all 18 entry points and packages [the locked SDKs](../../package-lock.json), including durable execution SDK 3.3.0. [CDK selects the handlers](../../lib/constructs/functions.ts) for each backend. EBS has 15 functions and MSK has 14. The [CDK construct](../../lib/constructs/durable.ts) sets the `live` alias and retains published versions. The six durable entry points use a 120-second invocation and 30-day history retention. The ordinary release registration function has a separate 300-second invocation.

| Workflow | Execution limit | Available on |
| --- | ---: | --- |
| `deployConfiguration` | 72 h | Both modes |
| `refreshCollectors` and `updateCollectors` | 24 h each | Both modes |
| `drainCollector` | 1 h | Both modes |
| `expandWalVolume` | 12 h | EBS |
| `recoverWalVolume` | 24 h | EBS |

The execution limit includes durable waits. The [operation deadline](protocol.md#deadlines-and-retries) can expire earlier. A delivery retry must keep the original operation identity, deadline and mutation evidence. Inspect the qualified ARN and stored execution before any manual action. Check regional runtime, durable concurrency, invocation, history and retention limits with the account owner before commissioning.

The [failure routes](../../lib/constructs/failure-routes.ts) give one-minute schedules two retries within 60 seconds and EventBridge rule targets two retries within 120 seconds. Lambda asynchronous events have a 300-second age limit. The configuration requests zero asynchronous retries for the durable entry points and two for the hook, reconciler and retention watchdog. Keep delivery, execution and restricted hook failures separate. After a missing event, [inspect the control ledger and queue disposition](../implementation/reconciliation.md#inspect-a-failed-delivery) before any new request.

## Replay, leases and conflicting work

1. Put AWS reads, clock reads, random values and external actions inside named durable steps. Use stable operation names and deterministic ordering on replay. Save only compact, sanitised results such as service IDs, digests, timestamps, counts and states. A completed read replays its historical result. Obtain a **new** observation in a subsequent step before taking an irreversible action.
2. Use durable waits between bounded polls. Cap retry count, step duration and total elapsed time. Retry throttling, transient transport failures and eventual consistency with bounded backoff and jitter. Reject wrong identities, unsupported changes, invalid signatures or digests, denied access and incompatible queues without blind retry. Persist the last good state and notify the owner.
3. Store operation records and leases in DynamoDB. [Transact each acquisition](protocol.md#acquire-renew-and-release) against the prior generation and active work. Bind the owner, work ID, attempt, unique claim, increasing generation and expiry. Renew during progress and before waits that approach expiry. Condition every state transition and release on both owner and generation. TTL may collect historical records only after the recovery and audit window. It is unsafe as an ownership test.
4. Serialise releases per deployment, host changes per instance and storage changes per volume. Acquire these in that order when several are needed. A child references the parent's operation and generation instead of competing for its rollout lease. Termination hooks must be serviced even when a rollout holds that lease. A competing host operation must yield to a real termination and stop trying to return that host to service.
5. Protect growth and replay with the same volume lease. A blocked rollout must not prevent independent growth on an attached, verified WAL. Keep pressure sampling and cloud modification polling outside the host lock. Service urgent filesystem extensions through a fenced delegation to `expandWalVolume` or a verified handoff. Never grant `GrowWal-v3` to drain or deployment roles. Serialize actual mount changes with detach, recovery and shutdown. Never wait on a release or host lock while holding a volume lock.
6. On lease expiry, inspect the prior execution, outstanding commands, ASG state and volume state before transferring ownership. Confirm the old writer has stopped or is safely fenced, then advance the generation conditionally. The host rejects stale generations, checks the expected previous revision and records completed action IDs atomically. On uncertainty, block and page. A DynamoDB condition cannot undo an AWS API call already in flight.
7. Apply the [start registry](protocol.md#start-permits-and-route-changes) to every service start, including recovery after an unexpected exit. Obtain distinct challenges and grant one-use permits per unit. When forwarding is required, verify its [local readiness](../deployment/ubuntu.md#service-ordering) through fresh inspection before granting the Collector permit. During a disable, reconcile old approvals, in-progress starts and running units before declaring cutover. Keep previous attempts visible until process exit or abort has been proved.

### Handle an interrupted step

| Last action with unknown outcome | Reconciliation before retry |
| --- | --- |
| Start refresh or enter Standby | Inspect the active refresh, template, ASG activities, membership and desired capacity. Adopt only a matching operation. Never decrement twice. |
| Dispatch SSM command | Inspect the recorded command, document version, instance journal and observed revision. A duplicate command with the same action ID must return the recorded result without another restart. |
| Renew or release lease | Read owner, generation, expiry and release receipt. Adopt the same verified effect. Do not renew an expired lease or disturb a successor. |
| Publish SSM pointer | Read the full reference, version and history. On takeover prove the previous writer stopped, wait the [invocation grace period](protocol.md#promotion-and-rollback) and reconcile the request. Stay blocked on ambiguity. |
| Modify volume | Re-read actual size and modification target before issuing another request. A completed block-device resize may still need filesystem growth. |
| Snapshot, attach, unmount or replay | Verify source, lock, clone lineage, EC2 attachment, zone, filesystem identity, process and queue ownership. Observe any existing replay. Never reopen a failed copy. |
| Complete lifecycle action | Re-read lifecycle state and match the exact action. A fresh termination attempt on a retained instance is a different action. Do not acknowledge an unrelated hook. |

The [default step semantics](https://docs.aws.amazon.com/lambda/latest/dg/durable-execution-idempotency.html) permit repetition after an external effect but before its checkpoint. Test that interval explicitly. Bound loops and compact results to stay inside the [durable execution quotas](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html) of 30,000 operations, 100 MB cumulative storage and 1 MB per operation. Store large, redacted evidence separately by reference.

### Assignment reconciliation

T42 implements `POST /dispositions` and T44 owns reconciliation under the separate Automation controller role. T22 connects the guard through the authenticated helper. On assignment or revocation, close dispatch locally, persist the ordered event in the protected client journal and return from the callback promptly. Continue polling Kafka within its liveness bounds with affected partitions paused. Never perform synchronous AWS or SSM calls inside the rebalance callback. Deliver the event idempotently to the handler outside that callback. A lost callback or unconfirmed event keeps that partition closed.

On queued ownership changes wake the reconciler immediately and retry pending events in the minute sweep. Use direct broker observations, enrolled process evidence and fresh inspection when needed. The controller transactionally checks the live control rows and updates the [ownership record](protocol.md#guarded-partition-ownership). Only this path grants a new controller epoch. Require receipt and local callback sequence agreement before resuming a partition. Suppress stale acknowledgements.

Return the exact committed pending receipt even if the asynchronous wake-up fails. Record only a bounded failure code. Unconfirmed writes and rejected callbacks give the caller no permission to dispatch. Recheck the writer and route when publishing grant proof. On loss of authority, conditionally close the exact event and epoch and put its receipt on hold in the same transaction. Preserve any successor. Record historical ownership only after a positive grant.

On abrupt loss the reconciler proves the previous process or instance is fenced, verifies broker state and compares unresolved attempts with independent outcomes. Conditionally seal the exact failed epoch and record each evidence-backed disposition before granting a successor. Preserve unresolved claims and terminal holds pending authorized resolution. Do not infer failure from silence, time or reassignment. Keep unaffected partitions moving. Budget controller operations, API quotas and callback handoff time separately from claim traffic.

## Lifecycle guarantees and limits

Configure a 300-second heartbeat timeout. The sealed hook action handler sends `RecordLifecycleActionHeartbeat` immediately on accepting a pending hook, then at most 60 seconds apart while working. Keep each SSM dispatch, status read and wait short enough for this cadence. An SSM command may run in the background while the workflow checks its status. A Lambda callback heartbeat does not extend an ASG lifecycle action.

For a lost notification, discover the waiting host and resolve the ASG, instance and configured hook. Use the instance ID in the Auto Scaling API only after confirming that exact hook and current wait state. If the event token is present, prefer it. Verify that a delayed event still applies before performing any host action. If there is no longer a live hook, reconcile the resulting host and volume instead.

During termination, verify target deregistration and enforce the [15-minute drain gate](../deployment/rollouts.md#shared-drain-gate). An unresolved gate blocks the deployment. Request refresh suspension, record a recovery incident and preserve the host through explicit abandonment or the configured default. Keep any permitted, healthy old process exporting eligible work off the load balancer. Never convert a timed-out drain into a success. During SSM maintenance, abort and restore the prior service state only if safe and authorised. There is no ASG heartbeat to send for Standby.

Run the [independent retention watchdog](protocol.md#independent-retention-watchdog) on events and every minute, including after apparent refresh success. Suspension cannot guarantee that AWS will not already have started another replacement. In MSK mode the Automation stack's private observer checks [broker membership, positions and bounds](protocol.md#msk-withdrawal-proof). A worker exit or a lag graph cannot establish successful withdrawal.

Retaining an abandoned termination requires both the hook and the retention policy. Heartbeats cannot extend a hook beyond the smaller of 48 hours or 100 heartbeat periods. With this configuration the maximum is 30,000 seconds. Direct EC2 termination, hardware loss and zonal outages can defeat orderly shutdown. Preserve the volume independently. See [ASG limits](https://docs.aws.amazon.com/autoscaling/ec2/userguide/lifecycle-hooks.html) and [termination safeguards](https://docs.aws.amazon.com/autoscaling/ec2/userguide/gracefully-handle-instance-termination.html).

## EBS expansion and recovery

```mermaid
sequenceDiagram
    participant CW as CloudWatch or reconciler
    participant W as expandWalVolume
    participant L as DynamoDB ledger
    participant E as EC2 and EBS
    participant H as SSM on Ubuntu
    CW->>W: Volume under pressure
    W->>L: Claim volume and generation
    W->>E: Inspect ownership, size and modifications
    W->>L: Persist bounded target before mutation
    W->>E: Modify only if still required
    opt Lost response or interrupted execution
        W->>E: Read target and current modification
        W->>L: Adopt matching work or block on conflict
    end
    loop Until usable capacity or deadline
        W->>E: Recheck state after durable wait
    end
    alt Capacity available and identity verified
        W->>H: Grow mounted XFS if needed
        H-->>W: Filesystem identity and measured capacity
        W->>CW: Publish verified outcome and new runway
    else Deadline or unsafe state
        W->>CW: Alert with last verified phase
    end
    W->>L: Record outcome under current generation
```

Use the [capacity calculation](../sizing/capacity.md) for headroom, logical queue limits and target size. The Monitoring stack supplies per-volume CloudWatch Agent filesystem data, exporter backlog and failure metrics. The Automation stack verifies them before acting.

1. Require fresh disk usage, total and free bytes for the configured WAL mount. Verify the current instance, data volume ID, tags, zone, attachment, expected filesystem UUID and mount against trusted inventory and the host. Reject the root disk. Ignore device names as stable identities. The [host renderer](../deployment/ubuntu.md#inspect-and-extend-xfs) injects the verified volume ID into this mount's disk metrics and keeps `drop_device=false`. Reconcile the full emitted dimension set after reboot or attachment change.
2. Warn at 60% used. Trigger growth at 70% or higher in three consecutive 60-second samples, or when the positive 15-minute usage slope predicts less than 12 hours of free space. A missing trend cannot establish safety. Alert at 85% even if expansion is running. Missing or mismatched identity blocks mutation and raises an alarm.
3. Acquire the volume lease. Re-read the evidence, inspect current and recent modifications and check quotas. Record one integer GiB target from the capacity model at least 50% above current size within the configured maximum. If the minimum safe step cannot fit, raise a critical alert without a partial increase. If the maximum permits the minimum increase but clips forecast demand, report the shortfall. Never shrink. Set a cap alert when the next safe expansion would be impossible.
4. Submit `ModifyVolume` once. Wait durably for `optimizing` or `completed`. Reconfirm attachment and device size, then use a fixed SSM document to extend the mounted, unpartitioned XFS filesystem using `xfs_growfs /var/lib/otelcol/wal`. Recheck UUID, block size, filesystem total and free space, fresh CloudWatch samples and updated runway. Never format an existing filesystem. A failed extension must retry the filesystem phase only.
5. Track the modification to `completed` before another resize. AWS allows at most four modifications per rolling 24 hours for a volume. If blocked, report earliest available retry when known, remaining runway and critical risk. Never assume a fixed six-hour cooldown. Recheck pressure even when an alarm remains in the same state. Disk expansion cannot change an exporter queue limit.

Follow [Elastic Volumes limits](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-modify-volume.html), [filesystem extension](https://docs.aws.amazon.com/ebs/latest/userguide/recognize-expanded-volume-linux.html) and [same-zone attachment requirements](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-attaching-volume.html).

### Standby replacement

T26's `updateCollectors` delegates the [disk change](protocol.md#replace-a-live-disk-in-standby) to T19's `recoverWalVolume` with mode `replace-standby`. The parent retains and renews the host and deployment leases while observing the asynchronous child. Bind delegation to that operation, attempt, host generation, exact approved volumes, Standby proof and deadline. Only the child acquires the ordered volume leases and assumes the recovery and enrollment sessions. It preserves the original, verifies replacement, provisions the enrollment intent and checks the reboot and new disk. Never start a replay or serving process in this mode. Return a durable `NEW_EMPTY` receipt. The parent verifies it before activation. On uncertainty keep the host isolated, reconcile both attempts and deny concurrent disk actions.

### Recover a retained WAL

1. Apply the [WAL opening protocol](protocol.md#wal-open-and-replay) to every reboot, rollback, activation and recovery. A nonempty, uncertain or parked source requires writer fencing, verified detach, retained original and a completed encrypted snapshot under verified compliance lock. Enrol a fresh empty live disk if needed. Keep disabled queues parked.
2. Launch the isolated recovery host in the source AZ. Create separate encrypted gp3 clones in sequence with distinct purpose tags, client tokens and inventory records. For each attachment acquire the host lease then source and copy leases in volume ID order. Verify lineage, zone, key, retention, exclusive attachment and device identity. Never attach the original or two copies sharing its UUID.
3. Run [InspectWalCopy-v3](../deployment/ubuntu.md#inspect-a-disposable-wal-copy) only on the disposable inspection copy. Use fresh `inspect` observations to reconcile the finished inventory against admissions, receipts and prior attempts. Verify reader exit, `UnmountWal-v3`, normal detach and an unattached `available` volume. Record the copy as held. Block on uncertainty or undecodable work.
4. Only then create the untouched replay clone from that snapshot. Verify its [mount-only action](protocol.md#mount-the-replay-clone) and final historical staging before issuing any start permit. Require [reader qualification](../specifications/durability.md#recovery-ownership), matching destination and tenant, [ClickHouse delivery protection](../specifications/collector.md#startup-and-replay-gate) and per-unit start permits. Use separate `ReplayWal-v3` start intents only for eligible queues. Verify receipts, duplicates and outstanding items against the baseline. Require clean stop, verified unmount and detach before releasing the host. Hold retained copies for authorised disposition. Never automatically delete storage or reopen a failed copy.

Set the `recoverWalVolume` durable execution timeout to **24 hours** per attempt. Between observations of a running scan or replay use a **5-minute durable wait** (`context.wait({ seconds: 300 })`) only after settling commands and releasing short mutation leases. Preserve exclusive source, copy and worker claims and all active start slots. Reacquire leases in order and revalidate current evidence before acting. Shorter [command, heartbeat and polling deadlines](protocol.md#deadlines-and-retries) still apply.

Before timeout or the execution history budget, checkpoint progress and outstanding effects. Fence the old controller attempt, reconcile commands, claims, attachment, running invocation and receipts, then conditionally transfer observation to one linked [successor attempt](protocol.md#requests-and-named-executions). Continue observing the same replay without another start or a new business deadline. The minute reconciler handles interrupted handoffs. Block, preserve and alert on ambiguity.

## Observe and test

Emit bounded dimensions for deployment, fleet role, operation type and outcome. Put individual action IDs and execution ARNs in restricted structured logs. Alarm on failure, timeout, stop, throttling, missed heartbeats, stale operations, blocked recovery, retained hosts, missed reconciliation and queue age or depth. Route durable execution status changes through EventBridge. Configure encrypted SQS dead-letter queues for failed delivery and asynchronous execution failure, with appropriate service permissions. Verify both independently.

Terminal asynchronous failures do not automatically restart the durable execution. Follow the [AWS failure guidance](https://docs.aws.amazon.com/lambda/latest/dg/durable-best-practices.html). Inspect state before redriving. A stopped execution may have completed an external action without recording its success.

Use the [local testing SDK](https://docs.aws.amazon.com/durable-execution/testing/authoring/) with mocked AWS clients and time skipping to inject failures before and after every side effect. Include dropped and delayed events, duplicate invocations, stale generations, partial rollout, expired hook, retained host, lost resize response and wrong-device cases. Confirm actual IAM, alias replay, heartbeat timing, alarms, notifications and recovery in a separately authorised sandbox using the [verification catalogue](../testing/scenarios.md).
