# Collector operator runbooks

These procedures specify the operator experience for T19, T23–T30, T40 and T42–T48. They assume the implementation has passed the relevant [acceptance scenarios](../testing/scenarios.md) in the intended environment. The [operator CLI guide](../implementation/operations.md) covers the executable offline checks and approval boundaries. The inspection examples use AWS CLI v2 and do not change resources.

## Start here

1. Match the alert to the account, Region, deployment, fleet role, time window and active revision. Assign an incident owner. Freeze unrelated releases and routine scale-in while preserving healthy intake, retries, storage growth and monitoring.
2. Inspect the [dashboard and alarms](../specifications/monitoring.md). Compare producer responses, accepted and refused counts, healthy ingress targets per protocol and zone, per-destination errors, send rate, backlog, pressure and the time of the last valid sample. Check an independent destination receipt or synthetic probe. A missing signal is unknown.
3. Establish the shortest remaining recovery window. In EBS mode compare filesystem runway and logical queue capacity per host and exporter. In MSK mode compare the oldest unconsumed eligible records and committed offsets with the retention boundary, broker capacity and replication health. Use the [sizing model](../sizing/capacity.md). Escalate before the shortest window closes.
4. Record timestamps in UTC, relevant IDs, pressure readings, decisions and verification results in a restricted incident record. Never copy telemetry payloads, rendered configuration, credential-bearing URLs, command output containing secrets or lifecycle tokens into tickets. Retain evidence of any duplicates, refusals, expiry or uncertainty.

| Observed condition | First response |
| --- | --- |
| No healthy targets, TLS failures or rising producer refusals | [Restore ingestion](#restore-ingestion) |
| One sink down, high retry rate or planned disablement | [Isolate a destination](#isolate-a-destination) |
| Disk pressure, failed modification or full logical queue | [Recover WAL headroom](#recover-wal-headroom) |
| Instance gone, retained or detached WAL | [Recover a retained queue](#recover-a-retained-queue) |
| Kafka lag, stalled partition or quorum loss | [Restore MSK delivery](#restore-msk-delivery) |
| Mixed revisions, stuck Standby or failed canary | [Recover a deployment](#recover-a-deployment) |
| Missed hook, expired lease, dead-letter message or failed workflow | [Reconcile automation](#reconcile-automation) |
| Credential rotation, suspected exposure or authentication failure | [Rotate credentials](#rotate-credentials) |

## Inspect the current state

Use a short-lived read-only role. Set the AWS profile and Region for the incident. Supply the IDs below from trusted stack outputs and the restricted operations ledger. Run each applicable block only after checking those identifiers. A missing AWS result requires investigation before action.

```bash
aws sts get-caller-identity --query '{Account:Account,Role:Arn}'
aws autoscaling describe-auto-scaling-groups --auto-scaling-group-names "$ASG" \
  --query 'AutoScalingGroups[].{Desired:DesiredCapacity,Min:MinSize,Max:MaxSize,Suspended:SuspendedProcesses[].ProcessName,Hosts:Instances[].[InstanceId,AvailabilityZone,LifecycleState,HealthStatus,LaunchTemplate.Version]}'
aws elbv2 describe-target-health --target-group-arn "$GRPC_TARGET_GROUP_ARN" \
  --query 'TargetHealthDescriptions[].[Target.Id,Target.Port,TargetHealth.State,TargetHealth.Reason]'
aws elbv2 describe-target-health --target-group-arn "$HTTP_TARGET_GROUP_ARN" \
  --query 'TargetHealthDescriptions[].[Target.Id,Target.Port,TargetHealth.State,TargetHealth.Reason]'
```

For a deployment incident, compare the controller's record with the underlying services. `ACTIVE_PARAMETER` must name the non-secret release pointer.

```bash
aws ssm get-parameter --name "$ACTIVE_PARAMETER" \
  --query 'Parameter.{Revision:Value,Version:Version,Changed:LastModifiedDate}'
aws autoscaling describe-instance-refreshes --auto-scaling-group-name "$ASG" \
  --max-records 5 --query 'InstanceRefreshes[].[InstanceRefreshId,Status,PercentageComplete,InstancesToUpdate,StartTime]'
aws ssm list-command-invocations --command-id "$COMMAND_ID" \
  --query 'CommandInvocations[].[InstanceId,DocumentName,Status,StatusDetails]'
aws lambda get-durable-execution --durable-execution-arn "$EXECUTION_ARN" \
  --no-include-execution-data --query '{Status:Status,Start:StartTimestamp,End:EndTimestamp,Function:FunctionArn}'
```

For a WAL incident, correlate the inventory, device and modification identities.

```bash
aws ec2 describe-volumes --volume-ids "$VOLUME_ID" \
  --query 'Volumes[].[VolumeId,AvailabilityZone,State,Size,Encrypted,Attachments[].[InstanceId,State,DeleteOnTermination]]'
aws ec2 describe-volumes-modifications --volume-ids "$VOLUME_ID" \
  --query 'VolumesModifications[].[VolumeId,OriginalSize,TargetSize,ModificationState,Progress,StartTime,EndTime]'
```

Use an authorised inspection document on the exact target host for these local reads. Compare the serial with the EBS volume ID and require a distinct XFS mount matching the registered UUID. A successful `df` on its own may be measuring the root filesystem.

```bash
findmnt --mountpoint /var/lib/otelcol/wal --output TARGET,SOURCE,FSTYPE,UUID,OPTIONS
lsblk --output NAME,SERIAL,SIZE,FSTYPE,UUID,MOUNTPOINTS
df --block-size=1 /var/lib/otelcol/wal
```

## Restore ingestion

1. Compare both NLB target groups and the ASG inventory. Check whether a deployment, zonal fault or failed boot explains the timing. If targets are unhealthy, verify the health port, security group paths and local readiness. Independently probe the private DNS name, certificate chain and protocol negotiation from an approved client.
2. Inspect the host's revision, systemd health, listener bindings, memory pressure, storage identity and ability to accept durable writes. In MSK mode verify broker connectivity and acknowledgement quorum. Keep a host without valid durable storage out of service. An NLB can [route traffic when all targets are unhealthy](https://docs.aws.amazon.com/elasticloadbalancing/latest/network/target-group-health-checks.html), so the receiver must refuse unsafe work locally.
3. Restore healthy capacity in unaffected zones on the last known good revision. Keep retries active at producers. A new host cannot read a WAL trapped in another zone. Preserve the recovery record and handle old data separately when the zone returns.
4. Probe both listeners with synthetic signals and verify eligible destination receipts and restored capacity before allowing a deployment to continue.

## Isolate a destination

1. Identify the affected signals and classify failures using the [Collector contract](../specifications/collector.md). Check network reachability, TLS, destination limits, authentication and schema errors. Investigate permanent rejection and partial success separately from retryable errors. A smaller queue can reflect dropped records.
2. Preserve retryable backlog. Check disk or retention runway and restore the backend first when feasible. ClickHouse remains selected. For an optional sink, record its existing queue or group identity and the business impact of excluding new records.
3. To stop sending to A or B, publish a reviewed revision changing only `exporters.otlpUrl.enabled` or `exporters.otlpHeaders.enabled` to false. Apply either [deployment path](../deployment/rollouts.md). Verify the unaffected exporters and the absence of new calls once the affected path stops. Record the mixed-revision interval. Preserve earlier eligible work and continue monitoring its expiry or storage cost.
4. To resume, verify the same logical destination and its credentials with a controlled probe. Re-enable through the same release process. Resume the original Kafka group or replay eligible WAL data from an authorized clone, inspect any parked volumes and check that disabled-period records stay excluded. Confirm positive catch-up capacity and falling backlog without saturating the destination.

## Recover WAL headroom

1. At 60% filesystem usage verify trend, projection and queue sizes. At sustained 70% over three 60-second samples or less than 12 hours projected runway, locate the `expandWalVolume` execution. At 85%, or when a safe increase cannot fit the configured maximum, page the storage and service owners immediately.
2. Compare the exact volume ID, attachment, last valid samples, modification state, target GiB and per-volume lease. If the workflow is absent, request reconciliation. If a modification is pending, inspect progress before retrying. A rate or quota block requires the next permitted retry time and a recovery plan inside the remaining window.
3. When the block device has grown but XFS has not, verify the volume, filesystem UUID and current mount again. Resume the filesystem phase of the existing workflow at `optimizing` or `completed`. Never request a second expansion to fix an incomplete filesystem step. Confirm a larger usable filesystem and fresh metrics. See [AWS filesystem guidance](https://docs.aws.amazon.com/ebs/latest/userguide/recognize-expanded-volume-linux.html).
4. If the next 50% minimum step cannot fit, escalate a reviewed change to the explicit cost and capacity limit. If it cannot complete in time, restore the destination, reduce input at retry-capable producers or shift **new** traffic to healthy capacity. Protect retained data. A full logical queue needs its own compatible sizing change. Enlarging a disk cannot raise that limit.
5. If the filesystem or queue is exhausted, expect backpressure or refusals. Record the impact and verify client retries. Never clear queue files, format the disk or shrink a live volume. Resume normal operations only after capacity, queue progress and destination delivery have recovered.

## Recover a retained queue

1. Identify the volume, original host, deployment, zone, filesystem UUID, queue identities, release and destination eligibility. Check for an existing owner, live Collector or recovery execution. Keep the original process draining eligible work when it is alive and safe. If evidence conflicts, quarantine and alert.
2. For a lost host, confirm that no writer remains and the tagged volume is available. Wait for safe detachment. Never force-detach from an active writer. If the zone is unavailable, preserve the record and restore new intake elsewhere. A same-zone attachment is required by [EBS](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-attaching-volume.html).
3. Start or adopt `recoverWalVolume` under the volume lease. Use an isolated replay host in the same zone with no producer traffic or NLB registration. After fencing, record the encrypted snapshot ID, KMS key, source volume, UUID and completion status. Preserve the original and snapshot through reconciliation. Create a fresh same-zone clone for each uncertain attempt and mount only that verified clone on the isolated host. Check the original queue layout, compatible binary, trusted manifest and approved credential versions for the same destination. Never format a clone or mount the original for replay. A corrupt or incompatible store requires isolation and preservation of the original before expert recovery.
4. Replay eligible queues only. Keep disabled queues parked with a named recovery owner. Collect repeated queue and in-flight observations, destination progress and evidence of any duplicates. A retry after a lost acknowledgement may duplicate a record. Never redirect data to another sink to clear a backlog.
5. Verify clean shutdown and unmount. Record the disposition of every queue and retained resource. End the replay host only after confirming storage preservation. For an ASG-retained host use the [retained-instance procedure](https://docs.aws.amazon.com/autoscaling/ec2/userguide/manage-retained-instances.html). A new termination attempt invokes a new hook. Use the [offline disposal gate](../automation/protocol.md#disposal-after-retention) with new authorization and a fresh hook token. Never retry the old drain against a stopped host. Do not call direct EC2 termination. Keep remaining volumes, snapshots and keys until their disposition is authorised.

## Restore MSK delivery

For a [broker alarm](../specifications/monitoring.md#msk-replica-and-disk-alarms), identify the cluster, affected brokers and timestamps. Page the streaming owner on replication loss or critical disk pressure. Check each broker's free space, growth rate, scaling activity, remaining quota and configured maximum. Account for the interval between storage increases. Keep the WAL workflow away from broker disks. When telemetry is missing, compare the live broker inventory with individual metric series before trusting the aggregate.

1. Compare under-replicated and offline partitions, in-sync replicas, broker disk and producer errors with consumer lag per group, signal and partition. Verify IAM authorisation and TLS. Quorum loss requires broker recovery and producer retries. Keep acknowledgement and minimum replica requirements intact.
2. If only one group is stalled, verify its enabled state, destination health, group membership, partition assignments and last committed progress. Check for rebalances or a repeatedly failing record. Repair the cause and restart the same group from its committed position. More consumers than partitions cannot increase parallelism.
3. For a malformed or permanently rejected record, isolate the affected partition and record topic, partition, offset and a restricted evidence reference. Verify a [persistent rejection hold](../specifications/durability.md#pre-dispatch-protection) across workers before any reassignment. Preserve the original and investigate the decoder or destination. Reconcile ambiguous attempts against receipts. Resume only after a verified correction and audited operator approval. Keep unrepaired records held and watch retention. Never advance offsets automatically to hide a failure. Keep other partitions progressing where supported.
4. Compare the earliest available offset with the required next offset. Escalate approaching expiry before retention or storage boundaries are reached, including for paused groups. If data has expired, quantify the missing interval and seek an authorised source replay. Do not report a reset to the newest position as recovery.
5. Verify reassignment, committed progress, eligible destination receipts and falling lag. Confirm both optional routing flags still reflect the ingress revision that accepted each record. Check restored replication, zero unavailable partitions, storage below the warning threshold and adequate headroom with fresh readings from every broker. Confirm SNS recovery receipt and reconcile outstanding work before closing the incident.

## Recover a deployment

- **Failed canary or mixed revisions.** Stop progression. Compare the base, candidate, pending operation, active pointer, actual loaded host revisions and numbered launch templates. Track concurrent launches. Use the [rollback protocol](../deployment/rollouts.md#rollback-and-completion) for the current phase. Recheck both serving hosts and newly launched replacements.
- **Drain timeout.** Inspect deregistration, active sockets, three fresh local observations, process identity, retry activity and storage state. Restore delivery or preserve the queues. Never acknowledge successful drainage on missing evidence. Check the suspended refresh process and retained instances even when the refresh reports success.
- **SSM failure or orphaned Standby.** Inspect the per-target invocation, local action journal, staged revision and previous release. Verify the host is still managed by this operation. Restore a known good release through the controller if needed. Exit Standby once only after proving health and capacity. Reconcile desired capacity, both targets and any temporary surge. If unsafe, leave isolated and replace capacity separately.
- **Native rollback failure.** Check that the previous numbered template, AMI and artifacts remain available. Confirm the original pointer, candidate override and actual ASG version agree with the chosen recovery path. Resolve retained hosts first. Resume only the process deliberately suspended by the incident response. A completed or cancelled refresh can require a new protective refresh.

## Reconcile automation

1. Correlate operation ID, durable execution ARN, function version, current phase, deadline, lease owner and generation. Inspect EventBridge failure delivery, Lambda execution status and queue depth. Check permissions, throttling and the time of the last scheduled reconciliation.
2. For an overdue hook inspect actual ASG state immediately. Check that the correct lifecycle action receives heartbeats at most 60 seconds apart against the 300-second timeout. A successful Lambda checkpoint does not renew a hook. Inspect retention and WAL ownership after expiry.
3. If a response was lost, use the [interrupted-step table](../automation/workflows.md#handle-an-interrupted-step). Compare independent service state and the host journal. Do not clear a lock based only on TTL or blindly replay a dead-letter message. Confirm the prior writer has stopped or is fenced.
4. Request reconciliation with the original operation identity. If a terminal execution requires a new attempt, record the predecessor and use a fresh attempt ID under a new lease generation. Verify one logical mutation, restored schedules, resolved alerts and redacted incident evidence before retiring the message.

## Rotate credentials

Use the [security controls](../security/controls.md). Identify the affected logical sink and its authorised secret owner. Publish the new version in the approved store. Bind the canary revision to its exact parameter number or secret VersionId. Existing hosts, restarts and scale-out use their committed revision's prior version. Re-evaluate revocation before activation and on every retry. Verify A and B use separate restricted loopback listeners and that an authentication failure cannot send a credential to a different host. Stage the new version on a canary, check the served revision and a synthetic receipt, then roll out to the remaining eligible hosts. Include replay hosts before resuming parked queues.

Retire the previous version only after all required readers have moved. For suspected compromise, follow the incident owner's containment instructions immediately, including revocation where appropriate. Preserve backlog, restrict access to exposed logs and evidence, and inspect access history. A rollback must never reactivate a compromised credential. Use the prior approved version only if still available and authorized. Otherwise issue a new reviewed binding for the same verified backend, keep delivery paused and retain pending data. Verify a failed canary during concurrent restart, scale-out and replay.

## Close the incident

Verify target health, capacity, active revision, telemetry freshness, alarm delivery and client recovery. Confirm every retained queue or offset has a disposition, an owner and a deadline. Record the oldest outstanding work, expected catch-up time, gaps, duplicates, residual spend and unverified assumptions. Restore routine scaling and releases only after recovery checks pass. Reconcile the affected decision, requirement, scenario and task when the incident changes the design. Exercise these procedures through V17 and V19–V23 before a release claim.
