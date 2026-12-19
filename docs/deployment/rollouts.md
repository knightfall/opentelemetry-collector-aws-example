# Deploying and changing a Collector fleet

Follow [r0042 on the controller](../automation/protocol.md#release-sequence) and [on Ubuntu](ubuntu.md#ssm-action-boundary) to see the concrete inputs and receipts.

This document specifies the release contract for T10, T12, T13, T17 and T23–T27. It describes the intended system. Use the [configuration contract](../specifications/configuration.md) for input names, the [stack design](../architecture/stacks.md) for ownership and the [workflow contract](../automation/workflows.md) for execution and recovery.

## Choose the change

| Input | Intended effect |
| --- | --- |
| `deployment.strategy = instance-refresh` | Replace instances one at a time using the native EC2 Auto Scaling rolling refresh. Use this path for AMI, Collector binary, bootstrap, service unit or launch template changes. |
| `deployment.strategy = ssm` | Apply a compatible configuration on existing EC2 instances through a versioned Systems Manager Run Command document. The binary, host bootstrap and storage layout must remain compatible. |
| `exporters.otlpUrl.enabled` | Independently include or omit the URL-authenticated destination. |
| `exporters.otlpHeaders.enabled` | Independently include or omit the header-authenticated destination. |

Both strategies consume the same immutable release manifest. ClickHouse remains active in every combination. Reject an incompatible fast-path request before any host leaves service. Changing the durability backend requires a separate migration with its own replay and cutover plan. Never point a live queue at a different logical destination during an update.

## Prepare the first deployment

1. Select one account, Region and deployment identifier. Use the default dedicated VPC spanning three Availability Zones or import an existing VPC with explicit private subnets in three zones. Verify subnet and zonal capacity for normal operation, loss of a zone and a surge replacement. Verify DNS, security groups, private AWS API access or controlled egress, and client and destination TLS trust. Confirm that the selected Region supports every enabled feature, including retention on abandoned termination hooks.
2. Resolve the release to an explicit Ubuntu 24.04 LTS AMI ID, a pinned and verified Collector Contrib distribution, a compatible configuration renderer and immutable package versions. Stage verified artifacts locally. Publish them to the private versioned S3 bucket once Storage exists. Production startup must not resolve a moving latest tag.
3. Provide references to secrets. Keep secret values, credential-bearing URLs, rendered headers and plaintext Collector configuration out of CDK context, CloudFormation, user data, S3 manifests, Systems Manager command arguments and workflow history. Resolve secrets on the target host. Verify all enabled exporters with the exact binary and redacted fixtures before publishing.
4. Check [storage and throughput headroom](../sizing/capacity.md), instance and volume quotas, the selected durability backend, CloudWatch and alarm delivery. Confirm the recovery operator can access retained volumes and the applicable encryption keys. Review the stack diff for replacements, IAM scope and retained data before deploying.
5. Follow the [first deployment sequence](../architecture/cdk-contract.md#first-deployment-without-a-circular-dependency). Install lifecycle hooks with each Auto Scaling group (ASG) initially at zero desired capacity. Keep traffic closed until the first release, active pointer, controller aliases, hook handlers, metrics and alarms are ready. Then raise capacity through the deployment workflow.
6. Each launch must identify its ASG and role, resolve its release, verify checksums, prepare storage, validate the configuration and start the service. In EBS mode require the correct writable encrypted data volume mounted at `/var/lib/otelcol/wal` before starting the Collector. Fail closed on a missing or ambiguous mount. The mount directory alone does not establish storage identity.
7. Complete the launch hook only after local readiness passes. Then wait for ASG registration and both NLB target checks on ingress hosts. Exercise TLS OTLP/gRPC on 4317 and TLS OTLP/HTTP protobuf and JSON on 4318 from an allowed client. Verify traces, metrics and logs arrive only at intended destinations. Establish baseline queue, error, storage, target and revision metrics.

The first host cannot wait for NLB health inside its launch hook. Auto Scaling registers a target after the hook completes. A downstream outage must not cause the entire fleet to fail a local liveness check and enter a replacement loop. Use separate delivery alarms to block promotion.

## Coordinate releases and scale-out

The SSM Parameter Store active pointer identifies the last committed release for the deployment. It references an immutable S3 object version and digest. Keep the prior manifest, execution versions, AMI and numbered launch template available until rollback and any retained-queue recovery are complete. Record a separate pending operation in DynamoDB with its owner, fencing generation, requested strategy, base revision, candidate revision and per-fleet progress.

| Host launching | Release to load |
| --- | --- |
| No pending operation | Resolve the active pointer at boot, including after an SSM rollout. |
| Pending native refresh | Override the active pointer only for the matching deployment, ASG, role, candidate launch template number and release ID in the current pending operation. |
| Pending SSM update | Load the committed revision. Reconcile newly launched hosts into the update before declaring success. |
| Rollback | Withdraw the candidate override and use the recorded predecessor. Recheck launches that raced the transition. |

Before starting or restarting an MSK consumer or an EBS recovery exporter, check the pending operation's permitted delivery set as well as the resolved revision. When disabling a destination, first persist a fence against new workers joining that route. Withdraw existing workers and verify the group is empty before changing the ingress flags. A launch or restart with an older revision must omit the fenced route or remain isolated until the controller applies an allowed revision. Check the current generation again before joining. Reconcile live membership after every change. Retain the fence through promotion or explicitly release it during verified compensation. On missing or conflicting state keep the affected delivery route closed. This guard also applies to automatic restarts outside a launch hook.

Reject an invalid digest, an untrusted location, conflicting records or an incompatible role. A bootstrap failure must leave the host outside service. A release ID embedded in an old launch template cannot override a subsequent SSM deployment.

The deployment controller alone publishes the pointer. If a request matches the active release and the fleet is healthy and converged, record a no-op without replacing or restarting a host. Otherwise, under the rollout lock verify the predecessor, current ownership and convergence, write the candidate pointer and read it back. Repeat inventory after promotion to catch launches that read the predecessor just before the write. A pending operation remains visible until every in-service host reports the expected revision and healthy targets or a documented recovery state is entered. Record per-host evidence and previous and new parameter versions. A lost response requires inspection before another write.

## Shared drain gate

Prestage and validate the candidate before interrupting traffic. For ingress check both target groups. For every role check available capacity in surviving zones, active alarms, current rollout ownership, host management connectivity, queue pressure and retained instances. Defer elective changes on unresolved failures. A request to disable an unhealthy optional destination may proceed when that destination alone explains the backlog and its queue can be safely preserved.

NLB checks in both strategies apply only to ingress hosts. MSK egress hosts have no registered targets. Use partition ownership, offset progress and local service health for their readiness and handoff gates. Do not expect Standby alone to stop an active Kafka consumer.

**MSK egress exception.** An egress host has no NLB targets. Standby alone cannot stop Kafka polling. For a planned change start the same 15-minute deadline, check group health and begin graceful withdrawal of the local consumer. Stop new polls through graceful receiver shutdown. Verify clean exit, reconcile committed offsets and preserve every unfinished record for replay. Require reassignment to healthy peers and renewed progress unless deliberately stopping the entire destination group. Do not wait for idle receiver counters on a continuously fed consumer. On uncertainty pause and preserve the group positions. Re-entry requires a compatible release, authorized routes and verified consumer health. This replaces the ingress-specific checks wherever they appear below.

**Ingress gate**

1. Remove one ingress host from **both** ASG-managed target groups. Keep the old Collector running during deregistration. Configure a 180-second delay with connection termination enabled at the end. Bound gRPC connection age to 120 seconds with 20 seconds of grace. Require client retries and exercise long-lived connections. HTTP keep-alive or a call crossing the final cutoff can still be interrupted.
2. Confirm the intended target is deregistered from both groups and no ingress sockets remain active. Check target identity explicitly. A missing group, an API failure or a target in a broken zone is insufficient evidence. Do not rely on a fixed sleep or NLB health alone.
3. Allow up to 15 minutes for local drainage. Apply the idle criteria to routes that remain active. Track any explicitly parked route separately under step 4. Collect three successive fresh local observations at least 10 seconds apart from the same process and revision. The window must cover the configured flush interval. Require unchanged accepted counts, zero pending requests and zero in-flight sends including retries for every expected active path, and no new enqueue failures, send failures or drops. Check the [Collector telemetry contract](../specifications/collector.md). A failed scrape, counter reset or missing expected series invalidates the evidence.
4. For EBS, inspect the logical queues by exporter and signal. The physical database may stay large after it empties. Only queues belonging to destinations explicitly switched off in this revision can be parked. Record their identities, owners, compatible revisions and volume before stopping. Confirm persistent storage covers dispatched items and prevent replay to the disabled destination. A parked queue never qualifies as a successfully delivered queue.
5. For MSK ingress, verify synchronous producer calls have settled as described in the [durability contract](../specifications/durability.md). A continuously active topic need not have zero global lag.
6. After the gate passes, request graceful shutdown, verify clean process exit and persist the outcome before replacing configuration or completing termination. An unverified exit goes to recovery. Never force-kill the process merely to complete an elective change.

For MSK disablement, stop delivery for that destination's group before switching ingress flags. For enablement, restore the same consumer group and trusted routing filter before ingress can mark new records for it. Preserve the committed position, including any undelivered eligible records. Check topic retention throughout the pause. For EBS re-enablement, resume the matching queue owner and recover detached queues using the [replay procedure](../runbooks/operations.md). Cutover occurs per host. During a rollout, old and new revisions can both handle traffic.

## Native instance refresh

1. Prepare a **numbered** candidate launch template with the release ID and concrete AMI ID. Retain the group's current numbered version as the rollback target. Keep the existing group on its predecessor until `StartInstanceRefresh` receives the candidate as `DesiredConfiguration`. Prevent a concurrent CloudFormation rolling update of the same fleet.
2. Set the rolling strategy with both healthy percentages at 100 for one launch before each termination. Configure warmup, an initial canary checkpoint, final bake, compatible healthy CloudWatch alarms and automatic rollback. Reject an unresolved previous refresh, unexpected Standby hosts or a missing rollback target. A checkpoint is time-limited, so explicitly suspend progress if evidence is unavailable.
3. A launch hook validates the candidate locally. Confirm target health, capacity and canary signals. During termination, Auto Scaling deregisters and drains the old targets **before** the termination hook. The hook runs the local drain gate and records the disposition of the old WAL. Complete with `CONTINUE` only after verified shutdown and durable handoff. The same protection applies to scale-in and rollback.
4. A terminating host cannot re-enter service. On a drain timeout, suspend the `InstanceRefresh` process, preserve the old host and WAL, alert and leave the deployment blocked. The termination hook must default to `ABANDON` with `TerminateHookAbandon=retain`. A hook by itself cannot prevent termination. Reconcile any retained hosts even if AWS reports a successful refresh.
5. Verify the resulting fleet, both listeners, delivery, capacity and retained queues throughout bake time. Reconcile the successful launch template version into the configuration used by the next CDK deployment. Publish the active revision only through the shared promotion protocol.

## SSM fast path

1. Target one canary by instance ID with a pinned command document version. Stage its artifact, verify digest, validate with the installed binary and ensure the previous release remains locally available. Pass only non-secret references and the fenced operation ID.
2. Check that decrementing desired capacity by one remains within ASG limits and leaves enough healthy capacity across zones. If necessary, provision and verify spare capacity first or defer the update. Enter Standby with desired capacity decremented. Wait for Standby and both target groups to drain. No termination hook runs for Standby.
3. Apply the shared gate. On timeout leave the prior configuration intact, verify local health, exit Standby on the old revision if safe and halt the rollout. If the host is unsafe leave it isolated, restore healthy capacity separately and alert.
4. On success, switch configuration atomically and restart under systemd. Confirm the expected revision, correct WAL mount or Kafka role, readiness, active loopback forwarder listeners, exporter selection and local metrics. Match the individual SSM invocation to the intended instance and observed outcome. Aggregate success alone cannot clear this gate. If validation or startup fails, restore the prior revision atomically and verify it before rejoining.
5. Exit Standby, which increments desired capacity. Confirm registration and health for both target groups and inspect delivery before advancing to the next host. Process hosts one at a time, rechecking capacity and concurrent launches. Restore any temporary capacity adjustment through the protected scale-in path.

## Rollback and completion

Stop further batches at the first failed gate. During a refresh, use AWS rollback to the previous numbered template when safe. Cancelling only halts further replacements and leaves in-flight work to finish. After a completed refresh, recovery requires another protected refresh. On SSM failure, restore already changed hosts in reverse order through the same drain checks. Do not override a parked destination or change queue ownership to accelerate rollback.

For either strategy, resolve incomplete host actions before starting compensation. If promotion already occurred, reconcile the active pointer to the chosen safe release under the lock. A partial or failed rollback remains an incident. Completion requires the recorded release, active pointer, expected group size, executable version, target health, export routes, Kafka assignments or WAL ownership and alarm state to agree. Save sanitized evidence in the change record.

Verify this contract with [V11–V16 and V20–V23](../testing/scenarios.md). For blocked work, follow the [operator runbooks](../runbooks/operations.md).

## AWS behavior relied on

- [Lifecycle hook ordering](https://docs.aws.amazon.com/autoscaling/ec2/userguide/lifecycle-hooks-overview.html) and [retention after hook failure](https://docs.aws.amazon.com/autoscaling/ec2/userguide/configure-instance-retention.html)
- [NLB deregistration and connection termination](https://docs.aws.amazon.com/elasticloadbalancing/latest/network/edit-target-group-attributes.html) and [Standby capacity changes](https://docs.aws.amazon.com/autoscaling/ec2/userguide/as-enter-exit-standby.html)
- [Instance refresh behavior](https://docs.aws.amazon.com/autoscaling/ec2/userguide/instance-refresh-overview.html), [suspending refresh](https://docs.aws.amazon.com/autoscaling/ec2/userguide/understand-how-suspending-processes-affects-other-processes.html) and [rollback prerequisites](https://docs.aws.amazon.com/autoscaling/ec2/userguide/instance-refresh-rollback.html)
