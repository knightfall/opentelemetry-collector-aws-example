# Durable controller protocol

This is the implementation contract for the six TypeScript Lambda durable functions in [workflows](workflows.md). The examples are synthetic fixtures for deployment `example` in account `111122223333`, Region `ap-southeast-2`. They describe a proposed change from `r0041` to `r0042`. ClickHouse and B remain active. A changes from enabled to disabled. No example is evidence of an AWS deployment.

## Read only the parts needed for a task

| Work | Start with | Stop and report if |
| --- | --- | --- |
| T42–T44 dispatch and locking | [Requests](#requests-and-named-executions), [ledger](#ledger-and-fencing), [retries](#deadlines-and-retries) | A second owner can cross the same mutation boundary. |
| T23–T24 draining | [Command contract](#ssm-command-contract), [hook timing](#lifecycle-events-and-draining) | A shutdown can pass with unknown evidence. |
| T25–T27 release | [Release sequence](#release-sequence), [lost responses](#lost-response-traces) | A stale release can become active or a disabled route can restart. |
| T19 and T30 storage | [WAL operations](#wal-operations), [lost responses](#lost-response-traces) | The controller cannot prove volume identity, permitted size or exclusive ownership. |
| T45–T48 verification | [Lost responses](#lost-response-traces), [V15–V17](../testing/scenarios.md#v15-durable-replay-and-retries) | The test records SDK calls without checking the resulting state. |

Every mutation follows the same order. **Record an intent under the current lease, check the real target, issue the call, observe the effect independently, then record the outcome under the same generation.** An unknown response leads to inspection. A later execution may adopt a matching effect. It cannot assume that nothing happened.

## Requests and named executions

The publisher records each verified [release](../specifications/configuration.md#release-operations) before dispatch. Only the deployment dispatcher accepts the public request. The remaining five functions accept internal work from trusted dispatchers or the parent controller. Treat event payloads as selectors and resolve resources from deployment inventory. The [worked release](../specifications/release-example.md) provides the corresponding manifest and delivery fixtures.

```ts
type DeploymentRequest = {
  schemaVersion: 1
  deploymentId: string
  operationId: string
  expectedRevision: string | null
  revision: string
  strategy: "ssm" | "instance-refresh"
}

type ManifestRef = {
  revision: string
  manifestKey: string
  versionId: string
  sha256: string
}

type WorkRef = {
  schemaVersion: 1
  deploymentId: string
  operationId: string
  workId: string
  attempt: number
}

type Receipt = {
  operationId: string
  executionArn: string
  disposition: "ACCEPTED" | "JOINED"
}

type Outcome = {
  operationId: string
  workId: string
  status: "SUCCEEDED" | "NO_OP" | "BLOCKED" | "FAILED"
  phase: string
  reasonCode?: string
  observedRevision?: string
}
```

The example publisher submits this request.

```json
{
  "schemaVersion": 1,
  "deploymentId": "example",
  "operationId": "deploy-r0042-01",
  "expectedRevision": "r0041",
  "revision": "r0042",
  "strategy": "ssm"
}
```

1. Reject unknown fields, unauthorised deployments, invalid release identifiers and incompatible strategies. Resolve immutable references from the release ledger. A null predecessor is reserved for an explicitly authorised first deployment with an absent active parameter and empty fleet. Reject a supplied S3 URL, shell script, host list or IAM role.
2. Calculate a request fingerprint over the validated fields in the order shown using UTF-8 compact JSON and SHA-256. Insert the request with `attribute_not_exists(pk)` at its exact operation key. If occupied, strongly read the existing request. Return its receipt or pending dispatch for identical input. Reject the same operation ID with a different fingerprint as `OPERATION_CONFLICT`. Do this before checking the predecessor for a duplicate of a completed release.
3. Store a work record with the selected qualified alias, named execution, exact encoded `WorkRef` payload and dispatch phase `PREPARED`. Use compact UTF-8 JSON for the following ordered array, then lowercase SHA-256 hex as the execution name. The 64-character result fits [Lambda Invoke](https://docs.aws.amazon.com/lambda/latest/api/API_Invoke.html).

```json
["111122223333","ap-southeast-2","example","deployConfiguration","deploy-r0042-01","root",1]
```

```ts
const work: WorkRef = {
  schemaVersion: 1,
  deploymentId: "example",
  operationId: "deploy-r0042-01",
  workId: "root",
  attempt: 1
}
const invokeInput = {
  FunctionName: "arn:aws:lambda:ap-southeast-2:111122223333:function:otel-example-deployConfiguration:live",
  InvocationType: "Event",
  DurableExecutionName: "1c81b0cb995bb13b6187077a00800d5037629cd9faff65609af43037c4d27f7d",
  Payload: new TextEncoder().encode(JSON.stringify(work))
} as const
```

4. Use `InvokeCommand`. For a new asynchronous start expect `StatusCode = 202` and `DurableExecutionArn`. Persist the ARN conditionally, return the receipt and observe terminal state separately. A handler might start before the dispatcher stores its ARN. Never overwrite a more advanced work phase with `DISPATCHED`.
5. Reissue an ambiguous start only with the same qualified target, name and bytes. [Lambda named starts](https://docs.aws.amazon.com/lambda/latest/dg/durable-execution-idempotency.html) can also return a closed execution. Reconcile its terminal outcome. A name conflict with a different payload is an integrity incident. A deliberate recovery uses an incremented attempt, references the old execution and first reconciles every outstanding action. The ledger remains authoritative after Lambda history expires.

Each child uses its own `workId`, for example `update-ingress` and `drain-i-0123456789abcdef0`. The parent records the immutable child input and required generation before invocation. A child validates its work row and parent's phase. The parent waits durably and checks both the child's service status and its fenced result. A returned `BLOCKED` outcome stops progress even if Lambda reports a successful invocation.

## Ledger and fencing

Use the retained table `otel-example-control` in the selected account and Region. The partition and sort keys `pk` and `sk` are strings. Examples below use DynamoDB DocumentClient values. Use the base table with consistent reads for decisions. Indexes or a scheduled inventory may discover candidates but cannot authorise changes.

| Partition | Sort key | Required state |
| --- | --- | --- |
| `DEPLOY#example` | `RELEASE#r0042` | Immutable manifest reference and compatibility record |
| `DEPLOY#example` | `OP#deploy-r0042-01` | Request, fingerprint, phase, attempt, deadline, last verified result |
| `DEPLOY#example` | `PENDING` | Operation, rollout generation, predecessor, candidate, allowed delivery routes and fleet overrides |
| `DEPLOY#example` | `LOCK#ROLLOUT` | Rollout owner, generation and expiry |
| `DEPLOY#example` | `LOCK#HOST#i-0123456789abcdef0` | Host owner, generation and expiry |
| `DEPLOY#example` | `LOCK#WAL#vol-0123456789abcdef0` | Exclusive growth or recovery owner, generation and expiry |
| `DEPLOY#example` | `WAL#vol-0123456789abcdef0` | Attachment, zone, UUID, binary, per-signal queue identities, parked routes and recovery owner |
| `DEPLOY#example` | `HOOK#i-0123456789abcdef0#terminate` | Current hook attempt, restricted token reference if available, observed wait state, deadline and last heartbeat |
| `OP#example#deploy-r0042-01` | `WORK#root#1` | Function, canonical invocation bytes, name, ARN, phase, progress and outcome |
| `OP#example#deploy-r0042-01` | `ACTION#stage-001` | Immutable action intent, expected identity, generation, attempt, deadline, service IDs and observed disposition |

Use one row per work attempt and external action. Avoid a growing array of commands on the parent. A stable action ID identifies one intended effect. A later observation uses a new ID. Reserve an action ID for one target only.

### Acquire, renew and release

Acquire rollout, then host, then volume when more than one is required. A child receives the parent's generation and cannot reacquire that lease. A standalone termination or storage recovery creates its own operation. A real termination supersedes maintenance only after the maintenance actions are fenced. Continue heartbeats during conflict resolution. Independent WAL growth does not require a rollout lease.

The following `UpdateCommand` input illustrates host acquisition at Unix second `1797724800`. Reusing a released row increments its generation. With previous generation 17 the caller reads `Attributes.generation = 18`.

```json
{
  "TableName": "otel-example-control",
  "Key": {"pk":"DEPLOY#example","sk":"LOCK#HOST#i-0123456789abcdef0"},
  "ConditionExpression": "attribute_not_exists(#owner)",
  "UpdateExpression": "SET #owner = :op, #gen = if_not_exists(#gen, :zero) + :one, #exp = :until",
  "ExpressionAttributeNames": {"#owner":"owner","#gen":"generation","#exp":"expiresAt"},
  "ExpressionAttributeValues": {":op":"deploy-r0042-01",":zero":0,":one":1,":until":1797724980},
  "ReturnValues": "ALL_NEW"
}
```

Store Unix seconds as numbers. Use a 180-second lease with renewal at least once every 60 seconds. Obtain time inside a new durable step. Require more than 60 seconds remaining before a new side effect. On an ambiguous acquire, read the actual lease and work attempt before deciding whether this caller already owns it. Never reset a generation. Never TTL-delete a lock row.

| Transition | Condition expression | Update expression |
| --- | --- | --- |
| Renew | `#owner = :op AND #gen = :g AND #exp > :now AND #exp < :until` | `SET #exp = :until` |
| Release after all actions settle | `#owner = :op AND #gen = :g AND #exp > :now` | `REMOVE #owner, #exp` |
| Take over a proven stopped writer | `#owner = :old AND #gen = :oldG AND #exp = :oldExpiry AND #exp <= :now` | `SET #owner = :op, #gen = #gen + :one, #exp = :until` |

Expiry alone never permits takeover. Confirm the previous execution is stopped or irreversibly fenced, inspect outstanding commands and external effects, and persist recovery proof. Use a transaction that checks that proof and updates the lease against the exact observed values. A failed comparison forces a new read. A live writer, conflicting attachment or ambiguous in-flight mutation leaves the resource blocked. A resumed old attempt cannot use a newer generation belonging to the same operation.

### Record one side effect

For `stage-001`, create the row below with `TransactWriteItems`. Use a conditional `Put` on the action key plus separate `ConditionCheck` items for the rollout and host locks, the parent work phase and the current attempt. Do not check and update the same item twice in a transaction. [DynamoDB transaction rules](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html) apply.

```json
{
  "pk": "OP#example#deploy-r0042-01",
  "sk": "ACTION#stage-001",
  "operationId": "deploy-r0042-01",
  "workId": "update-ingress",
  "attempt": 1,
  "actionId": "stage-001",
  "verb": "stage",
  "phase": "PREPARED",
  "instanceId": "i-0123456789abcdef0",
  "rolloutGeneration": 7,
  "hostGeneration": 18,
  "expectedRevision": "r0041",
  "revision": "r0042",
  "expiresAt": 1797724920
}
```

Use these expressions with the mapped names `#owner=owner`, `#gen=generation`, `#exp=expiresAt`, `#phase=phase`, `#try=attempt`, `#hg=hostGeneration` and `#result=result`. Bind `:op` to the owner, `:g` separately to each expected lease generation, and `:guard` to the current time plus the required remaining safety margin.

```text
Lease ConditionCheck     #owner = :op AND #gen = :g AND #exp > :guard
Work ConditionCheck      #phase = :expectedWorkPhase AND #try = :attempt
Initial action Put       attribute_not_exists(pk)
Action Update condition  #phase = :from AND #try = :attempt AND #hg = :hostGeneration
Action Update expression SET #phase = :to, #result = :sanitizedResult
```

Transition `PREPARED → ISSUING` under the same checks **before** the API call. A fenced attempt seeing `ISSUING` must reconcile before another call. Save the returned service ID and advance to `OBSERVING`. Move to `VERIFIED` only with independent evidence. Use `BLOCKED` for ambiguous effects and `FAILED` for proven failures. Include the equivalent volume generation check for storage actions. A new attempt must not repurpose an old record to authorise a different effect.

## Deadlines and retries

Run `withDurableExecution` on Node.js 24. Record absolute deadlines once in the ledger. Use one named `context.step` per observation, conditional state change or external action. A replay returns the recorded result for a completed step. Use a new step name per polling round. Place nondeterministic decisions, including time and jitter, inside steps. Never sleep inside the handler or hold an SDK request open while waiting for a command.

```ts
// Sketch inside a durable handler. readStatus returns a bounded, redacted snapshot.
for (let poll = 0; poll < 60; poll += 1) {
  const snapshot = await context.step("observe-command-" + poll, async () =>
    readStatus(work, poll))
  if (snapshot.disposition === "VERIFIED") return snapshot
  if (snapshot.disposition === "BLOCKED" || snapshot.expired) return block(snapshot)
  await context.wait({ seconds: 5 })
}
return block({ reasonCode: "POLL_BUDGET_EXHAUSTED" })
```

Here `block` constructs a result. Persist that result in a separate fenced step. Each poll loop must service lease renewals and pending hook heartbeats before the next wait. Use [durable waits](https://docs.aws.amazon.com/durable-execution/sdk-reference/operations/wait/) and do not mix nondurable timers or background promises with the replay loop.

| Condition | Required behavior |
| --- | --- |
| Read throttled, temporary network failure or service unavailable | Allow three total attempts with 1 and 2 second backoff and up to 1 second recorded jitter. Bound each call to 5 seconds. Do not stack SDK and workflow retry budgets. Yield to a due heartbeat. |
| Mutation timed out or response lost | Disable automatic retries of a non-idempotent call. Re-enter its intent through the reconciliation rule below. Retry only if no effect is proven or the same logical effect is protected independently. |
| Expected propagation delay | Poll SSM every 5 seconds, ASG and targets every 15 seconds and EBS every 30 seconds. Do not convert a missing result to success. |
| Access denied, unsupported release, checksum mismatch, invalid owner or wrong disk | Stop before mutation. Persist a sanitised reason and page. |
| Deadline or polling budget exhausted | Stop scheduling new changes, preserve or compensate through verified state, then escalate. An expired attempt cannot extend its own business deadline. |

Use a 120-second command intent window, a 5-minute observation budget per command, a 10-minute registration budget, a 15-minute local drain deadline and a 12-hour volume modification observation budget. The earliest applicable deadline wins. A late volume change remains under scheduled observation. Reconciliation must never grant a new drain window to an existing hook. Cap each durable execution at 20,000 scheduled operations or 64 MiB of accumulated checkpoint payload, whichever arrives first. Persist progress and stop safely before the [service quota](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html). Keep heartbeat duties active until transferred or completed.

## SSM command contract

Use account-owned, version-pinned Command documents with schema 2.2 and one `aws:runShellScript` step named `control`. Each document executes a fixed verb of `/usr/local/sbin/otel-control`. Use typed string parameters, allowlisted values or anchored patterns and [environment interpolation](https://docs.aws.amazon.com/systems-manager/latest/userguide/documents-command-ssm-plugin-reference.html). Interpolate no input into shell source. The [Ubuntu host specification](../deployment/ubuntu.md) defines local identity checks, the action journal and systemd behavior.

All documents take `DeploymentId`, `OperationId`, `ActionId`, `HostGeneration` and `ExpectedRevision`. Pass decimal numbers as strings. Volume actions also require `VolumeId`, `VolumeGeneration` and `FilesystemUuid`. Pin document version `"1"` for this fixture. Resolve the allowed document version from deployment metadata on every new operation.

| Document | Verb | Extra parameters and success evidence |
| --- | --- | --- |
| `otel-example-StageRevision` | `stage` | `Revision`. Verified artifact, compatible renderer, successful validation and unchanged serving release |
| `otel-example-InspectCollector` | `inspect` | Current process identity, revision, storage or group state, sample time, readiness and local counters |
| `otel-example-StopCollector` | `stop` | Ledger contains a valid drain decision or MSK withdrawal request. Confirm clean exit and queue or offset disposition |
| `otel-example-ActivateRevision` | `activate` | `Revision`. Verify staged target, actual serving release and required listeners. Rollback uses a fresh action and the prior target revision |
| `otel-example-GrowWal` | `grow-wal` | Volume parameters and `TargetGiB`. Check new block size and usable XFS capacity on the same UUID |
| `otel-example-ReplayWal` | `replay-wal` | Volume parameters. Use the authorised layout and destinations from the recovery record. Verify exclusive replay ownership |

Example [SendCommand](https://docs.aws.amazon.com/systems-manager/latest/APIReference/API_SendCommand.html) input for the first canary follows.

```json
{
  "DocumentName": "otel-example-StageRevision",
  "DocumentVersion": "1",
  "InstanceIds": ["i-0123456789abcdef0"],
  "TimeoutSeconds": 120,
  "MaxConcurrency": "1",
  "MaxErrors": "0",
  "Comment": "deploy-r0042-01/stage-001",
  "Parameters": {
    "DeploymentId": ["example"],
    "OperationId": ["deploy-r0042-01"],
    "ActionId": ["stage-001"],
    "HostGeneration": ["18"],
    "ExpectedRevision": ["r0041"],
    "Revision": ["r0042"]
  }
}
```

1. Check the managed node is online and belongs to the intended fleet. Record `ISSUING` and call the API. Save `Command.CommandId`. `TimeoutSeconds` bounds delivery before execution starts. Set a separate plugin execution timeout in the document. The host must reject starts after the intent deadline.
2. Under the local exclusive action lock, verify the intent, current lease, instance identity, expected release and permitted verb. The matching action must be `ISSUING` or `OBSERVING`. Check the current generation immediately before a side effect. A replay of a completed action returns its journaled result after checking ownership. An interrupted local action requires inspection of the actual installed state.
3. Call [GetCommandInvocation](https://docs.aws.amazon.com/systems-manager/latest/APIReference/API_GetCommandInvocation.html) for the exact `CommandId`, `InstanceId` and `PluginName = control`. Poll through initial `InvocationDoesNotExist`, `Pending`, `Delayed` or `InProgress` within budget. A nonzero exit code, missing target or any terminal state other than `Success` cannot pass the gate.
4. Parse a bounded JSON result, validate identities and retain only allowlisted fields. Reject extra output or invalid types without logging raw stdout or stderr. Independently inspect the effect before advancement. A sample successful stage response has this shape.

```json
{
  "schemaVersion": 1,
  "actionId": "stage-001",
  "instanceId": "i-0123456789abcdef0",
  "hostGeneration": 18,
  "status": "OK",
  "observedRevision": "r0041",
  "stagedRevision": "r0042"
}
```

## Lifecycle events and draining

Accept only the deployed account, Region, Auto Scaling group, hook and expected transition. This reduced [EventBridge fixture](https://docs.aws.amazon.com/autoscaling/ec2/userguide/ec2-auto-scaling-event-reference.html) uses an artificial token. Keep real tokens in restricted encrypted state. Pass only work references to durable functions.

```json
{
  "source": "aws.autoscaling",
  "detail-type": "EC2 Instance-terminate Lifecycle Action",
  "account": "111122223333",
  "region": "ap-southeast-2",
  "detail": {
    "AutoScalingGroupName": "otel-example-ingress",
    "LifecycleHookName": "otel-example-terminate",
    "EC2InstanceId": "i-0123456789abcdef0",
    "LifecycleTransition": "autoscaling:EC2_INSTANCE_TERMINATING",
    "LifecycleActionToken": "00000000-0000-4000-8000-000000000042"
  }
}
```

1. Verify current wait state through `DescribeAutoScalingInstances` and hook configuration through `DescribeLifecycleHooks`. The dispatcher sends `RecordLifecycleActionHeartbeat` immediately with the matching group, hook and token. Deduplicate by verified hook attempt, not EventBridge event ID. A duplicate must join the existing deadline. A stale token cannot complete a newer action.
2. Use a 300-second hook timeout. While waiting, target a heartbeat every 30 seconds, require no more than 60 seconds between successes and raise an incident on a missed bound. Dispatch a separate `refreshCollectors` work item with `mode = observe-launch` for each verified `Pending:Wait`, including independent scale-out. This mode services one launch hook and must reject all refresh mutations. For termination, `drainCollector` owns polling. The one-minute discovery pass is a backstop. Never rely on a Lambda checkpoint or SSM command to send an ASG heartbeat.
3. The discovery pass looks for unmatched wait states even when no event arrives. For verified event loss, bind an observed wait to a fresh hook attempt in the ledger. Use `InstanceId` in place of a missing token only for the verified group, single matching hook and same live wait. A delayed event must join that attempt after validation. If identity remains ambiguous, preserve and alert.
4. For `otel-example-launch`, verify local bootstrap, observed revision, storage identity and readiness. Call `CompleteLifecycleAction` with `CONTINUE` only when locally ready. Verify subsequent registration separately. On launch failure use `ABANDON`. A launch cannot wait for NLB registration while still in its hook.
5. For [termination](https://docs.aws.amazon.com/autoscaling/ec2/userguide/lifecycle-hooks-overview.html), confirm both ingress targets completed deregistration, including the 180-second connection retirement window. Under the host lease, observe no active ingress sockets. Start the 900-second local gate once and capture three fresh `inspect` samples at least 10 seconds apart. Preserve process, release and queue identity across the window. Require unchanged accepted counts, zero queued and in-flight work on every remaining route and no new send failures, enqueue failures or drops. Invalidate a window on any missing expected series or restart.
6. Record a conditional `STOP_ALLOWED` decision with the observed process identity, evidence times, permitted parked queues and generation. Preserve A's queue inventory on this change. Revalidate at the host before `stop`. After the gate passes allow 90 seconds for clean exit. Confirm process death and storage disposition before `CONTINUE`. For MSK egress replace the ingress gate with [consumer withdrawal and reassignment](../deployment/rollouts.md#shared-drain-gate). Do not require an idle live Kafka stream.
7. On a failed termination gate block the parent, suspend the `InstanceRefresh` process if active, persist the unresolved WAL or offsets and use `ABANDON` with [retention enabled](https://docs.aws.amazon.com/autoscaling/ec2/userguide/configure-instance-retention.html). Verify the resulting retained state. Alert even if AWS independently reports a successful refresh. On Standby maintenance there is no hook. Keep the old healthy release or isolate the unsafe host.

## Release sequence

For the [first deployment](../architecture/cdk-contract.md#first-deployment-without-a-circular-dependency), verify a null predecessor and empty groups, initialize the absent pointer with `Overwrite = false` and verify the new fleet before permitting client traffic. The remaining sequence is for updates only.

The `deployConfiguration` controller reads `/otel/example/active` using `GetParameter`, records the SSM version and validates its reference against the immutable release row. After acquiring rollout generation 7, re-read and require the expected predecessor before writing `PENDING`. The following is the SSM case. The illustrative digest must be replaced by the verified manifest digest for a real release.

```json
{
  "pk": "DEPLOY#example",
  "sk": "PENDING",
  "operationId": "deploy-r0042-01",
  "generation": 7,
  "expectedRevision": "r0041",
  "revision": "r0042",
  "strategy": "ssm",
  "candidate": {
    "revision": "r0042",
    "manifestKey": "releases/r0042/manifest.json",
    "versionId": "v42example",
    "sha256": "4242424242424242424242424242424242424242424242424242424242424242"
  },
  "allowedDestinations": ["main","b"],
  "fleets": {
    "ingress": {
      "asgName": "otel-example-ingress",
      "launchTemplateId": "lt-0123456789abcdef0",
      "launchTemplateVersion": "11",
      "overrideEnabled": false
    }
  }
}
```

Apply the delivery fence to new MSK workers and WAL replay owners before changing ingress. Verify A's consumer groups have no active members before marking newly admitted records off. For enabling a route, prepare the permitted workers with the same group offsets and routing filters first. A pending SSM rollout never changes the launch template. Reconcile hosts that booted the old active revision during the change.

### SSM sequence for one canary

1. `updateCollectors` acquires host generation 18. Run `stage-001` against `r0041`. On a mismatch, release safely without moving the host. Re-read both target groups, zone capacity and ASG bounds. Require enough residual capacity after one decrement.
2. Record pre-change desired capacity. Call `EnterStandby` with the ASG, exactly one instance ID and `ShouldDecrementDesiredCapacity = true`. Save activity IDs and verify `Standby` plus actual deregistration. Inspect simultaneous scaling activities before reconciling capacity.
3. Call `drainCollector` with the same host lease and a maintenance reason. Check its outcome. If safe, issue `activate-001` with expected `r0041` and target `r0042`. Verify local readiness, the installed revision, unchanged WAL UUID, absence of A's forwarding path and health of B and ClickHouse.
4. Call `ExitStandby` once for the same host. Verify `InService`, both target checks and expected capacity. Check delivery before advancing to a peer. On failure restore the verified predecessor on changed hosts in reverse order using fresh, fenced actions. A failed restoration remains isolated.

### Native refresh for the same change

This is an alternative request with a distinct operation ID. Set `strategy = instance-refresh`, candidate template version `12` and `overrideEnabled = true` only for the intended fleet. Use a concrete AMI and candidate release ID. The active template stays at `11` until the refresh succeeds. For a three-host fixture the [StartInstanceRefresh preferences](https://docs.aws.amazon.com/autoscaling/ec2/APIReference/API_RefreshPreferences.html) are illustrated below.

```json
{
  "AutoScalingGroupName": "otel-example-ingress",
  "Strategy": "Rolling",
  "DesiredConfiguration": {
    "LaunchTemplate": {"LaunchTemplateId":"lt-0123456789abcdef0","Version":"12"}
  },
  "Preferences": {
    "MinHealthyPercentage": 100,
    "MaxHealthyPercentage": 100,
    "InstanceWarmup": 180,
    "CheckpointPercentages": [33,100],
    "CheckpointDelay": 300,
    "BakeTime": 300,
    "SkipMatching": true,
    "AutoRollback": true,
    "AlarmSpecification": {"Alarms":["otel-example-ingress-release-health"]}
  }
}
```

`refreshCollectors` records `InstanceRefreshId` and polls `DescribeInstanceRefreshes`. Derive the first checkpoint from actual desired capacity and resolve the alarm from the deployed stack. Checkpoint delays are finite. Suspend progression when evidence is missing. Confirm the template, service readiness, successful hook records, no unresolved retained hosts and correct release on every member after bake. Withdraw overrides on rollback. Reconcile the accepted numbered template into CDK deployment inputs.

### Promotion and rollback

Only the deployment controller may write the active parameter. Require the matching lock, pending record, verified fleet, permitted destinations and original SSM parameter value and version. Record a single `PROMOTING` intent. Execute [PutParameter](https://docs.aws.amazon.com/systems-manager/latest/APIReference/API_PutParameter.html) with `Name = /otel/example/active`, `Type = String`, compact JSON of `candidate` as `Value` and `Overwrite = true`. Read the parameter back and compare the full reference and returned version. Re-enumerate the fleet and reconcile concurrent launches before removing `PENDING` and releasing the lock transactionally.

Parameter Store offers no expected-version condition on this call. A DynamoDB lease alone cannot stop a stale writer already issuing `PutParameter`. Serialize promotion, prohibit takeover until the previous writer is proven inactive and reconcile any uncertain request before a successor writes. If that cannot be established, keep the deployment blocked. Apply the same rule to rollback. Restore the predecessor only after inspecting hosts, destination fences and recoverable data.

## WAL operations

Use `expandWalVolume` only in EBS mode. A CloudWatch alarm and a scheduled pressure check may race. Resolve the same trusted volume and claim it once. Verify `DeploymentId=example`, `StorageRole=wal`, `AllowWalGrowth=true`, a non-root attachment and the registered filesystem identity. Recheck fresh [capacity observations](../sizing/capacity.md#automatic-growth-decision) under the lease. A 343 GiB disk with a 700 GiB ceiling and forecast below the minimum next step produces this immutable target.

```json
{
  "operationId": "grow-wal-0042-01",
  "volumeId": "vol-0123456789abcdef0",
  "volumeGeneration": 8,
  "instanceId": "i-0123456789abcdef0",
  "filesystemUuid": "89abcdef-0123-4567-89ab-cdef01234567",
  "originalGiB": 343,
  "targetGiB": 515,
  "ceilingGiB": 700
}
```

1. `DescribeVolumes` and `DescribeVolumesModifications` establish attachment, size and modification state. Check the rolling modification budget and current quotas. Persist the target before calling `ModifyVolume({VolumeId, Size: 515})`. Save its observed start time and target. If the response is lost, follow the trace below.
2. On `optimizing` or `completed`, verify the device and mount again. To avoid lock inversion, release the volume-only polling lease at generation 8 after persisting the outstanding modification, then acquire host and volume in order. Re-read the operation, attachment and generation. Bind the new volume generation 9 to the [filesystem action](../deployment/ubuntu.md#example-growth-decision). Other workers must adopt or block on that outstanding modification before making a new decision.
3. Run `GrowWal` with the verified identity and target. Check unchanged UUID, device size, greater XFS capacity and new CloudWatch measurements. Reconcile to `completed` before allowing another modification. A further 50% step would require 773 GiB here. Page on the cap even after the first successful growth.
4. `recoverWalVolume` claims the selected isolated replay host and same-zone volume in order. Verify the former owner is fenced and the device is available. Use `AttachVolume`, wait for the exact attachment, inspect the UUID and run `ReplayWal` for eligible queues only. Verify the [recovery evidence](../specifications/durability.md#recovery-ownership) before clean stop, unmount and detach. A parked or uncertain queue remains retained. Recovery cannot format or delete the volume.

## Lost response traces

| Interruption | Next observation | Proceed only when | Otherwise |
| --- | --- | --- | --- |
| `Invoke` accepted, dispatcher died before saving ARN | Read the work record and repeat the identical named start if still unresolved | Existing or new execution is bound to the same request | Block a mismatched name or payload |
| `EnterStandby` returned no activity ID | Inspect ASG activities, lifecycle and targets | The intended host alone entered Standby and both groups drained | Wait within budget, then isolate and alert. Never decrement twice |
| `activate-001` applied, `SendCommand` response lost | Match command history by target, document version and comment. Inspect journal and running service via a new observation | Original action completed under generation 18 and `r0042` is healthy | Do not restart blindly. Restore the prior revision only after the old action is fenced |
| Native refresh ID missing | Inspect recent refresh records and template, start window, target group and protected intent | Exactly one matching refresh exists | Do not start a competing refresh |
| `ModifyVolume` succeeded before checkpoint | Read current volume and latest modification | Same volume advanced from 343 to target 515 GiB | Poll through propagation. Block conflicting targets. Never recompute 50% from 515 |
| Filesystem result lost | Recheck UUID, block size and XFS capacity | Expected device and usable filesystem have grown | Retry only the filesystem action on the verified unchanged mount |
| Hook completion response lost | Re-read wait state and action identity | The intended transition completed and evidence is recorded | Continue servicing only the original live hook. Inspect retained state on expiry |
| Active pointer write response lost | Read parameter version, full reference and current operation | Candidate is present with the expected version transition | Preserve the lease and inspect write history. Never overwrite an unrelated active revision |

Run the reconciler every minute, prioritising hooks, stranded Standby hosts and low runway. Re-observe executions that stopped, timed out or entered a dead-letter queue. A blocked operation retains its evidence and alerts its owner through [monitoring](../specifications/monitoring.md). Use the [recovery runbook](../runbooks/operations.md#reconcile-automation) before a new attempt. Never convert a missed observation to success.
