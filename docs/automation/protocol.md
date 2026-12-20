# Durable controller protocol

This is the implementation contract for the six TypeScript Lambda durable functions in [workflows](workflows.md). The examples are synthetic fixtures for deployment `example` in account `111122223333`, Region `ap-southeast-2`. They describe a proposed change from `r0041` to `r0042`. ClickHouse and B remain active. A changes from enabled to disabled. No example is evidence of an AWS deployment.

## Read only the parts needed for a task

| Work | Start with | Stop and report if |
| --- | --- | --- |
| T42–T44 dispatch and locking | [Requests](#requests-and-named-executions), [ledger](#ledger-and-fencing), [retries](#deadlines-and-retries) | A second owner can cross the same mutation boundary. |
| T23–T24 draining | [Command contract](#ssm-command-contract), [hook timing](#lifecycle-events-and-draining), [broker checks](#msk-withdrawal-proof) | A shutdown can pass with unknown evidence. |
| T25–T27 release | [Start permits](#start-permits-and-route-changes), [release sequence](#release-sequence), [lost responses](#lost-response-traces) | A stale release can become active or a disabled route can restart. |
| T19 and T30 storage | [WAL operations](#wal-operations), [lost responses](#lost-response-traces) | The controller cannot prove volume identity, permitted size or exclusive ownership. |
| T45–T48 verification | [Lost responses](#lost-response-traces), [V15–V17](../testing/scenarios.md#v15-durable-replay-and-retries) | The test records SDK calls without checking the resulting state. |

Every mutation follows the same order. **Record an intent under the current lease, check the real target, issue the call, observe the effect independently, then record the outcome under the same generation.** An unknown response leads to inspection. A later execution may adopt a matching effect. It cannot assume that nothing happened.

## Requests and named executions

The publisher stages versioned artifacts in S3. A staged reference grants no deployment authority. After Automation is installed it submits a [release](../specifications/configuration.md#release-operations) reference through the controller's registration API. The controller authenticates the publishing principal, validates the deployment and revision, fetches the exact object versions, verifies their digests and compatibility and conditionally records the immutable release. Invoke the versioned `registrationAliasArn` synchronously with IAM-authenticated `RegistrationRequest`. Require deployment-scoped publisher authority, validate the key under the assigned bucket prefix, compare the predecessor and require recorded approvals. On an identical retry return the existing verified receipt even if promotion intervened. Reject conflicting contents. Return the deployment ID, canonical candidate and immutable ledger key. Registration confers no deployment authority. Only the deployment dispatcher at `deploymentAliasArn` accepts a `DeploymentRequest` from an authorized deployer. The dispatcher invokes the internal `workflowAliases.deployConfiguration` with a ledger-backed `WorkRef`, as shown below. The other five durable functions also accept only internal work from trusted dispatchers or the parent controller. Treat event payloads as selectors and resolve resources from deployment inventory. The [worked release](../specifications/release-example.md) provides the corresponding manifest and delivery fixtures.

```ts
type DeploymentRequest = {
  schemaVersion: 1
  deploymentId: string
  operationId: string
  expectedRevision: string | null
  revision: string
  strategy: "bootstrap" | "ssm" | "instance-refresh"
}

type ManifestRef = {
  revision: string
  manifestKey: string
  versionId: string
  sha256: string
}

type RegistrationRequest = {
  schemaVersion: 1
  deploymentId: string
  expectedRevision: string | null
  candidate: ManifestRef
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

The authorized deployer submits this request.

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

1. Reject unknown fields, unauthorised deployments, invalid release identifiers and incompatible strategies. Resolve immutable references from the release ledger. Only `bootstrap` takes a null predecessor. Check initial absence of the active parameter and empty groups when admitting new work, after duplicate resolution. Reject a supplied S3 URL, shell script, host list or IAM role.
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

Create the child and its immutable membership receipt in one transaction. The receipt binds the child to the parent, input, inherited claims, deadline, target and exact invocation bytes. A missing work row with an existing receipt prevents recreation. Give a new dispatcher 15 seconds to record its execution ARN while continuing hook heartbeats. After expiry, use only [independent observation](../implementation/reconciliation.md#inspect-work-and-recovery). Keep unresolved operations and their storage protected.

## Ledger and fencing

Use the retained table `otel-example-control` in the selected account and Region. The partition and sort keys `pk` and `sk` are strings. Examples below use DynamoDB DocumentClient values. Use the base table with consistent reads for decisions. Indexes or a scheduled inventory may discover candidates but cannot authorise changes.

| Partition | Sort key | Required state |
| --- | --- | --- |
| `RELEASE#example` | `REV#r0042` | Immutable manifest reference and compatibility record |
| `HOST#example#i-0123456789abcdef0` | `RECEIPT#deploy-r0042-01#stage-001` | Sanitised, controller-validated result of one host action |
| `DEPLOY#example` | `OP#deploy-r0042-01` | Request, fingerprint, phase, attempt, deadline, last verified result |
| `DEPLOY#example` | `PENDING` | Operation, rollout generation, predecessor, candidate, allowed delivery routes and fleet overrides |
| `DEPLOY#example` | `ROUTES` | Permanent route generation, allowed destinations, permitted ingress flags and phase |
| `DEPLOY#example` | `GRANT#deploy-r0042-01#ingress#i-0123456789abcdef0` | Pending approval, grant generation, target binding and per-unit use |
| `DEPLOY#example` | `START#i-0123456789abcdef0#start-0042-01` | One start permit and its observed process or abort disposition |
| `DEPLOY#example` | `SLOT#i-0123456789abcdef0#collector` | Outstanding start or running process for this instance and unit |
| `DEPLOY#example` | `INTENT#i-0123456789abcdef0#deploy-r0042-01#stage-001` | Non-secret, host-readable projection of the exact action, identity, phase and lease requirements |
| `DEPLOY#example` | `LOCK#ROLLOUT` | Rollout owner, generation and expiry |
| `DEPLOY#example` | `LOCK#HOST#i-0123456789abcdef0` | Host owner, generation and expiry |
| `DEPLOY#example` | `LOCK#WAL#vol-0123456789abcdef0` | Exclusive growth or recovery owner, generation and expiry |
| `DEPLOY#example` | `WAL#vol-0123456789abcdef0` | Attachment, zone, UUID, binary, per-signal queue identities, parked routes and recovery owner |
| `DEPLOY#example` | `RECOVERY_LAUNCH#recover-1` | One launch per recovery operation. Bind the action, work attempt, approval, client token, template, network, original owner, source, snapshot and zone before issuing the request. Record a confirmed allocation ID even if validation fails. Track `ISSUING`, `OBSERVED` and `REGISTERED` for accounting only. |
| `DEPLOY#example` | `RECOVERY#i-0123456789abcdef0` | Recovery instance and operation, attempt, launch token reference, historical revision and digest, offline reader binding, source, snapshot, approved purposes, copy and replay IDs, derived config reference, approved destination IDs, credential references and `credentialVersions`, route and recovery generations, recovery authorization, phase and expiry. No secrets. |
| `DEPLOY#example` | `ENROLL#i-0123456789abcdef0` | One creation-only intent, approved new volume ID, creation identity, former boot, host and volume generations, phase, deadline and stage-only target |
| `DEPLOY#example` | `GROUP#example.a.traces#3` | Cluster and topic identity, partition 3, expected committed next offset, retained bounds, observed membership and time |
| `HOOKTOKEN#example` | `ATTEMPT#termination-0042` | Encrypted token, hook and group, instance ID, transition, observed wait and terminal disposition. Only the hook action handler can use the token. |
| `DEPLOY#example` | `HOOK#i-0123456789abcdef0#terminate` | Hook attempt identifier, observed wait state, deadline and last heartbeat. No token |
| `OP#example#deploy-r0042-01` | `WORK#root#1` | Function, canonical invocation bytes, name, ARN, phase, progress and outcome |
| `OP#example#deploy-r0042-01` | `CHILD#1#update-ingress` | Child attempt, work ID and fingerprint of the immutable dispatch |
| `OP#example#deploy-r0042-01` | `OBSERVATION#root#1` | Execution ARN and first consecutive failed status read, if unresolved |
| `OP#example#deploy-r0042-01` | `STATUS#root#1` | Independently verified terminal service status, attempt, time and any incident reason |
| `OP#example#deploy-r0042-01` | `ACTION#stage-001` | Immutable action intent, expected identity, generation, attempt, deadline, service IDs and observed disposition |

Use one row per work attempt and external action. Avoid a growing array of commands on the parent. A stable action ID identifies one intended effect. A later observation uses a new ID. Reserve an action ID for one target only.

### Partition access

- Restrict table access by [DynamoDB leading partition keys](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/specifying-conditions.html). A sort-key prefix is not an IAM boundary. Deny unscoped scans, index reads, streams, batch or transactional paths that bypass the boundary. Treat all of `DEPLOY#example` as host-readable, non-secret coordination state. Only controller roles mutate it. Permit bootstrap to make consistent `GetItem` calls for the approved deployment and release partitions, including `PENDING`, `ROUTES`, `LOCK#…`, its intent and its assigned permit. Never grant the host direct ledger writes or access to `OP#…`.
- The registration handler alone inserts `REV#r0042` with `attribute_not_exists(pk)`. Accept a duplicate only after comparing the complete immutable record. Neither publishers nor hosts receive table mutation permissions. The controller records a host receipt only after checking the individual SSM invocation and expected action. Insert conditionally, compare duplicates and reject contradictory observations. A receipt cannot grant a permit, renew a lease or authorise a release.
- Automation's dedicated hook action handler verifies the restricted event source and wait, encrypts the token with a dedicated KMS key and fixed deployment and attempt context, and conditionally stores it under `HOOKTOKEN#example`. Keep this partition outside every host grant. Deduplicate by verified attempt and token, without copying the token into downstream work. A validated internal request supplies the attempt reference and a heartbeat or completion decision. The handler checks the current wait, attempt, deadline and durable decision again before acting. Retire ciphertext after final reconciliation per the audit policy. Only the privileged hook handler may resolve them to heartbeat or complete that attempt. Use encryption with a dedicated access policy. Keep tokens out of receipts, workflow inputs, checkpoint results, ordinary logs and failure messages. Restrict and encrypt raw event delivery and its failure channel. Reconcile by attempt reference.

### Acquire, renew and release

Acquire rollout, then host, then volume when more than one is required. A child receives the parent's generation and cannot reacquire that lease. A standalone termination or storage recovery creates its own operation. A real termination supersedes maintenance only after the maintenance actions are fenced. Continue heartbeats during conflict resolution. Independent WAL growth does not require a rollout lease.

Keep the host lock out of background pressure checks and EBS polling. Yield elective, low-pressure inspection and maintenance to termination, recovery or an urgent extension. Queue pending host mutations by priority and then original request time. Service the oldest safe pending growth before beginning another elective batch. During a long drain the owner must either delegate the filesystem step to `expandWalVolume` under an explicit child intent for the current host generation or reach a safe handoff and yield. Pause conflicting actions, keep parent renewals active and bind the growth child to the exact verified attached volume and its separately held lease. Only the growth role may dispatch `GrowWal-v3`. The drain worker never obtains that permission. Recheck pressure every minute and page on missed progress, conflicting detach or insufficient runway. Never break a live lock to speed up growth.

Strongly read the lock and persist a unique claim ID, work ID, work attempt and expected generation before issuance. Acquire with a single `TransactWriteItems` containing distinct items. Check that the operation and work attempt are current, active and within deadline, check any parent leases, conditionally put a non-reusable `CLAIM#claim-018` receipt in the operation partition and update the lock. Bind the receipt to the exact key, attempt, prior and new generation, owner and expiry. The example below is only the `Update` member at Unix second `1797724800` for released generation 17. Use `attribute_not_exists(pk)` instead of the entire condition and `:next = 1` only for a verified never-created key. Omit the unused `:prior` value in that case. Never recreate a previously known missing lock.

```json
{
  "TableName": "otel-example-control",
  "Key": {"pk":"DEPLOY#example","sk":"LOCK#HOST#i-0123456789abcdef0"},
  "ConditionExpression": "attribute_not_exists(#owner) AND #gen = :prior",
  "UpdateExpression": "SET #owner = :op, #gen = :next, #exp = :until, #work = :w, #attempt = :a, #claim = :c",
  "ExpressionAttributeNames": {"#owner":"owner","#gen":"generation","#exp":"expiresAt","#work":"workId","#attempt":"attempt","#claim":"claimId"},
  "ExpressionAttributeValues": {":op":"deploy-r0042-01",":prior":17,":next":18,":until":1797724980,":w":"root",":a":1,":c":"claim-018"}
}
```

Store Unix seconds as numbers. Use a 180-second lease with renewal at least once every 60 seconds. Obtain time inside a new durable step. Require more than 60 seconds remaining before a new side effect. After success or an ambiguous acquire, strongly read the receipt, lease and current work. Adopt only a live exact match. A receipt with a released or superseded lock proves past acquisition only. A delayed duplicate can neither increment a released generation nor reacquire for completed work. Apply the same attempt and receipt controls to takeover. Never reset a generation. Never TTL-delete a lock row.

| Transition | Condition expression | Update expression |
| --- | --- | --- |
| Renew | `#owner = :op AND #work = :w AND #attempt = :a AND #claim = :c AND #gen = :g AND #exp = :before AND #exp > :now AND #exp < :until` | `SET #exp = :until` |
| Release after all actions settle | `#owner = :op AND #work = :w AND #attempt = :a AND #claim = :c AND #gen = :g AND #exp = :before AND #exp > :now` | `REMOVE #owner, #exp, #work, #attempt, #claim` |
| Take over a proven stopped writer | `#owner = :old AND #work = :oldW AND #attempt = :oldA AND #claim = :oldC AND #gen = :oldG AND #exp = :oldExpiry AND #exp <= :now` | `SET #owner = :op, #gen = #gen + :one, #exp = :until, #work = :w, #attempt = :a, #claim = :c` |

Persist `:before`, `:until` and the attempt for each renewal. On a lost response or failed condition, strongly read the lease. Adopt an already renewed expiry at or beyond `:until` only for the same live owner, attempt and generation. Retry the unchanged mutation only while the exact prior expiry is live. For release, transact the lease change with a durable release receipt for that key, operation, attempt and generation. Adopt that receipt even if a successor now holds the lease. Without it, reconcile an absent owner or changed generation and never clear a successor's lock.

Expiry alone never permits takeover. Confirm the previous execution is stopped or irreversibly fenced, inspect outstanding commands and external effects, and persist recovery proof. Use a transaction that checks that proof and updates the lease against the exact observed values. A failed comparison forces a new read. A live writer, conflicting attachment or ambiguous in-flight mutation leaves the resource blocked. A resumed old attempt cannot use a newer generation belonging to the same operation.

When replaying a release, skip renewal only for the claim being released. Check its complete receipt, including whether completion was committed with the release. Check the current work, its parent and every outer claim again. A matching receipt permits the original step to return without rerunning completion or touching a successor.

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

Transition `PREPARED → ISSUING` under the same checks **before** the API call. For a host action, write its `INTENT#…` projection in the same transaction and change or close that projection atomically on every subsequent transition. Include only the verb, bound identifiers, generations, approved parameters, phase, applicable permit IDs and deadline. A fenced attempt seeing `ISSUING` must reconcile before another call. Save the returned service ID and advance to `OBSERVING`. Move to `VERIFIED` only with independent evidence. Use `BLOCKED` for ambiguous effects and `FAILED` for proven failures. Include the equivalent volume generation check for storage actions. A new attempt must not repurpose an old record to authorise a different effect.

Keep the conditional claim and service call in one durable step. If a parent renewal wins before the claim, retry with fresh authority. If the claim is already recorded, inspect the original effect. Record the acknowledgement in a separate conditional step so retrying that write cannot repeat the call. Stop polling at the earliest applicable cutoff and reserve 20 seconds before the work deadline for a terminal record. After the polling window, accept only a matching receipt already committed or preserve uncertainty. A blocked action retains its outstanding lease entry. Close the exact host projection only under the original live claims. Preserve the projection if ownership or identity is uncertain.

## Start permits and route changes

Apply this gate to **every** Collector and forwarder start. Launch hooks, reboot, process failure, Standby activation, rollback, scale-out and isolated replay all use it. No implicit restart is allowed. A committed revision, a previous successful start or the absence of `PENDING` grants no permission to start.

1. The controller handling the launch, host operation or recovery owns the host lease. On an unexpected exit the minute reconciler initiates inspection. The host prepares the unit without opening a queue, joining Kafka or accepting traffic. A fenced `inspect` returns a record for each required unit with boot ID, distinct one-use local challenge, unit, intended revision, effective routes, storage identity and any previous process. Persist the challenge on that boot under the privileged local action lock. Resolve an existing unit slot before issuing another permit.
2. Read `ROUTES` and `PENDING` consistently. Apply the [isolated replay branch](#isolated-replay-permits) only for an approved recovery instance. For other hosts check the active reference or [bootstrap intent](#bootstrap-only), authorised role and revision, current host and any rollout or volume leases, exact rendered routes and allowed ingress flags. Check the [WAL opening rules](#wal-open-and-replay) and [ClickHouse startup guard](../deployment/ubuntu.md#service-ordering) before admitting a writer. An old SSM boot with incompatible flags or delivery paths stays isolated. Never silently relabel the old graph as the new revision.
3. Repeat this registration for each unit. If forwarding is required complete forwarder activation and verify `Type=notify` readiness and expected listeners before granting the Collector its own permit. Skip a nonexistent forwarder. On a stale challenge, prepare or restage under a new authorized action and local lock, then read the fresh challenge through inspection. Register **before** the host can start. Use one `TransactWriteItems` to check the observed route generation and phase, the observed pending operation and generation or its absence, applicable leases and authorised work phase. Insert the permit and reserve its unit slot with conditional puts. Under a WAL lease, conditionally advance its disposition to `OPEN` for the Collector in this same transaction. Record the source and eligible queues for replay. Bind the permit ID into the host's action projection or the launch preparation record.

   ```text
   ROUTES ConditionCheck   #rg = :observedRouteGeneration AND #phase = :observedPhase
   PENDING if present      #op = :op AND #gen = :rolloutGeneration AND #gs = :openGrants AND #gg = :grantGeneration
   GRANT when pending      #instance = :host AND #gg = :grantGeneration AND #role = :role AND #phase = :approved
   PENDING if absent       attribute_not_exists(pk)
   START Put               attribute_not_exists(pk)
   SLOT Put                attribute_not_exists(pk)
   WAL Update condition    #disposition = :expected AND #owner = :writer AND #uuid = :uuid
   WAL Update expression   SET #disposition = :open, #startId = :startId
   ```

   For serving fleets select one `PENDING` condition matching the observed state. Only an isolated replay replaces all `PENDING` and `GRANT` checks with the recovery checks below. Never accept either state in the same request. Here `#rg` means `routeGeneration`. Bind `:expected` only to an eligible opening state. A conflicting transaction requires a full re-evaluation. On a lost reply read the exact permit, slot and WAL row before doing anything else.
4. The controller publishes a non-secret permit with `state = STARTING`, `instanceId`, `unit`, `startId`, `bootId`, `challenge`, `operationId`, `hostGeneration`, `routeGeneration`, pending grant generation and approval ID when applicable, revision, approved graph digest, route set, applicable volume identity and an absolute 120-second start deadline. For an empty EBS Collector include a unique synthetic `probeId`. During launch, the post-preparation launcher polls the assigned slot and permit every 5 seconds. The launch observer issues inspection as soon as SSM is online, keeps hook heartbeats independent and blocks on failure within the 10-minute registration budget. Do not wait for the service to be healthy before issuing its permit.
5. Immediately before exec the [host helper](../deployment/ubuntu.md#service-ordering) checks the live permit, slot, current generation, route set and ownership, then durably consumes the local challenge once. Confirm the actual boot, systemd invocation, process, graph and listeners by a fresh inspection. Require the corresponding broker evidence for a joined group. For an empty EBS start, the root `otel-admission.service` sends a synthetic probe only through the dedicated main-only loopback receiver after the first scrape. Keep network access closed. For empty EBS verify the [bound marker verdict](../specifications/collector.md#empty-ebs-marker-verification) against a fresh inspection. Commit `PASS` with `RUNNING` before local admission. The admission service checks that binding, controls the local firewall and provides the readiness receipt. Verify opening with a subsequent `inspect` before launch completion. On workers capable of immediate sends require the [sender accounting](../specifications/monitoring.md#sender-accounting) handshake before dispatch. Conditionally move `STARTING → RUNNING` only under that same route generation and matching slot. Release the short operation leases after verification. Keep the slot until verified exit. A consumed or lost permit cannot start a second process.

If the `RUNNING` transition commits but the checkpoint is lost, compare the entire permit and slot. Check routes, grants, current release or replay authority and the bound WAL or broker baseline. Reinspect the live boot, systemd invocation, PID, process start time, graph and readiness. Recheck the conditional guards after inspection. Reject a replaced, expired or revoked writer even if the earlier inspection passed.

### Isolated replay permits

Only `recoverWalVolume` in replay mode can request this branch. Require a separately authorized, isolated, non-ASG recovery host with no live admission. It is independent of rollout grants. A blocked rollout may continue to forbid fleet changes while the operator recovers eligible backlog. Never infer recovery authority from a stalled deployment or from the absence of a pending operation.

1. Keep the same transactional `ROUTES` check, one-use starts, slots, host lease, work attempt and WAL checks. Replace the fleet-specific `PENDING` and `GRANT` checks with exact conditions on `RECOVERY#<instance>`, the source claim, and host, source and clone leases. Require current recovery authorization, generation, attempt, instance and boot, phase `REPLAY_READY`, protected lineage, verified mount, graph and credential digests, destinations and deadline. Combine conditions and updates on the same item. Reserve each unit once. Only the Collector permit advances the replay clone and projection to `OPEN`.
2. Reject any disabled, closing or unapproved route. For a mixed queue inventory select only the approved subset before staging. Recheck the matching phase for each unit at execution and observation, including the same Collector start ID for `OPEN`. Keep replay slots visible to route closure. A recovery hold, changed route generation or revoked credentials blocks new grants and triggers reconciliation of active work.
3. No standby, bootstrap or fleet host may use this exception. Neither replay permits nor successful recovery clear a rollout hold. Require a separate audited deployment decision.

### Authorize one host

Every pending strategy starts with a monotonic `grantGeneration` and `grantsState`. Only the deployment controller or explicitly delegated refresh owner may approve a launch or maintenance target. Store a `GRANT#<operation>#<role>#<instance>` row in the deployment partition. Bind that grant to the exact boot or launch attempt, template, revision, role, route and grant generations, phase, expiry, required units and action identities. Never delegate self-approval to the launch observer. For bootstrap admit the verified desired inventory. For maintenance name the next host. For a rolling refresh allow only one uncompleted replacement per fleet and require the canary verdict before the next one.

1. Under the parent lease transact the current open gate and the fleet's unused allowance into one host grant. Track the occupied slot on `PENDING` or a separate per-fleet row with an exact conditional update. Retain it until the launch, old-host disposition, health and checkpoint checks settle. On an unexpected scale-out reconcile it explicitly before approving a start. A denied launch still needs heartbeats and a bounded safe outcome.
2. The [permit transaction](#start-permits-and-route-changes) checks the gate, grant and exact binding for each unit. Advance that unit's grant conditionally in the same transaction to prevent reuse. The grant line above is the condition on this update. No pending operation uses the ordinary active-pointer path. Before exec and at readiness recheck the gate, expiry and attempt.
3. On alarm, failed drain, canary failure or uncertainty the controller or independent watchdog conditionally sets `grantsState=BLOCKED` and increments `grantGeneration` for that operation. This action needs no failing worker's lease. Reject all previous grants. Reconcile any already-issued permit or raced process under the [closure protocol](#close-a-route-without-racing-a-join). Only a fenced controller after verified recovery or explicit compensation may open a new generation. Never unblock by deleting the pending record.

### Close a route without racing a join

1. Initialise `ROUTES` before the first launch. Every change to admission policy increments its independent, monotonic `routeGeneration`, even on rollback. When disabling A, the rollout owner transactionally advances this generation and writes `PENDING` with `allowedDestinations = ["main","b"]`. Check the previous route generation and rollout owner. Reject new grants naming A. Hold MSK ingress flag cutover until A has withdrawn. Existing approved processes may still work until their role-specific cutover. Account for traffic from these processes until they actually stop.
2. After the advance strongly query every page of `SLOT#` in the base deployment partition and fetch only its referenced `START#` keys with consistent reads. Bound live slots by enrolled hosts and units including recovery and retained hosts. Block on missing references or unbounded inventory. Only remove a slot transactionally with a verified terminal disposition after all possible effects settle. Archive terminal permits outside the active lookup after reconciliation under the evidence retention policy. Never expire unresolved slots or permits. Repeat the inventory comparison after fencing concurrent changes. Reconcile old grants against running processes, queued systemd jobs, booting hosts, replay owners, commands and broker membership. Registration either preceded the transaction and is visible, or its condition failed. A grant consumed just before the fence may fork **after** it. A missing member, expired grant, absent SSM response or missing PID at one instant cannot prove abort.
3. For each obsolete starter, revoke under its slot and require a fresh host acknowledgement under the same local lock. Seal the challenge against reuse, cancel queued starts and prove all affected jobs, child processes and sockets gone. If it started, isolate and perform the role's actual withdrawal. If unreachable, require definitive compute fencing and storage and broker reconciliation. Until proved, keep the slot unresolved and block the change. Record `ABORTED` for proven non-start or `STOPPED` for proven exit and free the matching slot transactionally. Leave `OPEN` WALs uncertain until separately reconciled.
4. For MSK, require [independent withdrawal proof](#msk-withdrawal-proof) for every disabled group. For EBS, stop affected old writers through their per-host drain and preserve parked queues. The termination hook requests no parking itself. Under the host lease intersect the pending disablement with the running writer's routes. Recheck the authorization before stop and final disposition. A spare already serving the rollback revision drains all its own routes. Recheck all old slots and the current generation before allowing the new ingress flags or marking cutover complete. A surviving authorised process on an unaffected route must have a verified identity and unchanged effective permissions. Keep the destination closed in permanent `ROUTES` after deleting `PENDING`. On enable, advance the generation to authorise eligible workers first, verify the original offsets and filters, then advance it to permit new ingress assignments. Reconcile racing starts at each transition.

## Deadlines and retries

Run `withDurableExecution` on Node.js 24. Record absolute deadlines once in the ledger. Use one named `context.step` per observation, conditional state change or external action. A replay returns the recorded result for a completed step. Use a new step name per polling round. Place nondeterministic decisions, including time and jitter, inside steps. Never sleep inside the handler or hold an SDK request open while waiting for a command.

```ts
// Sketch inside a durable handler. readStatus returns a bounded, redacted snapshot.
for (let poll = 0; poll < 60; poll += 1) {
  const snapshot = await context.step("observe-command-" + poll, async () =>
    readStatus(work, poll))
  if (snapshot.disposition === "BLOCKED" || snapshot.expired) return block(snapshot)
  if (snapshot.disposition === "VERIFIED") return snapshot
  await context.wait({ seconds: 5 })
}
return block({ reasonCode: "POLL_BUDGET_EXHAUSTED" })
```

Here `block` constructs a result. Persist that result in a separate fenced step. Recheck the original deadline before committing success. Each poll loop must service lease renewals and pending hook heartbeats before the next wait. Use [durable waits](https://docs.aws.amazon.com/durable-execution/sdk-reference/operations/wait/) and do not mix nondurable timers or background promises with the replay loop.

The 120-second Lambda invocation budget covers one bounded slice of the durable execution. Check remaining runtime inside each new step. Budget at most 20 seconds of work in that step and keep 10 seconds for checkpoint and exit. If less than 30 seconds remain, return a recorded yield decision before any effect, wait durably and re-evaluate under a new step name. Split retries, pagination and multi-service observations across steps as needed. Cap a wait at the nearest poll, renewal or heartbeat deadline. A hook owner prioritises its heartbeat before a 20-second step could cross the 30-second cadence. The controller checks long-running SSM, snapshot and broker work in short observations. Dispatch durable child workflows asynchronously and observe their recorded outcomes. A named step may call a [synchronous control handler](../architecture/cdk-contract.md#restricted-control-handlers) such as `verifyMarkers` for one bounded observation. Limit the call to five seconds within the remaining step, permit, renewal and heartbeat budgets. On timeout leave the verdict unknown. Recheck the identity and original deadline before another observation. Never block a handler while waiting for the next sample.

| Condition | Required behavior |
| --- | --- |
| Read throttled, temporary network failure or service unavailable | Allow three total attempts with 1 and 2 second backoff and up to 1 second recorded jitter. Bound each call to 5 seconds. Do not stack SDK and workflow retry budgets. Yield to a due heartbeat. |
| Mutation timed out or response lost | Disable automatic retries of a non-idempotent call. Re-enter its intent through the reconciliation rule below. Retry only if no effect is proven or the same logical effect is protected independently. |
| Expected propagation delay | Poll SSM every 5 seconds, ASG and targets every 15 seconds and EBS every 30 seconds. Do not convert a missing result to success. |
| Access denied, unsupported release, checksum mismatch, invalid owner or wrong disk | Stop before mutation. Persist a sanitised reason and page. |
| Deadline or polling budget exhausted | Stop scheduling new changes, preserve or compensate through verified state, then escalate. An expired attempt cannot extend its own business deadline. |

Use a 120-second command intent window, a 5-minute observation budget per command, a 10-minute registration budget, a 15-minute local drain deadline and a 12-hour volume modification observation budget. The earliest applicable deadline wins. A late volume change remains under scheduled observation. Reconciliation must never grant a new drain window to an existing hook. Cap each durable execution at 20,000 scheduled operations or 64 MiB of accumulated checkpoint payload, whichever arrives first. Persist progress and stop safely before the [service quota](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html). Keep heartbeat duties active until transferred or completed.

Reserve the last 32 operations and 2 MiB for finishing the worker. Charge every retry, yield and wait to the same budget as its step. Even a final retry must fit within both absolute limits.

Use a 72-hour parent deployment execution and a 24-hour execution per refresh or SSM child. Before changing capacity project each sequential host's registration, target deregistration, drain, shutdown, activation, readiness and warmup, plus checkpoint, bake, reconciliation and rollback windows. Check both wall time and scheduled operation limits, including renewals and watchdog work. Reject a plan that cannot fit with margin or split it into approved bounded work attempts with persisted inventory. Never reset a business deadline. Stop progression before exhausting any budget, preserve the fence and hand off outstanding work to the independent reconciler.

For `recoverWalVolume` set the execution timeout to 24 hours. Between long-running observations use five-minute durable waits only after releasing short mutation leases. Preserve exclusive source, clone and worker claims and active slots. Reacquire leases in order for changes. Before the deadline or history limit, hand off to a reconciled successor that observes the same attempt's resources, never a second writer. The minute watchdog covers stranded work. Command and heartbeat deadlines still apply.

## SSM command contract

Use immutable, account-owned Command documents with schema 2.2 and one `aws:runShellScript` step named `control`. Each document executes a fixed verb of `/usr/local/sbin/otel-control`. Use typed string parameters, allowlisted values or anchored patterns and [environment interpolation](https://docs.aws.amazon.com/systems-manager/latest/userguide/documents-command-ssm-plugin-reference.html). Interpolate no input into shell source. The [Ubuntu host specification](../deployment/ubuntu.md) defines local identity checks, the action journal and systemd behavior.

All documents take `DeploymentId`, `OperationId`, `ActionId` and `HostGeneration`. Verify those fields, the intent, caller and applicable leases even for `inspect`. Inspection is read-only and takes no `ExpectedRevision`. Return both units' actual prepared, installed, staged, stopped and running state, pending challenges or explicit unknowns, even during a failed boot or after a lost activation response. Never treat a mismatch as activation success. All mutations take `ExpectedRevision` for the addressed unit. For stage use the Collector as the anchor. For a forwarder absent in the predecessor, require the recorded predecessor revision and proof of absence. A forwarder transition never changes the Collector's expected revision. Resolve each unit from its permit-bound absolute path. For recovery use the historical revision specified in the current recovery projection. On a serving host pin the actual unit revision. For a stopped host bind the expected revision to the verified preparation record, including the staged revision on first boot or the last stopped revision during an in-place change. Check the separate target `Revision` against the staged artifact on activation. Require explicit preparation state and report no serving revision. Pass decimal numbers as strings. Volume actions also require `VolumeId`, `VolumeGeneration` and `FilesystemUuid`. For offline inspection these identify the inspection copy, its generation and expected filesystem. The `-v3` suffix identifies this reviewed document release. Each name has exactly one SSM version, `"1"`. IAM authorises a document resource, so a version argument alone cannot constrain the caller. Allow each dispatcher only its exact ARNs from the table and its assigned EC2 targets. Deny update, default-version changes, deletion and recreation of approved names. Publish changes under new immutable names, review the new ARN allowlist and keep required predecessors available until work settles.

| Exact document ARN | Verb | Extra parameters and success evidence |
| --- | --- | --- |
| `arn:aws:ssm:ap-southeast-2:111122223333:document/otel-example-StageRevision-v3` | `stage` | `Revision`. Verified artifact, compatible renderer, successful validation and unchanged serving release |
| `arn:aws:ssm:ap-southeast-2:111122223333:document/otel-example-InspectCollector-v3` | `inspect` | Current boot, unit and process identity or preparation challenge, revision, storage or group state, sample time, readiness and local counters |
| `arn:aws:ssm:ap-southeast-2:111122223333:document/otel-example-StopCollector-v3` | `stop` | Ledger contains a valid drain decision, start cancellation or MSK withdrawal request. Confirm job and process disposition |
| `arn:aws:ssm:ap-southeast-2:111122223333:document/otel-example-ActivateRevision-v3` | `activate` | `Revision`. Require current start permits, verify staged target, actual serving release and required listeners. Rollback uses a fresh action and permits |
| `arn:aws:ssm:ap-southeast-2:111122223333:document/otel-example-GrowWal-v3` | `grow-wal` | Volume parameters and `TargetGiB`. Check new block size and usable XFS capacity on the same UUID |
| `arn:aws:ssm:ap-southeast-2:111122223333:document/otel-example-UnmountWal-v3` | `unmount-wal` | Volume parameters. Require stopped and fenced writer, no holders, verified unmount and persistent restart prohibition |
| `arn:aws:ssm:ap-southeast-2:111122223333:document/otel-example-InspectWalCopy-v3` | `inspect-wal-copy` | Volume parameters, `SnapshotId` and `SourceVolumeId`. Verify disposable copy lineage, launch only the fenced offline reader and collect final evidence through `inspect`. No Collector. |
| `arn:aws:ssm:ap-southeast-2:111122223333:document/otel-example-ReplayWal-v3` | `replay-wal` | Clone volume parameters. Require exactly one trusted phase per action ID. `PREPARE_MOUNT` only mounts the replay clone. `START_UNIT` requires the verified mount, approved layout, eligible routes and a current unit permit |

Only for unit starts, when a forwarder is needed, dispatch `activate` or `replay-wal` once per unit under separate action IDs and one-unit intents. Verify the forwarder listener receipt and actual readiness before granting the Collector. Only the Collector action may open a WAL or report serving readiness. Complete process evidence and any marker gate through separate inspection. Do not hold a command waiting on a subsequent command.

For the [SendCommand comment](https://docs.aws.amazon.com/systems-manager/latest/APIReference/API_SendCommand.html), use `OperationId/ActionId` if at most 100 ASCII characters. Otherwise use `otel-` plus the full 64 lowercase hexadecimal characters of SHA-256 over that UTF-8 string. Persist the exact comment with the intent. Match the command target, document, version, complete parameters and journal as well as the comment. A comment alone cannot authorize adoption.

At registration, verify the deployed content and store its reviewed SHA-256 and SSM's `DescribeDocument` version 1 hash. Require `HashType = Sha256`, the expected owner, one version and exact hash agreement with the approved service digest before dispatch. Send the approved service hash. This synthetic [SendCommand](https://docs.aws.amazon.com/systems-manager/latest/APIReference/API_SendCommand.html) example assumes the service hash equals the SHA-256 of the [stage YAML](../deployment/ubuntu.md#ssm-action-boundary) in UTF-8 with LF endings and a final LF. Never substitute an unreviewed service response for a missing approved hash.

```json
{
  "DocumentName": "arn:aws:ssm:ap-southeast-2:111122223333:document/otel-example-StageRevision-v3",
  "DocumentVersion": "1",
  "DocumentHashType": "Sha256",
  "DocumentHash": "af34808cd79da0ce6bf080cf0164299a0a22b7464179d9e069743137553fc8d6",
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
4. Parse a bounded JSON result, validate identities and retain only allowlisted fields. Reject extra output or invalid types without logging raw stdout or stderr. The controller writes the matching `HOST#…` receipt. Independently inspect the effect before advancement. A sample successful stage response has this shape.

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

1. Verify current wait state through `DescribeAutoScalingInstances` and hook configuration through `DescribeLifecycleHooks`. The privileged hook action handler sends `RecordLifecycleActionHeartbeat` immediately with the matching group, hook and token. Deduplicate by verified hook attempt, not EventBridge event ID. A duplicate must join the existing deadline. A stale token cannot complete a newer action. Record the start of completion in the same conditional write that claims it. Allow at most 30 seconds for that completion within the original deadline. Continue to enforce the separate 60-second bound on heartbeat gaps. If a completion reply is lost, the running worker checks its immutable decision and requests observation of that exact attempt. The sealed handler may acknowledge a claimed `CONTINUE` only with matching Auto Scaling observations and positive EC2 evidence of service or termination. A missing member alone proves neither. Never repeat the call, switch to another verdict or replace the original failure with a fallback error.
2. Use a 300-second hook timeout. While waiting, target a heartbeat every 30 seconds, require no more than 60 seconds between successes and raise an incident on a missed bound. Dispatch a separate `refreshCollectors` work item with `mode = observe-launch` for each verified `Pending:Wait`, including independent scale-out. This mode services one launch hook and must reject all refresh mutations. For termination, `drainCollector` owns polling. The one-minute discovery pass is a backstop. Never rely on a Lambda checkpoint or SSM command to send an ASG heartbeat.
3. The discovery pass looks for unmatched wait states even when no event arrives. For verified event loss, bind an observed wait to a fresh hook attempt in the ledger. Use `InstanceId` in place of a missing token only for the verified group, single matching hook and same live wait. Require an inventory observation no more than 60 seconds old showing that the member was serving or in Standby before termination, or absent before launch. Use that observation as a conservative start bound. Join a delayed event to the same attempt and keep the earlier start, the original first heartbeat and the largest observed gap. A first delivery over 60 seconds late without a timely heartbeat records a missed attempt and fences admission even if the service has already expired the wait. If identity remains ambiguous, preserve and alert.
4. For `otel-example-launch`, complete [WAL enrolment](../deployment/ubuntu.md#verify-the-nitro-disk-before-mounting) in EBS mode and [start registration](#start-permits-and-route-changes) in all modes. Verify local bootstrap, observed revision, storage identity, required delivery guards and readiness. Call `CompleteLifecycleAction` with `CONTINUE` only when locally ready. Verify subsequent registration separately. On launch failure use `ABANDON` and reconcile any outstanding starts and retained storage. A launch cannot wait for NLB registration while still in its hook.
5. For [termination](https://docs.aws.amazon.com/autoscaling/ec2/userguide/lifecycle-hooks-overview.html), confirm both ingress targets completed deregistration, including the 180-second connection retirement window. Under the host lease, observe no active ingress connections on 4317 and 4318, excluding `LISTEN` and `TIME_WAIT`. Open the local gate once for the configured `drainTimeoutSeconds` (maximum 900 seconds, bounded by the original hook and workflow deadlines) and capture three fresh `inspect` samples at least 10 seconds apart. Preserve process, release and queue identity across the window. Require unchanged accepted counts, zero queued and in-flight work on every remaining route and no new send failures, enqueue failures or drops. Invalidate a window on any missing expected series or restart. For MSK ingress a request timeout can leave an outstanding producer call. Require independent evidence of settled synchronous production. An unresolved call blocks the gate even after client cancellation or loss of its socket.
6. Record a conditional `STOP_ALLOWED` decision with the observed process identity, evidence times, permitted parked queues and generation. Preserve A's queue inventory on this change. Revalidate at the host before `stop`. After the ingress gate passes allow 90 seconds for clean exit. Confirm process death and storage disposition before `CONTINUE`. For MSK egress replace steps 5 and 6 with [consumer withdrawal and reassignment](#msk-withdrawal-proof).
7. On a failed termination gate block the parent, suspend the `InstanceRefresh` process if active, persist the unresolved WAL or offsets and use `ABANDON` with [retention enabled](https://docs.aws.amazon.com/autoscaling/ec2/userguide/configure-instance-retention.html). Verify the resulting retained state. Alert even if AWS independently reports a successful refresh. On Standby maintenance there is no hook. Keep the old healthy release or isolate the unsafe host.

### Drain and recovery evidence

[Open one drain window](../../automation/drainCollector.ts) at `DRAIN_WINDOW#<workId>` under the operation. Pin the instance, start permit and opening time. Use the earliest of the work deadline, the opening time plus the deployment drain timeout (at most 900 seconds), and any applicable termination hook deadline. Reuse this window after retries or restarts. A different instance or start cannot inherit it. A missing, mismatched or expired window cannot authorize a stop.

Before parking any work on EBS, [obtain coverage](../../automation/shutdown.ts) from the independent journal through a signed `GET /journal/intervals?kind=park-coverage`. Bind the deployment, operation, volume, generation, start, sampled time and gate digest. Require an observation no earlier than the local sample, at most 15 seconds old and no more than five seconds ahead. Match every queue, including live dispatched calls. Each parked queue with outstanding work needs a positive persisted item count and an item digest. A queue without outstanding work must report zero persisted items. Store the canonical proof digest and its `through` position. This proof permits parking only. Verify exit and retained data separately.

If the final observation ages past 15 seconds before stop authorization, discard the window. If a parked dispatch begins or settles between sampling and the journal read, require the next local observation to match the journal's complete dispatch counts and backlog presence, with unchanged admissions and no new failure on a continuing route. In either case, verify the original running permit and absence of a stop decision, release the short WAL lease, retain the host lease and collect three fresh samples. Repeat coverage without regressing the journal position, even if the last parked call settled. Use distinct inspection and lock IDs within the original 90 observations and absolute deadline. An unexplained mismatch, unknown outcome, changed writer or issued stop blocks this retry.

For the [closed interval](../../automation/readJournal.ts) require `through` at or beyond `from` and every previously required position. For each queue require `admitted = delivered + pending` and compare the pending inventory with the [offline reader](../../scripts/ubuntu/wal-reader/main.go). Compute `itemDigest` with SHA-256. Begin with the queue ID and one NUL byte. Visit stored records in bbolt byte order, including dispatched records. For each decoded item append the stored key, a dot, the lowercase hex SHA-256 of the stored wrapper, a dot, the item's zero-based decimal position and a NUL byte. An empty queue hashes only its ID and the NUL byte. Preserve the source on any discrepancy.

The original journal's `itemDigest` covers pending identities only. The reader's physical `itemDigest` includes every dispatched entry still present, even after confirmation. If these differ, require [independently confirmed whole requests](../implementation/recovery.md#when-the-sink-confirmed-delivery-before-a-crash) and match the reader's `remainingDigest` to the pending identities. Keep the physical digest and the exclusion proof for audit. An ordinary shutdown with unresolved delivery candidates cannot certify a clean disk.

[Startup marker checks](../../automation/start.ts) accept only an exact echoed request with `PASS` and `MATCH`. Poll only an exact `BLOCKED` and `INCOMPLETE` response within the existing startup budget. Mismatches, extra fields and unknown results block admission.

### Disposal after retention

A [manual ASG termination after retention](https://docs.aws.amazon.com/autoscaling/ec2/userguide/manage-retained-instances.html) is a separate operation. After recovery approval verify the retained ID, group, prior incident and replacement capacity. Seal admission and restart permits, resolve outstanding commands, verify deregistration, then prove clean process exit or an independently verified stopped EC2 instance fenced against restart. Require detached, inventoried and protected WAL with reconciled disposition, or independent broker proof of withdrawal and preserved offsets. Keep those protections after disposal.

Record one operator-authorized disposal intent under the host lock. Terminate through `TerminateInstanceInAutoScalingGroup` with `ShouldDecrementDesiredCapacity=false`. Reconcile lost responses against the activity and actual state. Bind the new wait and fresh hook token to this intent. Only for this verified disposal, repeat all offline proofs under the new hook in place of steps 5–6 above. Issue `CONTINUE` only on a complete match. Missing proof or a replayed token never authorizes termination. On uncertainty retain and escalate. Verify actual termination and unchanged desired capacity. The failed original drain remains failed.

1. Preserve the deployment block and its first cause. A worker failure may identify only the operation. Before disposal and at final verification, independently require the retained-instance incident for this exact host, recorded after the previous hook began and before approval. Reconcile the previous execution and commands. Verify healthy replacements in three zones and the reviewed group ARN and desired capacity. Confirm both ingress ports have deregistered the retained instance. The controller refuses active starts, unresolved actions, ambiguous command targets and unverified exits. Only the expired lease of the exact failed worker can receive a new [settlement proof](../../automation/disposal-evidence.ts). An outstanding action blocks this path.
2. A reviewer pins a version of `approvals/disposal/<approvalId>.json` through [the approval alias](../../automation/disposal-approval.ts). The [synthetic document](../../tests/operator/requests/disposal-document.json) illustrates EBS. Bind the account, region, deployment, mode, role, group ARN, instance, desired capacity, stopped start, prior and new operation IDs, approval ID, issue time and expiry within one hour. Set `evidenceDigest` to SHA-256 of the canonical ledger value without database keys or stamp. For EBS use the successful recovery operation's `DISPOSITION` row, include the volume ID and verify its detached source, matching journal and locked snapshot. For MSK omit the volume ID and bind the prior `DRAIN#<instanceId>#<priorAttemptId>` receipt. Confirm the producer settled or the consumer withdrew. Recheck current broker offsets and ownership independently.
3. A distinct recovery operator reviews and dispatches the [exact approved request](../../tests/operator/requests/dispose.json) through the qualified reconciler. Use the [operator procedure](../implementation/operations.md#review-an-authorized-change) for both roles. The [disposal worker](../../automation/dispose-retained.ts) takes the host lock and any required WAL lock, rechecks the evidence and conditionally records one `DISPOSAL#<instanceId>` with the termination intent. Read back the exact scaling activity on uncertain replies. A missing activity, replayed token or discovery by instance ID alone cannot release the host.
4. The sealed handler archives the prior hook under `ARCHIVED_HOOK#<priorAttemptId>` and binds the new event to the approved operation. Keep token fingerprints in the restricted partition after retiring ciphertext. Recheck the offline evidence, live wait, desired capacity and replacements before recording the distinct `DISPOSAL` decision. Verify successful activity, absence in both Auto Scaling views and positive EC2 termination. The watchdog checks the new receipt independently. Neither path deletes retained data, resumes a refresh nor clears the deployment block. On uncertainty stop and escalate under the existing incident.

## Independent retention watchdog

Run the Automation reconciler on hook and refresh events and an unconditional one-minute schedule, independently of the worker holding the hook. Compare every current and recent termination with ASG membership, retained instances, hook deadlines, maximum heartbeat gap, durable status, drain and unmount receipts, WAL attachment and group handoff. Include retained instances removed from active fleet inventory. Verify retention settings at every hook. Missing worker, missed heartbeats, missing evidence, an unresolved backlog on a departing host or any retained host raises an incident. Persist a release block and request `SuspendProcesses` for `InstanceRefresh` if active. Confirm actual suspension and reconcile replacements that already started. Do not issue an independent success acknowledgement. After confirmed EC2 termination, an encrypted WAL still detaching from the exact owner and expected device may be resampled until the earlier of the hook deadline and 180 seconds after completion. Withhold retirement credit until it is available with no attachments. A wrong volume, key, AZ, attachment, deletion setting or unproven identity is an immediate incident.

Before each controller advance, at checkpoints, through bake and after apparent success, reconcile **all** old members, including failed candidates and rollback hosts. Require a verified disposition for each queue or offset. Only explicitly parked, protected data may remain pending without blocking. Suspension is best effort. AWS can begin another replacement first. Preserve that member through the same hook procedure. Keep promotion blocked until the operator reconciles the incident and authorises resumption.

### Initialise idle Kafka partitions

1. Before the first join, close start permits for that group. Require an authorised creation record proving each group and partition is genuinely new. Under the deployment lease record cluster, topic ID, partition, group, approved initial **next** offset and operation in its `GROUP#<group-id>#<partition>` row. Use a transactional conditional insert with the route fence, lease and authorised creation intent checks. Use the independently verified starting boundary, including idle partitions where log start and end are both zero. A missing commit alone cannot prove first use.
2. Confirm there are no workers, assignments, pending starts or previous commits. For a never-created group require the recorded first-deployment provenance and positive absence checks. A failed lookup or disappearance of an established group blocks the action. For newly added partitions require an explicit expansion approval, an empty group and verified existing positions. Never include any established partition in the write.
3. The controller invokes the [private initializer](../architecture/cdk-contract.md#recovery-and-observation-resources) with the approved intent. It uses a dedicated one-time bootstrap session scoped to the group and signal topic to issue the equivalent of [Kafka Admin alterConsumerGroupOffsets](https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/admin/Admin.html) for the recorded new partitions only. The monitoring observer has no write authority. Results can be partial. Persist each outcome and have the independent observer read back **every** commit, bound, topic identity and empty membership before the first permit. Adopt an exact verified result on lost response. Block conflicting, incomplete or ambiguous results without repeating writes to successful partitions.
4. Close the bootstrap authority, fence all pending bootstrap calls and mark the verified positions established. Keep the initial boundary and evidence. A previous commit that expires, vanishes or falls outside retention is an incident. Neither normal startup, replay nor rollback may reset it. Even a partition that has never received a record must now have a verified committed position.

### Guarded partition ownership

The [classic DescribeGroups response](https://github.com/apache/kafka/blob/trunk/clients/src/main/resources/common/message/DescribeGroupsResponse.json) reports assignments without a generation. Polls can miss a revoke and reassign to the same member. Require synchronous client callbacks, an [authenticated helper](../architecture/cdk-contract.md#msk-record-dispositions) and a controller-owned monotonic epoch per group and partition. This epoch is independent of the rollout generation. Store its ownership row at reserved numeric key `-1` in the disposition partition. Bind verified IAM role ID, instance ID, boot, start, member, route generation, epoch and grant state. Validate claim and settlement transactions against this binding without deployment-table reads. On a route or ownership change close affected local guards and conditionally seal or replace every affected grant before declaring the transition complete. Reconcile each partition, including partial batches, lost replies and in-flight attempts. Block cutover on any incomplete fence. Record offsets are nonnegative.

1. Start closed. For every assignment the guard first journals a closed gate, then outside the callback submits the enrolled start, member, partition, unique event ID and increasing per-start callback sequence. The controller checks the authenticated instance, registered slot, local process evidence, allowed route, topic identity, fresh broker membership and committed bounds. Reject stale or conflicting events. Atomically compare the previous epoch and closed state, increment the epoch, bind the exact owner and store the event receipt. Duplicate events return the receipt without another increment. No send or mark is permitted pending confirmation.
2. Bind each claim, settlement and permission to mark to that owner, epoch, record and attempt. Recheck locally immediately before export and marking under the callback fence. Revoke or assignment loss synchronously closes the local gate and cancels new work. The [assignment reconciler](workflows.md#assignment-reconciliation) seals the old ownership row conditionally outside the callback. Preserve unresolved attempts for reconciliation. A stale completion is evidence only. It cannot settle a successor's work or authorize a commit.
3. On reassignment require the old owner sealed, no unsafe outstanding work and a fresh grant even if member and partition match. On callback loss or host failure, keep dispatch blocked until the controller proves process fencing, broker disposition and claim reconciliation. No poll alone can grant or renew ownership. Test the same-member race in V10.

### MSK withdrawal proof

The Automation stack owns a private, read-only Kafka observer (T42). Run it in the broker VPC using verified TLS and a separate IAM session scoped to the registered cluster, groups and topics. Read group membership and assignments, committed next offsets and partition bounds using Kafka `DescribeGroups`, `OffsetFetch` and `ListOffsets`. Never join the group, commit, reset or consume. Use a direct probe at each gate plus scheduled observations once per minute. Missing [lag metrics](https://docs.aws.amazon.com/msk/latest/developerguide/consumer-lag.html) prove nothing about membership.

Check topic identity, partition count, group state, members and assignments before and after the offset reads. A new commit can overtake a concurrent log end read. If the commit or log start exceeds the sampled end, read the end once more after `OffsetFetch`, within the original five-second sample budget. Keep the original commit. Reject an unstable observation and fence a confirmed bad position. A matching pair of polls still needs the authenticated callback epoch and the original control record version.

1. Persist one controller-owned `DEPLOY#example` record per `GROUP#<group-id>#<partition>`, for example `GROUP#example.a.traces#3`. Bind it to the actual cluster, topic identity and signal. Record `expectedNextOffset`, `logStartOffset`, `logEndOffset`, observed member and assignment, observation time and route generation. Use decimal strings and bigint comparisons for 64-bit offsets. Update under a conditional check against the prior value, sample time and route generation. Never move the watermark backwards or adopt an unexplained advance while disabled. Keep the last good value on probe failure.
2. Before stopping or joining, match all expected partitions and registered process identities. For an existing group require `logStartOffset ≤ expectedNextOffset ≤ committedNextOffset ≤ logEndOffset`. For an intentionally paused group require exact agreement with its frozen committed offset. A missing historical offset, truncated range, unknown member or changed topic stops the operation. Distinguish genuinely new partitions with a recorded initial policy from lost history. Recheck on every assignment change. A polling observer can miss a reset during a rebalance. Require a [verified client-side assignment guard](../specifications/durability.md#commit-and-resume) before claiming that unexpected resets cannot occur.
3. Start one configured drain deadline (maximum 900 seconds) for egress before graceful receiver withdrawal. Allow up to 90 seconds for a clean process exit **within** that deadline. Record affected assignments and verify calls have completed or cancelled, no old workers remain, and unresolved records remain replayable from their committed position. An independent partition worker can outlive a revoke deadline while another owner receives the partition. Treat a receiver drain or revoke timeout, lost assignment with unresolved calls, uncertain commit or unverified exit as `BLOCKED`, even on exit code zero. Never infer successful drain from reassignment, group emptiness or later progress alone. Require tested evidence from the pinned build or block qualification.
4. Take two direct, stable broker observations at least 10 seconds apart, checking current ownership and route generation between them. Require the latest no older than 15 seconds at acceptance. For an active group require the departing process absent, each partition assigned once to a healthy permitted peer and progress where work remains. While withdrawing a destination across multiple workers, record `CLOSING` under the route fence before the first stop. For each nonfinal departure require verified exit, no unresolved calls from that member, stable assignments to the remaining known members, valid nonregressing commits, replayable unfinished work and no new join permits for that destination. Do not require delivery progress from that closing destination during an outage. Continue to require progress on unaffected active groups where work remains. For the last departure require `EMPTY`, no members, no assignments and unchanged committed positions for every partition across both reads. Only then freeze these positions, record `CLOSED` and permit the new ingress flags. Neither `CLOSING` nor a single departure completes disablement. Recheck the start registry for unresolved starters. A rebalancing group needs a new observation window within the original deadline.
5. On timeout preserve the assignment and offset evidence and block the release. Reconcile possible duplicate delivery, expired records and any gap with the [delivery ledger](../testing/strategy.md#measure-delivery). A later healthy observation belongs to explicit recovery. Never retroactively mark the timed-out handoff drained.

## Release sequence

For the [first deployment](../architecture/cdk-contract.md#first-deployment-without-a-circular-dependency), require a registered candidate, a null predecessor and empty groups under the deployment lock. Follow the creation-only transition below. All subsequent changes use the update sequence.

### Bootstrap only

`deployConfiguration` accepts `strategy="bootstrap"` only through separately authorized first deployment. It never refreshes an empty group. Bind the request to the registered release and immutable deployment inventory including each ASG, numbered template, steady minimum, desired and maximum. Under the rollout lock require empty groups with zero minimum and desired, no prior activation, no conflicting work, no pointer and isolated clients. Conditionally initialize `PENDING` and `ROUTES` together. Authorize only the exact bootstrap candidate for each enrolled role with its verified permits. No active pointer is needed during this phase.

1. For MSK seed all initial positions, then enable the egress override. Call `UpdateAutoScalingGroup` on the owned group with minimum zero and its approved desired count. Verify activities, every launch, guard, assignment and readiness before enabling ingress. For both modes apply the same capacity transition to ingress. Test both target groups and delivery from an isolated authorized fixture.
2. After convergence, use the [promotion controls](#promotion-and-rollback) with expected absence and `Overwrite=false`. Read back the full reference. Raise each minimum to the approved steady value while preserving desired capacity, verify actual bounds, reconcile launches and record completion before enabling clients. Defer scheduled scaling to the reconciled `serving` CDK phase. Reconcile the serving CDK inputs with the observed values.
3. On failure keep client traffic blocked and retain the intent. Re-observe group state, release, ledger, active parameter and launches before resuming the same operation. Adopt a lost creation response only with the matching promotion evidence. A partial fleet or already created pointer never permits a fresh bootstrap. For an abort use protected drain and recovery. Never overwrite or discard an ambiguous pointer.

### Updating an existing deployment

The `deployConfiguration` controller reads `/otel/example/active` using `GetParameter`, records the SSM version and validates its reference against the immutable release row. After acquiring rollout generation 7, re-read and require the expected predecessor before writing `PENDING`. For SSM, `deployConfiguration` first acquires and verifies every required spare under the [zonal capacity guard](#zonal-capacity-guard) while the predecessor can still start. Persist the original inventory, surge identities and their ownership with the parent before closing any route. The child verifies this reservation and cannot add an incompatible predecessor after closure. The following is the SSM case. The illustrative digest must be replaced by the verified manifest digest for a real release.

```json
{
  "pk": "DEPLOY#example",
  "sk": "PENDING",
  "operationId": "deploy-r0042-01",
  "generation": 7,
  "grantsState": "OPEN",
  "grantGeneration": 1,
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

Apply the [route change transaction](#close-a-route-without-racing-a-join) and reconcile all starters before changing ingress. Verify A's consumer groups have no active members before marking newly admitted records off. For enabling a route, prepare the permitted workers with the same group offsets and routing filters first. A pending SSM rollout never changes the launch template. Reconcile hosts that booted the old active revision during the change.

### MSK fleet selection

The preceding `fleets` object covers EBS only. For MSK, require both roles in the same pending operation. This is an example SSM replacement for the entire `fleets` value. Keep the effective phase, selected revision, variant digest, reference to observed member inventory and per-role progress in the controller record. Only enable a native override for the intended numbered template of the role being changed.

```json
{
  "ingress": {
    "asgName": "otel-example-ingress",
    "launchTemplateId": "lt-0123456789abcdef0",
    "launchTemplateVersion": "11",
    "overrideEnabled": false
  },
  "egress": {
    "asgName": "otel-example-egress",
    "launchTemplateId": "lt-0fedcba9876543210",
    "launchTemplateVersion": "11",
    "overrideEnabled": false
  }
}
```

Resolve the exact approved role variant for the current A and B permissions from the immutable manifest. Check its own digest and authorised credential bindings. A missing binding blocks that variant. Never edit a downloaded graph to remove a fenced consumer. During SSM, a host booting the predecessor can use only an approved variant of that predecessor compatible with current policy. Otherwise keep it isolated. Follow the [mixed change and rollback order](../deployment/rollouts.md#mixed-msk-changes) when the same operation removes one route and adds another.

### Zonal capacity guard

Under the group operation lock, record the original fleet and balanced placement. Check that the planned absences meet the approved zonal and aggregate service minima. For example, a fourth node in zone A does not protect a required last serving target in zone B. Plan every original host's absence before closing a route. With one required serving target per zone and originals split 1/1/1, require a verified 2/2/2 surge ahead of maintenance, within the fixture maximum of six. An ASG desired count does not prove placement. If any planned absence would violate a limit, defer the entire batch before fencing. Include spares in switch and drain accounting. After the original hosts are safe, withdraw and retire the predecessors before declaring final group emptiness or convergence. Never require a start under an obsolete fence. Never claim redundant zonal capacity from total count alone.

1. [Standby can trigger AZRebalance](https://docs.aws.amazon.com/autoscaling/ec2/userguide/as-enter-exit-standby.html). Before adding surge or entering Standby, journal the previous state and suspend only `AZRebalance` if active. Verify suspension and no conflicting in-flight activity. Preserve any pre-existing suspension. Fence other planned capacity writers for the operation and watch for independent actions.
2. Tie each extra instance to its launch activity and record its ID, zone and revision. Include serving spares in change and drain accounting. After restoring the originals, retire each owned spare by [TerminateInstanceInAutoScalingGroup](https://docs.aws.amazon.com/autoscaling/ec2/APIReference/API_TerminateInstanceInAutoScalingGroup.html) with that ID and `ShouldDecrementDesiredCapacity=true`. Verify the current surplus, minimum, resulting zonal balance, hook outcome, WAL or offset disposition and original identities. Never repeat an ambiguous decrement.
3. On success, abort, rollback and watchdog recovery reconcile activities and membership. Resume only a suspension this operation owns after proving balance and safety. Verify the restored process state. An independent scale event, unresolved Standby, retained spare, changed process ownership or uncertain response blocks completion. Preserve needed capacity, page and track restoration to closure.

## SSM sequence for one canary

This example targets EBS ingress. Apply the [zonal capacity guard](#zonal-capacity-guard) throughout. Plan any required spare capacity before closing a route, while a launch on the predecessor is still permitted. Include that spare in the release inventory. If a later scale-out cannot boot under the live fence, isolate it and defer the batch.

1. `updateCollectors` acquires host generation 18. Run `stage-001` against `r0041`. On a mismatch, release safely without moving the host. Re-read both target groups, zone capacity and ASG bounds. Verify the [temporary capacity](../deployment/rollouts.md#ssm-fast-path) already reserved by the parent. Defer if a decrement would breach minimum or required capacity.
2. Record pre-change desired capacity. Call `EnterStandby` with the ASG, exactly one instance ID and `ShouldDecrementDesiredCapacity = true`. Save activity IDs and verify `Standby` plus actual deregistration. Inspect simultaneous scaling activities before reconciling capacity.
3. Call `drainCollector` with the same host lease and a maintenance reason. Check its outcome. Require a [safe live WAL](#wal-open-and-replay). A parked source requires a [controlled replacement boot](#replace-a-live-disk-in-standby) before proceeding. Use a fresh forwarder permit and `activate-forwarder-001` to start B. Confirm the listener and process before granting the Collector. Issue `activate-001` with expected installed predecessor `r0041` and target `r0042`. Verify local readiness, the installed revision, approved WAL identity, absence of A's forwarding path and health of B and ClickHouse.
4. Call `ExitStandby` once for the same host. Verify `InService`, both target checks and expected capacity. Check delivery before advancing to a peer. On failure restore the verified predecessor on changed hosts in reverse order using fresh, fenced actions. A failed restoration remains isolated.

### Native refresh for the same change

This is an alternative request with a distinct operation ID. Set `strategy = instance-refresh`, candidate template version `12` and `overrideEnabled = true` only for the intended fleet. Use a concrete AMI and a new template generation. Record the candidate release ID, generation and exact AWS template number in `PENDING.fleets` for that role. Never use a manifest change alone to produce a template version. The active template stays at `11` until the refresh succeeds. For a three-host fixture the [StartInstanceRefresh preferences](https://docs.aws.amazon.com/autoscaling/ec2/APIReference/API_RefreshPreferences.html) are illustrated below.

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
    "SkipMatching": true,
    "AutoRollback": false
  }
}
```

AWS documents [100% minimum and 100% maximum](https://docs.aws.amazon.com/autoscaling/ec2/userguide/instance-refresh-overview.html) as the one-at-a-time, launch-before-termination setting. `refreshCollectors` records `InstanceRefreshId` and polls `DescribeInstanceRefreshes`. For the three-host fixture, one replacement reaches 33%. Use `floor(100 / desired)` when positive. [Checkpoint percentages](https://docs.aws.amazon.com/autoscaling/ec2/userguide/asg-adding-checkpoints-instance-refresh.html) can be skipped or repeated. Verify actual identities and gate the next launch grant independently of the percentage. Reject a canary plan without a verified one-host boundary. Resolve the alarm from the deployed stack. Checkpoint delays are finite. Use the [independent watchdog](#independent-retention-watchdog) throughout. Confirm the template, service readiness, successful hook records, no unresolved retained hosts and correct release on every member after bake. The example changes routes. Disable native auto rollback whenever the previous launch configuration could violate a new route, variant, credential or storage fence. With automatic rollback off, omit native alarm and bake fields in this request. Have the controller independently observe release alarms before each grant and throughout refresh, then require 300 healthy seconds after native success. On alarm or missing evidence block grants and promotion, request suspension or cancellation if still active, reconcile raced work and follow fenced compensation. Only permit automatic rollback when both complete graphs remain authorized throughout. On manual rollback apply the compensation protocol below before authorizing predecessor launches. Reconcile the accepted numbered template into CDK deployment inputs.

### Promotion and rollback

Check health before arming each fleet override and again before dispatch. If the second check fails, seal only the exact unused override, increment its grant generation and require no outstanding grants or unsettled actions before compensation. A changed or occupied override stays fenced for investigation.

For an approved single-route disable, run the health gate before inspecting the fleet and again before opening `PENDING`. A rejected read-only preflight releases its leases once all actions settle. If the fault first appears at the second check, repeat preflight under a new operation. The EBS deployment controller may invoke only the deployment's live `readJournal` alias for the independent preflight coverage check. The deployment role gets no direct journal API access.

At every release gate, [verify the alarm inventory](../../automation/release-health.ts). An exception needs the exact `DeliveryRetry` or EBS `Queues85` definition and the [three complete minutes of measurements](../../automation/release-evidence.ts) matching its breach. Require the named departing route to account for every retry and every pressured queue. Require positive coverage for continuing routes, including main, and no critical errors, authorization failures, gaps or unknown retention. Other release alarms, missing or ambiguous evidence, admission failure and insufficient capacity block progression. Ordinary deployments, no-ops and bootstrap have no general override.

For compensation, stop progression, settle outstanding actions and freeze incompatible launches. Under the same lock record the explicitly approved rollback target and increment the route generation. Withdraw newly forbidden routes first. Restore only authorized predecessor destinations. In MSK restore and verify egress groups before opening the corresponding ingress flags. In EBS preserve parked sources and prepare an eligible volume for each restored writer. Bind rollback overrides to exact predecessor roles, manifests and numbered templates. Do this before any native rollback or compensating refresh and before SSM reverse activation. A failed authorization keeps the route closed. A failed restoration blocks further progression and retains the last safe fence for reconciliation.

When the candidate alone enabled a failing optional route, [record the return decision](../../automation/release-clearance.ts) under `RETURN_APPROVAL` in the operation ledger. Require a settled host boundary or a completed fleet, no outstanding action or grant, the exact approved predecessor pointer and version, the original candidate reference and the current lease generation. Only a return to that predecessor can use the same bounded alarm evidence to withdraw the newly enabled route. Recheck capacity, serving processes, writer coverage or broker ownership and progress before reversing. Use new grants for the reverse children. Keep the original failure visible after restoration and never treat a return as successful promotion.

A persistent alarm without this attribution requires operator reconciliation after the bounded wait. Leave grants blocked, preserve the sources and inspect the actual service and pointer state. A failed canary alone, an active native refresh, an unverified host action or a missing receipt cannot authorize a return through an alarm.

Only the deployment controller may write the active parameter. Require the matching lock, pending record, verified fleet, permitted destinations and original SSM parameter value and version. Record a single `PROMOTING` intent. Execute [PutParameter](https://docs.aws.amazon.com/systems-manager/latest/APIReference/API_PutParameter.html) with `Name = /otel/example/active`, `Type = String`, compact JSON of `candidate` as `Value` and `Overwrite = true` for updates. Use the [create-only bootstrap exception](#bootstrap-only) on first deployment. Read the parameter back and compare the full reference and returned version. Re-enumerate the fleet and reconcile concurrent launches before removing `PENDING` and releasing the lock transactionally.

Parameter Store offers no expected-version condition on this call. A DynamoDB lease alone cannot stop a stale writer already issuing `PutParameter`. Serialize promotion. On takeover, first stop and verify the old execution and fence delayed invocations and retries. Wait at least one full invocation timeout (120 seconds) after the last possible writer start. Reconcile the exact parameter history, version, full value and outstanding request against the recorded intent. Grace expiry alone proves nothing about an in-flight service call. If any writer or result remains ambiguous, block the deployment. Apply the same rule to rollback. Restore the predecessor only after inspecting hosts, destination fences and recoverable data.

## WAL operations

Use `expandWalVolume` only in EBS mode. A CloudWatch alarm and a scheduled pressure check may race. Resolve the same trusted volume and claim it once. Verify `DeploymentId=example`, `StorageRole=wal`, `AllowWalGrowth=true`, a non-root attachment and the registered filesystem identity. Recheck fresh [capacity observations](../sizing/capacity.md#automatic-growth-decision) under the lease. A 343 GiB disk with a 700 GiB ceiling and forecast below the minimum next step produces the following [growth intent](../../automation/growth.ts). The original XFS measurement here is 342 GiB. Persist it under `growth` on `DEPLOY#example / WAL#vol-0123456789abcdef0`. The WAL record carries the instance, filesystem UUID and attachment generation. Lease generations are separate and can change between polling and filesystem expansion.

```json
{
  "operationId": "grow-wal-0042-01",
  "mappingGeneration": 1,
  "size": 343,
  "target": 515,
  "originalBytes": 367219703808,
  "startedAt": 1797728400,
  "phase": "REQUESTED"
}
```

Use the same [fencing evidence](#ledger-and-fencing) for an expired host or volume owner as for any other lease takeover. Expiry alone cannot release either resource. For a verified disk, an empty modification list or `InvalidVolumeModification.NotFound` means no visible history. An access error or missing volume fails the check.

1. `DescribeVolumes` and `DescribeVolumesModifications` establish attachment, size and modification state. Check the rolling modification budget and current quotas. Recheck pressure, identity, size and unchanged modification history. A failed final check can withdraw a matching `PREPARED` action and its maintenance reservation together. Persist the target atomically with `ISSUING` before calling `ModifyVolume({VolumeId, Size: 515})`. Save its observed start time and target. A lost response leaves the same intent outstanding. For a `REQUESTED` intent less than 120 seconds old, the [monitor](../../automation/monitor-wal.ts) tolerates a missing modification or an older completed modification ending at the original size. This interval gives EC2 time to expose the new request. Neither observation authorizes a second resize. After that window, alert on absent or stale confirmation. A conflicting target, failed change or different mapping blocks immediately.
2. On `optimizing` or `completed`, verify the device and mount again. To avoid lock inversion, release the volume-only polling lease at generation 8 after persisting the outstanding modification, then acquire host and volume in order. When the host lease is delegated by a drain, use the earlier of the drain and growth deadlines. Require more than 120 seconds remaining. The child checks the growth owner's identity, running state and deadline again before taking the volume lease. Re-read the operation, attachment and generation. Bind the new volume generation 9 to the [filesystem action](../deployment/ubuntu.md#example-growth-decision). Other workers must adopt or block on that outstanding modification before making a new decision.
3. Run `GrowWal` with the verified identity and target. Check unchanged UUID, device size, greater XFS capacity and new CloudWatch measurements. Persist the first post-extension measurement and release the maintenance reservation in the same transaction. A restarted optimization poll must leave that reservation released. At final write, [check the owner, volume ID and attachment generation again](../../automation/expandWalVolume.ts) even if the measured filesystem has since been unmounted. Reconcile to `completed` before allowing another modification. A further 50% step would require 773 GiB here. Page on the cap even after the first successful growth.

### WAL open and replay

If the writer is lost during expansion, follow the [interrupted growth checks](../implementation/recovery.md#lost-host-during-a-resize). A usable EC2 block device allows preservation under the original growth identity. Keep the original XFS state unverified until measured on a disposable copy.

An abandoned stop, unmount or unsealed parking decision needs [separate preservation approval](../implementation/recovery.md#preserve-an-interrupted-source). A document with `preserveOnly: true` limits the operation to isolation and preservation under the host and volume leases. Require durable, matching stop and exit receipts for a retired writer slot, or positive compute fencing for an active slot. Protect the detached source and retain its original evidence digest for a separate replay review. No service may be started under this approval.

Treat the inventory as a write-ahead record of possible opens. A permit sets `OPEN` **before** the first possible writer. Only certified `NEW_EMPTY` or `CLEAN_EMPTY` active disks may start in place. The latter requires positive drain evidence across **every** queue, no parked data, a clean continuously observed stop and unchanged exclusive identity. A crash between grant and confirmation, interrupted reboot, unexplained gap, failed unmount, missing evidence or one parked queue makes the entire source ineligible. Never reopen the sole original to see what is in it.

1. `recoverWalVolume` records the original writer and the [recovery inventory](../specifications/durability.md#recovery-ownership). Under ownership checks, close all permits and ingress. Require process death and `UnmountWal-v3` evidence before normal `DetachVolume`. For an unreachable or hung writer, isolate the instance, escalate for an authorised EC2 stop and verify `stopped` or `terminated` before ordinary detach. Preserve data through the applicable ASG retention procedure. No force-detach, force-kill, format, repair or restart. Wait for the exact source to be `available` with no attachment and prove it cannot reattach or write.
2. Under the volume lease record a unique preservation intent. Call `CreateSnapshot` with the verified encrypted source ID and operation tags. Record its ID, verify completion, owner and KMS identity. Apply the approved [EBS compliance lock](https://docs.aws.amazon.com/ebs/latest/userguide/snapshot-lock-concepts.html) with no cooling-off period and verify effective lock and expiry. Keep the original detached, protected from deletion and recorded with the immutable snapshot and key. Monitor retention and extend protection before expiry for unresolved data. A lost response requires lookup by intent, source and account. Preserve ambiguous copies and block.
3. A live host needing service now requires a separately allocated, empty, encrypted gp3 volume. Use the [Standby replacement procedure](#replace-a-live-disk-in-standby) on an isolated managed host or enrol a newly launched host. Keep the predecessor registered. If verification cannot complete, restore capacity separately and leave this host isolated. A parked destination alone never triggers replay.
4. For eligible recovery, require the [reader and first-insert gates](../specifications/durability.md#recovery-ownership). Select the recovery template, private subnet and restricted security group in the source AZ. Use `RunInstances` with one instance and a stable client token per attempt. Reconcile the instance ID, profile, tags, zone, SSM and absence from ASGs and target groups. Immediately after reconciling the new instance ID, publish a conditional `RECOVERY#<instanceId>` projection. Boot waits within the registration budget for this exact launch, template, instance identity, operation, original manifest and retained reader. Reject absence or mismatch. Use the [historical artifact sequence](#recovery-artifacts) below. Keep the original's exclusive recovery claim in its inventory across short lease handoffs. Never wait for a host lease while holding a volume lease.
5. First create a separately tagged disposable inspection volume from the protected snapshot with its own idempotency token, approved key, size and performance. Register its inspection-only purpose. Lock host then source and copy in sorted volume order, verify lineage and attach it exclusively to the isolated host. Invoke `InspectWalCopy-v3`. Poll `inspect` for reader identity, final inventory digest, queue ranges, dispatched entries and decodability. Reject missing or ambiguous results. Verify reader exit, unmount via `UnmountWal-v3` and confirm detach. Hold the inspection copy for separate authorized disposition. Never grant it replay rights. Require proof of no attached device sharing its UUID before proceeding.
6. Create a fresh encrypted gp3 clone from the locked snapshot in that same AZ, with its own recorded client token. After obtaining its ID, acquire the recovery host lease then source and clone volume leases in sorted order. Verify exclusive recovery ownership, snapshot lineage, AZ, owner, size and key before `AttachVolume`. Verify a single attachment to the recovery instance. Reject a mount of the original, a stale clone or a duplicate UUID on that host. Bind the verified inspection evidence from step 5 to the same protected snapshot. Record the untouched clone as `REPLAY_ATTACHED`. Use the [mount-only transition](#mount-the-replay-clone) before final staging. Only after verified mount and validation of the derived graph may the controller mark the clone `REPLAY_READY`. Its one-use Collector permit changes that state to `OPEN`. `ReplayWal-v3` receives the **clone** ID, UUID and generation. Require a current route permit, original compatible reader and only eligible queues.
7. Reconcile every attempted delivery against the preserved baseline, receipts and unresolved items. Require clean stop, verified unmount and detach. Keep the source, snapshot, failed clones and all evidence until authorised disposition. A failed attempt never restarts its database. Before a fresh clone retry, account for previous effects and unresolved duplicates. A newly empty database alone cannot establish success.

### Mount the replay clone

1. Under the current host, source and clone leases bind the `RECOVERY#` projection and a new `ReplayWal-v3` intent to `PREPARE_MOUNT`, the historical revision and the exact replay copy ID, generation and UUID. No caller chooses the phase. Require `REPLAY_ATTACHED`, a completed inspection on a separate detached copy, unexpired snapshot protection, sole verified attachment and a sealed start gate. Record `MOUNTING` before issuing the action. Refuse the original, an inspection copy, stale grants and any service start.
2. The [host mount helper](../deployment/ubuntu.md#mount-only-replay-preparation) verifies the identity again, journals the attempt and mounts only this clone. Reconcile its receipt and a fresh inspection against EC2 attachment, boot, mount ID, XFS UUID and device. On a lost response adopt only the exact journaled effect. If uncertain retain and isolate the clone. Never remount blindly.
3. Conditionally record `REPLAY_MOUNTED`. Recheck the exact mount while [staging the replay graph](#recovery-artifacts). Keep exclusive ownership until handoff. A receipt alone never permits delivery. Use fresh action IDs for subsequent `START_UNIT` actions.

When [whole dispatched requests have terminal receipts](../implementation/recovery.md#when-the-sink-confirmed-delivery-before-a-crash), `REPLAY_MOUNTED` remains closed to writers. A selected queue with confirmed residual dispatches requires the dedicated clone job. Verify the original mount generation independently of any renewed lease. At a handoff preserve the snapshot, copy IDs, sealed slots, mount and projection digest. Adopt the existing job only. Require matching successful exit on that same clone before graph publication. Retain and isolate the clone if any check fails.

### Recovery artifacts

At EBS registration, record the full Collector lock and versioned reader lock in `RELEASE.walRuntime`. Before a new writer can run, commit its manifest, binary and reader SHA-256 values in the same transaction as the start permit and open WAL generation. On recovery compare the source, permit, registration, historical manifest and independent approval. Restrict historical pin selection to the [retained release path](../implementation/recovery.md#keep-old-wal-releases-recoverable). Require independent role qualification even for a recognized historical binary.

Check the original writer before acquiring a parked WAL lease and on each resumed attempt. Bind `RECOVERY.sourceWriter` to that instance, start ID, binary digest and any recorded reader digest. Compare it on the host before accessing a copy. Check the original stopped start and original release in the reservation and confirmation transactions. If the same release also authorizes current routes, include it once. A missing binding blocks the start. Preserve every source on failure.

Store `BASELINE.writerDigest` as SHA-256 of the canonical object containing the original release `candidate`, `walRuntime` (null for legacy registrations) and writer `graphDigest`. Compare this digest before replay reservation and confirmation. A different object version with the same bytes still requires independent review.

Store `RECOVERY.evidenceBinding` as SHA-256 of canonical JSON containing `approval` (the complete approved record including its document reference) and `baseline` (the complete baseline receipt). At inspection certification store `RECOVERY.inspectionBinding` as SHA-256 of the complete canonical `INSPECTION` receipt, including parked and already cleared entries. Recheck the bindings when adopting a handoff, reserving or confirming a start, and recording final disposition even when no writer starts. Include the compared rows in the same conditional transaction. A stale or missing binding requires a hold.

The controller resolves the historical reader from the original registered release. Require the exact versioned, hash-verified `offlineReader` binary for the source queue layout before inspection. T12 owns its release lock and T19 supplies a Go reader built offline with a pinned toolchain, locked bbolt dependency, matching Collector source and decode tests. Never compile on the host. An unknown layout, migration or unverified reader blocks replay.

1. Bind historical manifest, compatible Collector, reader, purpose and copy identity under the current host and volume leases. Use `stage` with historical `ExpectedRevision` and `Revision`. Permit inspection only after verifying reader digests, layout, purpose and copy intent. Never consult the live pointer as recovery authority.
2. After verified offline inspection, bind an explicitly approved `credentialVersions` map and exact references for just the eligible destinations in the recovery projection. Resolve each through an authorized immutable release with the same logical destination, endpoint and tenant. Bind the authorizing release digest separately from the historical reader revision. For example, a retained r0041 A queue may use r0043's approved SSM version 8 after version 7 is revoked. Verify live access and expiry. Reject mismatched identity, revoked selectors and unversioned values. No change to r0041 or the active pointer is needed. Include the binding digest in every replay permit. Render the [selected replay graph](../specifications/rendered-configs.md#ebs-recovery) from the historical graph, pending inventory, current authorization and approved credential bindings. Have the restricted recovery controller stage a versioned nonsecret artifact in the recovery prefix. Bind the exact key, S3 version, SHA-256, selected components, inspection digest and route generation in the projection under a new phase and the verified replay clone ID.
3. With the verified `REPLAY_MOUNTED` receipt, restage under a fresh action ID with the same historical revision and that phase's digest. Validate the derived graph with the historical binary. Bind each replay permit and unit-specific `replay-wal` intent to that exact graph and current clone. Recheck the projection immediately before exec. Invalidate obsolete projections and grants on route or ownership changes. No host-supplied artifact locations are accepted.

### Replace a live disk in Standby

The replacement role and each [session policy](https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html) must both permit the operation. For encrypted volume creation and attachment, include [`kms:CreateGrant`](https://docs.aws.amazon.com/ebs/latest/userguide/how-ebs-encryption-works.html) on the single WAL key with `kms:GrantIsForAWSResource=true`. Omit this permission from detachment. Bind attachment to the specific replacement volume and isolated instance.

T26 delegates this branch to the [replacement mode](workflows.md#standby-replacement) of T19's `recoverWalVolume`. Use it when the same SSM-managed host must resume with an empty disk after parking data. It requires no new launch template or ASG lifecycle event. The controller continues servicing the parent leases. Each SSM command has its own short intent window. Do not send an activation command and wait inside it for disk preparation.

The drain can park a disk while EC2 is still optimizing. For an outstanding resize, require `EXTENDED`, a verified XFS measurement after extension and by final disposition, and no remaining maintenance reservation. Match the attachment baseline to the extension time and the latest recorded modification to the EC2 start time. Apply the [interrupted growth checks](../implementation/recovery.md#lost-host-during-a-resize) before claiming the source and again before taking the snapshot. Keep the original growth record with the locked image. Block replacement if the evidence disagrees or the new size exceeds either the fleet or host template ceiling.

1. Require verified Standby, deregistration, stopped services, sealed start slots, old boot ID and confirmed preservation of the detached original and locked snapshot. Persist the old volume's claim separately. Under the host lease use the dedicated recovery session to call `CreateVolume` once with a recorded client token, no snapshot, approved AZ, encryption key and deployment tag. Carry forward the verified post-growth GiB, provisioned IOPS and throughput, each at least the larger of current and approved requirements. Check quotas, cap and cost before creation and read back all three settings before use. Apply approved recovery performance and sufficient source size on both inspection and replay copies. Record the new ID and acquire its volume lease. Verify the original remains detached, attach the new disk at the approved mapping, check deletion on termination is disabled and apply the scoped [enrolment tags](../deployment/ubuntu.md#enrol-a-new-active-disk).
2. Transactionally create `WAL#<new-volume>` in `ENROLLING` and bind `ENROLL#<instance>` to the creation request, mapping, old boot, operation, current generations, staged revision, approved phase and 10-minute registration deadline. Require the existing host lease, volume lease, matching pending operation and no active data-service slots. This is authority for first-time XFS creation and inspection only. It grants **no writer permit**.
3. Record the reboot intent. The recovery child under its scoped enrollment session issues `RebootInstances` for that isolated instance once. Confirm the same EC2 instance, changed boot ID, SSM online and continuing Standby. On ambiguous response inspect the boot ID and work journal. Do not loop reboots. The host's [preparation oneshot](../deployment/ubuntu.md#enrol-a-new-active-disk) recognises the replacement intent, leaves both data units stopped, checks the new device, journals creation, mounts, configures monitoring and restages the approved target. It cannot start the predecessor or the candidate by itself.
4. Run a fresh `inspect` after the boot. Match its receipt to this boot, serial, new ID, mounted XFS UUID, size, completed creation journal and empty filesystem. Verify the EC2 mapping and independently read fresh disk measurements emitted **after** the new mount under its complete dimensions. Record the sample times and alarm mapping. Under the same generations and boot identity, conditionally bind UUID, receipt and metric evidence, transition `ENROLLING → NEW_EMPTY` and close the enrolment intent. On any uncertainty block without formatting again.
5. Return the verified disk receipt and settle the delegated work. Only now may the parent request a [first-writer permit](#start-permits-and-route-changes). Its transaction moves `NEW_EMPTY → OPEN`. Use a fresh fenced activation for the staged revision and verify readiness before leaving Standby. No measurement, receipt or `NEW_EMPTY` transition can itself start the service.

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
