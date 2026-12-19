# Durable execution and recovery

[Backlog and issue rules](README.md) · [Requirements](../requirements/traceability.md) · [Verification](../testing/scenarios.md)

The [issue index](README.md#issue-index) links each task to GitHub. Each task inherits the shared completion criteria in the backlog.

## T42

**Provide durable TypeScript workflow constructs** · [Focused instructions](T42.md)

- **Prerequisites** — [T01](foundation.md#t01), [T07](infrastructure.md#t07), [T09](infrastructure.md#t09), [T10](infrastructure.md#t10), [T13](infrastructure.md#t13), [T14](data-plane.md#t14), [T20](data-plane.md#t20)
- **Requirements** — [R17](../requirements/traceability.md#r17)
- **Contracts** — [workflows](../automation/workflows.md)
- **Verification** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V15](../testing/scenarios.md#v15-durable-replay-and-retries)

- [ ] Define typed Node.js 24 durable Lambda contracts with independent invocation and execution deadlines. Separate [IAM entry points](../automation/protocol.md#requests-and-named-executions) for publisher registration and deployment dispatch. Bind T10's validator before first activation, T14's marker verifier, the sealed hook interface and eight immutable SSM documents. Bind the private EBS journal reader. Scope EBS replacement and enrollment sessions to T19's recovery workflow. Implement the [private IAM disposition API and handler](../architecture/cdk-contract.md#msk-record-dispositions), read-only VPC broker observer and isolated first-position initializer. Bind T44's reconciler to the ownership handler.
- [ ] Verify durable configuration, pinned dependencies, scoped IAM and retained versions behind qualified aliases. Deny direct worker invocation of the disposition handler. Keep dispatch and scheduled discovery separate. T47 wires production triggers. No Step Functions state machine is present.

## T43

**Fence overlapping operations and replay** · [Focused instructions](T43.md)

- **Prerequisites** — [T42](durable.md#t42)
- **Requirements** — [R17](../requirements/traceability.md#r17), [R18](../requirements/traceability.md#r18)
- **Contracts** — [workflows](../automation/workflows.md)
- **Verification** — [V15](../testing/scenarios.md#v15-durable-replay-and-retries), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work)

- [ ] Implement conditional deployment, host and volume leases with generation, expiry, operation identity and recorded external action results. Persist each intent before mutation. Fence expired owners before takeover. Handle duplicate named invocations.
- [ ] Concurrent claim tests select one writer. A stale worker cannot promote a revision, repeat a resize or initiate a second replay. Independent resources continue progressing.

## T44

**Handle retries and reconcile interrupted work** · [Focused instructions](T44.md)

- **Prerequisites** — [T43](durable.md#t43)
- **Requirements** — [R17](../requirements/traceability.md#r17), [R18](../requirements/traceability.md#r18)
- **Contracts** — [workflows](../automation/workflows.md)
- **Verification** — [V15](../testing/scenarios.md#v15-durable-replay-and-retries), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V17](../testing/scenarios.md#v17-monitoring-and-notification)

- [ ] Set explicit retry and deadline policies. Implement one-minute discovery for pending actions, hook loss, stuck hosts, missing responses, stale records and detached storage. Reconcile [MSK ownership events](../automation/workflows.md#assignment-reconciliation) immediately and on each sweep. Fence failed owners and resolve claims before granting successor epochs.
- [ ] Classify permanent errors without retry loops. Re-observe ambiguous effects without resetting deadlines. Lost events are recovered or escalated without granting success to unverified work.

## T45

**Build the local durable execution harness** · [Focused instructions](T45.md)

- **Prerequisites** — [T04](foundation.md#t04), [T42](durable.md#t42)
- **Requirements** — [R17](../requirements/traceability.md#r17), [R19](../requirements/traceability.md#r19)
- **Contracts** — [workflows](../automation/workflows.md), [strategy](../testing/strategy.md)
- **Verification** — [V15](../testing/scenarios.md#v15-durable-replay-and-retries)

- [ ] Use the official JavaScript testing SDK and LocalDurableTestRunner with controlled AWS adapters, skipped waits and a separate real-time heartbeat check. Capture bounded histories and effects.
- [ ] Reproduce success, suspension, retry and timeout deterministically without an AWS account. Fixtures contain no live secrets or production endpoint fallback.

## T46

**Inject replay and interruption faults** · [Focused instructions](T46.md)

- **Prerequisites** — [T25](operations.md#t25), [T26](operations.md#t26), [T30](operations.md#t30), [T44](durable.md#t44), [T45](durable.md#t45)
- **Requirements** — [R17](../requirements/traceability.md#r17), [R18](../requirements/traceability.md#r18), [R19](../requirements/traceability.md#r19)
- **Contracts** — [workflows](../automation/workflows.md), [strategy](../testing/strategy.md)
- **Verification** — [V15](../testing/scenarios.md#v15-durable-replay-and-retries), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work)

- [ ] Interrupt before and after each external effect. Deliver delayed and duplicated events, expire leases, race owners and restart with an already applied mutation.
- [ ] Correlate recorded effects with replay history. Verify one promotion, one resize and one current writer per resource and generation. Unresolved states fail closed.

## T47

**Observe durable execution and dead letters** · [Focused instructions](T47.md)

- **Prerequisites** — [T25](operations.md#t25), [T26](operations.md#t26), [T28](operations.md#t28), [T29](operations.md#t29), [T30](operations.md#t30), [T44](durable.md#t44)
- **Requirements** — [R16](../requirements/traceability.md#r16), [R17](../requirements/traceability.md#r17)
- **Contracts** — [monitoring](../specifications/monitoring.md), [workflows](../automation/workflows.md)
- **Verification** — [V15](../testing/scenarios.md#v15-durable-replay-and-retries), [V17](../testing/scenarios.md#v17-monitoring-and-notification)

- [ ] Wire the T24 retention watchdog to production events without duplicating its implementation. Bind production events only for complete handlers and alarms. Add execution status events, encrypted failure queues, throttling and timeout alarms, progress age, heartbeat health, retained resource indicators and safe inspection guidance.
- [ ] Force failed dispatch and failed execution separately. Demonstrate notification, redacted evidence, safe inspection before redrive and recovery after a missing sweep.

## T48

**Reconcile workflow documentation with delivery** · [Focused instructions](T48.md)

- **Prerequisites** — [T40](verification.md#t40), [T46](durable.md#t46), [T47](durable.md#t47)
- **Requirements** — [R17](../requirements/traceability.md#r17), [R21](../requirements/traceability.md#r21)
- **Contracts** — [workflows](../automation/workflows.md), [operations](../runbooks/operations.md)
- **Verification** — [V15](../testing/scenarios.md#v15-durable-replay-and-retries), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V23](../testing/scenarios.md#v23-operator-drills-and-release-evidence)

- [ ] Update entry points, flow diagrams, retry behavior, SDK version, permission boundaries, lock lifecycle, dead letters, troubleshooting and account limitations against the actual implementation.
- [ ] Trace a successful update and an interrupted resize from event to durable history, physical effect and incident closure. Link findings to decisions and tests.
