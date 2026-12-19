# Testing and operational readiness

[Backlog and issue rules](README.md) · [Requirements](../requirements/traceability.md) · [Verification](../testing/scenarios.md)

The [issue index](README.md#issue-index) links each task to GitHub. Each task inherits the shared completion criteria in the backlog.

## T31

**Maintain an emulator capability matrix** · [Focused instructions](T31.md)

- **Prerequisites** — [T04](foundation.md#t04)
- **Requirements** — [R19](../requirements/traceability.md#r19)
- **Contracts** — [strategy](../testing/strategy.md)
- **Verification** — [V03](../testing/scenarios.md#v03-emulator-contracts)

- [ ] Probe exact API requests, error cases and state changes with pinned AWS Emulator and MiniStack. Select the best validated tool for each case and record gaps and service test destinations.
- [ ] No test reaches live AWS. Unsupported responses remain visible. Assertions read resulting state and include negative controls, version and test owner.

## T32

**Build the local telemetry environment** · [Focused instructions](T32.md)

- **Prerequisites** — [T12](infrastructure.md#t12), [T14](data-plane.md#t14), [T31](verification.md#t31)
- **Requirements** — [R19](../requirements/traceability.md#r19)
- **Contracts** — [strategy](../testing/strategy.md)
- **Verification** — [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V10](../testing/scenarios.md#v10-kafka-durability-and-isolation)

- [ ] Create isolated Compose profiles with pinned Collector, ClickHouse, Kafka, two recording TLS endpoints, durable mounts, load generator and fault proxies. Expose test-only controls privately.
- [ ] Start each component from a clean environment, exercise it with standalone test fixtures, inspect recorded identities, inject an outage, restart with preserved storage and remove disposable fixtures. Use T14’s renderer to verify TLS, DDL denial and startup schema outage fields against ClickHouse. T34 integrates the complete production profiles.

## T33

**Verify Ubuntu boot and disk identity in a VM** · [Focused instructions](T33.md)

- **Prerequisites** — [T11](infrastructure.md#t11), [T18](data-plane.md#t18), [T19](data-plane.md#t19), [T23](operations.md#t23), [T30](operations.md#t30)
- **Requirements** — [R06](../requirements/traceability.md#r06), [R19](../requirements/traceability.md#r19)
- **Contracts** — [stacks](../architecture/stacks.md), [strategy](../testing/strategy.md)
- **Verification** — [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity), [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout)

- [ ] Provision a disposable Ubuntu 24.04 test VM and secondary disk. Run production systemd and bootstrap paths with synthetic artifacts, a wrong mount and a recovered filesystem. Verify translated CloudWatch Agent settings and replacement dimensions.
- [ ] Prove service ordering, non-root runtime, duplicate boot safety and online XFS growth on the mounted disposable VM disk. No test may operate on the developer machine’s own disks.

## T34

**Verify the complete delivery matrix** · [Focused instructions](T34.md)

- **Prerequisites** — [T17](data-plane.md#t17), [T18](data-plane.md#t18), [T19](data-plane.md#t19), [T22](data-plane.md#t22), [T28](operations.md#t28), [T32](verification.md#t32)
- **Requirements** — [R07](../requirements/traceability.md#r07), [R08](../requirements/traceability.md#r08), [R09](../requirements/traceability.md#r09), [R19](../requirements/traceability.md#r19)
- **Contracts** — [collector](../specifications/collector.md), [durability](../specifications/durability.md), [strategy](../testing/strategy.md)
- **Verification** — [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V06](../testing/scenarios.md#v06-credentials-and-redaction), [V07](../testing/scenarios.md#v07-destination-switches-and-backlog)

- [ ] Build the external sender and destination ledgers, synthetic credentials, role configuration checks and end-to-end signal and protocol cases. Include incompatible schemas and partial successes. Use T19 replay for parked EBS work and T28 accounting for automatic senders.
- [ ] Report all 72 mode, switch, signal and encoding cells with missing, duplicate and unexpected IDs. Reject any off-period delivery or secret in diagnostic output.

## T35

**Exercise drain-first changes and rollback** · [Focused instructions](T35.md)

- **Prerequisites** — [T25](operations.md#t25), [T26](operations.md#t26), [T33](verification.md#t33), [T34](verification.md#t34), [T45](durable.md#t45)
- **Requirements** — [R12](../requirements/traceability.md#r12), [R13](../requirements/traceability.md#r13), [R14](../requirements/traceability.md#r14), [R19](../requirements/traceability.md#r19)
- **Contracts** — [rollouts](../deployment/rollouts.md), [strategy](../testing/strategy.md)
- **Verification** — [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V14](../testing/scenarios.md#v14-ssm-rollout-and-rollback)

- [ ] Inject long gRPC sessions, HTTP traffic, new launches, slow export, paused switches, invalid candidate, failed canary and interrupted rollback across both paths.
- [ ] Show local event ordering and recovery evidence. A timed-out release cannot turn green. Track NLB, Standby and retained-host validation separately in AWS.

## T36

**Test persistent queue loss and recovery paths** · [Focused instructions](T36.md)

- **Prerequisites** — [T19](data-plane.md#t19), [T30](operations.md#t30), [T33](verification.md#t33), [T34](verification.md#t34)
- **Requirements** — [R10](../requirements/traceability.md#r10), [R15](../requirements/traceability.md#r15), [R19](../requirements/traceability.md#r19)
- **Contracts** — [durability](../specifications/durability.md), [capacity](../sizing/capacity.md), [strategy](../testing/strategy.md)
- **Verification** — [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V20](../testing/scenarios.md#v20-live-ebs-recovery)

- [ ] Interrupt the Collector at enqueue and delivery boundaries. Exercise full queues, exhausted disks, orphaned volumes, incompatible readers, failed XFS growth and repeated recovery.
- [ ] Crash again during clone replay, simulate bad metadata and exhausted storage, then prove exclusive ownership, correct target sizing and observed recovery of eligible IDs. Quantify duplicates and retain all ambiguous cases for review.

## T37

**Test Kafka offset and replica failure paths** · [Focused instructions](T37.md)

- **Prerequisites** — [T22](data-plane.md#t22), [T23](operations.md#t23), [T34](verification.md#t34)
- **Requirements** — [R11](../requirements/traceability.md#r11), [R19](../requirements/traceability.md#r19)
- **Contracts** — [durability](../specifications/durability.md), [strategy](../testing/strategy.md)
- **Verification** — [V07](../testing/scenarios.md#v07-destination-switches-and-backlog), [V10](../testing/scenarios.md#v10-kafka-durability-and-isolation), [V21](../testing/scenarios.md#v21-live-msk-recovery)

- [ ] Inject broker failures, delayed acknowledgements, blocked sinks, invalid headers, stalled partitions, rebalances, missing offsets and consumer death before commit.
- [ ] Demonstrate no commits over a failed record, continued healthy progress and eligible replay within retention. Distinguish local Kafka evidence from managed MSK IAM and replication evidence.

## T38

**Create a gated AWS qualification suite** · [Focused instructions](T38.md)

- **Prerequisites** — [T04](foundation.md#t04), [T25](operations.md#t25), [T26](operations.md#t26), [T30](operations.md#t30), [T35](verification.md#t35), [T36](verification.md#t36), [T37](verification.md#t37), [T46](durable.md#t46), [T47](durable.md#t47)
- **Requirements** — [R05](../requirements/traceability.md#r05), [R20](../requirements/traceability.md#r20)
- **Contracts** — [controls](../security/controls.md), [scenarios](../testing/scenarios.md)
- **Verification** — [V18](../testing/scenarios.md#v18-sandbox-isolation-and-cleanup), [V19](../testing/scenarios.md#v19-live-network-and-access-controls), [V20](../testing/scenarios.md#v20-live-ebs-recovery), [V21](../testing/scenarios.md#v21-live-msk-recovery)

- [ ] Build a manual sandbox suite for TLS, IAM, SSM, ASG, retained disks, actual resize, MSK, notifications and cleanup. Require scoped OIDC, explicit environment, expiry, funding and approved fault targets.
- [ ] A dry run refuses an unapproved or wrong account. Require the applicable local fault checks from T35–T37 and T46 before any live run. An authorized run captures effects, residual resources, owner and removal evidence. Live qualification remains open until demonstrated.

## T39

**Qualify outage and catch-up capacity** · [Focused instructions](T39.md)

- **Prerequisites** — [T06](foundation.md#t06), [T35](verification.md#t35), [T36](verification.md#t36), [T37](verification.md#t37), [T38](verification.md#t38), [T46](durable.md#t46)
- **Requirements** — [R03](../requirements/traceability.md#r03), [R20](../requirements/traceability.md#r20)
- **Contracts** — [capacity](../sizing/capacity.md), [scenarios](../testing/scenarios.md)
- **Verification** — [V22](../testing/scenarios.md#v22-outage-endurance-and-catch-up)

- [ ] Run the rated profile for each selected mode and document the 24-hour outage, continuing input, restoration, catch-up, cost and storage peaks. Keep accelerated simulations as separate evidence.
- [ ] Reconcile all eligible accepted IDs within the declared recovery window. Document duplicates, lost or rejected data and observed limiting factors. Withhold unsupported capacity claims.

## T40

**Publish and drill operational runbooks** · [Focused instructions](T40.md)

- **Prerequisites** — [T19](data-plane.md#t19), [T25](operations.md#t25), [T26](operations.md#t26), [T30](operations.md#t30), [T47](durable.md#t47)
- **Requirements** — [R16](../requirements/traceability.md#r16), [R21](../requirements/traceability.md#r21)
- **Contracts** — [monitoring](../specifications/monitoring.md), [operations](../runbooks/operations.md)
- **Verification** — [V17](../testing/scenarios.md#v17-monitoring-and-notification), [V23](../testing/scenarios.md#v23-operator-drills-and-release-evidence)

- [ ] Complete the runbooks against the delivered tools. Verify dashboard links, read-only diagnostics, escalation, rollback, retained data handling, authorized cleanup and residual costs.
- [ ] A second operator diagnoses synthetic incidents and selects the correct safe action. Record timing, follow-up and any hazardous or ambiguous instructions corrected.

## T41

**Assess Well-Architected readiness and release** · [Focused instructions](T41.md)

- **Prerequisites** — [T35](verification.md#t35), [T36](verification.md#t36), [T37](verification.md#t37), [T38](verification.md#t38), [T39](verification.md#t39), [T40](verification.md#t40), [T48](durable.md#t48)
- **Requirements** — [R01](../requirements/traceability.md#r01), [R20](../requirements/traceability.md#r20), [R21](../requirements/traceability.md#r21)
- **Contracts** — [stacks](../architecture/stacks.md), [scenarios](../testing/scenarios.md), [operations](../runbooks/operations.md)
- **Verification** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), [V18](../testing/scenarios.md#v18-sandbox-isolation-and-cleanup), [V22](../testing/scenarios.md#v22-outage-endurance-and-catch-up), [V23](../testing/scenarios.md#v23-operator-drills-and-release-evidence)

- [ ] Review implemented infrastructure and operational evidence against all six AWS Well-Architected pillars. Record risks, owners, mitigations, tested versions, known limits and documentation reconciliation.
- [ ] Publish a release checklist with evidence paths, open gaps, cost profile and operating boundaries. Unverified production or cloud claims remain blocked.
