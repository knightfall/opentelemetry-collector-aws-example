# Deployment and operations

[Backlog and issue rules](README.md) · [Requirements](../requirements/traceability.md) · [Verification](../testing/scenarios.md)

The [issue index](README.md#issue-index) links each task to GitHub. Each task inherits the shared completion criteria in the backlog.

## T23

**Verify shared drain and shutdown behavior** · [Focused instructions](T23.md)

- **Prerequisites** — [T18](data-plane.md#t18), [T22](data-plane.md#t22), [T28](operations.md#t28), [T43](durable.md#t43), [T44](durable.md#t44)
- **Requirements** — [R12](../requirements/traceability.md#r12), [R17](../requirements/traceability.md#r17)
- **Contracts** — [rollouts](../deployment/rollouts.md), [workflows](../automation/workflows.md)
- **Verification** — [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V15](../testing/scenarios.md#v15-durable-replay-and-retries)

- [ ] Implement two-target isolation checks, local counter windows, queue and in-flight sampling, consumer handoff and verified process exit. Distinguish parked queues from drained work.
- [ ] Require local [sender evidence](../specifications/monitoring.md#sender-accounting). A busy or unobserved path prevents clean completion. An ordinary healthy host drains. After the 15-minute deadline the workflow preserves data and pauses its parent.

## T24

**Protect launch and termination lifecycle actions** · [Focused instructions](T24.md)

- **Prerequisites** — [T13](infrastructure.md#t13), [T19](data-plane.md#t19), [T23](operations.md#t23)
- **Requirements** — [R10](../requirements/traceability.md#r10), [R12](../requirements/traceability.md#r12), [R13](../requirements/traceability.md#r13)
- **Contracts** — [durability](../specifications/durability.md), [rollouts](../deployment/rollouts.md)
- **Verification** — [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V20](../testing/scenarios.md#v20-live-ebs-recovery)

- [ ] Implement the sealed hook handler for every heartbeat and completion. Own `automation/retention-watchdog.ts` and expose its handler for T47. Verify WAL enrollment at launch. Send immediate heartbeats and repeat within 60 seconds. Retain on abandonment and independently discover waiting or stranded hosts. Fence real termination against ongoing Standby maintenance.
- [ ] Dropped events, callback delay and timeout cause no premature success. On timeout retain the host outside traffic, block new controller grants and promotion, request and verify suspension if active and reconcile all AWS replacements that raced suspension.

## T25

**Coordinate native instance refresh** · [Focused instructions](T25.md)

- **Prerequisites** — [T24](operations.md#t24), [T27](operations.md#t27), [T29](operations.md#t29)
- **Requirements** — [R12](../requirements/traceability.md#r12), [R13](../requirements/traceability.md#r13), [R17](../requirements/traceability.md#r17)
- **Contracts** — [rollouts](../deployment/rollouts.md), [workflows](../automation/workflows.md)
- **Verification** — [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work)

- [ ] Start or adopt a numbered launch-before-terminate refresh with candidate manifest, checkpoint, warmup, alarms and bake. Require a [host grant](../automation/protocol.md#authorize-one-host) per replacement and a verified canary before the next. Disable automatic rollback for route changes. Verify hook outcomes and reconcile the template into CDK state.
- [ ] Pass normal release and failed candidate rollback drills. Detect retained hosts and prevent accidental parallel CloudFormation replacement. An unrelated redeploy preserves the effective revision.

## T26

**Coordinate SSM canary and fast rollout** · [Focused instructions](T26.md)

- **Prerequisites** — [T19](data-plane.md#t19), [T23](operations.md#t23), [T24](operations.md#t24), [T27](operations.md#t27), [T29](operations.md#t29)
- **Requirements** — [R12](../requirements/traceability.md#r12), [R14](../requirements/traceability.md#r14), [R17](../requirements/traceability.md#r17)
- **Contracts** — [rollouts](../deployment/rollouts.md), [workflows](../automation/workflows.md)
- **Verification** — [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V14](../testing/scenarios.md#v14-ssm-rollout-and-rollback)

- [ ] Stage via a pinned SSM document. Verify [zonal surge](../automation/protocol.md#zonal-capacity-guard) before fencing. Enter Standby once with decrement and drain. For a parked WAL, renew parent leases while T19 replaces the disk. Verify its `NEW_EMPTY` receipt before atomic activation. Verify routes, rejoin and recheck capacity.
- [ ] Preserve the instance ID. Invalid input never drains. Stop on failure, restore changed hosts or isolate. Retire only verified, operation-owned spares by ID. Reconcile membership and `AZRebalance` on every exit.

## T27

**Implement revision convergence and compensation** · [Focused instructions](T27.md)

- **Prerequisites** — [T10](infrastructure.md#t10), [T17](data-plane.md#t17), [T43](durable.md#t43), [T44](durable.md#t44)
- **Requirements** — [R02](../requirements/traceability.md#r02), [R13](../requirements/traceability.md#r13), [R14](../requirements/traceability.md#r14), [R18](../requirements/traceability.md#r18)
- **Contracts** — [configuration](../specifications/configuration.md), [rollouts](../deployment/rollouts.md), [workflows](../automation/workflows.md)
- **Verification** — [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V14](../testing/scenarios.md#v14-ssm-rollout-and-rollback), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work)

- [ ] Build the parent release controller with first activation, pre-fence surge reservation, a pending revision, protected promotion and predecessor read-back. Fence disabled consumers and replay before changing ingress. Define scale-out resolution for refresh, SSM, rollback and mixed states.
- [ ] Inject a launch around promotion, stale inputs and a lost parameter write response. Only one owner can promote. Divergent hosts keep the release visibly incomplete.
- [ ] Test removal of one unhealthy optional route in both strategies. Require independent attribution, storage or offset preservation and healthy continuing routes. Verify a persistent candidate-only alarm can permit an explicitly approved return and a concurrent incident blocks it.

## T28

**Collect health, delivery and capacity metrics** · [Focused instructions](T28.md)

- **Prerequisites** — [T13](infrastructure.md#t13), [T18](data-plane.md#t18), [T22](data-plane.md#t22)
- **Requirements** — [R16](../requirements/traceability.md#r16)
- **Contracts** — [monitoring](../specifications/monitoring.md)
- **Verification** — [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V17](../testing/scenarios.md#v17-monitoring-and-notification)

- [ ] Implement the [pre-exec observer](../specifications/monitoring.md#sender-accounting) for MSK ingress, egress and WAL replay. Surface outstanding producer records and final callbacks through inspection, including after cancellation. Verify the actual sender's handshake and account for local failures and retries before the first scrape. Block sends and clean handoff on gaps. Provide evidence to T23 and T19.
- [ ] Configure CloudWatch Agent, sanitized logs and bounded retention and dimensions. Preserve WAL device and volume identity. Map release-specific metrics, including parked queues. Show disk, logical queue and consumer lag separately. Missing series stay unknown.

## T29

**Alarm on impact and forecast exhaustion** · [Focused instructions](T29.md)

- **Prerequisites** — [T06](foundation.md#t06), [T28](operations.md#t28), [T42](durable.md#t42), [T43](durable.md#t43), [T44](durable.md#t44)
- **Requirements** — [R15](../requirements/traceability.md#r15), [R16](../requirements/traceability.md#r16)
- **Contracts** — [capacity](../sizing/capacity.md), [monitoring](../specifications/monitoring.md)
- **Verification** — [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V17](../testing/scenarios.md#v17-monitoring-and-notification)

- [ ] Route alarm states through SNS and EventBridge with validated identity. Reconcile alarm dimensions per attachment. Detect sustained growth, shortened runway, unavailable metrics, permanent errors and expired retention risk.
- [ ] Verify a warning, page, resolution and missing-data alert. Assert notification contents and delivery with no credentials. Sustained pressure remains discoverable after an initial event.

## T30

**Expand gp3 WAL and verify XFS growth** · [Focused instructions](T30.md)

- **Prerequisites** — [T18](data-plane.md#t18), [T29](operations.md#t29), [T43](durable.md#t43), [T44](durable.md#t44)
- **Requirements** — [R15](../requirements/traceability.md#r15), [R17](../requirements/traceability.md#r17), [R18](../requirements/traceability.md#r18)
- **Contracts** — [capacity](../sizing/capacity.md), [workflows](../automation/workflows.md)
- **Verification** — [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V20](../testing/scenarios.md#v20-live-ebs-recovery)

- [ ] Implement the durable growth workflow, opt-in tag and identity checks, quota and cost preflight, one target per operation, bounded polling and a restricted grow-only SSM document.
- [ ] Prove duplicate events do not repeat modification. A lost filesystem response retries only unverified work. Verify mounted UUID, capacity and fresh free bytes. Reject root, cap, cooldown, stale identity and unavailable device cases.
