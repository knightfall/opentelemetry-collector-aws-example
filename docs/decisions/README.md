# Architecture decision records

The following records capture the architecture chosen for blueprint v3 and expanded through v3.3. The approved specification is [e04a6f9](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6). Each decision has a stable ID. Read the linked contract for implementation detail and the [requirements matrix](../requirements/traceability.md) for affected tasks and tests.

## ADR-01

**Use reusable CDK stacks with a private Ubuntu fleet.** Platform teams need to run the example by itself or compose it into an existing application. Supply a three-zone VPC by default and accept an explicit existing VPC. Keep a dedicated NLB in both cases. Use Ubuntu Server 24.04 LTS for every EC2 role, including replay. Resolve a verified upstream Contrib build and a concrete AMI at release preparation.

A managed distribution or a moving release tag could simplify installation but changes the available components or produces different binaries on successive launches. The [stack contract](../architecture/stacks.md) makes package maintenance, controlled updates and lifecycle ownership explicit. Revisit for another operating system, topology or tenant isolation model.

## ADR-02

**Offer two distinct durability boundaries.** Use EBS by default for a single fleet with fewer services. Replicate the buffer with MSK when recovery during zonal failure is required. EBS needs a same-zone recovery owner. MSK adds a producer path, consumers, partitions and retention risks. Avoid silently falling back to a second buffer during a broker failure because that changes the acknowledgement boundary and replay ordering.

The [durability specification](../specifications/durability.md) limits the claim to eligible accepted data and retryable outages within a measured envelope. Qualify each [capacity profile](../sizing/capacity.md) independently. A cross-Region requirement would need a new decision. [ADR-11](#adr-11) supersedes permission to reopen pending or uncertain original stores.

## ADR-03

**Record routing eligibility at admission.** ClickHouse is always active. A and B are independent opt-ins. The off switch stops future assignments and preserves already assigned backlog within its storage limits. Automatic catch-up of all off-period records would violate this choice.

EBS opens only eligible queues. MSK stores one copy per signal with trusted routing headers, avoiding three copies of the same stream. Require a positive trusted flag before delivering to an optional consumer. Restrict producers and test forged, absent and duplicated flags. Per-destination topics remain a fallback design only after review if the pinned components cannot safely enforce eligibility. See [routing](../specifications/collector.md) and [replay](../specifications/durability.md).

## ADR-04

**Separate immutable releases from the choice of deployment method.** Use a numbered template for normal refresh and staged SSM commands for compatible changes. Share one artifact manifest, predecessor and committed SSM pointer. A host replacement must preserve the outcome of the last successful fast change.

Letting hosts independently fetch the newest configuration would remove canary control and allow divergent rollbacks. The [promotion protocol](../deployment/rollouts.md) therefore needs deployment ownership, a pending revision and a convergence check after promotion. Changes to the storage backend or backend identity need a separate migration.

## ADR-05

**Keep credentials out of the Collector's outbound OTLP addresses.** A resolves one SSM SecureString URL. B uses a header map from Secrets Manager. Both use separate fixed loopback listeners in a restricted forwarding service. A direct URL can surface in errors, and following redirects could expose headers to a different host.

This adds a small component to build, supervise and test. Use pinned routes, no redirects, upstream acknowledgement and sanitized error handling. The relay has no queue or independent retry layer. Review [security controls](../security/controls.md) and [forwarding behavior](../specifications/collector.md) if the authentication contract changes.

## ADR-06

**Verify drainage before shutdown and preserve on uncertainty.** A clean process exit can leave persistent work. A zero-depth queue can hide an active request. Check both target groups, sockets, stable acceptance and exporter progress before shutdown. Apply the [shared drain gate](../deployment/rollouts.md#shared-drain-gate) for up to 15 minutes after ingress isolation.

On timeout halt the rollout. Standby permits safe return of an unchanged host. A terminating host needs explicit retention and recovery. Preserving work can extend a release and incur charges. Exclude only intentionally parked destinations. Revisit the deadline against measured drain times.

## ADR-07

**Bound storage automation by identity, telemetry and cost.** Monitor logical queues separately from filesystem headroom. A persistent store can retain allocated pages after replay, while a short logical queue can fill on a large disk. Size the outage budget in advance. Use [bounded growth](../sizing/capacity.md) and [alerts](../specifications/monitoring.md) for additional pressure.

Unconditional enlargement on every alarm risks repeat charges and service throttling. Recheck fresh evidence and the last modification, serialize by volume and verify the mounted XFS result. Keep operational escalation at caps and stale metrics.

## ADR-08

**Write orchestration in TypeScript Lambda durable functions.** Drain, rollout, resize and recovery require waits, retries and compensation. The team prefers ordinary code to maintaining an Amazon States Language graph. Generating Step Functions through CDK would retain that graph. Building all progress tracking from ordinary Lambdas would make the project responsible for every checkpoint and resumption.

The [selected SDK](https://docs.aws.amazon.com/lambda/latest/dg/durable-step-functions.html) handles checkpointing. [Workflows](../automation/workflows.md) still own deterministic replay, idempotent external effects, explicit Auto Scaling heartbeats, leases, retries, terminal failure handling and reconciliation. DynamoDB coordinates independent executions. It does not duplicate the SDK's replay log. Revisit if regional feature availability or operation quotas block a qualified deployment.

## ADR-09

**Use the smallest test environment that can prove the behavior.** SDK fidelity varies by operation. Compare AWS Emulator and MiniStack against the same acceptance contract, pin the chosen tools and record gaps. Exercise the real Collector, Kafka, ClickHouse and test endpoints locally. Test disk and service ordering on Ubuntu. The [testing strategy](../testing/strategy.md) reserves IAM, real EC2 transitions, EBS and MSK behavior for an explicitly authorized account. A mocked success response alone is insufficient evidence.

## ADR-10

**Treat documentation as a maintained release artifact.** Give each requirement, task and scenario a stable identifier. Publish the [task proposals](../tasks/README.md) as issues only after owner review. A changed decision must include its reason, affected data and compatibility impact, rollback, linked tests and updated operating procedures. Add a successor record and mark the original superseded. Preserve the original decision history and cross-link both directions. Update the [change history](../../CHANGELOG.md) in the same change.

## ADR-11

**Protect live dispatch and recovery inputs.** The [live dispatch gate](../specifications/durability.md#live-dispatch-gate) also blocks production EBS use until acknowledged items survive transient read and decode faults. Snapshot protection starts too late to cover live deletion. This supersedes the earlier in-place recovery allowance under [ADR-02](#adr-02). The [pinned file queue](https://github.com/open-telemetry/opentelemetry-collector/blob/v0.167.0/exporter/exporterhelper/internal/queue/persistent_queue.go#L369-L416) can remove dispatched keys before reinsertion. On a second crash, an operation may have neither a completed delivery nor a readable item in the working copy. Preserve a fenced original and an encrypted, protected snapshot. Open a fresh isolated clone for each uncertain replay attempt. Stop on unknown metadata, an unproven reader or unresolved delivery evidence. A snapshot preserves bytes and cannot prove successful replay.

For an upgrade or rollback, select the compatible binary, authorized destination and approved credential version before starting. Preserve historical keys, IDs and offsets. Keep an unresolved source quarantined until its disposition is authorized. Include additional capacity, recovery time, KMS and retained snapshot costs. Follow the [recovery runbook](../runbooks/operations.md#recover-a-retained-queue) and require V08, V16 and V20. The change applies to every trigger, including automatic restarts, fast updates and previously disabled routes.

The [recovery contract](../specifications/durability.md#recovery-ownership) compares each queue's item identities and counts against independent evidence. It requires a live coverage receipt before parking work and a subsequent closed interval after stopping the writer. The [sizing calculation](../sizing/capacity.md#ebs-evidence-journal) includes the local outbox, root disk and synchronous stream limits. Model both the busiest host and the whole fleet when exercising the workload.

## ADR-12

**Retain used MSK attempt identifiers.** The [assignment protocol](../automation/protocol.md#guarded-partition-ownership) must distinguish a repeated request for a current attempt from reuse after another attempt has superseded it. Keeping only a mutable offset row loses this history. T22 and T44 therefore create an immutable attempt receipt in the disposition table in the same transaction as each new claim. Scope the key to the source partition, destination group, offset and attempt ID digest. Preserve holds. No record transaction consults a fleet control row.

The [capacity model](../sizing/capacity.md#synchronous-disposition-budget) for T06 and T39 includes a third strongly consistent read and transactional write on claim. Settlement uses two of each. Size retention for the opening balance, all new offset rows and every attempt receipt. V10 and V22 must verify measured cost and throughput.
