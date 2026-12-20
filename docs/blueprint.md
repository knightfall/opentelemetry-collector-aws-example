# Blueprint v3.3 · EC2 Collector service

**Status** — this revision records the implementation against v3.2, approved at [e04a6f9](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6). The [task index](tasks/README.md#issue-index) tracks implementation and test evidence. The [release hold](implementation/status.md) lists the Collector failures and missing AWS evidence. The behavior described below remains a design target until qualified.

The example serves platform engineers who need to accept OpenTelemetry signals inside a VPC and continue buffering while destinations are unavailable. It covers one AWS account and Region per deployment. A consumer supplies the source networks, certificates, destination services, credential references and measurements. The example provisions the AWS collecting and buffering infrastructure, including MSK when selected.

## Follow a telemetry request

```mermaid
flowchart LR
    P[Producers with retry] --> L[Internal NLB]
    L -->|TLS 4317 or 4318| I[Ubuntu ingress fleet]
    I -->|EBS mode| Q[Per-host persistent queues]
    I -->|MSK mode| K[Replicated signal topics]
    K --> G[Consumer groups on egress fleet]
    Q --> C[ClickHouse]
    Q --> A[Optional OTLP A]
    Q --> B[Optional OTLP B]
    G --> C
    G --> A
    G --> B
```

The two branches are mutually exclusive at deployment. A single internal DNS name fronts both protocols. Accept traces, metrics and logs. Carry no producer credentials into storage or a downstream authentication context. A and B can both be on, both off or either one on. ClickHouse is always selected.

| Question | EBS | MSK |
| --- | --- | --- |
| When can ingress acknowledge a successful request? | After each selected queue has accepted it durably. | After the brokers acknowledge the write to the in-sync replicas. |
| What preserves eligibility? | Only enabled destinations receive a durable queue entry. | Ingress supplies trusted record headers. Each consumer checks its own flag. |
| What happens to an unavailable sink? | Its queue grows and the other queues continue within shared resource limits. | Its consumer group falls behind and other groups can advance. |
| What happens to an interrupted writer? | Fence and protect the original, then replay a verified snapshot clone on an isolated same-AZ host. | Another consumer takes its partitions and resumes from marked, committed progress. |
| What can still fail? | Disk loss, AZ isolation, queue limits or shared pressure can block delivery. | Unavailable quorum blocks durable acceptance. Retention expiry can remove unconsumed records. |

The target is **at-least-once delivery for durably accepted records during retryable failures within the designed envelope**. Partial fan-out or a lost acknowledgement can produce duplicates. Permanent downstream rejection and OTLP partial success require explicit investigation. Use retry-capable producers, account for duplicates at destinations and monitor dropped data. The [durability contract](specifications/durability.md) defines failure boundaries. No multi-Region failover or exactly-once guarantee is implied.

Apply [ADR-11](decisions/README.md#adr-11) before coding a restart. Authorize every start against the current route generation. Treat unverified or nonempty WALs as protected sources and use isolated clones for replay. Distinguish an intentional MSK exclusion from malformed routing data. The [review register](review.md) maps these changes to evidence.

## Follow a configuration change

```mermaid
flowchart TD
    Input[Reviewed configuration and release lock] --> Validate[Validate schema, capacity and Collector]
    Validate --> Store[Immutable S3 revision]
    Store --> Review[Independent review and registration]
    Review --> Dispatcher[Authorized dispatcher]
    Dispatcher --> Control[TypeScript Lambda durable workflow]
    Control --> Normal[Native instance refresh]
    Control --> Fast[SSM command on canary then peers]
    Normal --> Drain[Verify drain per retiring host]
    Fast --> Drain
    Drain -->|Verified| Apply[Complete replacement or activate revision]
    Apply --> Check[Probe health and fleet revision]
    Check -->|Converged| Active[Promote SSM active revision]
    Drain -->|Timeout or uncertainty| Hold[Pause, preserve backlog and alert]
    Check -->|Failure with settled state and approval| Restore[Protected rollback and verification]
    Check -->|Unresolved effects or conflicting evidence| Hold
```

A normal release can update the OS, Collector binary and configuration. An SSM release changes compatible settings in place. For example, an operator responding to an outage of A can switch off A while ClickHouse and B stay enabled. Preserve A's earlier eligible backlog. At recovery, turn A on again for the same logical destination. Never use a changed destination as a shortcut to empty an old queue.

Changes take effect per ingress revision during a rolling update. Expose the mixed-revision interval. A successful release requires full convergence, including scale-outs. Switching durability modes is a planned migration to a parallel deployment with explicit cutover, old-buffer reconciliation and rollback. The fast path cannot perform that migration.

## Design map

For exact input and output, start with the [worked r0041 → r0042 change](specifications/release-example.md). Compare it with the [complete Collector YAML](specifications/rendered-configs.md), the [CDK type and resource contracts](architecture/cdk-contract.md), the [Ubuntu service files](deployment/ubuntu.md) and [control API examples](automation/protocol.md). For a single assignment use the [task guides](tasks/README.md#issue-index).

| Need | Canonical contract |
| --- | --- |
| Understand why the design uses each service | [Decision records](decisions/README.md) |
| Add the example to a CDK application | [Stacks and bootstrap](architecture/stacks.md) |
| Configure or switch destinations | [Inputs](specifications/configuration.md) and [Collector](specifications/collector.md) |
| Set outage capacity and expansion limits | [Sizing and cost](sizing/capacity.md) |
| Understand credentials, connectivity and access | [Security controls](security/controls.md) |
| Change a running fleet | [Rollouts](deployment/rollouts.md) and [automation](automation/workflows.md) |
| Detect failures and recover | [Monitoring](specifications/monitoring.md) and [runbooks](runbooks/operations.md) |
| Check evidence and implementation order | [Requirements](requirements/traceability.md), [tasks](tasks/README.md), [strategy](testing/strategy.md) and [scenarios](testing/scenarios.md) |

## Implementation decisions

The [runtime gate](../collector/render/guards.ts) is active on every role. The [qualification record](release/well-architected.md) separates working local delivery fixtures from deployable versions. [ADR-11](decisions/README.md#adr-11) now specifies item-level evidence for the WAL and [ADR-12](decisions/README.md#adr-12) records the immutable Kafka attempt history. The [sizing contract](sizing/capacity.md) includes serialized journal work, combined root and WAL I/O, per-attempt storage and transaction units. Reprice and remeasure when either record format changes.

## Review and release gates

1. **Specification** — the owner approved [PR #1](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/1) for implementation.
2. **Implementation** — follow the 48 linked issues in dependency order. Reviews check the same requirement, task and scenario IDs.
3. **Local evidence** — require offline synthesis, security checks, real component tests and interruption tests. Label simulated results explicitly.
4. **Cloud evidence** — obtain separate authorization for the sandbox account, Region, budget and expiry. Run the live scenarios and document any untested behavior.
5. **Release** — publish exact component versions, limits, measurements, residual risk and recovery drill results. Mark the example unverified for production wherever evidence remains missing.
