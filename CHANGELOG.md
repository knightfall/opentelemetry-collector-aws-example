# Change history

## Implementation · T01

- Link [48 issues and their prerequisites](docs/tasks/README.md#issue-index) to the approved blueprint at [e04a6f9](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6).
- Add the private Node 24 package, typed CDK factory, six empty stacks and synthetic EBS and MSK examples. Test composition with owned and supplied networks and verify the Apache license in CI.

## Blueprint v3.2 · review corrections

- Record [technical findings, decisions and test obligations](docs/review.md). Strengthen the release gate for both storage modes and protect replay with [ADR-11](docs/decisions/README.md#adr-11).
- Require explicit ClickHouse TLS and schema fidelity, exact secret versions, per-start authorization, route validation before exclusion, and private broker and disk observation.
- Define the two-fleet CDK contract, immutable SSM documents, separated IAM authority, bootstrap phases and runtime ownership. Reorder tasks to make prerequisites and verification owners explicit.
- Correct first deployment, zonal Standby and retained-host disposal. Fence duplicate lock claims and limit metadata access. Account for active backlog before promising an outage window.
- Specify the [EBS live dispatch gate](docs/specifications/durability.md#live-dispatch-gate), MSK record guards and staged withdrawal, ClickHouse projections and [HTTP 408 handling](docs/testing/example-checks.md#http-exporter-retry-probe).
- Define bootstrap promotion, authorized rollback, restricted marker and hook handlers, per-unit readiness, offline inspection and replay handoff. Use system trust for ClickHouse Cloud without a custom CA file. Budget a lone MSK worker.
- Bind MSK settlements to authenticated workers and assignment changes. Reserve local listener ports through failures. Require independent EBS evidence and align test prerequisites.
- Separate main-only probes, per-unit activation and historical recovery staging. Budget MSK disposition requests, zonal surge, multi-host rollouts and recovery. Specify private broker discovery and credential renewal.
- Bind launch grants to the watchdog decision, separate mount and start operations, and define the EBS evidence interface. Reconcile worker failures outside Kafka callbacks and budget transactional checks.
- Clarify isolated replay with rotated credentials, MSK producer settlement and partition ownership, endpoint activation, ClickHouse verifier transport, refresh generations and task dependencies.
- Record [loopback observations](docs/testing/example-checks.md#runtime-metric-probe). Keep cloud qualification and implementation approval outstanding. Use pull requests for all repository changes.

## Blueprint v3.1 · technical review

- Adopt the [Apache License 2.0](LICENSE) for this repository.
- Add a [worked release](docs/specifications/release-example.md) with complete Collector YAML, TypeScript CDK interfaces, Ubuntu units, CloudWatch settings, versioned SSM requests, operation records, deadlines and failure cases.
- Provide [one small guide per proposed issue](docs/tasks/README.md#issue-index), including the exact section to read, proposed file locations, expected observations and verification commands.
- Record [checks performed on the documentation examples](docs/testing/example-checks.md). The architecture and approval gates remain unchanged.

## Blueprint v3 · initial review

The first repository revision captures the decisions reached during design. Versions 1 and 2 describe earlier design discussions. They were never deployed.

| Revision | Decision | Impact on this baseline |
| --- | --- | --- |
| 1 | Compare a dedicated EBS WAL with a replicated MSK buffer, support three destinations and two deployment paths. | Both modes use private TLS, measured sizing and the same switch behavior. |
| 2 | Select Ubuntu 24.04, require verified draining and pause on timeout, add emulator coverage, ESLint and CDK Nag. | Both update paths use the same evidence requirements. |
| 3 | Select TypeScript Lambda durable functions for orchestration. | The automation stack, failure recovery, testing and tasks T42–T48 use durable execution. Step Functions is a historical alternative only. |

Pending owner review of the specification. GitHub issue numbers, implementation changes and verification evidence will be added in later revisions.
