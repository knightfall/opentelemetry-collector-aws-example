# Requirements and traceability

Each R identifier describes a checkable requirement. Follow the task links for deliverables, prerequisites and acceptance criteria. Follow the V links for the full procedure. Check the [linked implementation issues](../tasks/README.md#issue-index) for evidence. The scenarios remain qualification requirements.

[Blueprint](../blueprint.md) · [Issue index](../tasks/README.md) · [Verification strategy](../testing/strategy.md) · [Decisions](../decisions/README.md)

| ID | Area | Primary decision |
| --- | --- | --- |
| [R01](#r01) | [Repository and quality](../architecture/stacks.md) | [ADR-01](../decisions/README.md#adr-01) |
| [R02](#r02) | [Settings and releases](../specifications/configuration.md) | [ADR-04](../decisions/README.md#adr-04) |
| [R03](#r03) | [Measured resilience](../sizing/capacity.md) | [ADR-02](../decisions/README.md#adr-02) |
| [R04](#r04) | [Private networking](../architecture/stacks.md) | [ADR-01](../decisions/README.md#adr-01) |
| [R05](#r05) | [Least privilege](../security/controls.md) | [ADR-05](../decisions/README.md#adr-05) |
| [R06](#r06) | [Host reliability](../architecture/stacks.md) | [ADR-01](../decisions/README.md#adr-01) |
| [R07](#r07) | [Primary delivery](../specifications/collector.md) | [ADR-03](../decisions/README.md#adr-03) |
| [R08](#r08) | [Optional authentication](../specifications/collector.md) | [ADR-05](../decisions/README.md#adr-05) |
| [R09](#r09) | [Destination eligibility](../specifications/durability.md) | [ADR-03](../decisions/README.md#adr-03) |
| [R10](#r10) | [Persistent EBS](../specifications/durability.md) | [ADR-02](../decisions/README.md#adr-02) |
| [R11](#r11) | [Replicated MSK](../specifications/durability.md) | [ADR-02](../decisions/README.md#adr-02) |
| [R12](#r12) | [Graceful drain](../deployment/rollouts.md) | [ADR-06](../decisions/README.md#adr-06) |
| [R13](#r13) | [Normal releases](../deployment/rollouts.md) | [ADR-04](../decisions/README.md#adr-04) |
| [R14](#r14) | [Fast releases](../deployment/rollouts.md) | [ADR-04](../decisions/README.md#adr-04) |
| [R15](#r15) | [Bounded expansion](../sizing/capacity.md) | [ADR-07](../decisions/README.md#adr-07) |
| [R16](#r16) | [Observability](../specifications/monitoring.md) | [ADR-07](../decisions/README.md#adr-07) |
| [R17](#r17) | [Durable orchestration](../automation/workflows.md) | [ADR-08](../decisions/README.md#adr-08) |
| [R18](#r18) | [Coordination](../automation/workflows.md) | [ADR-08](../decisions/README.md#adr-08) |
| [R19](#r19) | [Local confidence](../testing/strategy.md) | [ADR-09](../decisions/README.md#adr-09) |
| [R20](#r20) | [Live qualification](../testing/scenarios.md) | [ADR-09](../decisions/README.md#adr-09) |
| [R21](#r21) | [Governance and recovery](../runbooks/operations.md) | [ADR-10](../decisions/README.md#adr-10) |

## R01

**Repository and quality** — Deliver a reusable TypeScript CDK package and runnable example with locked builds, strict static checks, offline CI and reviewable compliance findings.

[Contract](../architecture/stacks.md) · [ADR-01](../decisions/README.md#adr-01)

- **Tasks** — [T01](../tasks/foundation.md#t01), [T02](../tasks/foundation.md#t02), [T03](../tasks/foundation.md#t03), [T04](../tasks/foundation.md#t04), [T41](../tasks/verification.md#t41)
- **Evidence plan** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V18](../testing/scenarios.md#v18-sandbox-isolation-and-cleanup), [V22](../testing/scenarios.md#v22-outage-endurance-and-catch-up), [V23](../testing/scenarios.md#v23-operator-drills-and-release-evidence)

## R02

**Settings and releases** — Resolve one typed model for both paths. Release only verified immutable artifacts and preserve rollback compatibility with pinned credential versions during concurrent scale-out.

[Contract](../specifications/configuration.md) · [ADR-04](../decisions/README.md#adr-04)

- **Tasks** — [T05](../tasks/foundation.md#t05), [T10](../tasks/infrastructure.md#t10), [T12](../tasks/infrastructure.md#t12), [T27](../tasks/operations.md#t27)
- **Evidence plan** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V06](../testing/scenarios.md#v06-credentials-and-redaction), [V07](../testing/scenarios.md#v07-destination-switches-and-backlog), [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V14](../testing/scenarios.md#v14-ssm-rollout-and-rollback), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work)

## R03

**Measured resilience** — Require measured load and size for a 24-hour retryable outage, sustained catch-up, survivor capacity and enforceable storage ceilings. Include local journal work on the busiest host, combined volume demand and the cost of all disposition and [attempt records](../decisions/README.md#adr-12).

[Contract](../sizing/capacity.md) · [ADR-02](../decisions/README.md#adr-02)

- **Tasks** — [T06](../tasks/foundation.md#t06), [T18](../tasks/data-plane.md#t18), [T20](../tasks/data-plane.md#t20), [T39](../tasks/verification.md#t39)
- **Evidence plan** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V10](../testing/scenarios.md#v10-kafka-durability-and-isolation), [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity), [V21](../testing/scenarios.md#v21-live-msk-recovery), [V22](../testing/scenarios.md#v22-outage-endurance-and-catch-up)

## R04

**Private networking** — Use a dedicated three-AZ VPC by default and support a supplied VPC. Own an internal NLB with private TLS on 4317 and 4318 and restricted health checks.

[Contract](../architecture/stacks.md) · [ADR-01](../decisions/README.md#adr-01)

- **Tasks** — [T07](../tasks/infrastructure.md#t07), [T08](../tasks/infrastructure.md#t08), [T13](../tasks/infrastructure.md#t13)
- **Evidence plan** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V19](../testing/scenarios.md#v19-live-network-and-access-controls)

## R05

**Least privilege** — Isolate host, deployment, recovery and automation permissions. Encrypt sensitive state, redact secrets and prove denied access across local UIDs, table boundaries and immutable command ARNs.

[Contract](../security/controls.md) · [ADR-05](../decisions/README.md#adr-05)

- **Tasks** — [T03](../tasks/foundation.md#t03), [T07](../tasks/infrastructure.md#t07), [T09](../tasks/infrastructure.md#t09), [T10](../tasks/infrastructure.md#t10), [T15](../tasks/data-plane.md#t15), [T16](../tasks/data-plane.md#t16), [T38](../tasks/verification.md#t38)
- **Evidence plan** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V06](../testing/scenarios.md#v06-credentials-and-redaction), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V18](../testing/scenarios.md#v18-sandbox-isolation-and-cleanup), [V19](../testing/scenarios.md#v19-live-network-and-access-controls), [V20](../testing/scenarios.md#v20-live-ebs-recovery), [V21](../testing/scenarios.md#v21-live-msk-recovery)

## R06

**Host reliability** — Boot official Ubuntu 24.04 LTS, enforce readiness and mount ordering, pin the latest stable verified Contrib release and support controlled replacement.

[Contract](../architecture/stacks.md) · [ADR-01](../decisions/README.md#adr-01)

- **Tasks** — [T11](../tasks/infrastructure.md#t11), [T12](../tasks/infrastructure.md#t12), [T13](../tasks/infrastructure.md#t13), [T33](../tasks/verification.md#t33)
- **Evidence plan** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity), [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V20](../testing/scenarios.md#v20-live-ebs-recovery)

## R07

**Primary delivery** — Accept traces, logs and metrics over gRPC, HTTP Protobuf and HTTP JSON. Export each to the existing ClickHouse service by default with explicit native TLS, confirmed writes and schema fidelity after cold-start faults.

[Contract](../specifications/collector.md) · [ADR-03](../decisions/README.md#adr-03)

- **Tasks** — [T08](../tasks/infrastructure.md#t08), [T14](../tasks/data-plane.md#t14), [T21](../tasks/data-plane.md#t21), [T34](../tasks/verification.md#t34)
- **Evidence plan** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V06](../testing/scenarios.md#v06-credentials-and-redaction), [V07](../testing/scenarios.md#v07-destination-switches-and-backlog), [V10](../testing/scenarios.md#v10-kafka-durability-and-isolation), [V19](../testing/scenarios.md#v19-live-network-and-access-controls)

## R08

**Optional authentication** — Support a parameter-backed secret URL and a separately authorized header map. Restrict each destination and prevent credential disclosure.

[Contract](../specifications/collector.md) · [ADR-05](../decisions/README.md#adr-05)

- **Tasks** — [T15](../tasks/data-plane.md#t15), [T16](../tasks/data-plane.md#t16), [T34](../tasks/verification.md#t34)
- **Evidence plan** — [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V06](../testing/scenarios.md#v06-credentials-and-redaction), [V07](../testing/scenarios.md#v07-destination-switches-and-backlog)

## R09

**Destination eligibility** — Support all four switch combinations on both paths. Preserve prior backlog and exclude off-period records even after restart and delayed replay. Fence every start. Reject malformed route flags without committing them.

[Contract](../specifications/durability.md) · [ADR-03](../decisions/README.md#adr-03)

- **Tasks** — [T05](../tasks/foundation.md#t05), [T17](../tasks/data-plane.md#t17), [T21](../tasks/data-plane.md#t21), [T22](../tasks/data-plane.md#t22), [T34](../tasks/verification.md#t34)
- **Evidence plan** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V06](../testing/scenarios.md#v06-credentials-and-redaction), [V07](../testing/scenarios.md#v07-destination-switches-and-backlog), [V10](../testing/scenarios.md#v10-kafka-durability-and-isolation), [V21](../testing/scenarios.md#v21-live-msk-recovery)

## R10

**Persistent EBS** — Use encrypted per-host gp3, independent persistent queues, stable identities and single-owner same-AZ recovery. Require item-level proof of completeness for every queue and independent coverage before parking work. Retain every uncertain WAL. Fence and snapshot before any uncertain or nonempty reopen, replaying from a verified clone only.

[Contract](../specifications/durability.md) · [ADR-02](../decisions/README.md#adr-02)

- **Tasks** — [T11](../tasks/infrastructure.md#t11), [T18](../tasks/data-plane.md#t18), [T19](../tasks/data-plane.md#t19), [T24](../tasks/operations.md#t24), [T36](../tasks/verification.md#t36)
- **Evidence plan** — [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity), [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V20](../testing/scenarios.md#v20-live-ebs-recovery)

## R11

**Replicated MSK** — Provision private IAM-authenticated replicated topics only in MSK mode. Require broker acknowledgement, independent group progress and replay-safe offset handling. Retain [immutable attempt receipts](../decisions/README.md#adr-12) and verify reassignment and ambiguous producer outcomes under fault.

[Contract](../specifications/durability.md) · [ADR-02](../decisions/README.md#adr-02)

- **Tasks** — [T20](../tasks/data-plane.md#t20), [T21](../tasks/data-plane.md#t21), [T22](../tasks/data-plane.md#t22), [T37](../tasks/verification.md#t37)
- **Evidence plan** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V07](../testing/scenarios.md#v07-destination-switches-and-backlog), [V10](../testing/scenarios.md#v10-kafka-durability-and-isolation), [V21](../testing/scenarios.md#v21-live-msk-recovery)

## R12

**Graceful drain** — Remove traffic before planned changes, check fresh local evidence and pause after 15 minutes with a safe owner for every queue.

[Contract](../deployment/rollouts.md) · [ADR-06](../decisions/README.md#adr-06)

- **Tasks** — [T23](../tasks/operations.md#t23), [T24](../tasks/operations.md#t24), [T25](../tasks/operations.md#t25), [T26](../tasks/operations.md#t26), [T35](../tasks/verification.md#t35)
- **Evidence plan** — [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V14](../testing/scenarios.md#v14-ssm-rollout-and-rollback), [V15](../testing/scenarios.md#v15-durable-replay-and-retries), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V20](../testing/scenarios.md#v20-live-ebs-recovery)

## R13

**Normal releases** — Roll forward with a native launch-first instance refresh, rollback alarms and explicit protection against lost hooks and unconverged fleets.

[Contract](../deployment/rollouts.md) · [ADR-04](../decisions/README.md#adr-04)

- **Tasks** — [T13](../tasks/infrastructure.md#t13), [T24](../tasks/operations.md#t24), [T25](../tasks/operations.md#t25), [T27](../tasks/operations.md#t27), [T35](../tasks/verification.md#t35)
- **Evidence plan** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity), [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V14](../testing/scenarios.md#v14-ssm-rollout-and-rollback), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V20](../testing/scenarios.md#v20-live-ebs-recovery)

## R14

**Fast releases** — Validate compatible changes with SSM, drain and restart one host at a time, verify re-entry and restore the previous revision on failure.

[Contract](../deployment/rollouts.md) · [ADR-04](../decisions/README.md#adr-04)

- **Tasks** — [T26](../tasks/operations.md#t26), [T27](../tasks/operations.md#t27), [T35](../tasks/verification.md#t35)
- **Evidence plan** — [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V14](../testing/scenarios.md#v14-ssm-rollout-and-rollback), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work)

## R15

**Bounded expansion** — Predict exhaustion from CloudWatch. Grow only the authorized data volume, extend XFS, verify the result and page when constrained.

[Contract](../sizing/capacity.md) · [ADR-07](../decisions/README.md#adr-07)

- **Tasks** — [T06](../tasks/foundation.md#t06), [T29](../tasks/operations.md#t29), [T30](../tasks/operations.md#t30), [T36](../tasks/verification.md#t36)
- **Evidence plan** — [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V17](../testing/scenarios.md#v17-monitoring-and-notification), [V20](../testing/scenarios.md#v20-live-ebs-recovery), [V22](../testing/scenarios.md#v22-outage-endurance-and-catch-up)

## R16

**Observability** — Expose per-signal delivery, capacity, fleet state and workflow failure separately. Alert on missing evidence, retained work and stuck recovery.

[Contract](../specifications/monitoring.md) · [ADR-07](../decisions/README.md#adr-07)

- **Tasks** — [T28](../tasks/operations.md#t28), [T29](../tasks/operations.md#t29), [T40](../tasks/verification.md#t40), [T47](../tasks/durable.md#t47)
- **Evidence plan** — [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V15](../testing/scenarios.md#v15-durable-replay-and-retries), [V17](../testing/scenarios.md#v17-monitoring-and-notification), [V23](../testing/scenarios.md#v23-operator-drills-and-release-evidence)

## R17

**Durable orchestration** — Author TypeScript Lambda durable functions with bounded waits, published versions, explicit retry rules and replay-safe recovery from lost responses.

[Contract](../automation/workflows.md) · [ADR-08](../decisions/README.md#adr-08)

- **Tasks** — [T19](../tasks/data-plane.md#t19), [T23](../tasks/operations.md#t23), [T25](../tasks/operations.md#t25), [T26](../tasks/operations.md#t26), [T30](../tasks/operations.md#t30), [T42](../tasks/durable.md#t42), [T43](../tasks/durable.md#t43), [T44](../tasks/durable.md#t44), [T45](../tasks/durable.md#t45), [T46](../tasks/durable.md#t46), [T47](../tasks/durable.md#t47), [T48](../tasks/durable.md#t48)
- **Evidence plan** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V14](../testing/scenarios.md#v14-ssm-rollout-and-rollback), [V15](../testing/scenarios.md#v15-durable-replay-and-retries), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V17](../testing/scenarios.md#v17-monitoring-and-notification), [V20](../testing/scenarios.md#v20-live-ebs-recovery), [V23](../testing/scenarios.md#v23-operator-drills-and-release-evidence)

## R18

**Coordination** — Fence competing mutations with scoped conditional ownership, record external actions and reconcile independently of event delivery.

[Contract](../automation/workflows.md) · [ADR-08](../decisions/README.md#adr-08)

- **Tasks** — [T10](../tasks/infrastructure.md#t10), [T19](../tasks/data-plane.md#t19), [T27](../tasks/operations.md#t27), [T30](../tasks/operations.md#t30), [T43](../tasks/durable.md#t43), [T44](../tasks/durable.md#t44), [T46](../tasks/durable.md#t46)
- **Evidence plan** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V06](../testing/scenarios.md#v06-credentials-and-redaction), [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V14](../testing/scenarios.md#v14-ssm-rollout-and-rollback), [V15](../testing/scenarios.md#v15-durable-replay-and-retries), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V17](../testing/scenarios.md#v17-monitoring-and-notification), [V20](../testing/scenarios.md#v20-live-ebs-recovery)

## R19

**Local confidence** — Run deterministic offline contracts, emulator tests, production component fault scenarios, Ubuntu VM checks and local durable execution tests.

[Contract](../testing/strategy.md) · [ADR-09](../decisions/README.md#adr-09)

- **Tasks** — [T31](../tasks/verification.md#t31), [T32](../tasks/verification.md#t32), [T33](../tasks/verification.md#t33), [T34](../tasks/verification.md#t34), [T35](../tasks/verification.md#t35), [T36](../tasks/verification.md#t36), [T37](../tasks/verification.md#t37), [T45](../tasks/durable.md#t45), [T46](../tasks/durable.md#t46)
- **Evidence plan** — [V03](../testing/scenarios.md#v03-emulator-contracts), [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V06](../testing/scenarios.md#v06-credentials-and-redaction), [V07](../testing/scenarios.md#v07-destination-switches-and-backlog), [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V10](../testing/scenarios.md#v10-kafka-durability-and-isolation), [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity), [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback), [V14](../testing/scenarios.md#v14-ssm-rollout-and-rollback), [V15](../testing/scenarios.md#v15-durable-replay-and-retries), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V20](../testing/scenarios.md#v20-live-ebs-recovery), [V21](../testing/scenarios.md#v21-live-msk-recovery)

## R20

**Live qualification** — Require separate approval for bounded AWS verification and operational drills. Record actual signal delivery, failure windows, cost and remaining limitations.

[Contract](../testing/scenarios.md) · [ADR-09](../decisions/README.md#adr-09)

- **Tasks** — [T38](../tasks/verification.md#t38), [T39](../tasks/verification.md#t39), [T41](../tasks/verification.md#t41)
- **Evidence plan** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), [V18](../testing/scenarios.md#v18-sandbox-isolation-and-cleanup), [V19](../testing/scenarios.md#v19-live-network-and-access-controls), [V20](../testing/scenarios.md#v20-live-ebs-recovery), [V21](../testing/scenarios.md#v21-live-msk-recovery), [V22](../testing/scenarios.md#v22-outage-endurance-and-catch-up), [V23](../testing/scenarios.md#v23-operator-drills-and-release-evidence)

## R21

**Governance and recovery** — Keep the blueprint, decisions, tasks, evidence and runbooks reconciled. Provide usable recovery procedures and record a Well-Architected assessment before release.

[Contract](../runbooks/operations.md) · [ADR-10](../decisions/README.md#adr-10)

- **Tasks** — [T04](../tasks/foundation.md#t04), [T40](../tasks/verification.md#t40), [T41](../tasks/verification.md#t41), [T48](../tasks/durable.md#t48)
- **Evidence plan** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), [V15](../testing/scenarios.md#v15-durable-replay-and-retries), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V17](../testing/scenarios.md#v17-monitoring-and-notification), [V18](../testing/scenarios.md#v18-sandbox-isolation-and-cleanup), [V22](../testing/scenarios.md#v22-outage-endurance-and-catch-up), [V23](../testing/scenarios.md#v23-operator-drills-and-release-evidence)
