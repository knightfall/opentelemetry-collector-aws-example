# Implementation backlog

**48 proposed GitHub issues.** All entries are in specification review. No issue numbers have been assigned. T identifiers are stable and independent of GitHub numbering.

## One task at a time

Open a task ID from the index. Each short file is an assignment with a targeted reading link, inputs, outputs, intended files, ordered steps, a specific check and linked acceptance cases. The proposed paths and commands take effect during implementation. They are absent from this specification-only revision.

Use [AGENTS.md](../../AGENTS.md) to start and resume work. The [worked session](walkthrough.md) shows how to split T30 into smaller checks. The grouped **Issue criteria** link is the scope and completion contract for the task. Record changes in both places. T01 is the first task after specification approval. Follow the explicit Needs field even when a predecessor has a higher ID. T10 and T20 create storage interfaces before T09 grants access. T42 creates reusable control constructs. T47 completes production bindings after monitoring exists.

## Publication and completion rules

1. Obtain explicit owner approval of the specification commit. Resolve open review changes and record the reviewed revision before publishing any issues.
2. Search open and closed issues for the exact task ID before creating one. Use the title `[Tnn] Task title`. Link the short task file and copy the grouped checklist, prerequisites, applicable requirement text and verification links. Convert relative links to GitHub links pinned to the approved revision.
3. Record the actual issue URL in this index and link prerequisites by their GitHub numbers. Resume an interrupted import by matching IDs. Keep one issue per task.
4. Work in dependency order. Keep non-sensitive design, implementation and evidence linked through the task ID. When a contract changes, update the issue, decision record, blueprint, requirements matrix, affected tests and runbook in the same change.
5. Before closing, attach the PR and commit, relevant commands, results, environment and sanitized evidence. Each task owns its portion of the cited scenarios. Separate integration tasks own combined and live evidence. Track live gaps explicitly and keep qualification tasks open until their required observations exist.

## Dependency order

Each wave depends only on earlier waves. Start an individual task as soon as its listed prerequisites are satisfied. A later task ID can be a prerequisite for an earlier one.

| Wave | Eligible tasks |
| --- | --- |
| 1 | [T01](foundation.md#t01) |
| 2 | [T02](foundation.md#t02), [T03](foundation.md#t03), [T05](foundation.md#t05) |
| 3 | [T04](foundation.md#t04), [T06](foundation.md#t06), [T07](infrastructure.md#t07) |
| 4 | [T08](infrastructure.md#t08), [T10](infrastructure.md#t10), [T31](verification.md#t31) |
| 5 | [T20](data-plane.md#t20) |
| 6 | [T09](infrastructure.md#t09) |
| 7 | [T11](infrastructure.md#t11) |
| 8 | [T12](infrastructure.md#t12) |
| 9 | [T13](infrastructure.md#t13), [T14](data-plane.md#t14) |
| 10 | [T15](data-plane.md#t15), [T32](verification.md#t32), [T42](durable.md#t42) |
| 11 | [T16](data-plane.md#t16), [T43](durable.md#t43), [T45](durable.md#t45) |
| 12 | [T17](data-plane.md#t17), [T44](durable.md#t44) |
| 13 | [T18](data-plane.md#t18), [T21](data-plane.md#t21), [T27](operations.md#t27) |
| 14 | [T22](data-plane.md#t22) |
| 15 | [T28](operations.md#t28) |
| 16 | [T19](data-plane.md#t19), [T23](operations.md#t23), [T29](operations.md#t29) |
| 17 | [T24](operations.md#t24), [T30](operations.md#t30), [T34](verification.md#t34) |
| 18 | [T25](operations.md#t25), [T26](operations.md#t26), [T33](verification.md#t33), [T37](verification.md#t37) |
| 19 | [T35](verification.md#t35), [T36](verification.md#t36), [T46](durable.md#t46), [T47](durable.md#t47) |
| 20 | [T38](verification.md#t38), [T40](verification.md#t40) |
| 21 | [T39](verification.md#t39), [T48](durable.md#t48) |
| 22 | [T41](verification.md#t41) |

## Issue index

| Task | Deliverable | Depends on | GitHub issue |
| --- | --- | --- | --- |
| [T01](T01.md) | Initialize the reusable CDK application | Approval | Pending |
| [T02](T02.md) | Enforce TypeScript and script quality | T01 | Pending |
| [T03](T03.md) | Apply CDK Nag to every deployment variant | T01 | Pending |
| [T04](T04.md) | Build credential-free CI and documentation checks | T02, T03 | Pending |
| [T05](T05.md) | Validate deployment and release inputs | T01 | Pending |
| [T06](T06.md) | Calculate measured capacity and cost | T05 | Pending |
| [T07](T07.md) | Provision three-zone private networking | T05 | Pending |
| [T08](T08.md) | Provide dedicated TLS ingestion through the NLB | T07 | Pending |
| [T09](T09.md) | Separate roles, keys and credential access | T05, T07, T10, T20 | Pending |
| [T10](T10.md) | Publish immutable revisions and recovery inventory | T05, T07 | Pending |
| [T11](T11.md) | Bootstrap Ubuntu and guard local storage | T07, T09, T10 | Pending |
| [T12](T12.md) | Lock and validate Collector Contrib releases | T10, T11 | Pending |
| [T13](T13.md) | Build protected EC2 fleets and launch templates | T06, T08, T09, T11, T12 | Pending |
| [T14](T14.md) | Implement OTLP receivers and ClickHouse delivery | T05, T12 | Pending |
| [T15](T15.md) | Implement the parameter-backed URL destination | T09, T14 | Pending |
| [T16](T16.md) | Implement the header-authorized destination | T09, T14, T15 | Pending |
| [T17](T17.md) | Enforce independent destination eligibility | T14, T15, T16 | Pending |
| [T18](T18.md) | Provision EBS WAL and persistent exporter queues | T06, T13, T17 | Pending |
| [T19](T19.md) | Recover retained and orphaned WAL volumes | T18, T28, T43, T44 | Pending |
| [T20](T20.md) | Provision private replicated MSK and signal topics | T06, T07, T10 | Pending |
| [T21](T21.md) | Implement synchronous MSK ingestion | T13, T17, T20, T32 | Pending |
| [T22](T22.md) | Implement independent MSK delivery and replay | T21, T32, T42, T44 | Pending |
| [T23](T23.md) | Verify shared drain and shutdown behavior | T18, T22, T28, T43, T44 | Pending |
| [T24](T24.md) | Protect launch and termination lifecycle actions | T13, T19, T23 | Pending |
| [T25](T25.md) | Coordinate native instance refresh | T24, T27, T29 | Pending |
| [T26](T26.md) | Coordinate SSM canary and fast rollout | T19, T23, T24, T27, T29 | Pending |
| [T27](T27.md) | Implement revision convergence and compensation | T10, T17, T43, T44 | Pending |
| [T28](T28.md) | Collect health, delivery and capacity metrics | T13, T18, T22 | Pending |
| [T29](T29.md) | Alarm on impact and forecast exhaustion | T06, T28, T42, T43, T44 | Pending |
| [T30](T30.md) | Expand gp3 WAL and verify XFS growth | T18, T29, T43, T44 | Pending |
| [T31](T31.md) | Maintain an emulator capability matrix | T04 | Pending |
| [T32](T32.md) | Build the local telemetry environment | T12, T14, T31 | Pending |
| [T33](T33.md) | Verify Ubuntu boot and disk identity in a VM | T11, T18, T19, T23, T30 | Pending |
| [T34](T34.md) | Verify the complete delivery matrix | T17, T18, T19, T22, T28, T32 | Pending |
| [T35](T35.md) | Exercise drain-first changes and rollback | T25, T26, T33, T34, T45 | Pending |
| [T36](T36.md) | Test persistent queue loss and recovery paths | T19, T30, T33, T34 | Pending |
| [T37](T37.md) | Test Kafka offset and replica failure paths | T22, T23, T34 | Pending |
| [T38](T38.md) | Create a gated AWS qualification suite | T04, T25, T26, T30, T35, T36, T37, T46, T47 | Pending |
| [T39](T39.md) | Qualify outage and catch-up capacity | T06, T35, T36, T37, T38, T46 | Pending |
| [T40](T40.md) | Publish and drill operational runbooks | T19, T25, T26, T30, T47 | Pending |
| [T41](T41.md) | Assess Well-Architected readiness and release | T35, T36, T37, T38, T39, T40, T48 | Pending |
| [T42](T42.md) | Provide durable TypeScript workflow constructs | T01, T07, T09, T10, T13, T14, T20 | Pending |
| [T43](T43.md) | Fence overlapping operations and replay | T42 | Pending |
| [T44](T44.md) | Handle retries and reconcile interrupted work | T43 | Pending |
| [T45](T45.md) | Build the local durable execution harness | T04, T42 | Pending |
| [T46](T46.md) | Inject replay and interruption faults | T25, T26, T30, T44, T45 | Pending |
| [T47](T47.md) | Observe durable execution and dead letters | T25, T26, T28, T29, T30, T44 | Pending |
| [T48](T48.md) | Reconcile workflow documentation with delivery | T40, T46, T47 | Pending |
