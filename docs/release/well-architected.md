# Release readiness against the six pillars

**Decision — HOLD** for production, AWS recovery, capacity and cost claims. This 2026-12-20 assessment covers the release gates from [T41](../tasks/T41.md) against the approved [specification at e04a6f9](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6). The [implementation record](../implementation/status.md) identifies the reviewed changes. No commit is qualified for production. No AWS account was inspected or changed for this assessment.

The [AWS Well-Architected Framework](https://docs.aws.amazon.com/wellarchitected/latest/userguide/waf.html) supplies the six areas below. This is a project release checklist. It records local evidence and the risks that still block claims. A formal AWS review, account-level controls assessment and best-practice scoring are outside this evidence set.

| Pillar | Evidence available for review | Remaining release risk and mitigation | Accountable role |
| --- | --- | --- | --- |
| Operational excellence | [Workflow alarms](../../lib/constructs/workflow-alarms.ts), [failure routing tests](../../tests/infrastructure/failures.test.ts), [runbooks](../runbooks/operations.md) | A failed notification, delayed heartbeat or leaked lifecycle token could strand work. Rehearse alert delivery, interrupted execution, recovery and safe escalation with a second operator in [V23](../testing/scenarios.md#v23-operator-drills-and-release-evidence). Record detection through recovery times. | Operations lead |
| Security | [Role boundaries](../../lib/stacks/permissions.ts), [IAM tests](../../tests/infrastructure/permissions.test.ts), [Nag exceptions](../../lib/compliance/index.ts) | Synthetic policies cannot establish actual role, endpoint, key or host isolation. Review each scoped exception and expiry. Perform allowed and denied calls against dedicated fixtures and inspect sanitized audit events in [V19](../testing/scenarios.md#v19-live-network-and-access-controls). | Security owner |
| Reliability | [Retention tests](../../tests/infrastructure/storage.test.ts), [fleet tests](../../tests/infrastructure/fleet.test.ts), [MSK tests](../../tests/infrastructure/msk.test.ts) | Missing journal intervals, an inaccessible historical reader or lost offsets can prevent recovery. Keep the source protected. Complete [V20](../testing/scenarios.md#v20-live-ebs-recovery) and [V21](../testing/scenarios.md#v21-live-msk-recovery), including blocked and interrupted paths. Reconcile every eligible accepted record before claiming recovery. | Data reliability lead |
| Performance efficiency | [Sizing calculations](../../lib/configuration/capacity.ts), [sizing limits](../sizing/capacity.md) | Measured peak service rate, headroom, storage growth, latency and catch-up under continued arrivals remain unknown. Repeat [V22](../testing/scenarios.md#v22-outage-endurance-and-catch-up) for each exact backend, destination mix and rate claimed. | Performance test lead |
| Cost optimization | [Cost model](../../lib/configuration/cost.ts), [pricing requirements](../sizing/capacity.md#estimate-and-control-spend) | No dated regional quote or bill establishes a safe live ceiling. Price all scenarios, including retained data and failed clones. Set independent duration and resource caps. Reconcile actual cost before lifting the hold. | Sandbox budget owner |
| Sustainability | [Fleet bounds](../../lib/constructs/fleet.ts), [storage scaling](../../lib/constructs/msk.ts), [cleanup procedure](../testing/scenarios.md#v18-sandbox-isolation-and-cleanup) | Idle hosts, replicas, retained versions and orphaned snapshots can continue consuming resources after recovery. Record provisioned and used storage, host-hours and bytes transferred per delivered cohort. Review headroom after the drills and assign funded disposal dates without sacrificing recovery evidence. | Platform owner |

These are accountability roles. The release owner must assign named people before any live run and keep their authorizations in the private evidence record.

## Local evidence and limits

The [lockfile](../../package-lock.json) pins the CDK library 2.279.0, CLI 2.1151.0, cdk-nag 3.1.0 and durable execution SDK 3.3.0. The [infrastructure checks](../implementation/infrastructure.md#reproduce-the-checks) target Node.js 24 and synthetic EBS/MSK and created/imported network profiles. The MSK fixture requests Kafka `3.9.x.kraft`. The EC2 templates expect Ubuntu 24.04 amd64. Neither a regional image nor Kafka service availability has been qualified in AWS. Record the actual image IDs, signed package versions, digests and service versions in the private release inventory.

The [six-stack implementation](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/59) passed 874 tests inside a network-disabled container plus four host toolchain checks. That included 84 infrastructure and six composition checks using two Vitest workers. The deliberate empty stack failed as expected. All four full assemblies synthesized. The CDK tests use data-only Lambda fixtures. The separate [packaged handler test](../../tests/resilience/failures.test.ts) exercised the built dispatcher and reconciler over loopback. Archive fresh results for any release candidate.

| AWS Solutions profile | Unresolved findings | Reviewed exceptions |
| --- | ---: | ---: |
| EBS with created VPC | 0 | 120 |
| EBS with imported VPC | 0 | 119 |
| EBS serving | 0 | 120 |
| MSK with created VPC | 0 | 101 |
| MSK with imported VPC | 0 | 100 |
| MSK serving | 0 | 101 |

Each row counts the exceptions on that profile. Profiles share resources and controls, so the rows overlap. Inspect `cdk.out/reviews/` after `npm run cdk:nag`. Verify each compensating control and renew justified exceptions before expiry. Public source and wildcard policy fixtures must remain detectable. A zero unresolved count cannot establish effective AWS permissions.

The first combined CDK run timed out under concurrent startup. The suite now limits worker count. A later hosted toolchain test exhausted the default Node heap by loading a second copy of the project. [PR #58](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/58) confined that negative fixture to one temporary TypeScript project. Full type-aware lint still covers the implementation.

## Funding and operating limits

No actual live cost has been observed. The approved ceiling must cover steady operation, one lost zone, recovery and maximum growth. Include private endpoints and traffic, retained hosts, gp3 IOPS and throughput, CloudWatch, KMS, S3 versions, ledger, durable state, journal or disposition transactions, broker replication and storage. The V20 fixture alone increases a 343 GiB WAL to 515 GiB. One full-size clone alongside its source consumes 1,030 GiB before counting the locked snapshot, replacement and failed attempts. All prices and disposal dates need independent approval. A notification does not enforce a spending limit.

At 1 MiB/s offered and 3 MiB/s service after restoration, a 24-hour backlog needs at least 12 hours to drain while arrivals continue. The arithmetic is a lower bound. A compressed test, reduced input, missed recovery deadline or unsupported destination mix leaves the corresponding capacity claim unverified.

## Conditions for changing the decision

- [ ] The release owner pins one reviewed commit and reconciles [R01, R20 and R21](../requirements/traceability.md), decisions, task status, implementation, dependency locks, known limits, runbooks and change log.
- [ ] The verification lead archives [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), integration, interruption, VM disk and identity tests at that commit. Each result records exact tool, image and artifact identities, inputs, expected outcome, observed outcome and failure evidence.
- [ ] The sandbox owner proves [V18](../testing/scenarios.md#v18-sandbox-isolation-and-cleanup) before and after each authorized run. Record the reviewed resource diff, quotas, independent stop mechanism, cost, ending inventory and every retained resource with its owner and planned disposition.
- [ ] Security and reliability owners close V19–V21 for the selected paths. Explicitly record unsupported service features, missing deny tests, omitted faults and incomplete recovery.
- [ ] Performance and budget owners reconcile V22 results and billed cost against the approved profile. Preserve accelerated results separately.
- [ ] The operations lead completes V23, including reverse migration, a failed recovery narrative, timing, final eligibility and retained-data ownership. The release owner records accepted residual risks and limits. Until then, retain the hold.
