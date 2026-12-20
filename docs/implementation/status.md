# Implementation and evidence

**Release decision — hold.** This repository supplies a runnable offline CDK example, Collector configurations, host and control-plane software, and fault tests. A passing fault test can reproduce an unsafe upstream result. It does not qualify that build for traffic. The [release assessment](../release/well-architected.md) records the remaining work by owner.

Start with the [dependency waves and issues](../tasks/README.md). Every task below links its local command, requirements and scenarios. The [issue tracker](https://github.com/knightfall/opentelemetry-collector-aws-example/issues) is the current record of completion. Reproduce a result using its pull request head, lockfile and checks.

## Changes since approval

The approved [blueprint](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/1) was squash-merged as [e04a6f9](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6). Each entry below links the reviewed changes and the resulting commit on the default branch.

| Pull request | Squash commit | Scope |
| --- | --- | --- |
| [#50](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/50) | [16cf12a](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/16cf12a1e9f6f725d4f5eae638e8415363008b02) | Reproducible TypeScript CDK app and the 48 linked implementation tasks. |
| [#51](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/51) | [b63262f](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/b63262f099f3587b6cf3cd5e0e170601016340a4) | Type-aware ESLint, format, ShellCheck and compiler checks. |
| [#52](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/52) | [92b8435](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/92b843566233368fe1c8812c3d619b8f7b46f73f) | Exporter switches, capacity budgets and AWS Solutions rules. |
| [#53](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/53) | [8c86872](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/8c868720cc8ec7711259f5dbb367e9baf01a7998) | Private networking, NLB, storage, MSK and emulator contracts. |
| [#54](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/54) | [e02cb23](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/e02cb23110273cf5be62b9288021d2d0906c607a) | Immutable artifacts, publisher, approvals, host and workflow roles. |
| [#55](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/55) | [0caf5c0](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/0caf5c0963eee5e2b63167e09610a91d1e7190a1) | Ubuntu 24.04, host isolation, Collector graphs and read-only WAL inspection. |
| [#56](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/56) | [f95d9b8](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/f95d9b89a73f1e7c1100b0c2e6ed2a5e4aaf4ae2) | Two dependency updates in the Go ClickHouse writer. The [rebuild record](host.md#clean-rebuild-after-the-writer-dependency-update) covers the resulting artifacts. |
| [#57](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/57) | [499205d](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/499205dbe5dd3a89abfa1e6df2aaf3b60d479789) | Real delivery matrix, schema, authentication, Kafka and persistent queue fault fixtures. |
| [#58](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/58) | [b18ad0a](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/b18ad0a021a244ab0152ac750568244357f748ab) | Monitoring, lifecycle checks, pressure and recoverable WAL expansion. |
| [#59](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/59) | [5c64c67](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/5c64c67a22ca4a47cdc12c19acc2dfbdcf7965d7) | Six populated stacks, both rollout strategies, retained WAL recovery, failure routing and operator commands. |

## What still prevents release

| Open work | Evidence required |
| --- | --- |
| [#14](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/14) · Host isolation | Confirm a supported Canonical Ubuntu 24.04 AMI enforces the required bind restrictions. The [test guest](host.md#ubuntu-port-reservation) required a rebuilt systemd. |
| [#26](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/26), [#42](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/42) · EBS | The [fault fixture](wal.md) lost acknowledged items. Verify the independent journal and a sender that preserves items through failures and a second recovery crash. |
| [#27](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/27), [#29](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/29), [#40](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/40) · MSK | Establish producer settlement, raw record validation, current assignment, bounded retry and refusal to skip [missing or expired offsets](kafka.md). |
| [#30](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/30), [#36](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/36) · Delivery accounting | Prove every automatic send from startup through settlement. Repeat the 72-cell [matrix](delivery.md#delivery-checks) with qualified senders and the recovery workflow. |
| [#9](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/9), [#45](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/45) · AWS | In an approved account, test private NLB ingress and denied requests, IAM boundaries, notifications, lifecycle hooks, SSM, EBS and managed MSK. Record cleanup. |
| [#47](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/47), [#46](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/46) · Endurance and operations | Measure the full outage, catch-up, retained resources and actual cost. Time a second human operator through the [recovery drills](operations.md) and confirm incident closure. |

The [sandbox and endurance tools](qualification.md) check the evidence supplied for an approved run. Their synthetic test results confer no authorization. See [the six-pillar assessment](../release/well-architected.md) for owners and exit criteria.

## What to run and what it establishes

| Tasks | Implementation and local evidence | Boundary |
| --- | --- | --- |
| [T01](../tasks/T01.md), [T02](../tasks/T02.md), [T03](../tasks/T03.md), [T04](../tasks/T04.md) | [Composition](../../tests/unit/composition.test.ts), [toolchain](../../tests/quality/toolchain.test.ts), [AWS Solutions rules](../../tests/infrastructure/nag.test.ts), [documentation audit](../../tools/check-docs.ts) and [offline CI](../../.github/workflows/ci.yml). | Check both durability modes and both VPC choices. Template assertions cannot prove runtime grants. |
| [T05](../tasks/T05.md), [T06](../tasks/T06.md) | [Switch resolution](switches.md) and [capacity calculator](../../lib/configuration/capacity.ts). Reject incompatible settings, stale selections and insufficient storage or journal budgets. | The fixtures are synthetic. Replace with measured evidence and dated quotes before staging. |
| [T07](../tasks/T07.md), [T08](../tasks/T08.md), [T09](../tasks/T09.md), [T13](../tasks/T13.md), [T20](../tasks/T20.md) | [Infrastructure](infrastructure.md) and [CDK assertions](../../tests/infrastructure) cover subnet, listener, IAM, key, launch, retention and broker properties. | Actual DNS, TLS reachability, IAM allow and deny, zoning and service availability require a sandbox. |
| [T10](../tasks/T10.md), [T11](../tasks/T11.md), [T12](../tasks/T12.md), [T33](../tasks/T33.md) | [Immutable packaging](delivery.md#package-a-local-candidate), [pinned release](../../lib/releases/collector-lock.ts), [Ubuntu boot and disk checks](host.md). | The stock guest failed the listener isolation requirement. Reject any unproven AMI. |
| [T14](../tasks/T14.md), [T15](../tasks/T15.md), [T16](../tasks/T16.md), [T17](../tasks/T17.md) | [Renderer and destination checks](delivery.md#delivery-checks) include ClickHouse, secret URL A, header B, TLS failures and disabled-period IDs. | Local native TLS and controlled endpoints only. A production first-insert guard remains required where automatic dispatch can precede verification. |
| [T18](../tasks/T18.md), [T19](../tasks/T19.md), [T36](../tasks/T36.md) | [Recovery](recovery.md), [crash and saturation](wal.md) and [queue failure tests](../../tests/resilience/wal.test.ts). | Stock persistent dispatch can lose acknowledged work. Preserve original storage. A journal authority and qualified sender must prove complete intervals. |
| [T21](../tasks/T21.md), [T22](../tasks/T22.md), [T37](../tasks/T37.md) | [Group enrollment](offsets.md) and [Kafka results](kafka.md) cover producer replies, consumer offsets, delivery retries and broker loss on a local replicated cluster. | Local Kafka cannot establish MSK IAM behavior. Stock consumer behavior fails required ownership and settlement guarantees. |
| [T23](../tasks/T23.md), [T24](../tasks/T24.md), [T25](../tasks/T25.md), [T26](../tasks/T26.md), [T27](../tasks/T27.md), [T35](../tasks/T35.md) | [Drain-first rollouts](rollouts.md) combine long-lived loopback TLS traffic, modeled ASG and SSM control, deadlines, compensation and restart checks. | Live NLB, lifecycle delivery, refresh and SSM invocation timing remain unverified. |
| [T28](../tasks/T28.md), [T29](../tasks/T29.md), [T30](../tasks/T30.md) | [Telemetry and alarm contracts](../specifications/monitoring.md), [monitoring fixtures](../../tests/monitoring) and [interrupted growth](../../tests/durable/growth.test.ts). | Verify dimensions, alarm transitions and EBS modification in AWS. A larger XFS filesystem does not resize the Collector's logical queue. |
| [T31](../tasks/T31.md), [T32](../tasks/T32.md), [T34](../tasks/T34.md) | [AWS Emulator and MiniStack](emulators.md), [private Compose profiles](../../docker/compose.yaml), [matrix](../../tests/integration/delivery.test.ts) and [history](../../tests/integration/delivery-history.test.ts). | Record accepted, missing, unexpected and duplicate IDs separately. Emulated services only prove the specific calls tested. |
| [T42](../tasks/T42.md), [T43](../tasks/T43.md), [T44](../tasks/T44.md), [T45](../tasks/T45.md), [T46](../tasks/T46.md), [T47](../tasks/T47.md) | [Durable handlers and fences](../../automation), [harness and interruption tests](../../tests/durable), [watchdog and failure queues](reconciliation.md). | Local history, API doubles and wall-clock checks cannot prove managed checkpoint semantics, quotas or dead-letter delivery. |
| [T38](../tasks/T38.md), [T39](../tasks/T39.md) | [Qualification tooling](qualification.md) checks authority, stage order, independent observations, residual resources and outage accounting using synthetic records. | V18–V22 require separate authorization. No AWS deployment, regional spend, 24-hour outage or live catch-up result is claimed. |
| [T40](../tasks/T40.md), [T48](../tasks/T48.md), [T41](../tasks/T41.md) | [Operator drills](operations.md), [control protocol](../automation/protocol.md) and [release assessment](../release/well-architected.md). | Keep release authorization withheld until named owners supply the outstanding evidence. |

## Local test record

The 2026-12-20 qualification branch passed the following local checks on Linux amd64 with Node.js 24.22.3. The CI workflow runs the toolchain and isolated checks. The component, guest and fault exercises have additional build prerequisites.

| Check | Observed result |
| --- | --- |
| Network-disabled suite | 923 tests in 94 files. This includes 300 unit, 184 durable workflow, 139 monitoring, 132 automation, 84 infrastructure, 26 capacity, 23 operator, 21 documentation and 14 sandbox tests. |
| Toolchain and synthesis | Four toolchain tests, ShellCheck on 14 scripts, type-aware ESLint, format, TypeScript and build passed. The four syntheses each returned six populated templates. See the [six Nag reports](../release/well-architected.md#local-evidence-and-limits) for accepted exceptions. |
| Package and configuration | Loaded 18 Lambda entry points. The pinned Collector validated 16 role and switch configurations. The final npm audit reported zero advisories for the locked graph on the test date. |
| Component and fault suites | The [delivery suite](delivery.md#delivery-checks) passed 27 tests including 72 matrix cells. The [EBS profile](rollouts.md) passed 16 cases and the [Kafka profile](kafka.md) passed 10. The suites overlap. Some assertions verify a failure is still reproducible. |
| External boundaries | The [two emulator fixtures](emulators.md) checked 12 API contracts. Seven [Ubuntu guest boots](host.md#clean-rebuild-after-the-writer-dependency-update) ran with disposable disks. The [capacity CLI](qualification.md#reproduce-the-offline-checks) reconciled synthetic ledgers for both modes and made no live claim. |

## Reproduce without production access

Use the [developer commands](../testing/strategy.md#developer-commands) from a clean Linux checkout. Run the isolated, fast suite first. The delivery profiles require separately prepared binaries. Recovery and fault tests must use disposable fixtures. Keep raw histories, credentials and customer data out of pull requests.

The [runtime admission gate](../../collector/render/guards.ts) rejects the published example digest on every role. Changing a flag, approving a manifest or enabling an optional exporter cannot make those bytes safe. A reviewed replacement must prove the [WAL and MSK contracts](../specifications/durability.md) and pass the independent release gates before the first host enters service.
