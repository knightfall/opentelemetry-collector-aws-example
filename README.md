# OpenTelemetry Collector on AWS

**Offline implementation · [Blueprint v3.3](docs/blueprint.md) · [Apache License 2.0](LICENSE)**

This example is for teams running OpenTelemetry Collector Contrib on Ubuntu 24.04 EC2 instances. It includes two buffering paths for downstream outages. Both use an internal Network Load Balancer, a three-zone Auto Scaling fleet and AWS CDK in TypeScript.

| Choose | When it fits | Recovery boundary |
| --- | --- | --- |
| **EBS WAL** (default) | A single Collector fleet and per-host persistent queues are sufficient. | A retained volume must be recovered in its Availability Zone. Losing access to that zone delays replay. |
| **Amazon MSK** | Ingestion and export must scale independently, or buffered records must remain available through a broker-zone failure. | Kafka replicates the buffer. Consumers must catch up before retention expires. |

[ClickHouse Cloud](docs/specifications/collector.md#clickhouse) receives traces, metrics and logs by default over verified native TLS on port 9440. It uses the operating system trust store without a separate ClickHouse CA file. Two independently switchable OTLP exporters accept a secret endpoint URL or authorization headers. A normal release replaces instances. The fast path uses SSM to update them in place. Both drain active delivery work first and pause on uncertainty.

> **Production is blocked.** The pinned [Contrib 0.167.0](lib/releases/collector-lock.ts) validates the examples and runs the local delivery tests. Fault tests reproduced [loss from a persistent queue](docs/specifications/durability.md#live-dispatch-gate) and [Kafka retry and offset problems](docs/implementation/kafka.md). The [runtime gate](collector/render/guards.ts) refuses ingress, egress and replay on these bytes, even if someone supplies a positive approval. Keep fleets at zero. Read the [release checklist](docs/release/well-architected.md) before planning an AWS trial.

The CDK application, Lambda workflows and host controller use TypeScript. You can build and synthesize the stacks with Node.js and the locked npm dependencies. The host build uses Go for [two helpers](docs/implementation/host.md#why-the-host-build-uses-go). One inspects a read-only WAL copy using the Collector’s own data types. The other checks the ClickHouse writer over native TLS. The remaining six Go files are tests. The builder also compiles a small Linux socket bridge in C. EC2 needs neither compiler. See the [Go dependency record](docs/implementation/go-dependencies.md) for versions and verification.

## Run the CDK example offline

Use Linux amd64, Node from [.nvmrc](.nvmrc), npm from [package.json](package.json), OpenSSL and ShellCheck. No AWS credentials are needed. From the checkout run

```sh
npm ci --ignore-scripts --no-fund --no-audit
npm run typecheck
npm run build
npm run bundle
npm run test:offline
AWS_EC2_METADATA_DISABLED=true npm run synth:matrix
```

Each synth creates six populated templates in `cdk.out/` for Networking, Storage, Permissions, Collector, Monitoring and Automation. The matrix covers each durability mode in an owned and an imported VPC. The last assembly replaces the earlier one. The foundations phase has zero serving hosts. Even an empty fleet has billable infrastructure. Keep the synthetic account, AMI, approvals, networks and sink inputs offline.

To preview a change, try the MSK example with an imported VPC, URL exporter A off and header exporter B on.

```sh
AWS_EC2_METADATA_DISABLED=true npm run synth -- -c durability=msk -c network=import \
  -c otlpUrlEnabled=false -c otlpHeadersEnabled=true -c strategy=ssm
```

The preview shows `{"eligible":{"main":true,"a":false,"b":true},"strategy":"ssm"}`. Use `strategy=instance-refresh` for the replacement path. Only ClickHouse is required. Optional bindings default to off. The worked [EBS](examples/ebs.yaml) and [MSK](examples/msk.yaml) files explicitly enable both so the example can exercise a transition. [Publisher switches](docs/implementation/switches.md) resolve against the committed predecessor during an update. Synthesis alone never publishes or activates a release.

To [compose the same boundaries in an existing CDK app](docs/implementation/infrastructure.md#compose-a-deployment), pass your app or stage and [resolved environment](lib/types.ts) to [`createCollectorStacks`](lib/index.ts). Importing the package leaves the caller in charge of app creation and synthesis. The [example entry point](bin/example.ts) uses [synthetic fixtures](bin/fixtures.ts). The [tests](tests/unit/composition.test.ts) cover both network ownership options.

## Operate the example

- Send traces, metrics and logs through the internal NLB. The receiver terminates TLS on 4317 for OTLP/gRPC and 4318 for OTLP/HTTP Protobuf or JSON. Follow [configuration and delivery](docs/implementation/delivery.md) for the route policy, secret versions and ClickHouse Cloud prerequisites.
- Use [the host package](docs/implementation/host.md) and [release procedure](docs/implementation/switches.md) to prepare an immutable revision. A TypeScript Lambda durable workflow coordinates either an Auto Scaling refresh or an SSM canary and peers. [Drain first](docs/deployment/rollouts.md#shared-drain-gate) on both paths. A timeout pauses the change and preserves unverified work.
- In EBS mode [CloudWatch and the reconciler](docs/implementation/reconciliation.md) watch the filesystem. Three 70% samples or a 15-minute trend with less than 12 hours of runway can trigger a bounded gp3 expansion and XFS growth. The example grows 343 GiB to 515 GiB. A full logical queue still needs separate action. Use [recovery](docs/implementation/recovery.md) for retained disks.
- MSK mode uses private IAM-authenticated brokers, replicated signal topics and independent destination groups. [Check lag, ownership, retained offsets and retry limits](docs/implementation/kafka.md). Delivery can duplicate after a lost reply in either mode.
- Run [local AWS Emulator and MiniStack checks](docs/implementation/emulators.md), [operator drills](docs/implementation/operations.md) and the [test suite](docs/testing/strategy.md#developer-commands). The [sandbox qualification procedure](docs/implementation/qualification.md) is separate and requires explicit approval.

## Technical examples

Follow one change across the system. In **r0041** all three destinations receive telemetry. In **r0042** an operator disables A and keeps ClickHouse and B running. In **r0043** A resumes its earlier eligible backlog. A must never receive a log admitted under r0042.

| What to inspect | Open the relevant example |
| --- | --- |
| Collector configuration | [Complete EBS YAML](docs/specifications/rendered-configs.md#ebs-ingress) · [MSK producer YAML](docs/specifications/rendered-configs.md#msk-ingress) · [MSK consumer YAML](docs/specifications/rendered-configs.md#msk-egress) |
| Input to output | [Deployment file and manifest](docs/specifications/release-example.md) · [Expected delivery IDs](docs/specifications/release-example.md#expected-record-ledger) |
| AWS resources | [CDK TypeScript API, stack bindings and resource properties](docs/architecture/cdk-contract.md) |
| Instance behavior | [Ubuntu launch template, disk verification, systemd and SSM](docs/deployment/ubuntu.md) |
| Configuration change | [Durable execution requests, lock records and retry rules](docs/automation/protocol.md) · [Canary sequence](docs/automation/protocol.md#ssm-sequence-for-one-canary) |
| Recovery after a timeout | [Lost API responses](docs/automation/protocol.md#lost-response-traces) · [343 to 515 GiB WAL example](docs/deployment/ubuntu.md#example-growth-decision) |

For one implementation task, open [the short contributor guide](AGENTS.md) and the assigned file under [the task index](docs/tasks/README.md#issue-index). Examples include [T01 CDK setup](docs/tasks/T01.md), [T17 exporter switching](docs/tasks/T17.md) and [T30 WAL expansion](docs/tasks/T30.md). Each file contains the inputs, expected result, links to the implementation, three steps, and a focused test.

## Architecture and review

1. Read the [blueprint](docs/blueprint.md) and [architecture decisions](docs/decisions/README.md).
2. Review the [deployment inputs](docs/specifications/configuration.md), [capacity model](docs/sizing/capacity.md) and [security boundaries](docs/security/controls.md).
3. Walk through a [configuration change](docs/deployment/rollouts.md) and an [incident](docs/runbooks/operations.md).
4. Inspect the [requirements matrix](docs/requirements/traceability.md), [48 implementation issues](docs/tasks/README.md) and [acceptance scenarios](docs/testing/scenarios.md).

The design targets 24 hours of downstream unavailability at **measured** load. Durable acceptance, retry, duplicate delivery, permanent rejection and recovery have different boundaries. See [delivery semantics](docs/specifications/durability.md) before choosing a mode. ClickHouse metrics support carries an upstream maturity risk. The pinned build also needs [a verified ClickHouse schema guard](docs/specifications/collector.md#startup-and-replay-gate) before automatic delivery from MSK or a WAL clone. The YAML examples alone cannot provide this protection.

## Implementation status

Read the [technical review and verification gates](docs/review.md). The critical cases include ClickHouse TLS and schema fidelity, recovery from a second crash, invalid Kafka routing metadata and simultaneous rollout or restart. A release must demonstrate the applicable fault tests before claiming the durability target.

[PR #1](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/1) established [e04a6f9](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6) as the approved baseline. Follow the [issue index](docs/tasks/README.md#issue-index) in dependency order. [T01](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/2) covers package setup and stack composition. See the [implementation and test record](docs/implementation/status.md) for the remaining tasks, what each check establishes and the open release gates.

The [validation record](docs/testing/example-checks.md) covers the blueprint examples. Live AWS tests require separate authorization and cost controls.

## License

This repository is licensed under the [Apache License, Version 2.0](LICENSE). SPDX identifier `Apache-2.0`.
