# OpenTelemetry Collector on AWS

**Implementation in progress · Blueprint v3.3 · [Apache License 2.0](LICENSE)**

This example is for teams running OpenTelemetry Collector Contrib on Ubuntu 24.04 EC2 instances. It specifies two ways to keep accepting telemetry while a destination is unavailable. Both use an internal Network Load Balancer, a three-zone Auto Scaling fleet and AWS CDK in TypeScript.

| Choose | When it fits | Recovery boundary |
| --- | --- | --- |
| **EBS WAL** (default) | A single Collector fleet and per-host persistent queues are sufficient. | A retained volume must be recovered in its Availability Zone. Losing access to that zone delays replay. |
| **Amazon MSK** | Ingestion and export must scale independently, or buffered records must remain available through a broker-zone failure. | Kafka replicates the buffer. Consumers must catch up before retention expires. |

[ClickHouse Cloud](docs/specifications/collector.md#clickhouse) receives traces, metrics and logs by default over verified native TLS on port 9440. It uses the operating system trust store without a separate ClickHouse CA file. Two independently switchable OTLP exporters accept a secret endpoint URL or authorization headers. A normal release replaces instances. The fast path uses SSM to update them in place. Both drain active delivery work first and pause on uncertainty.

**Release status** — These examples are for qualification only. The pinned release has an [EBS dispatch loss path](docs/specifications/durability.md#live-dispatch-gate). MSK also needs [raw record validation and persistent rejection handling](docs/specifications/durability.md#pre-dispatch-protection). Neither mode is approved for production.

The CDK application, Lambda workflows and host controller use TypeScript. You can build and synthesize the stacks with Node.js and the locked npm dependencies. Packaging the host uses Go for [two compiled helpers](docs/implementation/host.md#why-the-host-build-uses-go) and a C compiler for a Linux socket bridge. EC2 needs neither compiler. The separate WAL fault tests also use Go.

## Run the CDK example offline

Use Node.js 24 from [.nvmrc](.nvmrc). Install the locked dependencies, then run the build and synthesis without AWS credentials.

```sh
npm ci --ignore-scripts --no-audit --no-fund
npm run typecheck
npm run build
npm run docs:validate
npm run test:offline
npm run cdk:nag
AWS_EC2_METADATA_DISABLED=true npm run synth:matrix
```

The first command that synthesizes the app uses EBS. Networking, Storage, Permissions, Collector and Monitoring now contain resources. Automation remains an empty boundary. Each run writes six templates to `cdk.out/`. The example acknowledges only the empty-template warning (`CloudFormation-Validate::F0001`) on stacks with no resources. Do not deploy these templates. The returned names and ARNs describe planned resources. They do not point to running services.

Run `bash docker/offline.sh` to exercise the offline suites, CDK Nag and the four synthesis profiles in a container with networking disabled. See the [AWS Emulator and MiniStack setup](docs/implementation/emulators.md) for separate loopback-only API checks.

To compose the same boundaries in an existing CDK app, pass your app or stage and [resolved settings](lib/types.ts) to [`createCollectorStacks`](lib/index.ts). Importing the package leaves the caller in charge of app creation and synthesis. The [example entry point](bin/example.ts) uses [synthetic fixtures](bin/fixtures.ts). The [tests](tests/unit/composition.test.ts) cover both network ownership options.

## Preview a release

Use [CDK context](docs/implementation/switches.md) to preview an SSM change on the synthetic MSK profile. This keeps the header exporter enabled and switches the URL exporter off. All examples use synthetic inventory and sizing assumptions. No secret values belong in context.

```sh
AWS_EC2_METADATA_DISABLED=true npm run synth -- -c network=import -c durability=msk \
  -c otlpUrlEnabled=false -c otlpHeadersEnabled=true -c strategy=ssm
```

Use the [release handoff](docs/implementation/delivery.md) for local packaging, readback, independent approval and registration. The control-plane handlers still need their deployment stack.

## Verify the Ubuntu runtime

Follow the [host build and VM handoff](docs/implementation/host.md) to verify the pinned Contrib artifact and build the Ubuntu 24.04 package. Set `OTELCOL_BINARY` to the verified executable and run `npm run test:collector` to check all 16 configurations. The stock Ubuntu image does not meet the port-isolation requirement. Read the [port reservation evidence](docs/implementation/host.md#ubuntu-port-reservation) before planning a guest test.

## Delivery and fault tests

Run the [local delivery matrix](docs/implementation/delivery.md#delivery-checks) with the locked components. Review [WAL dispatch faults](docs/implementation/wal.md) and [Kafka offsets and retries](docs/implementation/kafka.md) before drawing a durability conclusion. A regression test can pass by reproducing a known data loss.

## Local monitoring and workflow checks

The [monitoring contract](docs/specifications/monitoring.md) describes the pressure, lag, heartbeat and release alarms. Run `npm run test:monitoring`, `npm run test:durable` and `npm run test:timing` to exercise the controllers locally. The [growth walkthrough](docs/tasks/walkthrough.md) follows one lost EC2 reply. Keep the local workflow evidence separate from AWS service qualification.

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

For one implementation task, open [the short contributor guide](AGENTS.md) and the assigned file under [the task index](docs/tasks/README.md#issue-index). Examples include [T01 CDK setup](docs/tasks/T01.md), [T17 exporter switching](docs/tasks/T17.md) and [T30 WAL expansion](docs/tasks/T30.md). Each file contains the inputs, expected result, proposed files, three steps, and a focused test.

## Architecture and review

1. Read the [blueprint](docs/blueprint.md) and [architecture decisions](docs/decisions/README.md).
2. Review the [deployment inputs](docs/specifications/configuration.md), [capacity model](docs/sizing/capacity.md) and [security boundaries](docs/security/controls.md).
3. Walk through a [configuration change](docs/deployment/rollouts.md) and an [incident](docs/runbooks/operations.md).
4. Inspect the [requirements matrix](docs/requirements/traceability.md), [48 implementation issues](docs/tasks/README.md) and [acceptance scenarios](docs/testing/scenarios.md).

The design targets 24 hours of downstream unavailability at **measured** load. Durable acceptance, retry, duplicate delivery, permanent rejection and recovery have different boundaries. See [delivery semantics](docs/specifications/durability.md) before choosing a mode. ClickHouse metrics support carries an upstream maturity risk. The pinned build also needs [a verified ClickHouse schema guard](docs/specifications/collector.md#startup-and-replay-gate) before automatic delivery from MSK or a WAL clone. The YAML examples alone cannot provide this protection.

## Implementation status

Read the [technical review and verification gates](docs/review.md). The critical cases include ClickHouse TLS and schema fidelity, recovery from a second crash, invalid Kafka routing metadata and simultaneous rollout or restart. A release must demonstrate the applicable fault tests before claiming the durability target.

[PR #1](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/1) established [e04a6f9](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6) as the approved baseline. Follow the [issue index](docs/tasks/README.md#issue-index) in dependency order. [T01](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/2) covers package setup and stack composition. The [input resolver](lib/configuration/resolve.ts), [capacity model](lib/configuration/capacity.ts) and [CDK Nag checks](lib/compliance/index.ts) run offline. The [emulator profiles](docs/implementation/emulators.md) use temporary local state. Runtime delivery, host and live qualification work remains separately tracked.

The [validation record](docs/testing/example-checks.md) covers the blueprint examples. Live AWS tests require separate authorization and cost controls.

## License

This repository is licensed under the [Apache License, Version 2.0](LICENSE). SPDX identifier `Apache-2.0`.
