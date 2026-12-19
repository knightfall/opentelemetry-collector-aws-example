# OpenTelemetry Collector on AWS

**Specification review · Blueprint v3.2 · [Apache License 2.0](LICENSE)**

This example is for teams running OpenTelemetry Collector Contrib on Ubuntu 24.04 EC2 instances. It specifies two ways to keep accepting telemetry while a destination is unavailable. Both use an internal Network Load Balancer, a three-zone Auto Scaling fleet and AWS CDK in TypeScript.

| Choose | When it fits | Recovery boundary |
| --- | --- | --- |
| **EBS WAL** (default) | A single Collector fleet and per-host persistent queues are sufficient. | A retained volume must be recovered in its Availability Zone. Losing access to that zone delays replay. |
| **Amazon MSK** | Ingestion and export must scale independently, or buffered records must remain available through a broker-zone failure. | Kafka replicates the buffer. Consumers must catch up before retention expires. |

[ClickHouse Cloud](docs/specifications/collector.md#clickhouse) receives traces, metrics and logs by default over verified native TLS on port 9440. It uses the operating system trust store without a separate ClickHouse CA file. Two independently switchable OTLP exporters accept a secret endpoint URL or authorization headers. A normal release replaces instances. The fast path uses SSM to update them in place. Both drain active delivery work first and pause on uncertainty.

**Release status** — These examples are for qualification only. The pinned release has an [EBS dispatch loss path](docs/specifications/durability.md#live-dispatch-gate). MSK also needs [raw record validation and persistent rejection handling](docs/specifications/durability.md#pre-dispatch-protection). Neither mode is approved for production.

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
4. Inspect the [requirements matrix](docs/requirements/traceability.md), [48 proposed issues](docs/tasks/README.md) and [acceptance scenarios](docs/testing/scenarios.md).

The design targets 24 hours of downstream unavailability at **measured** load. Durable acceptance, retry, duplicate delivery, permanent rejection and recovery have different boundaries. See [delivery semantics](docs/specifications/durability.md) before choosing a mode. ClickHouse metrics support carries an upstream maturity risk. The pinned build also needs [a verified ClickHouse schema guard](docs/specifications/collector.md#startup-and-replay-gate) before automatic delivery from MSK or a WAL clone. The YAML examples alone cannot provide this protection.

## Review status

Read the [technical review and verification gates](docs/review.md). The critical cases include ClickHouse TLS and schema fidelity, recovery from a second crash, invalid Kafka routing metadata and simultaneous rollout or restart. A release must demonstrate the applicable fault tests before claiming the durability target.

The architecture has been selected. The specification and examples are for owner review. The [validation record](docs/testing/example-checks.md) distinguishes checks performed on the examples from work still required. There is no deployable application yet. No cloud resources have been provisioned or tested.

The next gate is approval of this specification at a specific Git commit. After approval, create the linked implementation issues, follow their dependencies and attach evidence as work is completed. Live AWS tests have their own authorization and cost controls.

## License

This repository is licensed under the [Apache License, Version 2.0](LICENSE). SPDX identifier `Apache-2.0`.
