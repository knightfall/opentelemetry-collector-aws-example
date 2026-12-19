# OpenTelemetry Collector on AWS

**Design review · Blueprint v3 · Documentation only**

This example is for teams running OpenTelemetry Collector Contrib on Ubuntu 24.04 EC2 instances. It specifies two ways to keep accepting telemetry while a destination is unavailable. Both use an internal Network Load Balancer, a three-zone Auto Scaling fleet and AWS CDK in TypeScript.

| Choose | When it fits | Recovery boundary |
| --- | --- | --- |
| **EBS WAL** (default) | A single Collector fleet and per-host persistent queues are sufficient. | A retained volume must be recovered in its Availability Zone. Losing access to that zone delays replay. |
| **Amazon MSK** | Ingestion and export must scale independently, or buffered records must remain available through a broker-zone failure. | Kafka replicates the buffer. Consumers must catch up before retention expires. |

ClickHouse receives traces, metrics and logs by default. Two independently switchable OTLP exporters accept a secret endpoint URL or authorization headers. A normal release replaces instances. The fast path uses SSM to update them in place. Both drain active delivery work first and pause on uncertainty.

## Start here

1. Read the [blueprint](docs/blueprint.md) and [architecture decisions](docs/decisions/README.md).
2. Review the [deployment inputs](docs/specifications/configuration.md), [capacity model](docs/sizing/capacity.md) and [security boundaries](docs/security/controls.md).
3. Walk through a [configuration change](docs/deployment/rollouts.md) and an [incident](docs/runbooks/operations.md).
4. Inspect the [requirements matrix](docs/requirements/traceability.md), [48 proposed issues](docs/tasks/README.md) and [acceptance scenarios](docs/testing/scenarios.md).

The design targets 24 hours of downstream unavailability at **measured** load. Durable acceptance, retry, duplicate delivery, permanent rejection and recovery have different boundaries. See [delivery semantics](docs/specifications/durability.md) before choosing a mode. ClickHouse metrics support carries an upstream maturity risk.

## Review status

The architecture has been selected. This first commit is the specification for owner review. No application, infrastructure templates or executable tests are included. No cloud resources have been provisioned or tested.

The next gate is approval of this specification at a specific Git commit. After approval, create the linked implementation issues, follow their dependencies and attach evidence as work is completed. Live AWS tests have their own authorization and cost controls.

Contributors and coding assistants should start with [AGENTS.md](AGENTS.md).
