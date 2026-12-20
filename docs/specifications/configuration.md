# Deployment and release inputs

For a full fixture, read the [environment inputs, release manifest and expected record sets](release-example.md).

Applies to T05, T06, T10, T12 and T14–T17. Validate the examples and invalid variants under V01, V04, V06 and V07.

## One input model

The CDK app and configuration publisher share a strict TypeScript input schema and a pure resolver. The reusable factory accepts typed inputs. The example app loads a reviewed environment file. Provide a schema export for editor validation. Fail on unknown or duplicate keys, invalid units, missing measurements and incompatible options before making changes.

Require a dedicated, version-bound [marker verifier reference](collector.md#empty-ebs-marker-verification) for EBS only. Include it in the deployment environment, never in a host release manifest.

The following is an **illustrative fragment**. The host names are deliberately unusable and the references contain no values. Complete it with the network, certificates, measurements and pricing assumptions for the deployment.

```yaml
deploymentId: example
durability: ebs
compute:
  operatingSystem: ubuntu-24.04
  availabilityZones: 3
deployment:
  strategy: instance-refresh
  drainTimeoutSeconds: 900
  onDrainTimeout: pause-and-preserve
sizing:
  requireMeasuredThroughput: true
  outageHours: 24
exporters:
  clickhouse:
    enabled: true
    endpoint: tcp://clickhouse.example.invalid:9440
    secretArn: <clickhouse-credentials-secret-arn>
  otlpUrl:
    enabled: false
    endpointParameter: /otel/example/otlp-url
  otlpHeaders:
    enabled: false
    endpoint: https://headers.example.invalid
    headersSecretArn: <authorization-headers-secret-arn>
```

The ClickHouse connection must verify TLS regardless of the driver DSN scheme. Require explicit `connection_params.secure = "true"` for the native driver. Do not allow insecure driver flags. Secrets are never interpolated into this file. The protected host obtains a complete credential-bearing URL for A, and a header map for B. See [Collector details](collector.md).

| Input group | Required contract |
| --- | --- |
| Identity | Unique deployment ID per account and Region. Use separate namespaces for environments and migrations. Validate account, Region and ownership before live actions. |
| Networking | Default to an owned VPC with an explicitly chosen non-overlapping CIDR. For import supply an existing VPC and private subnet selection in three distinct zones. Require allowed producer groups or CIDRs, trusted destination routes, private DNS name, hosted zone and TLS material reference. |
| Compute | Ubuntu 24.04 LTS. Require instance type, architecture, steady and peak capacity per active fleet, compatible regional AMI IDs and space for bootstrap and replacement. Use a release lock for binaries and images. |
| Durability | `ebs` by default or `msk`. Supply measured sizing inputs and explicit resource ceilings for the selected mode. Reject irrelevant mode-specific provisioning options. |
| Destinations | Require ClickHouse endpoint, database, schema version and credential reference. A and B default off. Enabling requires complete references and a stable logical destination ID. Bind outstanding work to a destination identity even when the secret version rotates. |
| Operations | Require operator notification destination, alarm policy, artifact retention, declared capacity limits and a tested rollback revision for updates. First deployment is an explicit bootstrap operation. |

### Bind credentials to releases

Require `listener.tlsSecretVersionId`, `exporters.clickhouse.secretVersionId` and, when enabled, `exporters.otlpUrl.parameterVersion` and `exporters.otlpHeaders.headersSecretVersionId`. Bind each exact number or version ID to its expected name or ARN, tenant, dataset and approved routing policy. The fragment above omits these fields. Preserve references for future grants separately from the enabled subset in the manifest. Versions may rotate without changing the logical destination. Boot, scale-out and canary restarts must fetch the selected versions only. Rollback revalidates revocation and backend identity. See [security controls](../security/controls.md#secrets-and-release-integrity).

### Effective switches

Only the two non-sensitive destination switches and deployment strategy may be overridden at release time. The [CDK helper and publisher](../implementation/switches.md) use the same strict resolver. Context values, plan overrides and command arguments are strings. YAML destination settings remain booleans.

| CDK context or `plan.json` flag | Publisher flag | Accepted strings |
| --- | --- | --- |
| `otlpUrlEnabled` | `--otlp-url-enabled` | `true`, `false` |
| `otlpHeadersEnabled` | `--otlp-headers-enabled` | `true`, `false` |
| `strategy` | `--strategy` | `instance-refresh`, `ssm` |

Reject conflicting sources and repeated command flags. At bootstrap, omitted switches inherit the reviewed settings. Updates inherit omitted switches from the committed active revision and require the expected predecessor. The deployment strategy defaults to the reviewed candidate file. The immutable manifest records the effective booleans. Deployment approval binds strategy separately. Scale-out uses the committed manifest.

| A | B | Assigned destinations |
| --- | --- | --- |
| off | off | ClickHouse |
| on | off | ClickHouse and URL destination |
| off | on | ClickHouse and header destination |
| on | on | ClickHouse and both OTLP destinations |

For example, `-c otlpUrlEnabled=false -c otlpHeadersEnabled=true -c strategy=ssm` previews ClickHouse and B. The corresponding publisher arguments are `--otlp-url-enabled=false --otlp-headers-enabled=true --strategy=ssm`. Synthesis alone cannot stage, register or activate a release. Turning off a destination requires no successful connection to that destination. Pre-provision the necessary secret references and scoped grants before allowing fast enablement. If missing, return an infrastructure prerequisite error before draining.

## Release operations

| Operation | Input | Result |
| --- | --- | --- |
| Validate | Environment, measurements, candidate settings, release lock | Effective non-secret diff, compatibility checks, calculated capacity and the allowed deployment paths |
| Stage artifacts | Validated candidate and locked dependencies | Exact S3 object versions and digests, including manifest. No release authority. |
| Publish | Staged reference and expected predecessor, null only on bootstrap | Controller registration receipt for immutable release ID, verified artifact digests and rollback reference when applicable |
| Deploy | Release ID, expected predecessor, strategy and operation ID | Durable execution identity, per-fleet progress, final outcome or recovery reason |
| Inspect | Deployment and optionally operation or volume ID | Active and pending revisions, host differences, parked queues, blocked steps and next safe operator action |
| Roll back | Operation, verified predecessor and expected current state | Protected restoration using the same gates and a fresh audit record |

Only a separately authorized initial deployment uses the [bootstrap operation](../automation/protocol.md#bootstrap-only). It is never a release-time override for an existing deployment. Return the registration alias ARN to authorized publishers.

The [CDK return value](../../lib/types.ts) includes internal ingest DNS, ports, a trust bundle reference, the active revision parameter name, dashboard name and URL, registration and deployment aliases, workflow aliases and the deployment identifier. [Reserved names](../../lib/stacks/outputs.ts) do not publish CloudFormation outputs. Restrict worker aliases to internal automation identities and authorized operational inspection. Restrict operational resource references to operators. Never return secret values or signed URLs.

## Compatibility and migration

The renderer must produce role-specific configurations. Validate each combination with the pinned binary before publication. Treat changes to storage identity, endpoint identity, secret access scope, OS, binary, network or fleet topology as incompatible with an in-place configuration update. Validate replay compatibility using a copy of a known queue before a binary upgrade. Keep the last compatible runtime available to recovery hosts.

The example supports at most 256 partitions per signal. Set `egress.max` no higher than 128 or the partition count, whichever is smaller. These are limits of the observer and its validation contract. Only the Kafka observer can return a group snapshot up to 512 KiB, which accommodates maximum-length member IDs and 64-bit offsets. Other control responses remain limited to 96,000 bytes.

Each provisioned MSK destination has three consumer groups, including when that destination is switched off. Fix their role-to-destination mapping when installing the inventory. Both deployment paths may change eligibility for an existing group. Adding a group, removing a group or changing its backend identity requires a separate deployment and a reviewed cutover. A new consumer cannot join safely without seeded offsets, grants and lag monitoring. Neither a refresh nor a new inventory digest authorizes that migration.

For a durability migration, create a separate deployment and verify synthetic ingestion. Record source and destination cutover cohorts, move retry-capable clients in batches, then stop new admissions on the old fleet. Keep the old fleet and storage readable until eligible data is accounted for, including parked work. On reversal, route new traffic to the healthy prior deployment, then reconcile data already accepted by the new one. Do not repurpose an EBS queue as a Kafka offset or assume automatic cross-backend replay.

See [deployment ordering](../deployment/rollouts.md), [capacity validation](../sizing/capacity.md) and [credential boundaries](../security/controls.md).
