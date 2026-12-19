# Network, access and hosts

[Backlog and issue rules](README.md) · [Requirements](../requirements/traceability.md) · [Verification](../testing/scenarios.md)

The [issue index](README.md#issue-index) links each task to GitHub. Each task inherits the shared completion criteria in the backlog.

## T07

**Provision three-zone private networking** · [Focused instructions](T07.md)

- **Prerequisites** — [T05](foundation.md#t05)
- **Requirements** — [R04](../requirements/traceability.md#r04), [R05](../requirements/traceability.md#r05)
- **Contracts** — [stacks](../architecture/stacks.md), [controls](../security/controls.md)
- **Verification** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V19](../testing/scenarios.md#v19-live-network-and-access-controls)

- [ ] Add owned VPC and explicit import paths, private application and broker subnets, endpoints, DNS, controlled egress and security groups. Restrict the EBS marker verifier to the approved HTTPS route. Derive the journal endpoint for an owned VPC and verify supplied import IDs. Check private access for [EBS journal clients](../architecture/cdk-contract.md#external-ebs-evidence), MSK brokers and dispositions. Validate distinct zones and available addresses.
- [ ] Synthesize both paths. Imported subnets remain caller-owned. Routing and reachability checks show no public host or broker exposure.

## T08

**Provide dedicated TLS ingestion through the NLB** · [Focused instructions](T08.md)

- **Prerequisites** — [T07](infrastructure.md#t07)
- **Requirements** — [R04](../requirements/traceability.md#r04), [R07](../requirements/traceability.md#r07)
- **Contracts** — [stacks](../architecture/stacks.md), [collector](../specifications/collector.md)
- **Verification** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V19](../testing/scenarios.md#v19-live-network-and-access-controls)

- [ ] Create an internal cross-zone NLB, two empty TCP target groups, private DNS and NLB-only readiness checks on `13134/readyz`. Configure 180-second deregistration, connection closure and the certificate reference.
- [ ] Both protocols reach verified TLS listeners. Denied sources, mismatched names and public management access fail. A sink outage with queue room does not trigger fleet replacement.

## T09

**Separate roles, keys and credential access** · [Focused instructions](T09.md)

- **Prerequisites** — [T05](foundation.md#t05), [T07](infrastructure.md#t07), [T10](infrastructure.md#t10), [T20](data-plane.md#t20)
- **Requirements** — [R05](../requirements/traceability.md#r05)
- **Contracts** — [controls](../security/controls.md)
- **Verification** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V06](../testing/scenarios.md#v06-credentials-and-redaction), [V19](../testing/scenarios.md#v19-live-network-and-access-controls)

- [ ] Implement role and key boundaries, including ASG service grants, host profiles, operation-specific runtime roles and the restricted live CI role. Separate publishing, registration, sealed hooks, marker verification, broker observation, offset initialization and disposition handling. Bind resource-specific policies when their owning stacks are added.
- [ ] Test allowed and denied actions for journal writers, recovery readers, replacement, enrollment, producers, consumers, promotion and resizing. A host cannot resize its own disk or promote a revision. Document any resource wildcard.

## T10

**Publish immutable revisions and recovery inventory** · [Focused instructions](T10.md)

- **Prerequisites** — [T05](foundation.md#t05), [T07](infrastructure.md#t07)
- **Requirements** — [R02](../requirements/traceability.md#r02), [R05](../requirements/traceability.md#r05), [R18](../requirements/traceability.md#r18)
- **Contracts** — [configuration](../specifications/configuration.md), [controls](../security/controls.md), [workflows](../automation/workflows.md)
- **Verification** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V06](../testing/scenarios.md#v06-credentials-and-redaction), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work)

- [ ] Define storage keys, encrypted S3 artifact versions, manifests and protected DynamoDB operation and inventory records. For the active parameter define only its name and policy. Implement separate S3 staging and the registration validator. Test object identity, renderer compatibility and predecessor with synthetic adapters. T42 owns deployment of the handler. Never synthesize the active parameter as a CloudFormation resource.
- [ ] Reject a modified artifact and stale release. Restore a prior manifest by version. No secret, raw telemetry or rendered credential appears in the artifact or history.

## T11

**Bootstrap Ubuntu and guard local storage** · [Focused instructions](T11.md)

- **Prerequisites** — [T07](infrastructure.md#t07), [T09](infrastructure.md#t09), [T10](infrastructure.md#t10)
- **Requirements** — [R06](../requirements/traceability.md#r06), [R10](../requirements/traceability.md#r10)
- **Contracts** — [stacks](../architecture/stacks.md), [durability](../specifications/durability.md)
- **Verification** — [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity), [V20](../testing/scenarios.md#v20-live-ebs-recovery)

- [ ] Pin a verified Canonical 24.04 AMI. Verify SSM, install CloudWatch Agent and XFS tools, restrict accounts and generate role-specific systemd dependencies. A service start cannot mount a WAL. [Read-only inspection](../deployment/ubuntu.md#read-only-inspection) reports both units without an expected revision.
- [ ] Own the pinned runtime, `otel-control`, per-unit revisions and permits, continuous port reservations and UID isolation. Provide the [root credential broker](../deployment/ubuntu.md#local-credential-and-sender-services), unprivileged client, service and socket checks for T18, T22 and T28, [privileged admission](../deployment/ubuntu.md#ingress-admission-and-readiness) and unprivileged readiness. Test repeated boots, mount failures, foreign peers and lost marker proof. T33 verifies VM restarts and wrong devices.

## T12

**Lock and validate Collector Contrib releases** · [Focused instructions](T12.md)

- **Prerequisites** — [T10](infrastructure.md#t10), [T11](infrastructure.md#t11)
- **Requirements** — [R02](../requirements/traceability.md#r02), [R06](../requirements/traceability.md#r06)
- **Contracts** — [configuration](../specifications/configuration.md), [stacks](../architecture/stacks.md)
- **Verification** — [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity)

- [ ] Resolve the latest stable upstream build per supported architecture during release preparation. Check provenance, checksums and component inventory. Cache exact assets with a compatible renderer and rollback record. Define the offline reader lock. Verify and retain T19's binary at release.
- [ ] A moving upstream tag cannot change an existing launch. Reject digest mismatches. Record binary version, actual metric inventory, startup result and queue compatibility test.

## T13

**Build protected EC2 fleets and launch templates** · [Focused instructions](T13.md)

- **Prerequisites** — [T06](foundation.md#t06), [T08](infrastructure.md#t08), [T09](infrastructure.md#t09), [T11](infrastructure.md#t11), [T12](infrastructure.md#t12)
- **Requirements** — [R04](../requirements/traceability.md#r04), [R06](../requirements/traceability.md#r06), [R13](../requirements/traceability.md#r13)
- **Contracts** — [stacks](../architecture/stacks.md), [rollouts](../deployment/rollouts.md)
- **Verification** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback)

- [ ] Create private On-Demand hosts, numbered templates, readiness reporting, health and scaling policies with replacement headroom. Split ingress and egress by mode. Provide a separate EBS recovery template without an ASG, client listeners or live WAL. Bootstrap empty until safety controls are active.
- [ ] Templates require IMDSv2, dedicated roles and encrypted disks. Validate private target registration, explicit AMI selection and rejection of inadequate maintenance capacity.
