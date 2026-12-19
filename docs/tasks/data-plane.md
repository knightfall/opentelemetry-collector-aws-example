# Collector, WAL and MSK

[Backlog and issue rules](README.md) · [Requirements](../requirements/traceability.md) · [Verification](../testing/scenarios.md)

Proposed issues for owner review. Each task inherits the shared completion criteria in the backlog.

## T14

**Implement OTLP receivers and ClickHouse delivery** · [Focused instructions](T14.md)

- **Prerequisites** — [T05](foundation.md#t05), [T12](infrastructure.md#t12)
- **Requirements** — [R07](../requirements/traceability.md#r07)
- **Contracts** — [collector](../specifications/collector.md)
- **Verification** — [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V06](../testing/scenarios.md#v06-credentials-and-redaction)

- [ ] Render the three ordinary signal pipelines, isolated main-only EBS probe pipelines, memory limits and receiver protocols. Provide matching ClickHouse DDL and a distinct least-privilege writer using confirmed inserts. Document maturity and upgrade considerations.
- [ ] Test explicit native TLS, schema checks and restricted writer grants locally. Own startup preflight, the replay schema guard contract and [empty EBS verification](../specifications/collector.md#empty-ebs-marker-verification). Supply the probe fixture, marker views and read-only handler for T42. Reject stale proof, missing fields and shared credentials. T32 checks real TLS and cold starts. T34 compares stored traces, logs and metric families.

## T15

**Implement the parameter-backed URL destination** · [Focused instructions](T15.md)

- **Prerequisites** — [T09](infrastructure.md#t09), [T14](data-plane.md#t14)
- **Requirements** — [R08](../requirements/traceability.md#r08), [R05](../requirements/traceability.md#r05)
- **Contracts** — [collector](../specifications/collector.md), [controls](../security/controls.md)
- **Verification** — [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V06](../testing/scenarios.md#v06-credentials-and-redaction)

- [ ] Resolve an encrypted SSM parameter on the authorized host. Add the fixed loopback route, authenticated HTTPS forwarding, safe signal-path joining, bounded I/O and sanitized responses.
- [ ] Exercise path and query credentials with escaped segments. Reject redirects, alternate hosts and malformed URLs. Preserve retry and partial-success semantics without exposing test secrets.

## T16

**Implement the header-authorized destination** · [Focused instructions](T16.md)

- **Prerequisites** — [T09](infrastructure.md#t09), [T14](data-plane.md#t14), [T15](data-plane.md#t15)
- **Requirements** — [R08](../requirements/traceability.md#r08), [R05](../requirements/traceability.md#r05)
- **Contracts** — [collector](../specifications/collector.md), [controls](../security/controls.md)
- **Verification** — [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V05](../testing/scenarios.md#v05-ingress-and-delivery), [V06](../testing/scenarios.md#v06-credentials-and-redaction)

- [ ] Add an isolated route for B and a validated Secrets Manager header map. Separate credentials, listener, upstream connection pool and limits. Prevent inbound metadata and header injection.
- [ ] Verify independent rotation. Reject invalid header names, framing overrides and unsafe redirects. Neither destination receives the other’s secret or can exhaust the other’s request pool.

## T17

**Enforce independent destination eligibility** · [Focused instructions](T17.md)

- **Prerequisites** — [T14](data-plane.md#t14), [T15](data-plane.md#t15), [T16](data-plane.md#t16)
- **Requirements** — [R09](../requirements/traceability.md#r09)
- **Contracts** — [durability](../specifications/durability.md)
- **Verification** — [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V07](../testing/scenarios.md#v07-destination-switches-and-backlog)

- [ ] Materialize the same four eligible route sets for normal and fast releases. Bind each to logical destination identity, retain parked backlog and publish per-revision selection evidence.
- [ ] Verify no disabled credential fetch, no off-period replay and safe re-enable. Refuse backend reassignment of a queue. Use the same fixtures in T18 and T21–T22.

## T18

**Provision EBS WAL and persistent exporter queues** · [Focused instructions](T18.md)

- **Prerequisites** — [T06](foundation.md#t06), [T13](infrastructure.md#t13), [T17](data-plane.md#t17)
- **Requirements** — [R03](../requirements/traceability.md#r03), [R10](../requirements/traceability.md#r10)
- **Contracts** — [capacity](../sizing/capacity.md), [durability](../specifications/durability.md)
- **Verification** — [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V11](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity)

- [ ] Create a dedicated encrypted gp3 device and verified mount, stable file storage identities, synchronized persistence, byte caps, exporter batching and retry rules. Disable deletion at termination.
- [ ] Test stable identities, admission limits and post-enqueue batching locally. T36 verifies actual interrupted writes, retry, saturation, duplicates and failed recovery. No broker resources appear.

## T19

**Recover retained and orphaned WAL volumes** · [Focused instructions](T19.md)

- **Prerequisites** — [T18](data-plane.md#t18), [T28](operations.md#t28), [T43](durable.md#t43), [T44](durable.md#t44)
- **Requirements** — [R10](../requirements/traceability.md#r10), [R17](../requirements/traceability.md#r17), [R18](../requirements/traceability.md#r18)
- **Contracts** — [durability](../specifications/durability.md), [workflows](../automation/workflows.md)
- **Verification** — [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work), [V20](../testing/scenarios.md#v20-live-ebs-recovery)

- [ ] Build and verify the version-locked Go inspection tool and historical artifact projection. Implement inventory discovery, exclusive claim, protected snapshot, same-zone clone and isolated replay including unmount. Pin the compatible binary and destination identities. Record cleared, parked and quarantined outcomes separately.
- [ ] A duplicate claimant, wrong zone or incompatible reader cannot mount the store. Verify state transitions with controlled adapters. T36 and T38 prove actual eligible recovery after abrupt loss while preserving parked and uncertain disks.

## T20

**Provision private replicated MSK and signal topics** · [Focused instructions](T20.md)

- **Prerequisites** — [T06](foundation.md#t06), [T07](infrastructure.md#t07), [T10](infrastructure.md#t10)
- **Requirements** — [R03](../requirements/traceability.md#r03), [R11](../requirements/traceability.md#r11)
- **Contracts** — [capacity](../sizing/capacity.md), [durability](../specifications/durability.md)
- **Verification** — [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege), [V10](../testing/scenarios.md#v10-kafka-durability-and-isolation), [V21](../testing/scenarios.md#v21-live-msk-recovery)

- [ ] Add mode-specific private brokers, encryption, IAM, three precreated signal topics, replication and ISR policy, retention, partition sizing, broker storage scaling and exported ARNs. T09 owns the client permissions.
- [ ] Check replication factor three and minimum ISR two. Demonstrate no plaintext or public clients. EBS mode provisions no broker and MSK mode no local telemetry WAL.

## T21

**Implement synchronous MSK ingestion** · [Focused instructions](T21.md)

- **Prerequisites** — [T13](infrastructure.md#t13), [T17](data-plane.md#t17), [T20](data-plane.md#t20), [T32](verification.md#t32)
- **Requirements** — [R07](../requirements/traceability.md#r07), [R09](../requirements/traceability.md#r09), [R11](../requirements/traceability.md#r11)
- **Contracts** — [collector](../specifications/collector.md), [durability](../specifications/durability.md)
- **Verification** — [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V07](../testing/scenarios.md#v07-destination-switches-and-backlog), [V10](../testing/scenarios.md#v10-kafka-durability-and-isolation)

- [ ] Produce OTLP Protobuf with all-replica acknowledgement and trusted eligibility headers. Align request limits, disable automatic topic creation and keep volatile queues out of the acknowledgement path.
- [ ] Use T32 fixtures to read actual broker headers. Confirm a spoofed input cannot change eligibility. An insufficient replica set or oversized request never produces a false acceptance.

## T22

**Implement independent MSK delivery and replay** · [Focused instructions](T22.md)

- **Prerequisites** — [T21](data-plane.md#t21), [T32](verification.md#t32), [T42](durable.md#t42)
- **Requirements** — [R09](../requirements/traceability.md#r09), [R11](../requirements/traceability.md#r11)
- **Contracts** — [durability](../specifications/durability.md)
- **Verification** — [V07](../testing/scenarios.md#v07-destination-switches-and-backlog), [V10](../testing/scenarios.md#v10-kafka-durability-and-isolation), [V21](../testing/scenarios.md#v21-live-msk-recovery)

- [ ] Create stable per-signal destination groups, fail-closed routing filters and synchronous sink delivery. Mark after processing and verify committed progress and partition isolation.
- [ ] Use T32 fixtures for broker offsets and destination receipts. Require raw validation before metadata normalization and persistent holds for terminal rejections across reassignment. Block production when either protection is missing. T37 owns full fault evidence for successful eligibility filtering, recovery from worker loss, blocked failed offsets, progress of healthy partitions and safe handling of expired records.
