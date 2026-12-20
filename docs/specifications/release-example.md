# Worked release from r0041 to r0042

This worked example connects the deployment file, [CDK interface](../architecture/cdk-contract.md#public-api), [rendered configurations](rendered-configs.md), [controller](../automation/protocol.md) and [Ubuntu host](../deployment/ubuntu.md). It describes one concrete input and its expected outputs. The publisher and infrastructure are still proposed. The AWS identifiers, artifact object versions and workload are synthetic.

## Fixed vocabulary

| Name | Meaning across documents |
| --- | --- |
| `example` | Deployment in `ap-southeast-2`, illustrative account `111122223333` |
| `main`, `a`, `b` | ClickHouse, SSM URL destination and header destination respectively |
| `r0041` | Initial fixture with main, A and B selected. Default configuration without overrides selects only main. |
| `r0042` | Main and B selected. A is disabled. No new data is assigned to A. |
| `r0043` | A re-enabled for the original logical destination. Earlier eligible records can replay within retention. |
| `deploy-r0042-01` | One request to change r0041 to r0042 in place. A retry carries the identical request and ID. |
| `otel-example-ingress`, `otel-example-egress` | Dedicated ingress ASG, and remote delivery ASG only when using MSK |
| `/otel/example/active` | Committed release reference in Parameter Store. This is distinct from A's secret URL. |

## Environment fixture

This is the reviewed r0041 source file for an EBS deployment. Example ARNs provide the expected **shape**. No command should apply these values to an account. The synthetic `schemaGuardRef` identifies the [first-insert guard](collector.md#startup-and-replay-gate) evidence for the approved endpoint, driver, schema and exporter hashes. Require a verified binding before any automatic ClickHouse replay or consumption. The renderer consumes logical names and references. The host fetches the values only when its role requires them.

```yaml
schemaVersion: 1
deploymentId: example
env: {account: "111122223333", region: ap-southeast-2}
durability: ebs
network: {kind: create, cidr: 10.70.0.0/16, nat: none}
listener:
  fqdn: otlp.example.invalid
  zoneId: Z000000000000EXAMPLE
  allowedCidrs: [10.50.0.0/16]
  allowedSecurityGroupIds: []
  trustBundleRef: private-ca-v1
  tlsSecretVersionId: 11111111-1111-4111-8111-111111111111
  tlsSecretArn: arn:aws:secretsmanager:ap-southeast-2:111122223333:secret:example/tls-AbCdEf
compute:
  operatingSystem: ubuntu-24.04
  architecture: amd64
  availabilityZones: 3
  instanceType: m7i.large
  min: 3
  desired: 3
  max: 6
deployment:
  strategy: instance-refresh
  drainTimeoutSeconds: 900
  onDrainTimeout: pause-and-preserve
sizing:
  requireMeasuredThroughput: true
  outageHours: 24
  measuredInputBytesPerSecond: 1048576
  signalWeights: {traces: 1, metrics: 1, logs: 1}
  destinationEncodingFactors: {main: 1, a: 1, b: 1}
  busiestSurvivingHostShare: 0.6
  measuredDeliveryBytesPerSecondPerSink: 3145728
  measurementRef: fixture-only
wal:
  iops: 3000
  throughputMiBps: 125
  physicalMultiplier: 1.30
  reserveGiB: 8
  initialUtilizationTarget: 0.60
  queueHeadroomFactor: 2
  maxGiB: 700
evidence:
  apiId: abcde12345
  stage: live
  endpointId: null
  host: abcde12345.execute-api.ap-southeast-2.amazonaws.com
  contractVersion: journal-v1
  limitsRef: journal-measurements-v1
markerVerifier:
  viewsRef: ch-v1-marker-views
  httpsPort: 8443
  secretArn: arn:aws:secretsmanager:ap-southeast-2:111122223333:secret:example/marker-Ver1Fy
  versionId: 44444444-4444-4444-8444-444444444444
exporters:
  clickhouse:
    enabled: true
    destinationId: main-tenant-1
    endpoint: tcp://clickhouse.example.invalid:9440
    database: otel
    schemaVersion: ch-v1
    schemaGuardRef: native-insert-policy-fixture-v1
    secretVersionId: 22222222-2222-4222-8222-222222222222
    secretArn: arn:aws:secretsmanager:ap-southeast-2:111122223333:secret:example/ch-AbCdEf
  otlpUrl:
    enabled: true
    destinationId: a-tenant-1
    endpointParameter: /otel/example/otlp-url
    kmsKeyArn: arn:aws:kms:ap-southeast-2:111122223333:key/12345678-1234-4123-8123-123456789abc
    parameterVersion: 7
  otlpHeaders:
    enabled: true
    destinationId: b-tenant-1
    endpoint: https://headers.example.invalid
    headersSecretVersionId: 33333333-3333-4333-8333-333333333333
    headersSecretArn: arn:aws:secretsmanager:ap-southeast-2:111122223333:secret:example/b-AbCdEf
routes:
  - {role: main, destinationId: main-tenant-1, allowedHost: clickhouse.example.invalid, port: 9440, path: private, trust: system, allowedCidrs: [10.60.0.0/24], targetSecurityGroupIds: []}
  - {role: a, destinationId: a-tenant-1, allowedHost: url.example.invalid, port: 443, path: private, trustBundleRef: private-ca-v1, allowedCidrs: [10.60.1.0/24], targetSecurityGroupIds: []}
  - {role: b, destinationId: b-tenant-1, allowedHost: headers.example.invalid, port: 443, path: private, trustBundleRef: private-ca-v1, allowedCidrs: [10.60.2.0/24], targetSecurityGroupIds: []}
operations:
  alarmsRef: alarm-policy-v1
  costCeilingRef: cost-policy-v1
  alarmTopicArn: arn:aws:sns:ap-southeast-2:111122223333:example-ops
  artifactRetentionDays: 90
```

The `allowedHost` for A is independently supplied nonsecret policy data. The forwarder checks the protected URL against it locally. Never expose or derive a hostname carrying credentials. The fixture assumes each destination queues the same number of serialized bytes. Normalize weights by their sum, retain full precision until rounding the final byte limit, and apply measured destination differences for real inputs. Project `compute` plus the verified AMI ID into `host`. Resolve the [phase and accepted fleet templates](../architecture/cdk-contract.md#resolve-each-fleet-independently) from the trusted deployment inventory. Derive `templateGeneration` separately per fleet from its approved inventory. A candidate refresh increments this tag value independently of the AWS version. SSM leaves it unchanged. For the serving fixture use accepted ingress template 11, `r0041`, and rollback revision `r0040`. Derive `policy` from the immutable operations references, measurement reference, drain timeout and last compatible rollback revision. Preserve `routes` and project only the public trust reference and certificate ARN into listener inputs. Secret selectors belong in the immutable release binding. Map `operations.alarmTopicArn` and `operations.artifactRetentionDays` to the same fields on the CDK environment. Project pre-authorized credential references into `grants` even if a route is parked. Retained work extends artifact protection beyond policy age.

Use the [ClickHouse Cloud](collector.md#clickhouse) native hostname in place of `clickhouse.example.invalid` in both endpoint and route. This fixture assumes preconfigured private connectivity, working DNS and a publicly trusted certificate for that hostname. Select `trust: system` for main. No custom CA file is staged. Project `markerVerifier` separately into the EBS deployment. Only the [Automation marker verifier](collector.md#empty-ebs-marker-verification) may retrieve this pinned Secrets Manager version. Its distinct `username` and `password` allow only `SELECT` on views restricted to synthetic markers. Keep this reference out of host grants and Collector inputs.

The [capacity calculation](../sizing/capacity.md#worked-example) must emit the following CDK buffer plan.

```json
{"durability":"ebs","walGiB":343,"maxWalGiB":700,"queueBytesPerSignal":36238786560,"iops":3000,"throughputMiBps":125}
```

The EBS-only `evidence` binding is synthetic and grants no access. For this owned VPC, Networking creates the interface endpoint. The null input means derive its actual ID from Networking, verify the external journal policy against it and block activation until access checks pass. An imported VPC instead supplies its existing endpoint ID. Supply a real [journal contract](../architecture/cdk-contract.md#external-ebs-evidence) before production use. Map the main database and schema to `clickhouse` and resolve its route by role. Project A's name and customer key into `grants.url`, B's secret into `grants.headers` and the main secret into `grants.clickhouseSecretArn`. These Secrets Manager fixtures assume service-managed keys. For customer keys supply each corresponding key ARN, including the listener and verifier. Do not pool decrypt grants.

For a separate MSK example supply `brokerSeeds` from [Storage readiness](../architecture/cdk-contract.md#first-deployment-without-a-circular-dependency) after foundations, replace `durability`, omit `wal`, `evidence` and `markerVerifier` and specify broker measurements and limits. Use the same example ingestion rate measured at the brokers, 48-hour retention, 1.20 overhead, 1.15 broker skew, 0.60 target occupancy and three brokers. This calculates **broker storage only**. At an assumed 3 MiB/s delivery rate per sink against 1 MiB/s continuing input, clearing a 24-hour backlog takes at least 12 hours. That leaves at most 12 hours for detection, repair and margin. The deployment must verify these assumptions, the selected Kafka release, broker class and partition budget in its target Region.

```yaml
durability: msk
egress: {instanceType: m7i.2xlarge, min: 3, desired: 6, max: 9}
msk:
  brokerClass: kafka.m7g.large
  kafkaVersion: 3.9.x.kraft
  brokers: 3
  partitionsPerSignal: 12
  retentionHours: 48
  brokerInputBytesPerSecond: 1048576
  storageMultiplier: 1.2
  brokerSkew: 1.15
  targetOccupancy: 0.60
  maxBrokerGiB: 1000
```

```json
{"durability":"msk","brokerGiB":389,"maxBrokerGiB":1000,"brokerClass":"kafka.m7g.large","brokers":3,"kafkaVersion":"3.9.x.kraft","partitions":12,"retentionMs":172800000}
```

The MSK delta adds a separate egress fleet inheriting amd64 architecture and using the locked Ubuntu image and its own accepted template, for example egress version 8. Size and price each worker for the [108-assignment memory budget](../sizing/capacity.md#worker-memory-and-synchronous-inserts). Verify the measured bounds against the rendered egress limiter before activation. Keep the ingress settings unchanged. Never substitute an ingress version number for the egress one.

The live path must reject `measurementRef: fixture-only`. Resolve the measurement reference to the approved load profile, review timestamp, busiest host, measured queue and broker rates, maximum request size, connection distribution, sink results, I/O capacity and cost ceiling. For MSK require measured [claim, delivery and settlement throughput](../sizing/capacity.md#synchronous-disposition-budget), quotas, per-partition timing, controller epoch changes and costs through catch-up. Resolve an actual approved AMI, credentials, domain and network routes independently. A referenced external client VPC requires working private routing and access to the alias.

## Release and manifest

The steps below update a running deployment. For [first deployment](../architecture/cdk-contract.md#first-deployment-without-a-circular-dependency), stage the reviewed r0041 candidate without a predecessor. Stop after S3 readback until the empty phase installs Automation. Registration is mandatory before activation.

1. Read the active manifest by exact object version. Confirm its release and digest. For an initialized deployment require `expectedRevision`. Validate candidate booleans strictly. Never merge a fast change onto stale defaults.
2. For this change, set `deployment.strategy=ssm` and `exporters.otlpUrl.enabled=false`. Leave B, the binary and logical destination identities unchanged. Validate all affected role graphs. Treat a new OS, IAM scope, mount, queue identity, queue byte limit or backend as an incompatible fast change.
3. Render role templates and a manifest with only authorized references. Store every artifact at its deployment bucket key with S3 versioning and a SHA-256 of its exact bytes. Include template, renderer, forwarder, schema and package locks. Reject aliases that point to mutable artifacts. Submit the verified versions and digest to the controller's registration handler. It independently validates approval, destination bindings and all referenced objects before creating the immutable ledger item conditionally. The publisher has no direct table writes.
4. Example manifest excerpt for EBS follows. The Collector distribution and binary hashes are from [Contrib v0.167.0](https://github.com/open-telemetry/opentelemetry-collector-releases/releases/tag/v0.167.0). The template version, template digest and all `offlineReader` fields are synthetic. A literal fixture hash cannot substitute for recomputing an artifact digest.

```json
{
  "schemaVersion": 1,
  "deploymentId": "example",
  "revision": "r0042",
  "predecessor": "r0041",
  "durability": "ebs",
  "eligible": {"main": true, "a": false, "b": true},
  "destinations": {"main": "main-tenant-1", "a": "a-tenant-1", "b": "b-tenant-1"},
  "credentialVersions": {
    "listener": "11111111-1111-4111-8111-111111111111",
    "main": "22222222-2222-4222-8222-222222222222",
    "b": "33333333-3333-4333-8333-333333333333"
  },
  "collector": {
    "name": "otelcol-contrib_0.167.0_linux_amd64.tar.gz",
    "archiveSha256": "d18d46290e760f6bdd3bed1a5d867e3431609532f429976d70082f37418872b8",
    "binarySha256": "febca994f386b476fc8548931f7b0fc1947a6b4f112496af029de0db37d37cc5"
  },
  "templates": {
    "ingress": {
      "key": "releases/r0042/ingress.yaml",
      "versionId": "ingress42example",
      "sha256": "0303030303030303030303030303030303030303030303030303030303030303"
    }
  },
  "storage": {"extension": "file_storage/wal", "layout": 1, "queueBytesPerSignal": 36238786560},
  "offlineReader": {
    "version": "0.1.0-example",
    "goVersion": "go1.26.1",
    "sourceRevision": "1919191919191919191919191919191919191919",
    "objectKey": "releases/r0042/wal-reader-linux-amd64",
    "versionId": "reader42example",
    "sha256": "1919191919191919191919191919191919191919191919191919191919191919",
    "layout": 1
  }
}
```

Require `offlineReader` for EBS and omit it for MSK. [T12](../tasks/T12.md) defines the lock for a prebuilt artifact and tests it with synthetic inputs. [T19](../tasks/T19.md) implements the Go reader against the matching Collector queue format with a pinned bbolt dependency. Build it with the locked Go toolchain before publication. Require the T12 checks to verify the real source revision, toolchain, architecture, exact S3 object version, digest and compatibility with `storage.layout` before releasing EBS.

Preserve that binding with each WAL's original release. Block [offline inspection](../deployment/ubuntu.md#inspect-a-disposable-wal-copy) on any missing or mismatched field. Install no compiler on the recovery host. Run the verified reader only against the read-only inspection copy.

For MSK, pre-render the four immutable egress switch variants `00`, `01`, `10` and `11` for the pre-authorized destinations. Each carries its own exact S3 key, version ID, digest and selected bindings. Never generate a variant requiring an absent grant. A signed-off worker permit selects the precise variant authorized by the rollout record and current fence. A permitted subset can keep main and B running during A withdrawal. Never edit a verified YAML file to bypass a fence. If the exact candidate is unavailable, isolate the worker. Store compatibility and authorization for both ingress and egress in the pending transition.

The full manifest pairs each selector with its approved reference and independently verified destination identity. In r0041, A selects `/otel/example/otlp-url:7`. The r0042 manifest omits that selector because A is disabled. Preserve its original binding in the immutable r0041 recovery inventory. For r0043 require an approved unrevoked version for that same identity before replay. A changed tenant must never inherit the backlog.

Store the manifest reference in the release ledger and promote that identical value to `/otel/example/active` **only after convergence**. Use separate bucket prefixes or buckets for separate deployments. The manifest digest is external to the manifest to avoid a self-reference.

```json
{"revision":"r0042","manifestKey":"releases/r0042/manifest.json","versionId":"v42example","sha256":"4242424242424242424242424242424242424242424242424242424242424242"}
```

To perform the same switch by replacement, start instead from the same r0041 fixture and choose `instance-refresh` in a fresh operation. Prepare numbered launch template 12 from 11. Never run the two methods concurrently. See [wire requests and deduplication](../automation/protocol.md#requests-and-named-executions).

## Expected record ledger

Use four single-record OTLP requests. Keep A unreachable through the r0041 admission. Drain all active routes before elective retirement. Preserve only authorized parked work. When testing MSK, use a dedicated partition and known offsets. A committed offset indicates the next record to consume.

| Record | Admitting revision | Flags A,B | Main and B | A after r0043 |
| --- | --- | --- | --- | --- |
| s101 | r0041 | 1,1 | Delivered | Eligible backlog, deliver after recovery |
| s102 | r0041 during mixed fleet | 1,1 | Delivered | Eligible backlog, deliver after recovery |
| s103 | r0042 during mixed fleet | 0,1 | Delivered | Must never arrive |
| s104 | r0043 | 1,1 | Delivered | Eligible new data |

**Expected sets** — Main and B each have `{s101,s102,s103,s104}`. A has `{s101,s102,s104}`. Record duplicates separately. A missing eligible ID after the recovery deadline fails delivery. Any s103 at A fails routing immediately.

For EBS, removing A must not rename or delete its existing queue. On MSK, first stop A's consumers and fence replacement workers. Stamp each record with its admitting ingress revision’s flags. During the same rollout s102 carries 1,1 and s103 carries 0,1. When A resumes, treat s103 as an intentional exclusion and advance past it only after earlier offsets in that partition have completed. Replaying the current switch value against the entire history would leak s103.

## Negative fixtures

| Input or failure | Required observation |
| --- | --- |
| `otlpUrlEnabled="no"`, numeric 0 or conflicting sources | Reject before publication. No AWS mutation. |
| A disabled while its endpoint is unreachable | Preserve the prior identity, omit A's secret fetch, park its work and proceed if every other gate passes. |
| A re-enabled against a different tenant | Quarantine the old queue or group. Require an explicit data disposition. |
| Stale r0041 request after r0042 is active | Return the existing receipt for a true duplicate. Reject a new stale operation. |
| Unknown response to `ModifyVolume` | Inspect current and requested size before taking further action. Never stack a second increase on an ambiguous first call. |
| Scale-out reads r0041 during a pending disable | Enforce the pending route fence, reconcile the host and recheck the fleet before declaring success. |
