# Collector delivery and release preparation

This handoff covers T05, T06, T10, T14–T18, T21, T22, T32, T34 and the partition reconciliation part of T44 against the [approved specification](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6).

**Production admission and replay remain blocked for Contrib 0.167.0.** The [runtime gate](../../collector/render/guards.ts) rejects the stock digest even with an approval. Keep the fleets at zero capacity. Staging produces a candidate for review and grants no right to start, replay or promote.

## Resolve and size

[Configuration](../../lib/configuration/resolve.ts) parses one strict YAML document and checks destination grants, selectors, transport and durability. For an update provide the resolved active settings and expected revision. Omitted switches inherit their active values. Use the string values `"true"` and `"false"` for explicit switch overrides in a plan. The YAML settings themselves use booleans. An SSM change must retain compatible infrastructure and destination identities.

The [EBS](../../examples/ebs.yaml) and [MSK](../../examples/msk.yaml) examples use [synthetic capacity evidence](../../examples/capacity.ts). The [calculator](../../lib/configuration/capacity.ts) checks the outage and catch-up envelopes, queue limits, journal or disposition load, sink insert pressure, resource limits and [cost inputs](../../lib/configuration/cost.ts). The [environment projection](../../lib/configuration/project.ts) checks deployment inventory, measured evidence, fleet identifiers, grants, network selections and broker discovery. Synthetic estimates and placeholder endpoints cannot enter live staging.

For EBS, check the [existing queue and disk windows](../sizing/capacity.md#ebs-envelope) independently. The [publisher](../../lib/releases/publish.ts) reads the uniform byte cap from all rendered exporters and binds it to manifest storage and compatibility. The [registration handler](../../lib/releases/register.ts) checks it again against the immutable graph and records it in the ledger. Before a revision change via SSM, [dispatch and rollout admission](../../automation/admission.ts) require matching positive, safe-integer byte caps on both registered releases. This applies to existing approvals even if the compatibility digests match. A changed cap or a missing cap on either row requires an approved instance refresh. An already active release can still pass the no-op convergence check. Historical manifests remain readable for recovery. The [staging tests](../../tests/unit/manifest-stage.test.ts) use synthetic inputs and local versioned objects.

## Package a local candidate

Use a clean Linux amd64 checkout, Node 24, `npm ci`, OpenSSL and the [verified archive and binary](host.md#build-and-verify). For EBS build the pinned offline reader from the same reviewed source. The [packager](../../lib/releases/package.ts) reads these regular files under one private input directory.

| File | Required contents |
| --- | --- |
| `settings.yaml` | Strict deployment settings for the candidate |
| `capacity.json` | One [capacity evidence object](../../lib/configuration/evidence.ts) matching the selected path and measurement reference |
| `plan.json` | Revision, predecessor, approved trust bundle digests and mode-specific bindings |
| `trust/<ref>.pem` | Public CA certificates for every configured trust bundle, including pre-authorized routes |
| `otelcol-contrib_0.167.0_linux_amd64.tar.gz` | Original, verified release archive |
| `wal-reader-linux-amd64` | EBS only, reviewed reader with the matching lock |
| `active.yaml` | Updates only, resolved settings of the supplied active manifest including actual switch values |

The example below prepares a local MSK preview after the archive verification step. It uses an existing public CA as synthetic input, an example-only cluster identity and an isolated output directory. No service is started. All local object versions have a `local-` prefix. They cannot be submitted in place of S3 version IDs.

```bash
mkdir -p .local
dir=$(mktemp -d "$PWD/.local/release-XXXXXXXX")
export dir
mkdir "$dir/trust"
cp examples/msk.yaml "$dir/settings.yaml"
cp dist/release-cache/otelcol-contrib_0.167.0_linux_amd64.tar.gz "$dir/"
node --import tsx --input-type=module <<'JS'
import { writeFileSync } from 'node:fs'
import { rootCertificates } from 'node:tls'
import { X509Certificate } from 'node:crypto'
import { mskEvidence } from './examples/capacity.ts'
import { sha256 } from './lib/releases/manifest.ts'
const write = (name, data) => writeFileSync(process.env.dir + '/' + name, data, { mode: 0o600, flag: 'wx' })
const digest = text => sha256(Buffer.from(text))
const ca = rootCertificates.find(cert => new X509Certificate(cert).ca)
const seeds = {
  clusterArn: 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/test/a1-b2',
  region: 'ap-southeast-2',
  hosts: [1, 2, 3].map(i => 'b-' + i + '.example.invalid:9098'),
  observedAt: new Date().toISOString()
}
write('trust/private-ca-v1.pem', ca)
write('capacity.json', JSON.stringify(mskEvidence))
write('plan.json', JSON.stringify({
  schemaVersion: 1, revision: 'r0041', expectedRevision: null,
  trust: { 'private-ca-v1': digest(ca) },
  brokerSeeds: { ...seeds, sha256: digest(JSON.stringify(seeds)) },
  maxSeedAgeMs: 300000
}))
JS
OTELCOL_BINARY="$PWD/dist/release-cache/otelcol-contrib" \
  npm run --silent stage-release -- "$dir" --local "$dir/preview" > "$dir/request.json"
```

For EBS use the EBS settings and `ebsEvidence` for an offline example. Remove `brokerSeeds` and `maxSeedAgeMs`. Add a `reader` object containing `version`, `goVersion` equal to `go1.27.4`, `architecture` equal to `amd64`, a 40-character lowercase hexadecimal `sourceRevision`, numeric `layout` equal to 1 and the SHA-256 of the reader as `sha256`. Verify clean-source provenance as described in the [host handoff](host.md#build-and-verify).

For an update use a new input directory and the same preview store. Supply `active` from the previous request's `candidate`, set `expectedRevision` to its revision, and provide `active.yaml`. For the [worked change](../specifications/release-example.md#release-and-manifest) set `revision` to `r0042` and add `"flags":{"otlpUrlEnabled":"false","strategy":"ssm"}`. The packager reads the exact previous manifest and verifies its digest and resolved settings. Refresh MSK discovery before its configured age limit. A live deployment needs independently verified cluster addresses and the reviewed maximum age.

The [staging command](../../tools/stage-release.ts) bundles the renderer and forwarder with esbuild, generates schema SQL for the configured database, locks package dependencies and renders the ingress graph and each permitted egress variant. The pinned binary validates every generated graph using disposable synthetic TLS material. The [publisher](../../lib/releases/publish.ts) reads each version back, checks its digest and writes the manifest last. The only successful stdout record is a [RegistrationRequest](../../lib/releases/manifest.ts). No URL credential, authorization header, writer password, secret value or private key belongs in a release.

## Authority and handoff

Live AWS actions require separate authorization. After [foundations](../architecture/cdk-contract.md#first-deployment-without-a-circular-dependency), use measured inputs, a verified archive and session credentials for the dedicated publisher role. The explicit `--publish` option checks the deployment bucket and assumed-role identity and sends the expected account on each S3 request. S3 must return version IDs and KMS encryption. Keep the staged request and reviewed manifest together.

```bash
npm run --silent stage-release -- "$INPUT" --publish "$BUCKET" > "$REQUEST"
```

For first deployment stop here until the empty phase has installed Automation and the independent review can verify every condition. Use separate sessions for the reviewer and publisher. Never set a verification flag for missing evidence.

1. The reviewer independently verifies destination identities and credential bindings, every generated template, locked bytes and runtime protections. The [approval schema](../../lib/releases/register.ts) carries the exact request plus `expiresAt` in UTC, `compatibility`, `destinations`, `strategy` and the three required confirmations `credentialsVerified`, `templatesValidated` and `guardsVerified`. Approved template references are `templates.ingress` and, for MSK, `templates.egress`, each with an `id` and a positive numeric `version`. A rollback target must equal the predecessor. MSK bootstrap also needs `initialMsk`, an exact object reference under `approvals/offsets/` for the verified initial offsets. Keep recovery approvals on the separate `kind: recover` path in `docs/implementation/recovery.md`.
2. The reviewer submits `npm run --silent approve-release -- "$REVIEW" "$BUCKET" "$APPROVAL_ALIAS"`. The reviewer authority binds one exact approval version to the deployment and revision.
3. The publisher submits `npm run --silent register-release -- "$REQUEST" "$REGISTRATION_ALIAS"`. [Registration](../../automation/registerRelease.ts) checks approval, active predecessor, exact object versions and hashes before conditionally creating the immutable release row. Preserve the receipt. A conflicting retry fails.
4. Only the authorized deployer may request a rollout through the [deployment dispatcher](../automation/protocol.md#requests-and-named-executions). Staging, approval and registration leave the active pointer unchanged.

## Delivery checks

Use the [renderers](../../collector/render/index.ts), [SQL definitions](../../collector/schema/ddl.ts) and [authenticated loopback forwarders](../../collector/forwarder/server.ts) as a unit. The ClickHouse writer requires native TLS on 9440. The independent marker verifier uses HTTPS and restricted marker views. No table creation or asynchronous insert is enabled in the writer. The preflight checks discovery and grants, but a later discovery failure can reduce the INSERT shape. The [first-insert protection](../../collector/schema/guard.ts) needs independent evidence of an enforced gateway policy and rejection of reduced shapes.

```bash
npm run test:unit -- manifest resolve capacity clickhouse url-route header-route routes wal kafka-producer kafka-consumer
npm run test:automation -- partition broker-reconcile
export OTELCOL_BINARY="$PWD/dist/release-cache/otelcol-contrib"
npm run test:collector
bash tools/setup-components.sh
bash tests/fixtures/wal/build-reader.sh
npm run test:integration
```

The component setup downloads and checks the pinned JRE, ClickHouse, Kafka and Toxiproxy into `.local/components`. The local synthetic reader needs Go 1.27.4 and the locked modules. For an isolated Compose run, put the verified binary at `.local/bin/otelcol-contrib` and run `bash docker/check.sh smoke` or `bash docker/check.sh delivery`. The [Compose project](../../docker/compose.yaml) has no external network. It uses private scratch volumes and removes only that project's volumes at exit. Run integrations serially because the forwarder and marker ports are fixed.

On Linux, the Docker Compose CLI also ran this suite against an existing rootless Podman socket. Keep the socket private to your login. This example limits the setting to one command. The network-disabled test containers use the host's verified binaries through read-only mounts. Component and dependency preparation needs download access before the isolated run.

```bash
install -d -m 700 .local/bin
install -m 700 "$OTELCOL_BINARY" .local/bin/otelcol-contrib
test -S "$XDG_RUNTIME_DIR/podman/podman.sock"
DOCKER_HOST="unix://$XDG_RUNTIME_DIR/podman/podman.sock" GOPROXY=off bash docker/check.sh delivery
```

At [the delivery merge](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/499205dbe5dd3a89abfa1e6df2aaf3b60d479789) the isolated profile contains 27 tests in nine files. They passed in 232.62 seconds on the [reviewed branch](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/685dda1f5029b3e8b969ed331e5fbfc4c8c2ba64). The producer test disconnects its audit reader before the two-broker outage. After all replicas rejoin it clears any dependency on earlier reads by consuming the retained records from the start. It must find the original two-replica write and the successful retry, and reject the oversized ID. Two isolated repeats passed before the complete run.

The [forwarder isolation checks](../../tests/integration/smoke.test.ts) hold all 12 requests for one destination, expect a local 503 for its thirteenth request, and require the other destination to deliver while all 12 remain held. Run the case in both directions. Rotate only the selected credential. The old configuration must receive a 401 on that route, while the unchanged credential still works. After the drained restart, both new client connections must succeed. Each direct client probe closes its socket so it cannot reuse a connection to the retired forwarder.

The [delivery matrix](../../tests/integration/delivery.test.ts) reconciles both modes, three signals, three transports and four route combinations. Each mode's latest local report had 36 cells, 108 accepted sends, 252 ClickHouse rows and 54 accepted requests at each optional route, with zero missing, duplicate or unexpected rows. The native run writes per-cell counts in `.local/integration/delivery-{ebs,msk}.json`. An earlier MSK run saw four additional ClickHouse metric rows. Its cause remains unconfirmed. The separate [projection test](../../tests/integration/projection.test.ts) reproduced four repeated inserts after one family was denied. Treat multi-table retries as potentially duplicating data. The projection contract also limits exact integers, requires string log bodies and records the selected event or observed timestamp.

The [optional receivers](../../tests/fixtures/recorders.ts) count records under each synthetic resource ID. The [ledger](../../tests/fixtures/ledger.ts) checks each of the five metric families separately for that ID and destination. A missing sum and an extra gauge count as one missing point and one duplicate, even if the batch total matches. The report still counts observed resource receipts at A and B and stored rows at ClickHouse. Run `npm run test:unit -- delivery-cohorts replay-scope` for synthetic checks of this accounting and the host’s replay restrictions.

The [history fixture](../../tests/integration/delivery-history.test.ts) observed s101, s102 and s104 at A, and all four IDs at main and B. It used an inspected disposable directory clone for EBS and broker-confirmed empty membership during the MSK pause. [Failure tests](../../tests/integration/delivery-failures.test.ts) covered TLS and authorization rejection, retryable responses, permanent failure and partial success. [Producer tests](../../tests/integration/kafka-producer.test.ts) distinguished an append from a lost response and exercised insufficient in-sync replicas. These fixtures use local broker credentials and test-only loopback endpoints.

## Remaining evidence

[Reconciliation](../../automation/broker-reconcile.ts) requires fresh broker evidence, a matching enrolled process and a valid permit. An abrupt loss needs a verified stopped start and absence of its live slot. An open attempt additionally requires an independently verified outcome bound to the partition, owner, epoch, offset, event and attempt with an immutable evidence reference. Without that independent authority the partition stays held. Humans have no direct table-write recovery path.

Keep [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V09](../testing/scenarios.md#v09-wal-resize-and-limits) and [V10](../testing/scenarios.md#v10-kafka-durability-and-isolation) open until the remaining dispatch, requeue, disk, rebalance, expiry and sustained failure cases have direct evidence. The pinned build lacks required synchronous guards. Local TLS, Kafka, fixture queues and simulated identities cannot qualify managed MSK IAM, KMS, protected EBS snapshot recovery, real journal enforcement, AWS deployment, measured production capacity or live delivery. Follow [the qualification gates](qualification.md) before any approved live work.
