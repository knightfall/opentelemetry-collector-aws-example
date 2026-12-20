# Collector delivery and release preparation

This handoff covers T05, T06 and T10 against the [approved specification](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6).

**Production admission and replay remain blocked for Contrib 0.167.0.** The [runtime gate](../../collector/render/guards.ts) rejects the stock digest even with an approval. Keep the fleets at zero capacity. Staging produces a candidate for review and grants no right to start, replay or promote.

## Resolve and size

[Configuration](../../lib/configuration/resolve.ts) parses one strict YAML document and checks destination grants, selectors, transport and durability. For an update provide the resolved active settings and expected revision. Omitted switches inherit their active values. Use the string values `"true"` and `"false"` for explicit switch overrides in a plan. The YAML settings themselves use booleans. An SSM change must retain compatible infrastructure and destination identities.

The [EBS](../../examples/ebs.yaml) and [MSK](../../examples/msk.yaml) examples use [synthetic capacity evidence](../../examples/capacity.ts). The [calculator](../../lib/configuration/capacity.ts) checks the outage and catch-up envelopes, queue limits, journal or disposition load, sink insert pressure, resource limits and [cost inputs](../../lib/configuration/cost.ts). The [environment projection](../../lib/configuration/project.ts) checks deployment inventory, measured evidence, fleet identifiers, grants, network selections and broker discovery. Synthetic estimates and placeholder endpoints cannot enter live staging.

## Package a local candidate

Use a clean Linux amd64 checkout, Node 24, `npm ci`, OpenSSL and the verified archive and binary from the [release lock](../../lib/releases/collector-lock.ts). For EBS build the pinned offline reader from the same reviewed source. The [packager](../../lib/releases/package.ts) reads these regular files under one private input directory.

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

For EBS use the EBS settings and `ebsEvidence` for an offline example. Remove `brokerSeeds` and `maxSeedAgeMs`. Add a `reader` object containing `version`, `goVersion` equal to `go1.27.4`, `architecture` equal to `amd64`, a 40-character lowercase hexadecimal `sourceRevision`, numeric `layout` equal to 1 and the SHA-256 of the reader as `sha256`. Verify clean-source provenance against the reviewed source revision.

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
