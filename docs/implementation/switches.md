# Preview and stage destination changes

[Effective switches](../specifications/configuration.md#effective-switches) apply to one candidate release. ClickHouse (`main`) always stays selected. A is the URL destination and B is the header destination. The examples use the [synthetic r0041 to r0042 change](../specifications/release-example.md). Keep credentials, endpoints and secret references out of context and command arguments.

## Preview with CDK

Run from the repository root with Node 24 and the locked dependencies installed.

```sh
npm run bundle
npm run synth -- -c durability=msk -c network=import \
  -c otlpUrlEnabled=false -c otlpHeadersEnabled=true -c strategy=ssm
```

Choose `durability=ebs` or `msk` and `network=create` or `import`. Defaults are EBS and a new VPC. The [example app](../../bin/example.ts) uses the reviewed example YAML, synthetic measurements and a local inventory for imports. It needs no network lookups or deployment credentials. Its diagnostic output includes the following line.

```text
Synthetic release preview {"eligible":{"main":true,"a":false,"b":true},"strategy":"ssm"}
```

The six stacks represent the foundations phase. The eligibility change affects the preview only. Pre-authorized routes and grants remain provisioned for later re-enablement. The app supplies no active release, sets no pointer and never invokes the publisher. The preview does not establish SSM compatibility with a live predecessor.

## Use an existing CDK scope

`resolveCdkConfig` reads the three permitted keys through the scope's inherited context. It ignores unrelated application context. Pass the candidate YAML and the reviewed active settings from your release inventory. This example assumes an update.

```ts
import { readReleaseContext, releasePreview, resolveCdkConfig } from 'opentelemetry-collector-aws-example';

const settings = resolveCdkConfig(scope, candidateYaml, {
  active: { revision: committedRevision, settings: committedSettings },
  expectedRevision: reviewedPredecessor,
});
const summary = releasePreview(settings);
const flags = readReleaseContext(scope);
```

`summary` contains eligible roles and strategy. Carry only the explicitly supplied `flags` into the reviewed `plan.json` if using CDK as the source of overrides. The package API can also receive these as `context`. Keep active references, expected revision and operational authority under separate review. For first deployment omit `active` and set `expectedRevision` to null.

## Preview a local publisher plan

Use an isolated temporary directory to exercise the CLI without a Collector archive, release store, credentials or network. The reference below is intentionally synthetic. It cannot authenticate a predecessor.

```sh
dir=$(mktemp -d)
cp examples/ebs.yaml "$dir/settings.yaml"
cp examples/ebs.yaml "$dir/active.yaml"
cat > "$dir/plan.json" <<'JSON'
{
  "schemaVersion": 1,
  "revision": "r0042",
  "expectedRevision": "r0041",
  "active": {
    "revision": "r0041",
    "manifestKey": "releases/r0041/manifest.json",
    "versionId": "synthetic",
    "sha256": "1111111111111111111111111111111111111111111111111111111111111111"
  },
  "trust": {}
}
JSON
npm run --silent stage-release -- "$dir" --preview \
  --otlp-url-enabled=false --otlp-headers-enabled=true --strategy=ssm
```

The output is a local preview.

```json
{"mode":"preview","revision":"r0042","expectedRevision":"r0041","eligible":{"main":true,"a":false,"b":true},"strategy":"ssm"}
```

The preview reads `plan.json`, `settings.yaml` and, for updates, `active.yaml`. It validates their shape, revision relationship and allowed changes. It never contacts a publisher, reads a stored manifest or produces a registration request.

## Stage a reviewed package

Prepare the complete [artifact input directory](delivery.md) and the same store holding the verified predecessor. For a local package use the following command after configuring the pinned binary.

```sh
npm run --silent stage-release -- "$INPUT" --local "$OUTPUT" \
  --otlp-url-enabled=false --otlp-headers-enabled=true --strategy=ssm
```

Direct flags follow the staging mode and its target. Both `--flag=value` and `--flag value` work. The exact aliases `--otlpUrlEnabled` and `--otlpHeadersEnabled` are accepted. Repeating a command flag, even through an alias or with the same value, fails. Any disagreement among plan flags, explicit CDK context and direct arguments fails before opening a store. Never supply an implicit boolean, `0`, `no`, whitespace or a case variant. The publisher does not import ambient CDK context.

For an update, `active.yaml` must contain the resolved settings of the pinned predecessor. Omitted switches retain their committed values even when the candidate file has stale defaults. SSM requires that predecessor and rejects incompatible infrastructure changes. The packager verifies the exact active manifest version, digest, eligibility and bindings before writing. It records the new eligibility and omits disabled credential bindings from the active selection.

Only the separately authorized [live staging process](delivery.md#authority-and-handoff) uses `--publish BUCKET`. Local and live staging both emit the existing registration request on stdout. Staging grants no approval or deployment authority. Require separate verification of strategy and the current predecessor at registration. First deployment still requires independent bootstrap approval.

Run `npm run test:unit -- context manifest-stage resolve routes` to exercise the offline checks.
