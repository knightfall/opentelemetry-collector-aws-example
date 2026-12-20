# Preview destination changes

[Effective switches](../specifications/configuration.md#effective-switches) apply to one candidate release. ClickHouse (`main`) always stays selected. A is the URL destination and B is the header destination. The examples use the [synthetic r0041 to r0042 change](../specifications/release-example.md). Keep credentials, endpoints and secret references out of context and command arguments.

## Preview with CDK

Run from the repository root with Node 24 and the locked dependencies installed.

```sh
npm run synth -- -c durability=msk -c network=import \
  -c otlpUrlEnabled=false -c otlpHeadersEnabled=true -c strategy=ssm
```

Choose `durability=ebs` or `msk` and `network=create` or `import`. Defaults are EBS and a new VPC. The [example app](../../bin/example.ts) uses the reviewed example YAML, synthetic measurements and a local inventory for imports. It needs no network lookups or deployment credentials. Its diagnostic output includes the following line.

```text
Synthetic release preview {"eligible":{"main":true,"a":false,"b":true},"strategy":"ssm"}
```

The six stacks represent the foundations phase. The eligibility change affects the preview only. The plan retains the pre-authorized binding for later re-enablement. The app supplies no active release, sets no pointer and never invokes the publisher. The preview does not establish SSM compatibility with a live predecessor.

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
