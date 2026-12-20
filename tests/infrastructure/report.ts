import { mkdirSync, writeFileSync } from 'node:fs';
import { App, CfnResource, Validations } from 'aws-cdk-lib';
import { vi } from 'vitest';
import { registerCompliance, reviewMetadata } from '../../lib/compliance/index.js';

/** CDK can omit successful checks from its file. Inspect the result of the actual plugin invocation. */
export function report(app: App, profile?: string) {
  const checks = vi.spyOn(registerCompliance(app), 'validate');
  app.synth();
  const result = checks.mock.results[0];
  if (checks.mock.calls.length !== 1 || result?.type !== 'return') {
    throw new Error('Expected exactly one AWS Solutions report');
  }
  const findings = result.value.violations.flatMap((violation) =>
    violation.violatingResources.map(({ constructPath }) => ({
      rule: violation.ruleName.replace(/^AwsSolutions-/, '').split('[')[0],
      scope: constructPath,
      finding: violation.ruleName,
    })),
  );
  const acknowledged = app.node.findAll().flatMap((resource) => {
    const reviews = resource.node.metadata
      .filter(({ type }) => type === reviewMetadata)
      .map(({ data }) => data as unknown);
    for (const { type, data } of resource.node.metadata) {
      if (type !== Validations.ACKNOWLEDGED_RULES_METADATA_KEY) continue;
      for (const [id, reason] of Object.entries(data as Record<string, string>)) {
        if (!id.includes('AwsSolutions-')) continue;
        if (
          !CfnResource.isCfnResource(resource) ||
          !reviews.some((record) => JSON.stringify(record) === reason)
        ) {
          throw new Error('Unreviewed finding acknowledgement at ' + resource.node.path);
        }
      }
    }
    return reviews;
  });
  const summary = { findings, acknowledged };
  if (profile) {
    mkdirSync('cdk.out/reviews', { recursive: true });
    writeFileSync('cdk.out/reviews/' + profile + '.json', JSON.stringify(summary, null, 2) + '\n');
  }
  return summary;
}
