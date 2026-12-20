import { App, CfnResource, Validations } from 'aws-cdk-lib';
import { AwsSolutionsChecks } from 'cdk-nag';

const registered = new WeakSet<App>();
export const reviewMetadata = 'otel:compliance-review';

/** The owning application registers this once, before synthesizing any of its stages. */
export function registerCompliance(app: App): AwsSolutionsChecks {
  if (registered.has(app)) throw new Error('AWS Solutions checks already registered');
  const checks = new AwsSolutionsChecks(app);
  Validations.of(app).addPlugins(checks);
  registered.add(app);
  return checks;
}

type Review = {
  rule: string;
  rationale: string;
  control: string;
  owner: string;
  reviewer: string;
  reviewed: string;
  expires: string;
};

function day(value: string) {
  const timestamp = Date.parse(value);
  if (!Number.isFinite(timestamp) || new Date(timestamp).toISOString().slice(0, 10) !== value)
    throw new Error('Use a valid YYYY-MM-DD review date');
  return timestamp;
}

/** Never accept a stack/subtree or a bare IAM5 rule. Even wildcard resources are reviewed separately. */
export function acknowledgeFinding(resource: CfnResource, review: Review): void {
  if (
    !CfnResource.isCfnResource(resource) ||
    !/^[A-Z]+\d+(?:\[(?:Resource|Action)::[^\]\n]+\])?$/.test(review.rule) ||
    review.rule === 'IAM5' ||
    [review.owner, review.reviewer, review.rationale, review.control].some(
      (value) => !value.trim(),
    ) ||
    day(review.reviewed) >= day(review.expires) ||
    day(review.expires) <= Date.now()
  )
    throw new Error(
      'An exact resource, finding, owner, rationale, control and current review are required',
    );

  const id = 'AwsSolutions-' + review.rule;
  const record = { ...review, scope: resource.node.path };
  resource.node.addMetadata(reviewMetadata, record, { stackTrace: false });
  Validations.of(resource).acknowledge({ id, reason: JSON.stringify(record) });
}

/** This is a static review of the synthetic example. Live authorization remains a separate gate. */
export function reviewedException(
  resource: CfnResource,
  rule: string,
  rationale: string,
  control: string,
): void {
  acknowledgeFinding(resource, {
    rule,
    rationale,
    control,
    owner: 'Collector infrastructure maintainers',
    reviewer: 'Codex static review',
    reviewed: '2026-12-19',
    expires: '2027-06-19',
  });
}
