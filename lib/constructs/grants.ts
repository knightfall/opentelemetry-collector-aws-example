import { aws_iam as iam, type Stack } from 'aws-cdk-lib';
import { reviewedException } from '../compliance/index.js';
import type { Environment } from '../types.js';
import { names } from './names.js';

type Conditions = Record<string, Record<string, string | readonly string[]>>;
export type Statement = {
  readonly Effect: 'Allow' | 'Deny';
  readonly Action: readonly string[];
  readonly Resource: readonly string[];
  readonly Condition?: Conditions;
};

export function assertGrants(rows: readonly Statement[]) {
  for (const row of rows) {
    if (row.Effect === 'Deny') continue;
    const actions = row.Action;
    if (!actions.length || !row.Resource.length || actions.some((value) => value.includes('*')))
      throw new Error('Unbounded action grant');
    if (actions.some((value) => value.startsWith('dynamodb:'))) {
      const keys = row.Condition?.['ForAllValues:StringLike']?.['dynamodb:LeadingKeys'];
      const closing = actions.includes('dynamodb:UpdateItem');
      if (
        closing &&
        (actions.length !== 1 ||
          row.Condition?.StringEquals?.['dynamodb:EnclosingOperation'] !== 'TransactWriteItems')
      )
        throw new Error('Only transactional assignment closure can update a disposition');
      if (
        !actions.every((value) =>
          /^dynamodb:(GetItem|PutItem|UpdateItem|DeleteItem|ConditionCheckItem|Query)$/.test(value),
        ) ||
        row.Resource.includes('*') ||
        !keys ||
        typeof keys === 'string' ||
        !keys.length ||
        keys.some((v) =>
          closing
            ? !/^DISPOSITION#[a-z0-9-]+#\?{64}$/.test(v)
            : !/^(DEPLOY|HOOKTOKEN|APPROVAL|RELEASE)#[a-z0-9-]+$|^(HOST|OP|DISPOSITION)#[a-z0-9-]+#\*$/.test(
                v,
              ),
        ) ||
        row.Condition?.Null?.['dynamodb:LeadingKeys'] !== 'false'
      ) {
        throw new Error('DynamoDB access needs scoped partition keys and item actions');
      }
    }
    if (actions.includes('ssm:SendCommand')) {
      if (
        row.Resource.some(
          (r) =>
            (!r.includes(':document/') && !r.endsWith(':instance/*')) ||
            (r.includes(':document/') && r.includes('*')) ||
            (r.endsWith(':instance/*') &&
              !row.Condition?.StringEquals?.['ssm:resourceTag/DeploymentId']),
        )
      )
        throw new Error('Unpinned command or unscoped command target');
    }
  }
}

type Exception = { rationale: string; control: string };

/** Every variable resource scope needs an explicit review where the access is defined. */
export class Grants {
  readonly rows: Statement[] = [];
  private readonly reviews = new Map<string, Exception[]>();
  constructor(readonly props: Environment) {}

  allow(actions: string[], resources: string[], condition?: Conditions, review?: Exception) {
    for (const resource of resources) {
      if (!resource.includes('*')) continue;
      if (!review) throw new Error('Missing resource review for ' + actions.join(', '));
      const list = this.reviews.get(resource) ?? [];
      list.push(review);
      this.reviews.set(resource, list);
    }
    this.rows.push({
      Effect: 'Allow',
      Action: actions,
      Resource: resources,
      ...(condition && { Condition: condition }),
    });
  }

  regional(actions: string[], rationale: string) {
    this.allow(
      actions,
      ['*'],
      { StringEquals: { 'aws:RequestedRegion': this.props.env.region } },
      {
        rationale,
        control: 'Regional constraint and an enumerated API list on this role only.',
      },
    );
  }

  ledger(table: string, keys: string[], verbs: string[], transaction = false) {
    this.allow(
      verbs.map((verb) => 'dynamodb:' + verb),
      [table],
      {
        ...(transaction
          ? { StringEquals: { 'dynamodb:EnclosingOperation': 'TransactWriteItems' } }
          : {}),
        'ForAllValues:StringLike': { 'dynamodb:LeadingKeys': keys },
        Null: { 'dynamodb:LeadingKeys': 'false' },
      },
    );
  }

  secrets(binding: string, key?: string) {
    this.allow(['secretsmanager:GetSecretValue'], [binding]);
    if (key)
      this.allow(['kms:Decrypt'], [key], {
        StringEquals: {
          'kms:ViaService': 'secretsmanager.' + this.props.env.region + '.amazonaws.com',
          'kms:EncryptionContext:SecretARN': binding,
        },
      });
  }

  metrics(namespaces: string[]) {
    this.allow(
      ['cloudwatch:PutMetricData'],
      ['*'],
      {
        StringEquals: {
          'aws:RequestedRegion': this.props.env.region,
          'cloudwatch:namespace': namespaces,
        },
      },
      {
        rationale: 'CloudWatch metric publication has no resource ARN.',
        control: 'Namespace and region conditions constrain all writes.',
      },
    );
  }

  invoke(handlers: string[]) {
    if (handlers.length)
      this.allow(['lambda:InvokeFunction'], handlers.map(names(this.props).alias));
  }

  role(
    scope: Stack,
    name: string,
    trust: unknown,
    options: { managedLedger?: boolean } = {},
  ): iam.CfnRole {
    assertGrants(this.rows);
    // Recovery also needs scoped EC2, KMS, S3 and Systems Manager rights. Keep its
    // transactional table policy separate from the aggregate inline policy quota.
    const ledger = options.managedLedger
      ? this.rows.filter((r) => r.Action[0]?.startsWith('dynamodb:'))
      : [];
    const policy = ledger.length
      ? new iam.CfnManagedPolicy(scope, name + 'Ledger', {
          policyDocument: { Version: '2012-10-17', Statement: ledger },
        })
      : undefined;
    const role = new iam.CfnRole(scope, name + 'Role', {
      ...(policy ? { managedPolicyArns: [policy.ref] } : {}),
      roleName: names(this.props).prefix + '-' + name,
      assumeRolePolicyDocument: { Version: '2012-10-17', Statement: [trust] },
      maxSessionDuration: 3600,
      policies: [
        {
          policyName: 'AssignedAuthority',
          policyDocument: {
            Version: '2012-10-17',
            Statement: this.rows.filter((row) => !ledger.includes(row)),
          },
        },
      ],
    });
    for (const [resource, reviews] of this.reviews) {
      const reasons = new Set(reviews.map((r) => r.rationale));
      const controls = new Set(reviews.map((r) => r.control));
      reviewedException(
        role,
        'IAM5[Resource::' + resource + ']',
        [...reasons].join(' '),
        [...controls].join(' '),
      );
    }
    return role;
  }
}

export function trust(principal: { Service: string } | { AWS: string | string[] }) {
  return { Effect: 'Allow', Principal: principal, Action: 'sts:AssumeRole' };
}
