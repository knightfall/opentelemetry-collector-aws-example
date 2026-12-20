import { App } from 'aws-cdk-lib';
import { Match, Template } from 'aws-cdk-lib/assertions';
import { describe, expect, it } from 'vitest';
import { syntheticEnvironment } from './synthetic.js';
import { createCollectorStacks } from '../../lib/stacks/index.js';

function verifyRetention(template: Template) {
  for (const type of ['AWS::S3::Bucket', 'AWS::KMS::Key', 'AWS::DynamoDB::Table']) {
    const resources = Object.values(template.findResources(type)) as Record<string, unknown>[];
    if (
      !resources.length ||
      resources.some((r) => r.DeletionPolicy !== 'Retain' || r.UpdateReplacePolicy !== 'Retain')
    )
      throw new Error('Missing retention for ' + type);
  }
}

describe.each(['ebs', 'msk'] as const)('%s storage', (mode) => {
  it('retains rollback assets, wraps the sealed hook separately and protects the ledger', () => {
    const { storage } = createCollectorStacks(
      new App({ autoSynth: false }),
      'Example',
      syntheticEnvironment(mode),
    );
    expect(storage.terminationProtection).toBe(true);
    const template = Template.fromStack(storage);
    verifyRetention(template);
    template.hasResourceProperties('AWS::S3::Bucket', {
      BucketName: 'otel-example-111122223333-ap-southeast-2',
      Tags: Match.arrayWith([{ Key: 'DeploymentId', Value: 'example' }]),
      VersioningConfiguration: { Status: 'Enabled' },
      BucketEncryption: {
        ServerSideEncryptionConfiguration: [
          {
            ServerSideEncryptionByDefault: {
              SSEAlgorithm: 'aws:kms',
              KMSMasterKeyID: Match.anyValue(),
            },
          },
        ],
      },
      PublicAccessBlockConfiguration: {
        BlockPublicAcls: true,
        BlockPublicPolicy: true,
        IgnorePublicAcls: true,
        RestrictPublicBuckets: true,
      },
    });
    template.hasResourceProperties('AWS::S3::BucketPolicy', {
      PolicyDocument: {
        Statement: Match.arrayWith([
          Match.objectLike({
            Sid: 'DenyCustomerKeys',
            Effect: 'Deny',
            Action: 's3:PutObject',
            Condition: { Null: { 's3:x-amz-server-side-encryption-customer-algorithm': 'false' } },
          }),
        ]),
      },
    });
    template.hasResourceProperties('AWS::DynamoDB::Table', {
      TableName: 'otel-example-control',
      DeletionProtectionEnabled: true,
      PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true },
      SSESpecification: { SSEEnabled: true, SSEType: 'KMS' },
      KeySchema: [
        { AttributeName: 'pk', KeyType: 'HASH' },
        { AttributeName: 'sk', KeyType: 'RANGE' },
      ],
    });
    template.allResourcesProperties('AWS::KMS::Key', { EnableKeyRotation: true });
    const policies = JSON.stringify(template.findResources('AWS::KMS::Key'));
    expect(policies).toContain('AWSServiceRoleForAutoScaling');
    expect(policies).toContain('kms:GrantIsForAWSResource');
    expect(policies).toContain('kms:DisableKey');
    expect(policies).not.toContain('otel-example-ingress');
    expect(template.findResources('AWS::KMS::Key')).toHaveProperty('HookKey');
    template.resourceCountIs('AWS::SSM::Parameter', 0);
    const damaged = structuredClone(template.toJSON()) as {
      Resources: Record<string, { DeletionPolicy?: string }>;
    };
    delete damaged.Resources['HookKey']!.DeletionPolicy;
    expect(() => verifyRetention(Template.fromJSON(damaged))).toThrow(/retention/);
  });
});
