import { privateBrokers } from '../constructs/msk.js';
import type { Networking } from './networking.js';
import { RemovalPolicy, aws_dynamodb as ddb, aws_s3 as s3, type Stack } from 'aws-cdk-lib';
import { storageKeys } from '../constructs/keys.js';
import { names } from '../constructs/names.js';
import type { Environment } from '../types.js';

function table(scope: Stack, id: string, name: string, key: string, sortKey: 'sk' | 'offset') {
  const resource = new ddb.CfnTable(scope, id, {
    tableName: name,
    attributeDefinitions: [
      { attributeName: 'pk', attributeType: 'S' },
      { attributeName: sortKey, attributeType: sortKey === 'sk' ? 'S' : 'N' },
    ],
    keySchema: [
      { attributeName: 'pk', keyType: 'HASH' },
      { attributeName: sortKey, keyType: 'RANGE' },
    ],
    billingMode: 'PAY_PER_REQUEST',
    deletionProtectionEnabled: true,
    sseSpecification: { sseEnabled: true, sseType: 'KMS', kmsMasterKeyId: key },
    pointInTimeRecoverySpecification: { pointInTimeRecoveryEnabled: true },
  });
  resource.applyRemovalPolicy(RemovalPolicy.RETAIN);
  return resource;
}

function artifactStore(scope: Stack, props: Environment, key: string) {
  const { bucket, arn } = names(props);
  const protection = {
    publicAccessBlockConfiguration: {
      blockPublicAcls: true,
      blockPublicPolicy: true,
      ignorePublicAcls: true,
      restrictPublicBuckets: true,
    },
    ownershipControls: { rules: [{ objectOwnership: 'BucketOwnerEnforced' }] },
    versioningConfiguration: { status: 'Enabled' },
  };
  const audit = new s3.CfnBucket(scope, 'AccessLogBucket', {
    ...protection,
    bucketEncryption: {
      serverSideEncryptionConfiguration: [
        { serverSideEncryptionByDefault: { sseAlgorithm: 'AES256' } },
      ],
    },
  });
  const artifacts = new s3.CfnBucket(scope, 'Artifacts', {
    ...protection,
    bucketName: bucket,
    bucketEncryption: {
      serverSideEncryptionConfiguration: [
        {
          serverSideEncryptionByDefault: { sseAlgorithm: 'aws:kms', kmsMasterKeyId: key },
        },
      ],
    },
    loggingConfiguration: { destinationBucketName: audit.ref, logFilePrefix: 'artifacts/' },
    objectLockEnabled: true,
    objectLockConfiguration: {
      objectLockEnabled: 'Enabled',
      rule: { defaultRetention: { days: props.artifactRetentionDays, mode: 'GOVERNANCE' } },
    },
  });
  for (const store of [audit, artifacts]) {
    store.applyRemovalPolicy(RemovalPolicy.RETAIN);
    const policy = new s3.CfnBucketPolicy(scope, store.node.id + 'Policy', {
      bucket: store.ref,
      policyDocument: {
        Version: '2012-10-17',
        Statement: [
          {
            Sid: 'DenyInsecureTransport',
            Effect: 'Deny',
            Principal: '*',
            Action: 's3:*',
            Resource: [store.attrArn, store.attrArn + '/*'],
            Condition: { Bool: { 'aws:SecureTransport': 'false' } },
          },
          ...(store === audit
            ? [
                {
                  Sid: 'ArtifactAudit',
                  Effect: 'Allow',
                  Principal: { Service: 'logging.s3.amazonaws.com' },
                  Action: 's3:PutObject',
                  Resource: audit.attrArn + '/artifacts/*',
                  Condition: {
                    StringEquals: { 'aws:SourceAccount': props.env.account },
                    ArnEquals: { 'aws:SourceArn': arn('s3', bucket) },
                  },
                },
              ]
            : [
                {
                  Sid: 'DenyCustomerKeys',
                  Effect: 'Deny',
                  Principal: '*',
                  Action: 's3:PutObject',
                  Resource: store.attrArn + '/*',
                  Condition: {
                    Null: { 's3:x-amz-server-side-encryption-customer-algorithm': 'false' },
                  },
                },
                {
                  Sid: 'OnlyDeploymentKey',
                  Effect: 'Deny',
                  Principal: '*',
                  Action: 's3:PutObject',
                  Resource: store.attrArn + '/*',
                  Condition: {
                    Null: { 's3:x-amz-server-side-encryption': 'false' },
                    StringNotEquals: { 's3:x-amz-server-side-encryption-aws-kms-key-id': key },
                  },
                },
              ]),
        ],
      },
    });
    policy.applyRemovalPolicy(RemovalPolicy.RETAIN);
    if (store === audit) artifacts.addResourceDependency(policy);
  }
  return artifacts;
}

export function storageResources(scope: Stack, props: Environment, network: Networking) {
  const keys = storageKeys(scope, props);
  const artifacts = artifactStore(scope, props, keys.artifacts.attrArn);
  const control = table(scope, 'Control', names(props).table, keys.ledger.attrArn, 'sk');
  const msk = keys.broker
    ? {
        ...privateBrokers(scope, props, network, keys.broker.attrArn),
        dispositions: table(
          scope,
          'Dispositions',
          names(props).dispositions,
          keys.ledger.attrArn,
          'offset',
        ),
      }
    : undefined;
  return { keys, artifacts, control, msk };
}

export type Storage = ReturnType<typeof storageResources>;
