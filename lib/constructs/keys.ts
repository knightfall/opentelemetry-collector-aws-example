import { RemovalPolicy, aws_kms as kms, type Stack } from 'aws-cdk-lib';
import type { Environment } from '../types.js';
import { names } from './names.js';

export function storageKeys(scope: Stack, props: Environment) {
  const { arn, prefix } = names(props);
  const autoscaling = arn(
    'iam',
    'role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling',
  );
  const volumeGrants = [
    {
      Sid: 'AutoScalingVolumes',
      Effect: 'Allow',
      Principal: { AWS: autoscaling },
      Action: [
        'kms:Encrypt',
        'kms:Decrypt',
        'kms:ReEncryptFrom',
        'kms:ReEncryptTo',
        'kms:GenerateDataKey',
        'kms:GenerateDataKeyWithoutPlaintext',
        'kms:DescribeKey',
      ],
      Resource: '*',
    },
    {
      Sid: 'AutoScalingGrant',
      Effect: 'Allow',
      Principal: { AWS: autoscaling },
      Action: 'kms:CreateGrant',
      Resource: '*',
      Condition: { Bool: { 'kms:GrantIsForAWSResource': 'true' } },
    },
  ];
  function key(id: string) {
    const resource = new kms.CfnKey(scope, id, {
      enableKeyRotation: true,
      description: prefix + ' ' + id,
      keyPolicy: {
        Version: '2012-10-17',
        Statement: [
          {
            Sid: 'AccountDelegation',
            Effect: 'Allow',
            Principal: { AWS: arn('iam', 'root') },
            Action: 'kms:*',
            Resource: '*',
          },
          {
            Sid: 'ProtectRetainedData',
            Effect: 'Deny',
            Principal: '*',
            Action: ['kms:DisableKey', 'kms:ScheduleKeyDeletion'],
            Resource: '*',
          },
          ...(id === 'VolumeKey' ? volumeGrants : []),
        ],
      },
    });
    resource.applyRemovalPolicy(RemovalPolicy.RETAIN);
    return resource;
  }
  return {
    artifacts: key('ArtifactKey'),
    ledger: key('LedgerKey'),
    hook: key('HookKey'),
    volume: key('VolumeKey'),
    ...(props.egress ? { broker: key('BrokerKey') } : {}),
  };
}
