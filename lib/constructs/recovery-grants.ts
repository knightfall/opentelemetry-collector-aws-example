import type { Stack } from 'aws-cdk-lib';
import type { Environment } from '../types.js';
import type { Storage } from '../stacks/storage.js';
import { Grants, trust } from './grants.js';
import { names } from './names.js';
import { objects } from './host-grants.js';

const review = {
  rationale: 'Host, disk and snapshot IDs are assigned after launch.',
  control:
    'Deployment tags and the specific action conditions constrain this resource family. The controller verifies exact identity and ownership before assuming a session.',
};

function cloneAndProtect(grants: Grants, storage: Storage, fleet: 'ingress' | 'replay') {
  const { deploymentId, env } = grants.props;
  const { arn, partition } = names(grants.props);
  const volume = arn('ec2', 'volume/*');
  const snapshot = 'arn:' + partition + ':ec2:' + env.region + '::snapshot/*';
  const instance = arn('ec2', 'instance/*');
  const tag = { 'ec2:ResourceTag/DeploymentId': deploymentId };
  const creating = { 'aws:RequestTag/DeploymentId': deploymentId };
  grants.allow(
    ['ec2:CreateSnapshot'],
    [volume],
    { StringEquals: { ...tag, 'ec2:ResourceTag/StorageRole': 'wal' } },
    review,
  );
  grants.allow(['ec2:CreateSnapshot'], [snapshot], { StringEquals: creating }, review);
  grants.allow(['ec2:LockSnapshot', 'ec2:CreateVolume'], [snapshot], { StringEquals: tag }, review);
  grants.allow(
    ['ec2:CreateVolume'],
    [volume],
    {
      StringEquals: {
        ...creating,
        'ec2:VolumeType': 'gp3',
        'aws:RequestTag/Fleet': fleet,
        'aws:RequestTag/StorageRole': fleet === 'ingress' ? 'replacement' : 'clone',
      },
      Bool: { 'ec2:Encrypted': 'true' },
    },
    review,
  );
  grants.allow(
    ['ec2:AttachVolume', 'ec2:DetachVolume'],
    [volume],
    {
      StringEquals: {
        ...tag,
        'ec2:ResourceTag/StorageRole': fleet === 'replay' ? 'clone' : ['replacement', 'wal'],
      },
    },
    review,
  );
  grants.allow(
    ['ec2:AttachVolume', 'ec2:DetachVolume'],
    [instance],
    {
      StringEquals: { ...tag, 'ec2:ResourceTag/Fleet': fleet },
    },
    review,
  );
  grants.allow(
    ['ec2:CreateTags'],
    [volume, snapshot],
    {
      StringEquals: { ...creating, 'ec2:CreateAction': ['CreateVolume', 'CreateSnapshot'] },
      'ForAllValues:StringEquals': {
        'aws:TagKeys': [
          'DeploymentId',
          'StorageRole',
          'Fleet',
          'OperationId',
          'SourceVolumeId',
          'InstanceId',
          'Purpose',
        ],
      },
    },
    review,
  );
  grants.allow(
    [
      'kms:Decrypt',
      'kms:GenerateDataKeyWithoutPlaintext',
      'kms:ReEncryptFrom',
      'kms:ReEncryptTo',
      'kms:DescribeKey',
    ],
    [storage.keys.volume.attrArn],
    { StringEquals: { 'kms:ViaService': 'ec2.' + env.region + '.amazonaws.com' } },
  );
  grants.allow(['kms:CreateGrant'], [storage.keys.volume.attrArn], {
    Bool: { 'kms:GrantIsForAWSResource': 'true' },
  });
}

export function recoverySessions(
  scope: Stack,
  props: Environment,
  storage: Storage,
  recovery: string,
  launch: string,
) {
  const { arn } = names(props);
  const tag = { 'ec2:ResourceTag/DeploymentId': props.deploymentId };
  const enrollment = new Grants(props);
  enrollment.allow(
    ['ec2:CreateTags'],
    [arn('ec2', 'volume/*')],
    {
      StringEquals: {
        ...tag,
        'aws:RequestTag/StorageRole': 'wal',
        'aws:RequestTag/AllowWalGrowth': 'true',
      },
      'ForAllValues:StringEquals': { 'aws:TagKeys': ['StorageRole', 'AllowWalGrowth'] },
    },
    review,
  );
  const replacement = new Grants(props);
  cloneAndProtect(replacement, storage, 'ingress');
  replacement.allow(
    ['ec2:RebootInstances'],
    [arn('ec2', 'instance/*')],
    {
      StringEquals: { ...tag, 'ec2:ResourceTag/Fleet': 'ingress' },
    },
    review,
  );
  return {
    enrollment: enrollment.role(scope, 'enrollment', trust({ AWS: [recovery, launch] })),
    replacement: replacement.role(scope, 'replacement', trust({ AWS: recovery })),
  };
}

export function growth(grants: Grants) {
  const { props } = grants;
  grants.allow(
    ['ec2:ModifyVolume'],
    [names(props).arn('ec2', 'volume/*')],
    {
      StringEquals: {
        'ec2:ResourceTag/DeploymentId': props.deploymentId,
        'ec2:ResourceTag/StorageRole': 'wal',
        'ec2:ResourceTag/AllowWalGrowth': 'true',
      },
    },
    review,
  );
}

export function recover(grants: Grants, storage: Storage) {
  const { props } = grants;
  const { arn, role } = names(props);
  const instance = arn('ec2', 'instance/*');
  grants.allow(['sts:AssumeRole'], [role('enrollment'), role('replacement')]);
  grants.allow(['iam:PassRole'], [role('replay')], {
    StringEquals: { 'iam:PassedToService': 'ec2.amazonaws.com' },
  });
  grants.allow(
    ['ec2:TerminateInstances'],
    [instance],
    {
      StringEquals: {
        'ec2:ResourceTag/DeploymentId': props.deploymentId,
        'ec2:ResourceTag/Fleet': 'replay',
      },
    },
    review,
  );
  grants.allow(
    ['ec2:CreateTags'],
    [instance, arn('ec2', 'volume/*')],
    {
      StringEquals: {
        'ec2:CreateAction': 'RunInstances',
        'aws:RequestTag/DeploymentId': props.deploymentId,
      },
      'ForAllValues:StringEquals': {
        'aws:TagKeys': [
          'DeploymentId',
          'Fleet',
          'HostRole',
          'OperationId',
          'TemplateGeneration',
          'Purpose',
        ],
      },
    },
    review,
  );
  cloneAndProtect(grants, storage, 'replay');
  grants.allow(['s3:ListBucketVersions'], [arn('s3', names(props).bucket)], {
    StringLike: { 's3:prefix': 'recovery/*' },
  });
  objects(grants, storage, ['recovery'], true);
  objects(grants, storage, ['releases']);
}
