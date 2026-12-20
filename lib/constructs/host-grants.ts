import { aws_iam as iam, type Stack } from 'aws-cdk-lib';
import { documents } from '../../scripts/ssm/documents.js';
import type { Storage } from '../stacks/storage.js';
import type { Environment } from '../types.js';
import { Grants, trust } from './grants.js';
import { names } from './names.js';

export function objects(grants: Grants, store: Storage, prefixes: string[], write = false) {
  const { arn, bucket } = names(grants.props);
  const paths = prefixes.map((p) => arn('s3', bucket + '/' + p + '/*'));
  grants.allow(['s3:GetObjectVersion', ...(write ? ['s3:PutObject'] : [])], paths, undefined, {
    rationale: 'Object names are immutable per artifact revision and unknown at deployment.',
    control:
      'An exact bucket and role-specific prefixes restrict version reads and staging. No deletes or unversioned reads.',
  });
  grants.allow(
    ['kms:Decrypt', ...(write ? ['kms:GenerateDataKey'] : [])],
    [store.keys.artifacts.attrArn],
    {
      StringEquals: { 'kms:ViaService': 's3.' + grants.props.env.region + '.amazonaws.com' },
      StringLike: { 'kms:EncryptionContext:aws:s3:arn': paths },
    },
  );
}

export function hostProfile(
  scope: Stack,
  props: Environment,
  store: Storage,
  name: 'ingress' | 'egress' | 'replay',
) {
  const { prefix, role, arn, active } = names(props);
  const grants = new Grants(props);
  const { deploymentId, grants: credentials } = props;
  const writes = !store.msk || name === 'egress';
  objects(grants, store, ['bootstrap', 'releases', ...(name === 'replay' ? ['recovery'] : [])]);
  grants.ledger(
    store.control.attrArn,
    ['DEPLOY#' + deploymentId, 'RELEASE#' + deploymentId],
    ['GetItem'],
  );
  grants.allow(['ssm:GetParameter'], [arn('ssm', 'parameter' + active)]);
  grants.regional(
    [
      'ssm:UpdateInstanceInformation',
      'ssm:DescribeAssociation',
      'ssm:ListInstanceAssociations',
      'ssm:ListAssociations',
      'ssm:UpdateInstanceAssociationStatus',
      'ssmmessages:CreateControlChannel',
      'ssmmessages:CreateDataChannel',
      'ssmmessages:OpenControlChannel',
      'ssmmessages:OpenDataChannel',
      'ec2:DescribeInstances',
      'ec2:DescribeVolumes',
      ...(!store.msk ? ['ec2:DescribeVolumesModifications'] : []),
    ],
    'Managed node messaging, status reports and instance discovery have no stable resource at launch.',
  );
  grants.allow(
    ['ssm:GetDocument', 'ssm:DescribeDocument'],
    Object.values(documents(deploymentId)).map((d) => arn('ssm', 'document/' + d.name)),
  );
  grants.metrics(['CWAgent', 'Otel/Collector']);
  grants.allow(
    ['logs:CreateLogStream', 'logs:PutLogEvents'],
    [arn('logs', 'log-group:/otel/' + deploymentId + '/' + name + ':log-stream:*')],
    undefined,
    {
      rationale: 'Host log stream names include generated instance identities.',
      control: 'The permission covers only this deployment and fleet log group.',
    },
  );
  if (name === 'ingress') grants.secrets(props.listener.tlsSecretArn, props.listener.tlsKmsKeyArn);
  if (writes) {
    grants.secrets(credentials.clickhouseSecretArn, credentials.clickhouseKmsKeyArn);
    if (credentials.headers)
      grants.secrets(credentials.headers.secretArn, credentials.headers.kmsKeyArn);
    if (credentials.url) {
      const parameter = arn('ssm', 'parameter' + credentials.url.parameterName);
      grants.allow(['ssm:GetParameter'], [parameter]);
      grants.allow(['kms:Decrypt'], [credentials.url.kmsKeyArn], {
        StringEquals: {
          'kms:ViaService': 'ssm.' + props.env.region + '.amazonaws.com',
          'kms:EncryptionContext:PARAMETER_ARN': parameter,
        },
      });
    }
  }
  if (store.msk) {
    grants.allow(['sts:AssumeRole'], [role(name + 'Broker')]);
  } else if (props.evidence) {
    grants.allow(
      ['execute-api:Invoke'],
      [
        arn(
          'execute-api',
          props.evidence.apiId + '/' + props.evidence.stage + '/POST/journal/events',
        ),
      ],
    );
  }
  const host = grants.role(scope, name, trust({ Service: 'ec2.amazonaws.com' }));
  const profile = new iam.CfnInstanceProfile(scope, name + 'Profile', {
    instanceProfileName: prefix + '-' + name,
    roles: [host.ref],
  });
  return { role: host, profile };
}
