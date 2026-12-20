import { App } from 'aws-cdk-lib';
import { documents } from '../../scripts/ssm/documents.js';
import { Template } from 'aws-cdk-lib/assertions';
import { describe, expect, it } from 'vitest';
import { syntheticEnvironment } from './synthetic.js';
import { createCollectorStacks } from '../../lib/stacks/index.js';
import { assertGrants, type Statement } from '../../lib/constructs/grants.js';
import type { Environment } from '../../lib/types.js';

function roles(props: Environment) {
  const { permissions } = createCollectorStacks(new App({ autoSynth: false }), 'Example', props);
  const template = Template.fromStack(permissions);
  const roles = Object.values(template.findResources('AWS::IAM::Role')) as Array<{
    Properties: {
      RoleName: string;
      AssumeRolePolicyDocument: unknown;
      ManagedPolicyArns?: { Ref: string }[];
      Policies: { PolicyDocument: { Statement: Statement[] } }[];
    };
  }>;
  const statements = (id: string) => {
    const selected = roles.find(({ Properties }) => Properties.RoleName === 'otel-example-' + id);
    if (!selected) throw new Error('Missing ' + id);
    const managed = template.findResources('AWS::IAM::ManagedPolicy') as Record<
      string,
      { Properties: { PolicyDocument: { Statement: Statement[] } } }
    >;
    const attached =
      selected.Properties.ManagedPolicyArns?.flatMap(
        ({ Ref }) => managed[Ref]!.Properties.PolicyDocument.Statement,
      ) ?? [];
    return [
      ...attached,
      ...selected.Properties.Policies.flatMap(({ PolicyDocument }) => PolicyDocument.Statement),
    ];
  };
  const grants = (id: string, action: string) =>
    statements(id).filter((row) => row.Effect === 'Allow' && row.Action.includes(action));
  const actions = (id: string) =>
    statements(id)
      .filter((row) => row.Effect === 'Allow')
      .flatMap((row) => row.Action);
  return { template, roles, grants, statements, actions };
}

describe.each(['ebs', 'msk'] as const)('%s least privilege', (mode) => {
  it('keeps publication, review, registration, deployment and host authorities separate', () => {
    const { grants, actions, statements, template } = roles(syntheticEnvironment(mode));
    template.resourceCountIs('AWS::IAM::InstanceProfile', 2);
    for (const id of ['publisher', 'reviewer', 'deployer']) {
      expect(actions(id).filter((action) => action.startsWith('dynamodb:'))).toEqual([]);
      expect(actions(id)).not.toContain('secretsmanager:GetSecretValue');
    }
    for (const [id, target] of [
      ['publisher', 'registerRelease'],
      ['reviewer', 'approveRelease'],
      ['deployer', 'dispatchDeployment'],
    ] as const)
      expect(grants(id, 'lambda:InvokeFunction').flatMap((row) => row.Resource)).toEqual([
        expect.stringMatching(target + ':live$'),
      ]);
    expect(JSON.stringify(grants('registerRelease', 'dynamodb:PutItem'))).toContain(
      'RELEASE#example',
    );
    expect(JSON.stringify(grants('approveRelease', 'dynamodb:PutItem'))).toContain(
      'APPROVAL#example',
    );
    for (const id of ['ingress', mode === 'ebs' ? 'replay' : 'egress']) {
      expect(actions(id)).toEqual(
        expect.arrayContaining([
          's3:GetObjectVersion',
          'ssm:GetParameter',
          'ec2:DescribeInstances',
          'cloudwatch:PutMetricData',
          'logs:CreateLogStream',
          'logs:PutLogEvents',
        ]),
      );
      expect(actions(id).includes('ec2:DescribeVolumesModifications')).toBe(mode === 'ebs');
      expect(grants(id, 'ec2:DescribeVolumes')).toMatchObject([
        { Condition: { StringEquals: { 'aws:RequestedRegion': 'ap-southeast-2' } } },
      ]);
      expect(actions(id).includes('sts:AssumeRole')).toBe(mode === 'msk');
      for (const denied of [
        'dynamodb:PutItem',
        'dynamodb:UpdateItem',
        'ec2:ModifyVolume',
        'ec2:CreateTags',
        'ssm:PutParameter',
        'lambda:InvokeFunction',
      ])
        expect(actions(id)).not.toContain(denied);
      const read = JSON.stringify(grants(id, 'dynamodb:GetItem'));
      expect(read).toContain('DEPLOY#example');
      expect(read).toContain('RELEASE#example');
      expect(read).not.toContain('OP#');
    }
    expect(JSON.stringify(statements('hook'))).toContain('HOOKTOKEN#example');
    expect(JSON.stringify(statements('drainCollector'))).not.toContain('HOOKTOKEN#');
    expect(actions('hook')).toContain('autoscaling:CompleteLifecycleAction');
    expect(actions('drainCollector')).not.toContain('autoscaling:CompleteLifecycleAction');
    for (const action of ['lambda:InvokeFunction', 'lambda:GetDurableExecution']) {
      expect(JSON.stringify(grants('drainCollector', action)).includes('expandWalVolume')).toBe(
        mode === 'ebs',
      );
    }
    expect(JSON.stringify(grants('drainCollector', 'ssm:SendCommand'))).not.toContain('GrowWal');
    expect(actions('drainCollector')).not.toContain('ec2:ModifyVolume');
    for (const role of [
      'deployConfiguration',
      'refreshCollectors',
      'updateCollectors',
      'drainCollector',
    ])
      expect(grants(role, 'ec2:DescribeVolumes')).toMatchObject([
        { Condition: { StringEquals: { 'aws:RequestedRegion': 'ap-southeast-2' } } },
      ]);
    if (mode === 'msk')
      for (const role of ['configureInventory', 'reconciler'])
        expect(actions(role)).not.toContain('ec2:DescribeVolumes');
    const docs = documents('example');
    for (const role of ['deployConfiguration', 'updateCollectors', 'refreshCollectors']) {
      expect(actions(role)).toEqual(
        expect.arrayContaining([
          'autoscaling:DescribeScalingActivities',
          'autoscaling:DescribeAutoScalingGroups',
          'cloudwatch:DescribeAlarms',
          'cloudwatch:GetMetricData',
          'ssm:GetParameter',
          'ssm:DescribeDocument',
          'ssm:GetDocument',
          'ssm:GetCommandInvocation',
          'ssm:ListCommands',
          'ssm:DescribeInstanceInformation',
          'elasticloadbalancing:DescribeTargetHealth',
        ]),
      );
      expect(actions(role)).not.toContain('s3:GetObject');
      const paths = grants(role, 's3:GetObjectVersion').flatMap((row) => row.Resource);
      const release = paths.find((p) => p.endsWith('/releases/*'));
      expect(release).toBeTruthy();
      expect(
        grants(role, 'kms:Decrypt').some(
          (row) =>
            row.Condition?.StringEquals?.['kms:ViaService'] === 's3.ap-southeast-2.amazonaws.com' &&
            row.Condition?.StringLike?.['kms:EncryptionContext:aws:s3:arn']?.includes(release!),
        ),
      ).toBe(true);
      expect(JSON.stringify(grants(role, 'dynamodb:GetItem'))).toContain('RELEASE#example');
      expect(JSON.stringify(grants(role, 'dynamodb:DeleteItem'))).toContain('DEPLOY#example');
      expect(
        JSON.stringify(grants(role, 'lambda:InvokeFunction')).includes('observeKafka:live'),
      ).toBe(mode === 'msk');
      expect(
        grants(role, 'lambda:InvokeFunction')
          .flatMap((row) => row.Resource)
          .filter((r) => r.includes('readJournal')),
      ).toEqual(
        mode === 'ebs' && role === 'deployConfiguration'
          ? ['arn:aws:lambda:ap-southeast-2:111122223333:function:otel-example-readJournal:live']
          : [],
      );
      expect(actions(role)).not.toContain('execute-api:Invoke');
      expect(actions(role).includes('autoscaling:UpdateAutoScalingGroup')).toBe(
        role === 'deployConfiguration',
      );
      expect(actions(role).includes('autoscaling:SetDesiredCapacity')).toBe(
        role === 'deployConfiguration',
      );
      expect(actions(role)).not.toContain('autoscaling:RollbackInstanceRefresh');
      const verbs =
        role === 'updateCollectors' ? [docs.inspect, docs.stage, docs.activate] : [docs.inspect];
      expect(
        grants(role, 'ssm:SendCommand')
          .flatMap((row) => row.Resource)
          .filter((r) => r.includes(':document/')),
      ).toEqual(verbs.map((doc) => 'arn:aws:ssm:ap-southeast-2:111122223333:document/' + doc.name));
    }
    expect(actions('deployConfiguration')).toContain('ssm:PutParameter');
    expect(actions('updateCollectors')).not.toContain('ssm:PutParameter');
    expect(JSON.stringify(statements('updateCollectors'))).not.toContain('GrowWal');
    expect(JSON.stringify(template.toJSON())).not.toContain('AssumeRoleWithWebIdentity');
  });
});

it('isolates signed journal paths, marker credentials and verified volume changes', () => {
  const props = syntheticEnvironment('ebs');
  const { grants, actions, statements } = roles(props);
  expect(JSON.stringify(grants('readJournal', 'execute-api:Invoke'))).toContain(
    '/GET/journal/intervals',
  );
  expect(JSON.stringify(grants('readJournal', 'execute-api:Invoke'))).not.toContain('POST');
  expect(JSON.stringify(grants('ingress', 'execute-api:Invoke'))).toContain('/POST/journal/events');
  expect(JSON.stringify(grants('replay', 'execute-api:Invoke'))).not.toContain('/GET/');
  expect(JSON.stringify(grants('verifyMarkers', 'secretsmanager:GetSecretValue'))).toContain(
    '/marker-',
  );
  expect(JSON.stringify(statements('verifyMarkers'))).not.toContain('/ch-');
  expect(JSON.stringify(grants('expandWalVolume', 'ec2:ModifyVolume'))).toContain('AllowWalGrowth');
  expect(grants('expandWalVolume', 'ec2:ModifyVolume')).toMatchObject([
    {
      Condition: {
        StringEquals: {
          'ec2:ResourceTag/StorageRole': 'wal',
          'ec2:ResourceTag/AllowWalGrowth': 'true',
          'ec2:ResourceTag/DeploymentId': 'example',
        },
      },
    },
  ]);
  const commands = grants('expandWalVolume', 'ssm:SendCommand');
  const docs = documents('example');
  expect(commands.flatMap((r) => r.Resource).filter((r) => r.includes(':document/'))).toEqual(
    [docs.inspect, docs['grow-wal']].map(
      (doc) => 'arn:aws:ssm:ap-southeast-2:111122223333:document/' + doc.name,
    ),
  );
  expect(
    commands.find((r) => r.Resource.some((v) => v.endsWith('instance/*')))?.Condition?.StringEquals,
  ).toEqual({ 'ssm:resourceTag/DeploymentId': 'example', 'ssm:resourceTag/Fleet': ['ingress'] });
  expect(actions('expandWalVolume')).not.toContain('ec2:AttachVolume');
  expect(actions('expandWalVolume')).toEqual(
    expect.arrayContaining([
      'ec2:DescribeVolumes',
      'ec2:DescribeVolumesModifications',
      'ssm:ListCommands',
    ]),
  );
  expect(grants('expandWalVolume', 'servicequotas:ListServiceQuotas')).toMatchObject([
    {
      Condition: { StringEquals: { 'aws:RequestedRegion': props.env.region } },
    },
  ]);
  expect(actions('ingress')).not.toContain('servicequotas:ListServiceQuotas');
  expect(actions('recoverWalVolume')).toContain('servicequotas:ListServiceQuotas');
  for (const id of ['expandWalVolume', 'reconciler', 'recoverWalVolume'])
    expect(grants(id, 'cloudwatch:ListMetrics')).toMatchObject([
      { Condition: { StringEquals: { 'aws:RequestedRegion': props.env.region } } },
    ]);
  expect(actions('ingress')).not.toContain('cloudwatch:ListMetrics');
  expect(actions('enrollment')).toContain('ec2:CreateTags');
  expect(actions('replacement')).not.toContain('ec2:DeleteVolume');
  expect(actions('recoverWalVolume')).not.toContain('ec2:DeleteSnapshot');
  expect(grants('recoverWalVolume', 's3:ListBucketVersions')).toMatchObject([
    { Condition: { StringLike: { 's3:prefix': 'recovery/*' } } },
  ]);
  for (const name of ['reconciler', 'recoverWalVolume']) {
    expect(JSON.stringify(grants(name, 'dynamodb:GetItem'))).toContain('APPROVAL#example');
    expect(JSON.stringify(grants(name, 'dynamodb:PutItem'))).not.toContain('APPROVAL#example');
  }
  expect(actions('retention-watchdog')).toContain('lambda:GetDurableExecution');
  expect(actions('retention-watchdog')).not.toContain('autoscaling:ResumeProcesses');
  expect(actions('deployConfiguration')).toEqual(
    expect.arrayContaining(['autoscaling:SuspendProcesses', 'autoscaling:ResumeProcesses']),
  );
  expect(JSON.stringify(grants('ingress', 'kms:Decrypt'))).toContain(props.grants.url!.kmsKeyArn);
  expect(JSON.stringify(grants('verifyMarkers', 'kms:Decrypt'))).not.toContain(
    props.grants.url!.kmsKeyArn,
  );
});

it('isolates broker sessions, disposition and offset mutation authority', () => {
  const { grants, actions, statements, template } = roles(syntheticEnvironment('msk'));
  expect(actions('ingressBroker')).toContain('kafka-cluster:WriteData');
  expect(actions('ingressBroker')).not.toContain('kafka-cluster:ReadData');
  expect(actions('egressBroker')).toContain('kafka-cluster:ReadData');
  expect(actions('egressBroker')).not.toContain('kafka-cluster:WriteData');
  expect(actions('observeKafka')).not.toContain('kafka-cluster:AlterGroup');
  expect(actions('observeKafka')).not.toContain('kafka-cluster:ReadData');
  expect(actions('offsetSession')).toContain('kafka-cluster:AlterGroup');
  expect(JSON.stringify(grants('deployConfiguration', 's3:GetObjectVersion'))).toContain(
    '/approvals/offsets/*',
  );
  expect(actions('deployConfiguration')).not.toContain('s3:PutObject');
  expect(actions('initializeOffsets')).not.toContain('s3:GetObjectVersion');
  expect(JSON.stringify(grants('initializeOffsets', 'dynamodb:GetItem'))).toContain('OP#example#');
  expect(JSON.stringify(grants('initializeOffsets', 'dynamodb:GetItem'))).toContain(
    'DEPLOY#example',
  );
  expect(actions('initializeOffsets')).not.toContain('dynamodb:Query');
  expect(actions('initializeOffsets')).not.toContain('dynamodb:PutItem');
  expect(JSON.stringify(grants('ingress', 's3:GetObjectVersion'))).not.toContain('/approvals/');
  expect(JSON.stringify(grants('dispositions', 'dynamodb:PutItem'))).toContain(
    'DISPOSITION#example#',
  );
  expect(JSON.stringify(grants('dispositions', 'dynamodb:PutItem'))).not.toContain('DEPLOY#');
  expect(JSON.stringify(statements('ingress'))).not.toContain('/ch-');
  expect(JSON.stringify(statements('ingress'))).not.toContain('otlp-url');
  expect(JSON.stringify(statements('egress'))).toContain('otlp-url');
  expect(JSON.stringify(template.toJSON())).not.toContain('ec2:ModifyVolume');
  expect(actions('storageReadiness')).toEqual(
    expect.arrayContaining([
      'kafka:GetBootstrapBrokers',
      'kafka:DescribeTopic',
      'kafka-cluster:Connect',
      'kafka-cluster:DescribeTopic',
      'kafka-cluster:DescribeTopicDynamicConfiguration',
    ]),
  );
  expect(actions('storageReadiness')).not.toContain('kafka-cluster:ReadData');
});

it.each(['BatchWriteItem', 'TransactWriteItems', 'Scan', 'PutItem'])(
  'rejects unsafe %s and sort-key isolation',
  (verb) => {
    const row = {
      Effect: 'Allow',
      Action: ['dynamodb:' + verb],
      Resource: ['*'],
      Condition: { StringEquals: { 'dynamodb:Attributes': 'sk' } },
    } as const;
    expect(() => assertGrants([row])).toThrow(/DynamoDB/);
  },
);

it('rejects assignment updates outside an exact partition pattern or transaction', () => {
  const statement = (partition: string, operation: string) => ({
    Effect: 'Allow' as const,
    Action: ['dynamodb:UpdateItem'],
    Resource: ['arn:aws:dynamodb:ap-southeast-2:111122223333:table/dispositions'],
    Condition: {
      StringEquals: { 'dynamodb:EnclosingOperation': operation },
      'ForAllValues:StringLike': { 'dynamodb:LeadingKeys': [partition] },
      Null: { 'dynamodb:LeadingKeys': 'false' },
    },
  });
  const prefix = 'DISPOSITION#example#';
  for (const partition of ['DEPLOY#example', prefix + '*', prefix + '?'.repeat(63)])
    expect(() => assertGrants([statement(partition, 'TransactWriteItems')])).toThrow();
  expect(() => assertGrants([statement(prefix + '?'.repeat(64), 'UpdateItem')])).toThrow();
});

it('requires an exact OIDC environment and account-owned provider', () => {
  const props = syntheticEnvironment();
  props.liveCi = {
    providerArn: 'arn:aws:iam::111122223333:oidc-provider/token.actions.githubusercontent.com',
    repository: 'example/owner',
    environment: 'sandbox',
  };
  expect(JSON.stringify(roles(props).template.toJSON())).toContain(
    'repo:example/owner:environment:sandbox',
  );
  props.liveCi.environment = '*';
  expect(() => roles(props)).toThrow(/OIDC/);
});

it('reads a versioned qualification only in commissioning and grants read-only manifests to controllers', () => {
  const props = syntheticEnvironment('ebs');
  props.qualification = {
    key: 'approvals/qualification/non-deployable-fixture.json',
    versionId: 'fixture',
    sha256: '1'.repeat(64),
  };
  const { grants, actions } = roles(props);
  expect(
    grants('configureInventory', 's3:GetObjectVersion').flatMap((row) => row.Resource),
  ).toEqual([expect.stringMatching('/approvals/qualification/\\*$')]);
  expect(actions('configureInventory')).not.toContain('s3:PutObject');
  for (const id of [
    'deployConfiguration',
    'refreshCollectors',
    'updateCollectors',
    'recoverWalVolume',
  ]) {
    expect(JSON.stringify(grants(id, 's3:GetObjectVersion'))).toContain('/releases/*');
    expect(actions(id)).not.toContain('s3:GetObject');
  }
});

it.each(['ebs', 'msk'] as const)(
  'bounds %s table actions by partition and transaction context',
  (mode) => {
    const { grants, actions, statements } = roles(syntheticEnvironment(mode));
    for (const role of [
      'deployConfiguration',
      'retention-watchdog',
      'reconciler',
      'hook',
      'configureInventory',
      'dispatchDeployment',
      ...(mode === 'msk' ? ['dispositions'] : ['recoverWalVolume']),
    ]) {
      const updates = grants(role, 'dynamodb:UpdateItem');
      if (role === 'reconciler' && mode === 'msk') {
        expect(updates).toHaveLength(1);
        expect(JSON.stringify(updates)).toContain('DISPOSITION#example#' + '?'.repeat(64));
        expect(JSON.stringify(updates)).not.toContain('DEPLOY#');
      } else expect(updates).toHaveLength(0);
      const puts = grants(role, 'dynamodb:PutItem');
      expect(puts.length).toBeGreaterThan(0);
      for (const mutation of [...puts, ...updates, ...grants(role, 'dynamodb:DeleteItem')]) {
        expect(mutation.Condition?.StringEquals?.['dynamodb:EnclosingOperation']).toBe(
          'TransactWriteItems',
        );
        expect(mutation.Condition?.Null?.['dynamodb:LeadingKeys']).toBe('false');
      }
    }
    for (const name of ['dispatchDeployment', 'hook', 'retention-watchdog', 'reconciler']) {
      expect(JSON.stringify(statements(name))).not.toContain('HOST#example#');
    }
    expect(JSON.stringify(grants('retention-watchdog', 'dynamodb:PutItem'))).not.toContain('OP#');
    expect(actions('retention-watchdog')).not.toContain('dynamodb:DeleteItem');
    expect(actions('reconciler')).not.toContain('dynamodb:DeleteItem');
    expect(JSON.stringify(statements('approveRelease'))).not.toContain('DEPLOY#');
    expect(JSON.stringify(statements('registerRelease'))).not.toContain('DEPLOY#');
    const inspector = actions('inspector');
    expect(inspector).toContain('lambda:GetDurableExecution');
    expect(inspector).toContain('elasticloadbalancing:DescribeTargetHealth');
    expect(inspector).not.toContain('lambda:InvokeFunction');
    expect(inspector).not.toContain('dynamodb:PutItem');
    expect(JSON.stringify(grants('inspector', 'dynamodb:Query'))).toContain('OP#example#');
    expect(JSON.stringify(grants('inspector', 'ssm:GetParameter'))).toContain(
      '/otel/example/active',
    );
    const publisher = grants('publisher', 's3:PutObject').flatMap((g) => g.Resource);
    expect(publisher).toEqual([
      expect.stringMatching('/releases/\\*$'),
      expect.stringMatching('/bootstrap/\\*$'),
    ]);
    expect(actions('publisher')).not.toContain('s3:DeleteObjectVersion');
    expect(JSON.stringify(statements('publisher'))).not.toContain('/approvals/');
  },
);

it.each(['ebs', 'msk'] as const)(
  'keeps named deployment retry behind the only dispatcher in %s',
  (mode) => {
    const { grants, template } = roles(syntheticEnvironment(mode));
    const invoke = (role: string) =>
      grants(role, 'lambda:InvokeFunction').flatMap((row) => row.Resource);
    expect(invoke('dispatchDeployment')).toEqual([
      expect.stringMatching('deployConfiguration:live$'),
    ]);
    expect(invoke('reconciler')).toContainEqual(expect.stringMatching('dispatchDeployment:live$'));
    expect(invoke('reconciler')).not.toContainEqual(
      expect.stringMatching('deployConfiguration:live$'),
    );
    const rules = template.toJSON().Rules as Record<string, { Assertions: { Assert: unknown }[] }>;
    const distinct = rules.SeparateChangeAuthorities!.Assertions.map((row) =>
      JSON.stringify(row.Assert),
    );
    const writers = ['publisher', 'reviewer', 'deployer', 'inventoryAdmin', 'recoveryOperator'];
    for (let i = 0; i < writers.length; i++) {
      for (const other of writers.slice(i + 1)) {
        expect(
          distinct.some(
            (test) =>
              test.includes(writers[i] + 'PrincipalArn') &&
              test.includes(other + 'PrincipalArn') &&
              test.includes('Fn::Not') &&
              test.includes('Fn::Equals'),
          ),
        ).toBe(true);
      }
    }
  },
);

it.each(['ebs', 'msk'] as const)(
  'restricts approved disposal to the deployment fleets in %s',
  (mode) => {
    const { grants, actions } = roles(syntheticEnvironment(mode));
    expect(grants('recoveryOperator', 'lambda:InvokeFunction').flatMap((r) => r.Resource)).toEqual([
      expect.stringMatching('reconciler:live$'),
    ]);
    expect(
      actions('recoveryOperator').some(
        (a) => a.startsWith('autoscaling:') || a.startsWith('dynamodb:'),
      ),
    ).toBe(false);
    expect(
      grants('drainCollector', 'autoscaling:TerminateInstanceInAutoScalingGroup').flatMap(
        (r) => r.Resource,
      ),
    ).toEqual(
      (mode === 'ebs' ? ['ingress'] : ['ingress', 'egress']).map((role) =>
        expect.stringMatching('autoScalingGroupName/otel-example-' + role + '$'),
      ),
    );
    for (const actor of ['drainCollector', 'reconciler']) {
      expect(JSON.stringify(grants(actor, 'dynamodb:GetItem'))).toContain('APPROVAL#example');
      expect(JSON.stringify(grants(actor, 'dynamodb:PutItem'))).not.toContain('APPROVAL#');
    }
    expect(actions('drainCollector')).not.toContain('autoscaling:SetDesiredCapacity');
    expect(actions('drainCollector')).not.toContain('autoscaling:CompleteLifecycleAction');
  },
);

it.each(['ebs', 'msk'] as const)(
  'limits %s named execution discovery to each observer and its exact functions',
  (mode) => {
    const { grants, roles: all } = roles(syntheticEnvironment(mode));
    const lifecycle = ['drainCollector', 'refreshCollectors'];
    for (const { Properties: role } of all) {
      const name = role.RoleName.replace(/^otel-example-/, '');
      const targets =
        name === 'retention-watchdog'
          ? lifecycle
          : name === 'reconciler'
            ? [
                ...lifecycle,
                'deployConfiguration',
                'updateCollectors',
                ...(mode === 'ebs' ? ['recoverWalVolume', 'expandWalVolume'] : []),
              ]
            : [];
      const resources = grants(name, 'lambda:ListDurableExecutionsByFunction').flatMap(
        (row) => row.Resource,
      );
      expect(resources.sort()).toEqual(
        targets
          .map(
            (workflow) =>
              'arn:aws:lambda:ap-southeast-2:111122223333:function:otel-example-' + workflow,
          )
          .sort(),
      );
    }
  },
);
