import { App } from 'aws-cdk-lib';
import { Match, Template } from 'aws-cdk-lib/assertions';
import { describe, expect, it } from 'vitest';
import { documents } from '../../scripts/ssm/documents.js';
import { createCollectorStacks } from '../../lib/stacks/index.js';
import { prepared } from './fixture.js';

type Lambda = {
  Properties: {
    FunctionName: string;
    Handler: string;
    Runtime: string;
    Timeout: number;
    DurableConfig?: { ExecutionTimeout: number; RetentionPeriodInDays: number };
    Environment: { Variables: Record<string, unknown> };
  };
};

function checkDurability(template: Template, workflows: readonly string[]) {
  const functions = Object.values(template.findResources('AWS::Lambda::Function')) as Lambda[];
  const deadlines: Record<string, number> = {
    deployConfiguration: 72,
    refreshCollectors: 24,
    updateCollectors: 24,
    drainCollector: 1,
    expandWalVolume: 12,
    recoverWalVolume: 24,
  };
  for (const name of workflows) {
    const fn = functions.find(
      (item) => item.Properties.FunctionName === 'otel-example-' + name,
    )?.Properties;
    if (
      fn?.Timeout !== 120 ||
      fn.Runtime !== 'nodejs24.x' ||
      fn.DurableConfig?.ExecutionTimeout !== deadlines[name]! * 3600 ||
      fn.DurableConfig.RetentionPeriodInDays !== 30
    )
      throw new Error('Missing bounded durable configuration');
  }
  if (Object.keys(template.findResources('AWS::StepFunctions::StateMachine')).length)
    throw new Error('Unexpected state machine');
}

describe.each(['ebs', 'msk'] as const)('%s versioned workflows', (mode) => {
  it('pins every handler behind a retained version and live alias', () => {
    const props = prepared(mode, 'empty');
    const { automation, outputs } = createCollectorStacks(
      new App({ autoSynth: false }),
      'Example',
      props,
    );
    const template = Template.fromStack(automation);
    const workflows = Object.keys(outputs.workflowAliases);
    checkDurability(template, workflows);
    const functions = Object.values(template.findResources('AWS::Lambda::Function')) as Lambda[];
    template.resourceCountIs('AWS::Lambda::Alias', functions.length);
    template.resourceCountIs('AWS::Lambda::Version', functions.length);
    template.allResources('AWS::Lambda::Version', {
      DeletionPolicy: 'Retain',
      UpdateReplacePolicy: 'Retain',
    });
    template.allResourcesProperties('AWS::Lambda::Alias', {
      Name: 'live',
      FunctionVersion: Match.anyValue(),
    });
    const functionNames = functions.map((item) =>
      item.Properties.FunctionName.replace('otel-example-', ''),
    );
    const expected = [
      ...workflows,
      'approveRelease',
      'registerRelease',
      'dispatchDeployment',
      'hook',
      'retention-watchdog',
      'reconciler',
      'configureInventory',
      ...(mode === 'ebs'
        ? ['readJournal', 'verifyMarkers']
        : ['observeKafka', 'initializeOffsets', 'dispositions']),
    ];
    expect(functionNames.sort()).toEqual(expected.sort());
    for (const fn of functions) {
      const { Handler, FunctionName, Runtime, Environment } = fn.Properties;
      expect(Handler).toBe(FunctionName.slice('otel-example-'.length) + '.handler');
      expect(Runtime).toBe('nodejs24.x');
      expect(Environment.Variables).toMatchObject({ DEPLOYMENT_ID: 'example', MODE: mode });
      expect(JSON.stringify(Environment.Variables)).not.toContain('r0041');
      // Exercise the quota in each example. Deployment preflight must also check resolved values.
      expect(Buffer.byteLength(JSON.stringify(Environment.Variables))).toBeLessThan(4096);
    }
    const registry = functions.find(
      (row) => row.Properties.Handler === 'configureInventory.handler',
    )!.Properties.Environment.Variables;
    expect(registry).toMatchObject({
      VOLUME_KEY_ARN: expect.anything(),
      INGRESS_PROFILE_ARN: expect.anything(),
      INGRESS_GROUP_ID: expect.anything(),
      SECONDARY_PROFILE_ARN: expect.anything(),
      SECONDARY_GROUP_ID: expect.anything(),
      APP_SUBNETS: expect.anything(),
    });
    expect(JSON.parse(String(registry.FLEET_PLAN))).toMatchObject({
      ingress: { instanceType: props.host.instanceType, acceptedTemplate: null },
      ...(props.egress
        ? { egress: { instanceType: props.egress.instanceType, acceptedTemplate: null } }
        : {}),
    });
    expect(registry.INGRESS_PROFILE_ARN).not.toEqual(registry.SECONDARY_PROFILE_ARN);
    expect(registry.INGRESS_GROUP_ID).not.toEqual(registry.SECONDARY_GROUP_ID);
    if (mode === 'ebs') {
      const recovery = functions.find(
        (row) => row.Properties.Handler === 'recoverWalVolume.handler',
      )!;
      expect(recovery.Properties.Environment.Variables).toMatchObject({
        RECOVERY_GROUP_ID: expect.anything(),
        RECOVERY_PROFILE_ARN: expect.anything(),
        ARTIFACT_KEY_ARN: expect.anything(),
        SNAPSHOT_RETENTION_DAYS: String(props.artifactRetentionDays),
      });
    }
    template.resourceCountIs('AWS::SSM::Document', 8);
    for (const doc of Object.values(documents('example'))) {
      template.hasResourceProperties('AWS::SSM::Document', {
        Name: doc.name,
        DocumentType: 'Command',
        DocumentFormat: 'JSON',
        Content: doc.content,
      });
    }
    const invalid = structuredClone(template.toJSON()) as { Resources: Record<string, Lambda> };
    const target = Object.values(invalid.Resources).find((row) => row.Properties?.DurableConfig);
    delete target!.Properties.DurableConfig;
    expect(() => checkDurability(Template.fromJSON(invalid), workflows)).toThrow(/durable/);
  });
});

it('restricts the private disposition method and separates broker observation from initialization', () => {
  const { automation } = createCollectorStacks(
    new App({ autoSynth: false }),
    'Example',
    prepared('msk', 'empty', 'import'),
  );
  const template = Template.fromStack(automation);
  template.hasResourceProperties('AWS::ApiGateway::RestApi', {
    EndpointConfiguration: { Types: ['PRIVATE'], VpcEndpointIds: ['vpce-0123456789abcdef0'] },
    Policy: {
      Statement: Match.arrayWith([
        Match.objectLike({
          Effect: 'Allow',
          Action: 'execute-api:Invoke',
          Condition: { StringEquals: { 'aws:SourceVpce': 'vpce-0123456789abcdef0' } },
        }),
      ]),
    },
  });
  template.resourceCountIs('AWS::ApiGateway::Method', 1);
  template.hasResourceProperties('AWS::ApiGateway::Method', {
    HttpMethod: 'POST',
    AuthorizationType: 'AWS_IAM',
    Integration: { Type: 'AWS_PROXY', IntegrationHttpMethod: 'POST' },
  });
  for (const handler of ['observeKafka', 'initializeOffsets']) {
    template.hasResourceProperties('AWS::Lambda::Function', {
      FunctionName: 'otel-example-' + handler,
      VpcConfig: {
        SubnetIds: [Match.anyValue(), Match.anyValue(), Match.anyValue()],
        SecurityGroupIds: [Match.anyValue()],
      },
      Environment: { Variables: { BROKER_SEEDS: Match.stringLikeRegexp('broker-one') } },
    });
  }
  expect(JSON.stringify(template.toJSON())).not.toContain('MARKER_SECRET');
});

it('isolates read-only journal and marker verification from public invocation', () => {
  const { automation } = createCollectorStacks(
    new App({ autoSynth: false }),
    'Example',
    prepared('ebs', 'empty'),
  );
  const template = Template.fromStack(automation);
  template.resourceCountIs('AWS::ApiGateway::RestApi', 0);
  // Keep replay launch outside the aggregate inline role quota, while binding the policy to one role.
  template.hasResourceProperties('AWS::IAM::ManagedPolicy', {
    Roles: [
      Match.objectLike({ 'Fn::ImportValue': Match.stringLikeRegexp('recoverWalVolumeRole') }),
    ],
    PolicyDocument: {
      Statement: Match.arrayWith([
        Match.objectLike({
          Action: 'ec2:RunInstances',
          Effect: 'Allow',
          Condition: { ArnEquals: { 'ec2:LaunchTemplate': Match.anyValue() } },
        }),
      ]),
    },
  });
  for (const handler of ['verifyMarkers', 'readJournal'])
    template.hasResourceProperties('AWS::Lambda::Function', {
      FunctionName: 'otel-example-' + handler,
      VpcConfig: {
        SubnetIds: [Match.anyValue(), Match.anyValue(), Match.anyValue()],
        SecurityGroupIds: [Match.anyValue()],
      },
    });
  template.hasResourceProperties('AWS::Lambda::Function', {
    FunctionName: 'otel-example-verifyMarkers',
    Environment: {
      Variables: { CLICKHOUSE_PORT: '8443', CLICKHOUSE_HOST: 'clickhouse.example.invalid' },
    },
  });
  expect(JSON.stringify(template.toJSON())).not.toContain('BROKER_SEEDS');
});

it('passes the immutable opt-in reference only to commissioning', () => {
  const props = prepared('ebs', 'empty');
  props.qualification = {
    key: 'approvals/qualification/non-deployable-fixture.json',
    versionId: 'fixture',
    sha256: '1'.repeat(64),
  };
  const { automation } = createCollectorStacks(new App({ autoSynth: false }), 'Example', props);
  const functions = Object.values(
    Template.fromStack(automation).findResources('AWS::Lambda::Function'),
  ) as Lambda[];
  for (const fn of functions)
    expect(fn.Properties.Environment.Variables.QUALIFICATION_REF).toBe(
      fn.Properties.Handler === 'configureInventory.handler'
        ? JSON.stringify(props.qualification)
        : undefined,
    );
});

it('rejects a release approval outside the qualification authority', () => {
  const props = prepared('ebs', 'empty');
  props.qualification = {
    key: 'approvals/regular-release.json',
    versionId: 'fixture',
    sha256: '1'.repeat(64),
  };
  expect(() => createCollectorStacks(new App({ autoSynth: false }), 'Example', props)).toThrow(
    /qualification/,
  );
});

it('keeps mutable candidate versions local across two successive EBS syntheses', () => {
  function render(generation: number) {
    const props = prepared('ebs', 'serving', 'import');
    props.host.templateGeneration = generation;
    const { automation, collector } = createCollectorStacks(
      new App({ autoSynth: false }),
      'Example',
      props,
    );
    const c = Template.fromStack(collector);
    const published = Object.entries(c.findOutputs('*')).filter(
      ([, value]) => 'Export' in (value as object),
    );
    expect(JSON.stringify(published)).not.toContain('LatestVersionNumber');
    const code = Object.values(
      Template.fromStack(automation).findResources('AWS::Lambda::Function'),
    ) as Lambda[];
    const inventory = code.find((f) => f.Properties.Handler === 'configureInventory.handler')!
      .Properties.Environment.Variables;
    expect(inventory.RECOVERY_TEMPLATE_ID).toHaveProperty('Fn::ImportValue');
    expect(JSON.parse(String(inventory.FLEET_PLAN))).toMatchObject({
      ingress: {
        instanceType: props.host.instanceType,
        acceptedTemplate: props.host.acceptedTemplate,
      },
    });
    expect(inventory.BOOTSTRAP_DIGESTS).toContain('"replay"');
    expect(JSON.stringify(code)).not.toContain('RECOVERY_TEMPLATE_VERSION');
    return { published, templates: c.findResources('AWS::EC2::LaunchTemplate') };
  }
  const first = render(12),
    next = render(13);
  expect(first.templates).not.toEqual(next.templates);
  expect(first.published.length).toBeGreaterThan(0);
  expect(first.published).toEqual(next.published);
});
