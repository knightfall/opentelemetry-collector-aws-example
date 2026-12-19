import { App, Stack, Stage, aws_ec2 as ec2 } from 'aws-cdk-lib';
import { describe, expect, it } from 'vitest';
import { exampleEnvironment } from '../../bin/fixtures.js';
import { createCollectorStacks, type Environment } from '../../lib/index.js';

const dependencies = {
  Networking: [],
  Storage: ['Networking'],
  Permissions: ['Storage'],
  Collector: ['Networking', 'Permissions', 'Storage'],
  Monitoring: ['Collector'],
  Automation: ['Collector', 'Monitoring', 'Networking', 'Permissions', 'Storage'],
};

function suppliedVpc(env: Environment['env']): Extract<Environment['network'], { kind: 'import' }> {
  // Model a caller-owned VPC without adding its stack to the assembly under test.
  const owner = new Stack(new App({ autoSynth: false }), 'Owner', { env });
  const vpc = ec2.Vpc.fromVpcAttributes(owner, 'Vpc', {
    vpcId: 'vpc-0123456789abcdef0',
    availabilityZones: ['ap-southeast-2a', 'ap-southeast-2b', 'ap-southeast-2c'],
  });
  const subnet = (zone: string, id: number) =>
    ec2.Subnet.fromSubnetAttributes(owner, 'Subnet' + id, {
      availabilityZone: env.region + zone,
      subnetId: 'subnet-' + String(id).padStart(17, '0'),
      routeTableId: 'rtb-' + String(id).padStart(17, '0'),
    });
  return {
    kind: 'import',
    vpc,
    app: [subnet('a', 1), subnet('b', 2), subnet('c', 3)],
    broker: [subnet('a', 4), subnet('b', 5), subnet('c', 6)],
  };
}

function synthesize(props: Environment) {
  const app = new App({ autoSynth: false, analyticsReporting: false });
  const { outputs, ...stacks } = createCollectorStacks(app, 'Example', props);
  const assembly = app.synth();
  expect(assembly.manifest.missing ?? []).toEqual([]);
  expect(assembly.stacks).toHaveLength(6);
  expect(new Set(assembly.stacks.map((stack) => stack.templateFile)).size).toBe(6);
  for (const [name, needs] of Object.entries(dependencies)) {
    const stack = app.node.findChild('Example' + name);
    expect(Object.values(stacks)).toContain(stack);
    const artifact = assembly.getStackByName('Example' + name);
    expect(artifact.template.Resources ?? {}).toEqual({});
    expect(
      artifact.dependencies
        .filter((dep) => dep.id.startsWith('Example') && !dep.id.endsWith('.assets'))
        .map((dep) => dep.id)
        .sort(),
    ).toEqual(needs.map((dep) => 'Example' + dep));
  }
  for (const stack of Object.values(stacks)) {
    expect(stack.account).toBe(props.env.account);
    expect(stack.region).toBe(props.env.region);
  }
  return { outputs, templates: assembly.stacks.map((stack) => [stack.stackName, stack.template]) };
}

describe.each(['ebs', 'msk'] as const)('%s foundations', (durability) => {
  it.each(['create', 'import'])(
    'synthesizes the same six boundaries twice with %s networking',
    (kind) => {
      const props = exampleEnvironment(durability);
      if (kind === 'import') props.network = suppliedVpc(props.env);
      const first = synthesize(props);
      expect(synthesize(props).templates).toEqual(first.templates);
      expect(first.outputs).toMatchObject({
        deploymentId: 'example',
        fqdn: props.listener.fqdn,
        grpcPort: 4317,
        httpPort: 4318,
        revisionParameter: '/otel/example/active',
        trustBundleRef: props.listener.trustBundleRef,
      });
      const {
        deploymentAliasArn,
        registrationAliasArn,
        workflowAliases,
        dashboardName,
        dashboardUrl,
      } = first.outputs;
      const prefix = 'arn:aws:lambda:ap-southeast-2:111122223333:function:otel-example-';
      expect(deploymentAliasArn).toBe(prefix + 'dispatchDeployment:live');
      expect(registrationAliasArn).toBe(prefix + 'registerRelease:live');
      const workflows = [
        'deployConfiguration',
        'refreshCollectors',
        'updateCollectors',
        'drainCollector',
      ];
      if (durability === 'ebs') workflows.push('expandWalVolume', 'recoverWalVolume');
      expect(workflowAliases).toEqual(
        Object.fromEntries(workflows.map((name) => [name, prefix + name + ':live'])),
      );
      expect(dashboardUrl).toContain(dashboardName);
      expect(JSON.stringify(first.outputs)).not.toContain('secretsmanager');
    },
  );
});

it('composes multiple deployments in a caller-owned Stage without synthesizing it early', () => {
  const stage = new Stage(new App({ autoSynth: false }), 'Existing');
  const first = createCollectorStacks(stage, 'First', exampleEnvironment());
  const second = createCollectorStacks(stage, 'Second', {
    ...exampleEnvironment(),
    deploymentId: 'other',
  });
  expect(first.networking).not.toBe(second.networking);
  expect(second.outputs.revisionParameter).toBe('/otel/other/active');
  expect(new Set(stage.synth().stacks.map((stack) => stack.stackName)).size).toBe(12);
});
