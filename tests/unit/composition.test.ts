import { readFileSync } from 'node:fs';
import { App, Stack, Stage } from 'aws-cdk-lib';
import { describe, expect, it } from 'vitest';
import { syntheticEnvironment } from '../infrastructure/synthetic.js';
import { createCollectorStacks, type Environment } from '../../lib/index.js';

const dependencies = {
  Networking: [],
  Storage: ['Networking'],
  Permissions: ['Storage'],
  Collector: ['Networking', 'Permissions', 'Storage'],
  Monitoring: ['Collector', 'Networking'],
  Automation: ['Collector', 'Monitoring', 'Networking', 'Permissions', 'Storage'],
};

const { context } = JSON.parse(readFileSync('cdk.json', 'utf8')) as {
  context: Record<string, string | boolean>;
};

it('fails example synthesis when a deployment boundary contains no resources', () => {
  const app = new App({ autoSynth: false, analyticsReporting: false, context });
  new Stack(app, 'DeliberatelyEmpty');
  expect(() => app.synth()).toThrow(/CloudFormation-Validate::F0001/);
});

function synthesize(props: Environment) {
  const app = new App({ autoSynth: false, analyticsReporting: false, context });
  const { outputs, ...stacks } = createCollectorStacks(app, 'Example', props);
  const assembly = app.synth();
  expect(assembly.manifest.missing ?? []).toEqual([]);
  expect(assembly.stacks).toHaveLength(6);
  expect(new Set(assembly.stacks.map((stack) => stack.templateFile)).size).toBe(6);
  for (const [name, needs] of Object.entries(dependencies)) {
    const stack = app.node.findChild('Example' + name);
    expect(Object.values(stacks)).toContain(stack);
    const artifact = assembly.getStackByName('Example' + name);
    expect(Object.keys(artifact.template.Resources ?? {}).length).toBeGreaterThan(0);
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
  return {
    outputs,
    templates: assembly.stacks.map((stack) => [stack.stackName, stack.template]),
  };
}

describe.each(['ebs', 'msk'] as const)('%s foundations', (durability) => {
  it.each(['create', 'import'] as const)(
    'synthesizes the same six boundaries twice with %s networking',
    (kind) => {
      const props = syntheticEnvironment(durability, kind);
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
  const first = createCollectorStacks(stage, 'First', syntheticEnvironment());
  const second = createCollectorStacks(stage, 'Second', {
    ...syntheticEnvironment(),
    deploymentId: 'other',
  });
  expect(first.networking).not.toBe(second.networking);
  expect(second.outputs.revisionParameter).toBe('/otel/other/active');
  expect(new Set(stage.synth().stacks.map((stack) => stack.stackName)).size).toBe(12);
});
