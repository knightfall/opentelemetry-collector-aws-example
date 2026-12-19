import { App, CfnResource, Validations } from 'aws-cdk-lib';
import { createCollectorStacks } from '../lib/index.js';
import { exampleEnvironment } from './fixtures.js';

const app = new App({ autoSynth: false });
const durability: unknown = app.node.tryGetContext('durability') ?? 'ebs';
if (durability !== 'ebs' && durability !== 'msk') {
  throw new Error('Expected -c durability=ebs or -c durability=msk');
}

const { outputs: _outputs, ...stacks } = createCollectorStacks(
  app,
  'Example',
  exampleEnvironment(durability),
);

// T01 deliberately has no resources. Keep all other rules active and remove the exception
// from each example stack automatically as soon as its first resource is added.
for (const stack of Object.values(stacks)) {
  if (!stack.node.findAll().some((child) => CfnResource.isCfnResource(child))) {
    Validations.of(stack).acknowledge({
      id: 'CloudFormation-Validate::F0001',
      reason: 'T01 exercises an empty stack boundary for offline synthesis only.',
    });
  }
}
app.synth();
