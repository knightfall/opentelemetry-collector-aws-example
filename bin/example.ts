import { App, CfnResource, Validations } from 'aws-cdk-lib';
import { createCollectorStacks, registerCompliance } from '../lib/index.js';
import { examplePlan } from './fixtures.js';

const app = new App({ autoSynth: false });
const { environment, preview } = examplePlan(app);
registerCompliance(app);
const { outputs: _outputs, ...stacks } = createCollectorStacks(app, 'Example', environment);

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
process.stderr.write('Synthetic release preview ' + JSON.stringify(preview) + '\n');
