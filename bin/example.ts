import { App } from 'aws-cdk-lib';
import { createCollectorStacks, registerCompliance } from '../lib/index.js';
import { examplePlan } from './fixtures.js';

const app = new App({ autoSynth: false });
const { environment, preview } = examplePlan(app);
registerCompliance(app);
createCollectorStacks(app, 'Example', environment);
app.synth();
process.stderr.write('Synthetic release preview ' + JSON.stringify(preview) + '\n');
