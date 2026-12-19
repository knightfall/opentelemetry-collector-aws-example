import { Stack } from 'aws-cdk-lib';
import type { Construct } from 'constructs';
import type { CollectorStacks, Environment } from '../types.js';
import { operationalOutputs } from './outputs.js';

/** Add the six deployment boundaries to the caller's App or Stage. The caller owns synthesis. */
export function createCollectorStacks(
  scope: Construct,
  id: string,
  props: Environment,
): CollectorStacks {
  const { env } = props;
  const outputs = operationalOutputs(props);
  const networking = new Stack(scope, id + 'Networking', {
    description: 'OpenTelemetry Collector - Networking',
    env,
  });
  const storage = new Stack(scope, id + 'Storage', {
    description: 'OpenTelemetry Collector - Storage',
    env,
    terminationProtection: true,
  });
  const permissions = new Stack(scope, id + 'Permissions', {
    description: 'OpenTelemetry Collector - Permissions',
    env,
  });
  const collector = new Stack(scope, id + 'Collector', {
    description: 'OpenTelemetry Collector - Collector',
    env,
  });
  const monitoring = new Stack(scope, id + 'Monitoring', {
    description: 'OpenTelemetry Collector - Monitoring',
    env,
  });
  const automation = new Stack(scope, id + 'Automation', {
    description: 'OpenTelemetry Collector - Automation',
    env,
  });

  // Keep deployment order explicit even while the stacks have no cross-stack references.
  storage.addStackDependency(networking);
  permissions.addStackDependency(storage);
  collector.addStackDependency(networking);
  collector.addStackDependency(storage);
  collector.addStackDependency(permissions);
  monitoring.addStackDependency(collector);
  automation.addStackDependency(networking);
  automation.addStackDependency(storage);
  automation.addStackDependency(permissions);
  automation.addStackDependency(collector);
  automation.addStackDependency(monitoring);

  return { networking, storage, permissions, collector, monitoring, automation, outputs };
}
