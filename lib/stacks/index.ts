import { monitoringResources } from './monitoring.js';
import { automationResources } from './automation.js';
import { collectorResources } from './collector.js';
import { permissionsResources } from './permissions.js';
import { storageResources } from './storage.js';
import { Stack, Tags } from 'aws-cdk-lib';
import type { Construct } from 'constructs';
import type { CollectorStacks, Environment } from '../types.js';
import { networkingResources, NetworkingStack } from './networking.js';
import { operationalOutputs } from './outputs.js';

/** Add the six deployment boundaries to the caller's App or Stage. The caller owns synthesis. */
export function createCollectorStacks(
  scope: Construct,
  id: string,
  props: Environment,
): CollectorStacks {
  const { env } = props;
  const outputs = operationalOutputs(props);
  const networking = new NetworkingStack(scope, id + 'Networking', {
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

  // Tag every owned, taggable resource for scoped inventory. The external VPC remains untouched.
  for (const stack of [networking, storage, permissions, collector, monitoring, automation])
    Tags.of(stack).add('DeploymentId', props.deploymentId);

  // Preserve deployment order even when a caller supplies resolved network identifiers.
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

  const network = networkingResources(networking, props);
  const store = storageResources(storage, props, network);
  const access = permissionsResources(permissions, props, store);
  const fleets = collectorResources(collector, props, { network, store, access });
  monitoringResources(monitoring, props, network, fleets, outputs.dashboardName);
  automationResources(automation, props, { network, store, access, fleets });
  return { networking, storage, permissions, collector, monitoring, automation, outputs };
}
