import type { Stack } from 'aws-cdk-lib';
import { fleetResources, launchTemplate, type FleetBindings } from '../constructs/fleet.js';
import type { Environment } from '../types.js';

export function collectorResources(scope: Stack, props: Environment, bindings: FleetBindings) {
  if (
    (props.phase === 'foundations') !== (props.release === null) ||
    (props.phase !== 'foundations' && !props.bootstrap)
  ) {
    throw new Error('Expected an immutable bootstrap and release for empty or serving phases');
  }
  const ingress = fleetResources(scope, props, bindings, 'ingress', props.host);
  const egress = props.egress
    ? fleetResources(scope, props, bindings, 'egress', props.egress)
    : undefined;
  const recovery = props.egress
    ? undefined
    : launchTemplate(scope, props, bindings, 'replay', props.host);
  return { ingress, egress, recovery };
}

export type Collector = ReturnType<typeof collectorResources>;
