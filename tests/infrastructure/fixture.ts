import { createHash } from 'node:crypto';
import { syntheticEnvironment } from './synthetic.js';
import type { Environment, Fleet } from '../../lib/types.js';

export function prepared(
  mode: 'ebs' | 'msk',
  phase: 'empty' | 'serving',
  network: 'create' | 'import' = 'create',
) {
  const props = syntheticEnvironment(mode, network);
  props.phase = phase;
  props.release = {
    revision: 'r0041',
    manifestKey: 'releases/r0041/manifest.json',
    versionId: 'fixture-version-a',
    sha256: 'a'.repeat(64),
  };
  props.bootstrap = {
    key: 'bootstrap/runtime.tar.gz',
    versionId: 'fixture-bootstrap-v1',
    sha256: 'b'.repeat(64),
  };
  if (props.egress) {
    const seeds = {
      clusterArn:
        'arn:aws:kafka:ap-southeast-2:111122223333:cluster/otel-example/00000000-1111-2222-3333-444444444444-1',
      region: props.env.region,
      hosts: ['broker-one.example.invalid:9098', 'broker-two.example.invalid:9098'],
      observedAt: new Date().toISOString(),
    };
    props.brokerSeeds = {
      ...seeds,
      sha256: createHash('sha256').update(JSON.stringify(seeds)).digest('hex'),
    };
  }
  if (phase === 'serving') {
    props.host.acceptedTemplate = { id: 'lt-00000000000000001', version: 11 };
    if (props.egress) props.egress.acceptedTemplate = { id: 'lt-00000000000000002', version: 9 };
  }
  return props;
}

export function inventory(props: Environment) {
  const observed = (fleet: Fleet) => ({
    template: fleet.acceptedTemplate,
    templateGeneration: fleet.templateGeneration,
    min: fleet.min,
    desired: fleet.desired,
    max: fleet.max,
  });
  return {
    deploymentId: props.deploymentId,
    env: props.env,
    active: props.release,
    initialized: props.phase === 'serving',
    ingress: observed(props.host),
    ...(props.egress ? { egress: observed(props.egress) } : {}),
  };
}
