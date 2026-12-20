import { App } from 'aws-cdk-lib';
import { Match, Template } from 'aws-cdk-lib/assertions';
import { describe, expect, it } from 'vitest';
import { syntheticEnvironment, exampleInventory } from './synthetic.js';
import { verifyNetworkInventory } from '../../lib/constructs/network.js';
import { createCollectorStacks } from '../../lib/stacks/index.js';
import type { Environment } from '../../lib/types.js';

function template(props: Environment) {
  const { networking } = createCollectorStacks(new App({ autoSynth: false }), 'Example', props);
  return Template.fromStack(networking);
}

describe.each(['ebs', 'msk'] as const)('%s three-zone network', (mode) => {
  it('creates private subnets, regional gateway routes and guarded interfaces', () => {
    const network = template(syntheticEnvironment(mode));
    network.resourceCountIs('AWS::EC2::VPC', 1);
    network.resourceCountIs('AWS::EC2::NatGateway', 0);
    network.resourceCountIs('AWS::EC2::Subnet', mode === 'ebs' ? 3 : 6);
    for (const service of ['dynamodb', 's3']) {
      network.hasResourceProperties('AWS::EC2::VPCEndpoint', {
        VpcEndpointType: 'Gateway',
        ServiceName: 'com.amazonaws.ap-southeast-2.' + service,
        RouteTableIds: Array.from({ length: 3 }, (_, i) => ({
          Ref: Match.stringLikeRegexp('^VpcAppSubnet' + (i + 1) + 'RouteTable'),
        })),
      });
    }
    for (const service of [
      'ssm',
      'ssmmessages',
      'secretsmanager',
      'kms',
      'monitoring',
      'ec2',
      'logs',
      'execute-api',
      ...(mode === 'msk' ? ['sts'] : []),
    ]) {
      network.hasResourceProperties('AWS::EC2::VPCEndpoint', {
        VpcEndpointType: 'Interface',
        ServiceName: 'com.amazonaws.ap-southeast-2.' + service,
        PrivateDnsEnabled: true,
      });
    }
    const body = JSON.stringify(network.toJSON());
    expect(body).not.toContain('0.0.0.0/0');
    expect(body).not.toContain('"FromPort":22,');
    expect(body.includes('journal/intervals')).toBe(mode === 'ebs');
    expect(body.includes('/POST/dispositions')).toBe(mode === 'msk');
  });

  it('leaves caller routes and endpoints untouched', () => {
    const network = template(syntheticEnvironment(mode, 'import'));
    for (const type of ['VPC', 'Subnet', 'NatGateway', 'Route', 'RouteTable', 'VPCEndpoint']) {
      network.resourceCountIs('AWS::EC2::' + type, 0);
    }
  });

  it('rejects a missing DynamoDB route or unavailable private DNS', () => {
    const props = syntheticEnvironment(mode, 'import');
    const inventory = exampleInventory(props);
    inventory.gateways.dynamodb.routeTables.pop();
    expect(() => verifyNetworkInventory(props, inventory)).toThrow(/dynamodb/);
    const second = exampleInventory(props);
    second.interfaces['execute-api']!.privateDns = false;
    expect(() => verifyNetworkInventory(props, second)).toThrow(/execute-api/);
    const third = exampleInventory(props);
    third.gateways.s3.policyAllows = false;
    expect(() => verifyNetworkInventory(props, third)).toThrow(/s3/);
  });

  it('rejects duplicate AZs, alien subnets and insufficient address space', () => {
    const props = syntheticEnvironment(mode, 'import');
    if (props.network.kind !== 'import') throw new Error('fixture');
    const inventory = exampleInventory(props);
    inventory.subnets[0]!.vpcId = 'vpc-00001111';
    expect(() => verifyNetworkInventory(props, inventory)).toThrow(/NETWORK_AZ_MISMATCH/);
    const exhausted = exampleInventory(props);
    exhausted.subnets[1]!.availableAddresses = 0;
    expect(() => verifyNetworkInventory(props, exhausted)).toThrow(/address/);
    props.network.app = [props.network.app[0], props.network.app[0], props.network.app[2]];
    expect(() => template(props)).toThrow(/NETWORK_AZ_MISMATCH/);
  });

  it('refuses unrestricted egress and only provisions NAT on demand', () => {
    const props = syntheticEnvironment(mode);
    props.routes = props.routes.map((route) => ({ ...route, path: 'filtered-egress' as const }));
    expect(() => template(props)).toThrow(/egress/);
    props.network = { kind: 'create', cidr: '10.70.0.0/16', nat: 'per-az' };
    const network = template(props);
    network.resourceCountIs('AWS::EC2::NatGateway', 3);
    props.routes[0]!.allowedCidrs = ['0.0.0.0/0'];
    expect(() => template(props)).toThrow(/allowlist/);
  });
});

it('requires the supplied journal endpoint to match inventory', () => {
  const env = syntheticEnvironment('ebs', 'import');
  if (!env.evidence) throw new Error('fixture');
  env.evidence.endpointId = 'vpce-00000000000000001';
  expect(() => template(env)).toThrow(/journal/);
});
