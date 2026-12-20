import {
  interfaceServices,
  verifyNetworkInventory,
  type NetworkInventory,
} from '../lib/constructs/network.js';
import { App, Stack, aws_ec2 as ec2 } from 'aws-cdk-lib';
import type { Environment, ThreeSubnets, Settings } from '../lib/index.js';
import { readFileSync } from 'node:fs';
import type { IConstruct } from 'constructs';
import { ebsEvidence, mskEvidence } from '../examples/capacity.js';
import { calculateCapacity } from '../lib/configuration/capacity.js';
import { releasePreview, resolveCdkConfig } from '../lib/configuration/context.js';
import { projectEnvironment } from '../lib/configuration/project.js';
import { overrideKeys, resolveConfig } from '../lib/configuration/resolve.js';

/** Synthetic inputs only. Pre-authorized destinations survive every eligibility change. */
function fixture(mode: 'ebs' | 'msk', network: 'create' | 'import', scope?: IConstruct) {
  const yaml = readFileSync('examples/' + mode + '.yaml', 'utf8');
  const settings = scope ? resolveCdkConfig(scope, yaml) : resolveConfig(yaml);
  if (settings.durability !== mode || settings.network.kind !== 'create')
    throw new Error('Unexpected synthetic settings');
  const supplied = network === 'import' ? suppliedVpc(settings.env) : undefined;
  if (supplied) {
    const subnet = ({ subnetId, availabilityZone }: ec2.ISubnet) => ({
      subnetId,
      availabilityZone,
    });
    const select = ([a, b, c]: ThreeSubnets): Extract<
      Settings['network'],
      { kind: 'import' }
    >['app'] => [subnet(a), subnet(b), subnet(c)];
    settings.network = {
      kind: 'import',
      vpcId: supplied.vpc.vpcId,
      app: select(supplied.app),
      ...(supplied.broker && { broker: select(supplied.broker) }),
    };
    if (settings.durability === 'ebs') settings.evidence.endpointId = 'vpce-0123456789abcdef0';
  }
  const plan = calculateCapacity(settings, mode === 'ebs' ? ebsEvidence : mskEvidence);
  const host = { amiId: 'ami-00000000000000000', templateGeneration: 1, acceptedTemplate: null };
  const environment = projectEnvironment(settings, plan, {
    host,
    ...(mode === 'msk' && { egress: host }),
    ...(supplied && { network: supplied }),
    phase: 'foundations',
    release: null,
    rollbackRevision: null,
  });
  if (environment.network.kind === 'import')
    verifyNetworkInventory(environment, exampleInventory(environment));
  return { environment, preview: releasePreview(settings) };
}

/** The standalone example owns its unqualified context keys. Embedded callers use resolveCdkConfig. */
export function examplePlan(scope: IConstruct) {
  const keys = new Set<string>([...overrideKeys, 'network', 'durability']);
  if (
    Object.keys(scope.node.getAllContext()).some(
      (key) => !keys.has(key) && !key.includes(':') && !key.startsWith('@'),
    )
  )
    throw new Error('Unknown example context key');
  const network: unknown = scope.node.tryGetContext('network');
  const mode: unknown = scope.node.tryGetContext('durability');
  if (network !== undefined && network !== 'create' && network !== 'import')
    throw new Error('Expected -c network=create or -c network=import');
  if (mode !== undefined && mode !== 'ebs' && mode !== 'msk')
    throw new Error('Expected -c durability=ebs or -c durability=msk');
  return fixture(mode ?? 'ebs', network ?? 'create', scope);
}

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

export function exampleEnvironment(
  mode: 'ebs' | 'msk' = 'ebs',
  network: 'create' | 'import' = 'create',
) {
  return fixture(mode, network).environment;
}

export function exampleInventory(props: Environment): NetworkInventory {
  const net = props.network;
  if (net.kind !== 'import') throw new Error('Expected an imported fixture');
  const tables = net.app.map((subnet) => subnet.routeTable.routeTableId);
  return {
    subnets: [...net.app, ...(net.broker ?? [])].map((subnet) => ({
      id: subnet.subnetId,
      vpcId: net.vpc.vpcId,
      zone: subnet.availabilityZone,
      routeTable: subnet.routeTable.routeTableId,
      availableAddresses: 100,
      private: true,
    })),
    gateways: {
      s3: { prefixListId: 'pl-00000001', routeTables: [...tables], policyAllows: true },
      dynamodb: { prefixListId: 'pl-00000002', routeTables: [...tables], policyAllows: true },
    },
    interfaces: Object.fromEntries(
      interfaceServices(props).map((service, index) => [
        service,
        {
          id:
            service === 'execute-api'
              ? 'vpce-0123456789abcdef0'
              : 'vpce-' + String(index).padStart(17, '0'),
          groupId: 'sg-' + String(index).padStart(17, '0'),
          privateDns: true,
          vpcId: net.vpc.vpcId,
          reachableFrom: net.app.map((subnet) => subnet.subnetId),
          policyAllows: true,
        },
      ]),
    ),
    filteredEgress: false,
    reachableDestinations: props.routes.map((r) => r.destinationId),
  };
}
