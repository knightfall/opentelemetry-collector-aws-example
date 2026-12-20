import { CfnParameter, aws_ec2 as ec2, type Stack } from 'aws-cdk-lib';
import { z } from 'zod';
import type { Environment, Network } from '../types.js';

type Gateway = { prefixListId: string; routeTables: string[]; policyAllows: boolean };
type Endpoint = {
  id: string;
  groupId: string;
  vpcId: string;
  privateDns: boolean;
  reachableFrom: string[];
  policyAllows: boolean;
};

/** Sanitized, preflighted network evidence from the VPC owner. No lookups or route changes at synth. */
export type NetworkInventory = {
  subnets: {
    id: string;
    vpcId: string;
    zone: string;
    routeTable: string;
    availableAddresses: number;
    private: boolean;
  }[];
  interfaces: Record<string, Endpoint>;
  gateways: { s3: Gateway; dynamodb: Gateway };
  reachableDestinations: string[];
  filteredEgress: boolean;
};

const verified = new WeakMap<Network, NetworkInventory>();

export function interfaceServices(props: Environment) {
  return [
    'ssm',
    'ssmmessages',
    'ec2',
    'secretsmanager',
    'kms',
    'monitoring',
    'logs',
    'execute-api',
    ...(props.egress ? ['sts'] : []),
  ];
}

function checkImport(props: Environment, inventory: NetworkInventory | undefined) {
  const net = props.network;
  if (net.kind !== 'import') throw new Error('Expected an imported VPC');
  if (props.egress && !net.broker) throw new Error('NETWORK_AZ_MISMATCH broker');
  const apps = net.app;
  const broker = net.broker ?? [];
  const zones = new Set(apps.map((subnet) => subnet.availabilityZone));
  if (
    apps.length !== 3 ||
    zones.size !== 3 ||
    new Set([...apps, ...broker].map((subnet) => subnet.subnetId)).size !==
      apps.length + broker.length ||
    (broker.length &&
      (broker.length !== 3 || new Set(broker.map((s) => s.availabilityZone)).size !== 3)) ||
    [...apps, ...broker].some(
      (s) =>
        !zones.has(s.availabilityZone) ||
        !net.vpc.availabilityZones.includes(s.availabilityZone) ||
        !s.availabilityZone.startsWith(props.env.region),
    )
  )
    throw new Error('NETWORK_AZ_MISMATCH app or broker');
  if (!inventory) throw new Error('Expected verified network inventory');
  for (const subnet of [...apps, ...broker]) {
    const records = inventory.subnets.filter((item) => item.id === subnet.subnetId);
    const row = records[0];
    if (
      records.length !== 1 ||
      !row ||
      row.zone !== subnet.availabilityZone ||
      row.vpcId !== net.vpc.vpcId ||
      !row.private ||
      !row.routeTable ||
      row.routeTable !== subnet.routeTable.routeTableId
    ) {
      throw new Error('NETWORK_AZ_MISMATCH inventory');
    }
    // Allow the ASGs to rebalance into any two surviving AZs, with additional NLB and Lambda ENI headroom.
    const needed = apps.includes(subnet)
      ? 12 + Math.ceil((props.host.max + (props.egress?.max ?? 0)) / 2)
      : props.buffer.durability === 'msk'
        ? 1 + Math.ceil(props.buffer.brokers / 3)
        : 1;
    if (!Number.isInteger(row.availableAddresses) || row.availableAddresses < needed)
      throw new Error('Insufficient private addresses');
  }
  for (const service of ['s3', 'dynamodb'] as const) {
    const gateway = inventory.gateways[service];
    if (
      !gateway?.policyAllows ||
      !/^pl-[a-f0-9]{8,17}$/.test(gateway.prefixListId) ||
      apps.some((s) => !gateway.routeTables.includes(s.routeTable.routeTableId))
    ) {
      throw new Error('Missing private gateway reachability for ' + service);
    }
  }
  for (const service of interfaceServices(props)) {
    const endpoint = inventory.interfaces[service];
    if (
      !endpoint?.policyAllows ||
      !endpoint.privateDns ||
      endpoint.vpcId !== net.vpc.vpcId ||
      !/^vpce-[a-f0-9]{8,17}$/.test(endpoint.id) ||
      !/^sg-[a-f0-9]{8,17}$/.test(endpoint.groupId) ||
      apps.some((s) => !endpoint.reachableFrom.includes(s.subnetId))
    ) {
      throw new Error('Missing private endpoint reachability for ' + service);
    }
  }
  if (props.evidence && props.evidence.endpointId !== inventory.interfaces['execute-api']?.id)
    throw new Error('EBS journal endpoint mismatch');
  for (const route of props.routes) {
    if (
      !inventory.reachableDestinations.includes(route.destinationId) ||
      (route.path === 'filtered-egress' && !inventory.filteredEgress)
    ) {
      throw new Error('Missing approved destination reachability');
    }
  }
  return inventory;
}

/** Bind verified inventory to the supplied selection. Recheck any changes before use. */
export function verifyNetworkInventory(props: Environment, inventory: NetworkInventory): void {
  verified.delete(props.network);
  verified.set(props.network, structuredClone(checkImport(props, inventory)));
}

export function validateAllowlist(cidrs: readonly string[], groups: readonly string[]) {
  if (
    (!cidrs.length && !groups.length) ||
    cidrs.some((cidr) => !z.cidrv4().safeParse(cidr).success || cidr.endsWith('/0')) ||
    groups.some((group) => !/^sg-(?:[a-f0-9]{8}|[a-f0-9]{17})$/.test(group))
  ) {
    throw new Error('Expected a nonempty, restricted IPv4 or security group allowlist');
  }
}

export function selectNetwork(scope: Stack, props: Environment) {
  const net = props.network;
  validateAllowlist(props.listener.allowedCidrs, props.listener.allowedSecurityGroupIds);
  for (const route of props.routes) {
    validateAllowlist(route.allowedCidrs, route.targetSecurityGroupIds);
    if (route.path === 'filtered-egress' && net.kind === 'create' && net.nat === 'none')
      throw new Error('A filtered egress route requires an approved outbound path');
  }
  if (net.kind === 'import') {
    const inventory = checkImport(props, verified.get(net));
    return { vpc: net.vpc, app: [...net.app], broker: [...(net.broker ?? [])], inventory };
  }
  if (props.evidence && props.evidence.endpointId !== null)
    throw new Error('Owned EBS networking creates its journal endpoint');
  const nat = net.nat === 'per-az';
  const vpc = new ec2.Vpc(scope, 'Vpc', {
    ipAddresses: ec2.IpAddresses.cidr(net.cidr),
    availabilityZones: scope.availabilityZones,
    natGateways: nat ? 3 : 0,
    enableDnsHostnames: true,
    enableDnsSupport: true,
    subnetConfiguration: [
      {
        name: 'App',
        subnetType: nat ? ec2.SubnetType.PRIVATE_WITH_EGRESS : ec2.SubnetType.PRIVATE_ISOLATED,
        cidrMask: 20,
      },
      ...(props.egress
        ? [{ name: 'Broker', subnetType: ec2.SubnetType.PRIVATE_ISOLATED, cidrMask: 24 }]
        : []),
      ...(nat
        ? [
            {
              name: 'Nat',
              subnetType: ec2.SubnetType.PUBLIC,
              cidrMask: 24,
              mapPublicIpOnLaunch: false,
            },
          ]
        : []),
    ],
  });
  return {
    // CDK Vpc exposes an explicit undefined VPN ID where IVpc declares an optional string.
    vpc: vpc as ec2.IVpc,
    app: vpc.selectSubnets({ subnetGroupName: 'App' }).subnets,
    broker: props.egress ? vpc.selectSubnets({ subnetGroupName: 'Broker' }).subnets : [],
    inventory: undefined,
  };
}

export type Selection = ReturnType<typeof selectNetwork>;

export function gatewayPrefix(scope: Stack, selection: Selection, service: 's3' | 'dynamodb') {
  // Gateway endpoints expose no PrefixListId attribute. Bind the reviewed regional ID at deploy.
  return (
    selection.inventory?.gateways[service].prefixListId ??
    new CfnParameter(scope, service + 'PrefixListId', {
      type: 'String',
      allowedPattern: 'pl-([a-f0-9]{8}|[a-f0-9]{17})',
      description: 'Verified regional managed prefix list for ' + service,
    }).valueAsString
  );
}
