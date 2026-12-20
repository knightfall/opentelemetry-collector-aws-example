import { isDeepStrictEqual } from 'node:util';
import {
  DescribeSubnetsCommand,
  DescribeLaunchTemplateVersionsCommand,
  EC2Client,
  type DescribeLaunchTemplateVersionsCommandOutput,
  type ResponseLaunchTemplateData,
} from '@aws-sdk/client-ec2';
import { z } from 'zod';
import { MAX_MSK_GROUP_MEMBERS, MAX_MSK_PARTITIONS } from '../lib/msk-groups.js';
import type { BufferPlan, Environment } from '../lib/types.js';
import type { HostPolicy } from '../scripts/ubuntu/contract.js';
import { strictJson } from '../lib/releases/manifest.js';
import { attachQualification } from './qualification.js';
import { brokerDestinations } from './msk-inventory.js';
import { group, groupName, roles } from './admission.js';
import {
  bounded,
  clock,
  config,
  env,
  ledger,
  sanitized,
  scope,
  type LambdaIdentity,
  type Scope,
} from './aws.js';
import { deployment, hash, operationSchema, requireEvidence, type Role } from './contracts.js';
import { check, put, required, type Store } from './store.js';

export const registration = operationSchema.omit({ operationId: true }).extend({
  expectedDigest: z
    .string()
    .regex(/^[a-f0-9]{64}$/)
    .nullable(),
});
const fleetPlan = z.strictObject({
  min: z.int().min(3),
  desired: z.int().min(3),
  max: z.int().min(4),
  templateGeneration: z.int().positive(),
  amiId: z.string().regex(/^ami-[a-f0-9]{17}$/),
});
type FleetConfig = z.infer<typeof fleetPlan> & {
  templateId: string;
  version: number;
  group: string;
};
export type Inventory = Scope & {
  phase: 'empty' | 'serving';
  fleets: { ingress: FleetConfig; egress?: FleetConfig };
  buffer: BufferPlan;
  policy: Environment['policy'];
  policies: HostPolicy[];
  targetGroups: string[];
  clusterArn?: string;
  mskDestinations?: ReturnType<typeof brokerDestinations>;
  brokerSeeds?: string[];
  replay?: { templateId: string; version: number; generation: number };
};
export type Installed = Inventory & { digest: string; registeredAt: number };
const key = (id: string) => deployment(id, 'INVENTORY');
export async function inventoryOf(db: Store, s: Scope) {
  const { value: inventory } = await required<Installed>(db, key(s.id), 'INVENTORY_MISSING');
  requireEvidence(
    inventory.id === s.id &&
      inventory.account === s.account &&
      inventory.region === s.region &&
      inventory.mode === s.mode &&
      inventory.partition === s.partition,
    'INVENTORY_SCOPE',
  );
  return inventory;
}
export async function publishInventory(
  db: Store,
  inventory: Inventory,
  request: z.infer<typeof registration>,
  now: number,
) {
  const { id } = inventory;
  requireEvidence(id === request.deploymentId, 'DEPLOYMENT_MISMATCH');
  const digest = hash(JSON.stringify(inventory));
  const current = await db.get<Installed>(key(id));
  const receipt = { deploymentId: id, digest };
  if (current.value?.digest === digest) return receipt;
  requireEvidence(
    (current.value?.digest ?? null) === request.expectedDigest &&
      (!current.value ||
        (current.value.mode === inventory.mode &&
          !(current.value.phase === 'serving' && inventory.phase === 'empty'))),
    'INVENTORY_CHANGED',
  );
  if (inventory.mode === 'msk') {
    requireEvidence(
      inventory.mskDestinations &&
        (!current.value ||
          isDeepStrictEqual(current.value.mskDestinations, inventory.mskDestinations)),
      'MSK_DESTINATIONS',
    );
  }
  const [pending, lock] = await Promise.all([
    db.get(deployment(id, 'PENDING')),
    db.get<{ owner?: string }>(deployment(id, 'LOCK#ROLLOUT')),
  ]);
  requireEvidence(!pending.value && !lock.value?.owner, 'ROLLOUT_ACTIVE');
  const policies = await Promise.all(
    inventory.policies.map(async (p) => {
      const row = await db.get(deployment(id, 'HOST_POLICY#' + p.role));
      return put(row, p);
    }),
  );
  await db.write([
    check(pending),
    check(lock),
    put(current, { ...inventory, digest, registeredAt: now }),
    ...policies,
  ]);
  return receipt;
}

function matchesTemplateNetwork(data: ResponseLaunchTemplateData, expected: HostPolicy['network']) {
  const nic = data.NetworkInterfaces?.[0];
  return (
    data.IamInstanceProfile?.Arn === expected.instanceProfileArn &&
    !data.IamInstanceProfile.Name &&
    !data.SecurityGroups?.length &&
    !data.SecurityGroupIds?.length &&
    data.MetadataOptions?.HttpTokens === 'required' &&
    data.MetadataOptions.HttpPutResponseHopLimit === 1 &&
    data.MetadataOptions.HttpEndpoint === 'enabled' &&
    data.MetadataOptions.InstanceMetadataTags === 'disabled' &&
    data.Monitoring?.Enabled === true &&
    data.NetworkInterfaces?.length === 1 &&
    nic?.DeviceIndex === 0 &&
    nic.AssociatePublicIpAddress === false &&
    !nic.NetworkInterfaceId &&
    !nic.SubnetId &&
    !nic.PrivateIpAddress &&
    !nic.Ipv6Addresses?.length &&
    !nic.Ipv6AddressCount &&
    !nic.AssociateCarrierIpAddress &&
    nic.Groups?.length === 1 &&
    nic.Groups[0] === expected.securityGroupId
  );
}

// Only the discovery call can use $Latest. All subsequent operations take the
// numeric version from the conditionally registered inventory.
export function candidateVersion(
  result: Pick<DescribeLaunchTemplateVersionsCommandOutput, 'LaunchTemplateVersions' | 'NextToken'>,
  expected: {
    templateId: string;
    generation: number;
    amiId: string;
    deploymentId: string;
    fleet: Role | 'replay';
    role: HostPolicy['role'];
    bootstrap: string | undefined;
    network: HostPolicy['network'];
  },
): number {
  const current = result.LaunchTemplateVersions?.[0],
    data = current?.LaunchTemplateData;
  const specs = data?.TagSpecifications?.filter((t) => t.ResourceType === 'instance');
  const matches = (key: string, value: string) => {
    const tags = specs?.[0]?.Tags?.filter((t) => t.Key === key);
    return tags?.length === 1 && tags[0]?.Value === value;
  };
  requireEvidence(
    !result.NextToken &&
      result.LaunchTemplateVersions?.length === 1 &&
      current?.VersionNumber &&
      current.VersionNumber > 0 &&
      Number.isSafeInteger(current.VersionNumber) &&
      current.LaunchTemplateId === expected.templateId &&
      data?.ImageId === expected.amiId &&
      matchesTemplateNetwork(data, expected.network) &&
      specs?.length === 1 &&
      matches('HostRole', expected.role) &&
      matches('Fleet', expected.fleet) &&
      matches('DeploymentId', expected.deploymentId) &&
      matches('TemplateGeneration', String(expected.generation)) &&
      data.UserData &&
      hash(Buffer.from(data.UserData, 'base64')) === expected.bootstrap,
    'TEMPLATE_MISMATCH',
  );
  return current.VersionNumber;
}

const settings = (key: string) => strictJson(Buffer.from(env(key)), 4096);
export async function resolveInventory(s: Scope): Promise<Inventory> {
  const ec2 = new EC2Client(config(s));
  const { Subnets: subnets } = await ec2.send(
    new DescribeSubnetsCommand({ SubnetIds: env('APP_SUBNETS').split(',') }),
    bounded(),
  );
  const subnetIds = env('APP_SUBNETS').split(',').sort();
  const networkFor = (kind: 'INGRESS' | 'SECONDARY') => {
    const securityGroupId = env(kind + '_GROUP_ID');
    const instanceProfileArn = env(kind + '_PROFILE_ARN');
    requireEvidence(
      /^sg-[a-f0-9]{17}$/.test(securityGroupId) &&
        instanceProfileArn.startsWith(
          'arn:' + s.partition + ':iam::' + s.account + ':instance-profile/',
        ),
      'INVALID_NETWORK_POLICY',
    );
    return { securityGroupId, instanceProfileArn, subnetIds };
  };
  const ingressNetwork = networkFor('INGRESS'),
    secondaryNetwork = networkFor('SECONDARY');
  const zones = subnets?.map((n) => n.AvailabilityZone ?? '').sort();
  requireEvidence(
    subnets &&
      subnets.length === 3 &&
      ingressNetwork.instanceProfileArn !== secondaryNetwork.instanceProfileArn &&
      ingressNetwork.securityGroupId !== secondaryNetwork.securityGroupId &&
      new Set(subnetIds).size === 3 &&
      isDeepStrictEqual(subnets.map((n) => n.SubnetId).sort(), subnetIds) &&
      zones &&
      zones.every(Boolean) &&
      new Set(zones).size === 3 &&
      new Set(subnets.map((n) => n.VpcId)).size === 1 &&
      subnets.every((n) => n.OwnerId === s.account && !n.MapPublicIpOnLaunch),
    'INVALID_SUBNETS',
  );
  const plan = z
    .strictObject({ ingress: fleetPlan, egress: fleetPlan.optional() })
    .parse(settings('FLEET_PLAN'));
  const phase = env('DEPLOYMENT_PHASE');
  requireEvidence(
    (phase === 'empty' || phase === 'serving') && Boolean(plan.egress) === (s.mode === 'msk'),
    'INVALID_PHASE',
  );
  const targetGroups = env('TARGET_GROUP_ARNS').split(',').sort();
  requireEvidence(
    new Set(targetGroups).size === 2 && targetGroups.length === 2,
    'TARGET_GROUP_COUNT',
  );
  const digests = z
    .partialRecord(z.enum(['ingress', 'egress', 'replay']), z.string().regex(/^[a-f0-9]{64}$/))
    .parse(settings('BOOTSTRAP_DIGESTS'));
  let replay: Inventory['replay'];
  const policies: HostPolicy[] = [];
  const fleets: Partial<Record<Role, FleetConfig>> = {};
  const common = {
    account: s.account,
    region: s.region,
    availabilityZones: zones,
    deploymentId: s.id,
  };
  for (const role of roles(s)) {
    const g = await group(s, role);
    const fleet = plan[role];
    const templateId = env(role === 'ingress' ? 'INGRESS_TEMPLATE_ID' : 'EGRESS_TEMPLATE_ID');
    const versionResult = await ec2.send(
      new DescribeLaunchTemplateVersionsCommand({
        LaunchTemplateId: templateId,
        Versions: ['$Latest'],
      }),
      bounded(),
    );
    requireEvidence(fleet, 'INVENTORY_MISMATCH');
    const network = role === 'ingress' ? ingressNetwork : secondaryNetwork;
    const candidate = candidateVersion(versionResult, {
      network,
      deploymentId: s.id,
      templateId,
      generation: fleet.templateGeneration,
      amiId: fleet.amiId,
      fleet: role,
      role: s.mode === 'ebs' ? 'ebs-ingress' : role === 'ingress' ? 'msk-ingress' : 'msk-egress',
      bootstrap: digests[role],
    });
    requireEvidence(
      g.LaunchTemplate?.LaunchTemplateId === templateId &&
        /^[1-9][0-9]*$/.test(g.LaunchTemplate.Version ?? '') &&
        fleet.desired >= fleet.min &&
        fleet.max > fleet.desired &&
        g.MaxSize === fleet.max &&
        isDeepStrictEqual(g.VPCZoneIdentifier?.split(',').sort(), subnetIds) &&
        isDeepStrictEqual(g.AvailabilityZones?.slice().sort(), zones) &&
        (role === 'ingress'
          ? isDeepStrictEqual(g.TargetGroupARNs?.slice().sort(), targetGroups)
          : !g.TargetGroupARNs?.length) &&
        (phase === 'serving' ||
          (g.MinSize === 0 && g.DesiredCapacity === 0 && !g.Instances?.length)),
      'INVENTORY_MISMATCH',
    );
    fleets[role] = { ...fleet, group: groupName(role), templateId, version: candidate };
    let previousTemplate: HostPolicy['previousTemplate'];
    const version = Number(g.LaunchTemplate.Version);
    if (candidate !== version) {
      const prior = await ec2.send(
        new DescribeLaunchTemplateVersionsCommand({
          LaunchTemplateId: templateId,
          Versions: [String(version)],
        }),
        bounded(),
      );
      const old = prior.LaunchTemplateVersions?.[0];
      requireEvidence(
        old?.VersionNumber === version &&
          old.LaunchTemplateId === templateId &&
          old.LaunchTemplateData?.ImageId &&
          prior.LaunchTemplateVersions?.length === 1 &&
          !prior.NextToken &&
          matchesTemplateNetwork(old.LaunchTemplateData, network),
        'UNTRUSTED_PREDECESSOR',
      );
      previousTemplate = { id: templateId, version, amiId: old.LaunchTemplateData.ImageId };
    }
    const host = {
      ...common,
      network,
      ...(previousTemplate ? { previousTemplate } : {}),
      amiId: fleet.amiId,
      asg: groupName(role),
      ...(role === 'ingress'
        ? { listenerFqdn: env('LISTENER_FQDN'), listenerTrustBundleRef: env('TRUST_BUNDLE_REF') }
        : {}),
    };
    if (s.mode === 'ebs') {
      const recoveryId = env('RECOVERY_TEMPLATE_ID');
      const recovery = await ec2.send(
        new DescribeLaunchTemplateVersionsCommand({
          LaunchTemplateId: recoveryId,
          Versions: ['$Latest'],
        }),
        bounded(),
      );
      const generation = fleet.templateGeneration;
      replay = {
        templateId: recoveryId,
        generation,
        version: candidateVersion(recovery, {
          deploymentId: s.id,
          templateId: recoveryId,
          generation,
          amiId: fleet.amiId,
          fleet: 'replay',
          role: 'wal-replay',
          bootstrap: digests.replay,
          network: secondaryNetwork,
        }),
      };
      const walKeyArn = env('WAL_KEY_ARN'),
        journal = { host: env('JOURNAL_HOST'), stage: env('JOURNAL_STAGE') };
      policies.push(
        { ...host, role: 'ebs-ingress', walKeyArn, journal },
        {
          ...common,
          network: secondaryNetwork,
          amiId: fleet.amiId,
          role: 'wal-replay',
          walKeyArn,
          journal,
        },
      );
    } else if (role === 'ingress')
      policies.push({ ...host, role: 'msk-ingress', kafkaRoleArn: env('INGRESS_BROKER_ROLE_ARN') });
    else
      policies.push({
        ...host,
        role: 'msk-egress',
        kafkaRoleArn: env('EGRESS_BROKER_ROLE_ARN'),
        disposition: { host: env('DISPOSITION_HOST'), stage: env('DISPOSITION_STAGE') },
      });
  }
  await attachQualification(s, policies);
  const buffer = settings('BUFFER_PLAN') as BufferPlan;
  const policy = settings('POLICY') as Environment['policy'];
  requireEvidence(
    buffer.durability === s.mode &&
      (buffer.durability !== 'msk' ||
        (Number.isSafeInteger(buffer.partitions) &&
          plan.egress &&
          plan.egress.max <= MAX_MSK_GROUP_MEMBERS &&
          buffer.partitions >= plan.egress.max &&
          buffer.partitions <= MAX_MSK_PARTITIONS)) &&
      fleets.ingress &&
      Number.isSafeInteger(policy.drainTimeoutSeconds) &&
      policy.drainTimeoutSeconds > 0 &&
      policy.drainTimeoutSeconds <= 900,
    'INVALID_PLAN',
  );
  return {
    ...s,
    phase,
    policies,
    targetGroups,
    buffer,
    policy,
    ...(replay ? { replay } : {}),
    fleets: { ingress: fleets.ingress, ...(fleets.egress ? { egress: fleets.egress } : {}) },
    ...(s.mode === 'msk'
      ? {
          clusterArn: env('CLUSTER_ARN'),
          brokerSeeds: env('BROKER_SEEDS').split(',').sort(),
          mskDestinations: brokerDestinations(),
        }
      : {}),
  };
}
export function handler(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'configureInventory');
    const request = registration.safeParse(event);
    requireEvidence(request.success && request.data.deploymentId === s.id, 'INVALID_REGISTRATION');
    return publishInventory(ledger(s), await resolveInventory(s), request.data, clock());
  });
}
