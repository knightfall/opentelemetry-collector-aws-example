import { expect, it } from 'vitest';
import { deployment, hash } from '../../automation/contracts.js';
import {
  candidateVersion,
  publishInventory,
  registration,
  type Inventory,
} from '../../automation/configureInventory.js';
import { MemoryStore } from './memory.js';
const s = {
  id: 'example',
  mode: 'ebs' as const,
  partition: 'aws',
  region: 'ap-southeast-2',
  account: '111122223333',
};
const plan = {
  min: 3,
  desired: 3,
  max: 5,
  templateGeneration: 1,
  amiId: 'ami-0123456789abcdef0',
  templateId: 'lt-0123456789abcdef0',
  version: 1,
  group: 'otel-example-ingress',
};
const network = {
  instanceProfileArn: 'arn:aws:iam::111122223333:instance-profile/otel-example-ingress',
  securityGroupId: 'sg-00000000000000001',
  subnetIds: ['subnet-123456789abcdef01', 'subnet-123456789abcdef02', 'subnet-123456789abcdef03'],
};
const inventory: Inventory = {
  ...s,
  phase: 'empty',
  fleets: { ingress: plan },
  policies: [
    {
      network,
      role: 'ebs-ingress',
      deploymentId: s.id,
      region: s.region,
      account: s.account,
      availabilityZones: ['a', 'b', 'c'],
      amiId: plan.amiId,
    },
  ],
  targetGroups: ['one', 'two'],
  buffer: {
    durability: 'ebs',
    walGiB: 64,
    maxWalGiB: 512,
    queueBytesPerSignal: 1e8,
    iops: 3000,
    throughputMiBps: 125,
  },
  policy: {
    alarmsRef: 'alarms',
    costCeilingRef: 'cost',
    measurementRef: 'measure',
    drainTimeoutSeconds: 900,
    rollbackRevision: null,
  },
};
it('installs a trusted inventory once and blocks changes under an open rollout', async () => {
  const db = new MemoryStore();
  const request = { schemaVersion: 1 as const, deploymentId: s.id, expectedDigest: null };
  const receipt = await publishInventory(db, inventory, request, 100);
  expect(await publishInventory(db, inventory, request, 101)).toEqual(receipt);
  expect((await db.get(deployment(s.id, 'HOST_POLICY#ebs-ingress'))).value).toMatchObject(
    inventory.policies[0]!,
  );
  const change = { ...inventory, phase: 'serving' as const };
  await expect(publishInventory(db, change, request, 103)).rejects.toThrow('INVENTORY_CHANGED');
  await db.seed(deployment(s.id, 'PENDING'), { operationId: 'deploy' });
  await expect(
    publishInventory(db, change, { ...request, expectedDigest: receipt.digest }, 104),
  ).rejects.toThrow('ROLLOUT_ACTIVE');
});
it('preserves the installed MSK group bindings and host policies on an attempted change', async () => {
  const db = new MemoryStore();
  const request = { schemaVersion: 1 as const, deploymentId: s.id, expectedDigest: null };
  const installed: Inventory = {
    ...inventory,
    mode: 'msk',
    phase: 'serving',
    fleets: { ingress: plan, egress: { ...plan, group: 'otel-example-egress' } },
    buffer: {
      durability: 'msk',
      brokers: 3,
      brokerClass: 'kafka.m7g.large',
      brokerGiB: 389,
      maxBrokerGiB: 1000,
      kafkaVersion: '3.9.x.kraft',
      partitions: 12,
      retentionMs: 86400000,
    },
    mskDestinations: { main: 'primary' },
    policies: inventory.policies.map((p) => ({ ...p, role: 'msk-ingress' })),
  };
  const receipt = await publishInventory(db, installed, request, 100);
  const prior = structuredClone(db.rows);
  const update = { ...request, expectedDigest: receipt.digest };
  const policies = installed.policies.map((p) => ({ ...p, amiId: 'ami-1123456789abcdef0' }));
  for (const mskDestinations of [{ main: 'primary', a: 'tenant-a' }, { main: 'another' }]) {
    await expect(
      publishInventory(db, { ...installed, policies, mskDestinations }, update, 101),
    ).rejects.toThrow('MSK_DESTINATIONS');
    expect(db.rows).toEqual(prior);
  }
  await expect(
    publishInventory(db, { ...installed, policies }, update, 102),
  ).resolves.toMatchObject({
    deploymentId: s.id,
  });
});

it('does not take infrastructure identifiers from caller input', () => {
  expect(
    registration.safeParse({
      schemaVersion: 1,
      deploymentId: s.id,
      expectedDigest: null,
      role: 'arn:aws:iam',
    }).success,
  ).toBe(false);
});

it('pins one reviewed numeric recovery version and rejects mismatched launches', () => {
  const expected = {
    deploymentId: s.id,
    generation: 2,
    network,
    fleet: 'replay',
    role: 'wal-replay',
    amiId: plan.amiId,
    templateId: plan.templateId,
    bootstrap: hash('expected bootstrap'),
  } as const;
  const lt = {
    LaunchTemplateId: plan.templateId,
    VersionNumber: 9,
    LaunchTemplateData: {
      UserData: Buffer.from('expected bootstrap').toString('base64'),
      ImageId: plan.amiId,
      MetadataOptions: {
        HttpTokens: 'required' as const,
        HttpPutResponseHopLimit: 1,
        HttpEndpoint: 'enabled' as const,
        InstanceMetadataTags: 'disabled' as const,
      },
      IamInstanceProfile: { Arn: network.instanceProfileArn },
      Monitoring: { Enabled: true },
      NetworkInterfaces: [
        { DeviceIndex: 0, AssociatePublicIpAddress: false, Groups: [network.securityGroupId] },
      ],
      TagSpecifications: [
        {
          ResourceType: 'instance' as const,
          Tags: [
            { Key: 'DeploymentId', Value: s.id },
            { Key: 'TemplateGeneration', Value: '2' },
            { Key: 'HostRole', Value: 'wal-replay' },
            { Key: 'Fleet', Value: 'replay' },
          ],
        },
      ],
    },
  };
  const response = { LaunchTemplateVersions: [lt] };
  expect(candidateVersion(response, expected)).toBe(9);
  const data = lt.LaunchTemplateData;
  const primary = data.NetworkInterfaces[0]!;
  for (const drift of [
    { IamInstanceProfile: { Arn: 'wrong' } },
    { NetworkInterfaces: [primary, primary] },
    { NetworkInterfaces: [{ ...primary, AssociatePublicIpAddress: true }] },
    { NetworkInterfaces: [{ ...primary, Groups: ['wrong'] }] },
    { NetworkInterfaces: [{ ...primary, Groups: [network.securityGroupId, 'wrong'] }] },
    { SecurityGroupIds: ['wrong'] },
    { Monitoring: { Enabled: false } },
  ])
    expect(() =>
      candidateVersion(
        { LaunchTemplateVersions: [{ ...lt, LaunchTemplateData: { ...data, ...drift } }] },
        expected,
      ),
    ).toThrow('TEMPLATE_MISMATCH');
  for (const patch of [
    { generation: 1 },
    { deploymentId: 'another' },
    { bootstrap: hash('other') },
    { templateId: 'lt-abcdef0123456789a' },
    { role: 'msk-egress' as const },
    { amiId: 'ami-changed' },
  ]) {
    expect(() => candidateVersion(response, { ...expected, ...patch })).toThrow(
      'TEMPLATE_MISMATCH',
    );
  }
  for (const patch of [
    { NextToken: 'more' },
    { LaunchTemplateVersions: [lt, lt] },
    { LaunchTemplateVersions: [{ ...lt, VersionNumber: 0 }] },
  ]) {
    expect(() => candidateVersion({ ...response, ...patch }, expected)).toThrow(
      'TEMPLATE_MISMATCH',
    );
  }
});
