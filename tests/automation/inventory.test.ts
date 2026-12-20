import { afterEach, expect, it, vi } from 'vitest';
import { deployment, hash } from '../../automation/contracts.js';
import {
  candidateVersion,
  handler,
  type Installed,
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
  instanceType: 'm7i.2xlarge',
  acceptedTemplate: null,
  templateGeneration: 1,
  amiId: 'ami-0123456789abcdef0',
  templateId: 'lt-0123456789abcdef0',
  version: 1,
  group: 'otel-example-ingress',
};
const capacity = { instanceType: plan.instanceType, volumeKeyArn: 'kms' };
const wal = { walGiB: 64, maxWalGiB: 512, iops: 8000, throughputMiBps: 250 };
const root = {
  DeviceName: '/dev/sda1',
  Ebs: {
    VolumeSize: 32,
    VolumeType: 'gp3' as const,
    KmsKeyId: capacity.volumeKeyArn,
    Encrypted: true,
    DeleteOnTermination: true,
  },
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
      template: { id: plan.templateId, version: 1, capacity: { ...capacity, wal } },
    },
  ],
  targetGroups: ['one', 'two'],
  buffer: {
    durability: 'ebs',
    ...wal,
    queueBytesPerSignal: 1e8,
  },
  policy: {
    alarmsRef: 'alarms',
    costCeilingRef: 'cost',
    measurementRef: 'measure',
    drainTimeoutSeconds: 900,
    rollbackRevision: null,
  },
};
it.each(['serving', 'bootstrap', 'legacy'] as const)(
  'does not invalidate a grown %s WAL by lowering the limit of the same template',
  async (source) => {
    const db = new MemoryStore();
    const request = { schemaVersion: 1 as const, deploymentId: s.id, expectedDigest: null };
    const serving = { ...inventory, phase: 'serving' as const };
    const prior = structuredClone(source === 'bootstrap' ? inventory : serving);
    if (source === 'legacy') Reflect.deleteProperty(prior.policies[0]!, 'template');
    const receipt = await publishInventory(db, prior, request, 100);
    const changed = structuredClone(serving);
    const template = changed.policies[0]!.template;
    template.capacity.wal!.maxWalGiB = 400;
    if (changed.buffer.durability === 'ebs') changed.buffer.maxWalGiB = 400;
    const update = { ...request, expectedDigest: receipt.digest };
    await expect(publishInventory(db, changed, update, 101)).rejects.toThrow(
      'WAL_CEILING_REQUIRES_VERSION',
    );
    expect((await db.get(deployment(s.id, 'HOST_POLICY#ebs-ingress'))).value).toEqual(
      prior.policies[0],
    );
    template.version = 2;
    changed.policies[0]!.previousTemplate = { ...serving.policies[0]!.template, amiId: plan.amiId };
    await expect(publishInventory(db, changed, update, 102)).resolves.toHaveProperty('digest');
  },
);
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
    capacity,
    bootstrap: hash('expected bootstrap'),
  } as const;
  const lt = {
    LaunchTemplateId: plan.templateId,
    VersionNumber: 9,
    LaunchTemplateData: {
      UserData: Buffer.from('expected bootstrap').toString('base64'),
      ImageId: plan.amiId,
      InstanceType: 'm7i.2xlarge' as const,
      BlockDeviceMappings: [root],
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
          ResourceType: 'volume' as const,
          Tags: [
            { Key: 'DeploymentId', Value: s.id },
            { Key: 'Fleet', Value: 'replay' },
          ],
        },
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
  const disk = (patch: object) => ({ ...root, Ebs: { ...root.Ebs, ...patch } });
  expect(
    candidateVersion(
      {
        LaunchTemplateVersions: [
          {
            ...lt,
            LaunchTemplateData: {
              ...data,
              BlockDeviceMappings: [disk({ Iops: 3000, Throughput: 125 })],
            },
          },
        ],
      },
      expected,
    ),
  ).toBe(9);
  for (const drift of [
    { InstanceType: 't3.nano' as const },
    { CpuOptions: { CoreCount: 1 } },
    { InstanceMarketOptions: { MarketType: 'spot' as const } },
    { BlockDeviceMappings: [] },
    { BlockDeviceMappings: [root, root] },
    { BlockDeviceMappings: [{ ...root, NoDevice: '' }] },
    { BlockDeviceMappings: [{ ...root, DeviceName: '/dev/xvda' }] },
    ...[
      { Encrypted: false },
      { KmsKeyId: 'other' },
      { VolumeType: 'gp2' },
      { DeleteOnTermination: false },
      { VolumeSize: 31 },
      { Iops: 3001 },
      { Throughput: 126 },
      { SnapshotId: 'snap-0123456789abcdef0' },
    ].map((patch) => ({ BlockDeviceMappings: [disk(patch)] })),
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
  const ingress = {
    ...expected,
    role: 'ebs-ingress' as const,
    fleet: 'ingress' as const,
    capacity: { ...capacity, wal },
  };
  const live = disk({ VolumeSize: 64, DeleteOnTermination: false, Iops: 8000, Throughput: 250 });
  const check = (mappings: (typeof root)[]) =>
    candidateVersion(
      {
        LaunchTemplateVersions: [
          {
            ...lt,
            LaunchTemplateData: {
              ...data,
              TagSpecifications: data.TagSpecifications.map((spec) => ({
                ...spec,
                Tags: spec.Tags.map(({ Key, Value }) => ({
                  Key,
                  Value: Key === 'Fleet' ? 'ingress' : Key === 'HostRole' ? 'ebs-ingress' : Value,
                })),
              })),
              BlockDeviceMappings: mappings,
            },
          },
        ],
      },
      ingress,
    );
  const device = { ...live, DeviceName: '/dev/sdf' };
  expect(check([device, root])).toBe(9);
  expect(() => check([root])).toThrow('TEMPLATE_MISMATCH');
  for (const change of [
    { DeleteOnTermination: true },
    { Encrypted: false },
    { Iops: 3000 },
    { Throughput: 125 },
    { VolumeSize: 65 },
    { KmsKeyId: 'other' },
    { SnapshotId: 'snap-0123456789abcdef0' },
  ])
    expect(() => check([root, { ...device, Ebs: { ...device.Ebs, ...change } }])).toThrow(
      'TEMPLATE_MISMATCH',
    );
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

import {
  DescribeInstancesCommand,
  DescribeLaunchTemplateVersionsCommand,
  DescribeSubnetsCommand,
  DescribeVolumesCommand,
  EC2Client,
} from '@aws-sdk/client-ec2';
import { DescribeAutoScalingGroupsCommand } from '@aws-sdk/client-auto-scaling';
import * as aws from '../../automation/aws.js';
import { fleet } from '../../automation/admission.js';
import { inspectInstance } from '../../automation/compute.js';

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});

it('carries approved compute through a refresh and checks real mappings on every EC2 observation', async () => {
  const db = new MemoryStore();
  vi.spyOn(aws, 'ledger').mockReturnValue(db);
  const acceptedTemplate = { id: plan.templateId, version: 1 };
  const next = 'm7i.4xlarge';
  const target = {
    min: plan.min,
    desired: plan.desired,
    max: plan.max,
    instanceType: next,
    templateGeneration: 2,
    amiId: plan.amiId,
    acceptedTemplate,
  };
  const request = { schemaVersion: 1 as const, deploymentId: s.id, expectedDigest: null };
  const context = {
    invokedFunctionArn:
      'arn:aws:lambda:' +
      s.region +
      ':' +
      s.account +
      ':function:otel-example-configureInventory:live',
  };
  const before = await publishInventory(db, inventory, request, 100);
  const update = { ...request, expectedDigest: before.digest };
  const secondary = {
    securityGroupId: 'sg-00000000000000002',
    instanceProfileArn: network.instanceProfileArn + '-replay',
  };
  const zones = ['a', 'b', 'c'].map((c) => s.region + c);
  const replayId = 'lt-0123456789abcdef1';
  const bootstrap = 'test';
  const settings = {
    DEPLOYMENT_PHASE: 'serving',
    DEPLOYMENT_ID: s.id,
    AWS_REGION: s.region,
    MODE: s.mode,
    INGRESS_GROUP_ID: network.securityGroupId,
    INGRESS_PROFILE_ARN: network.instanceProfileArn,
    SECONDARY_GROUP_ID: secondary.securityGroupId,
    SECONDARY_PROFILE_ARN: secondary.instanceProfileArn,
    APP_SUBNETS: network.subnetIds.join(','),
    TARGET_GROUP_ARNS: inventory.targetGroups.join(','),
    VOLUME_KEY_ARN: capacity.volumeKeyArn,
    FLEET_PLAN: JSON.stringify({ ingress: target }),
    BUFFER_PLAN: JSON.stringify(inventory.buffer),
    POLICY: JSON.stringify(inventory.policy),
    BOOTSTRAP_DIGESTS: JSON.stringify({ ingress: hash(bootstrap), replay: hash(bootstrap) }),
    INGRESS_ASG: plan.group,
    INGRESS_TEMPLATE_ID: plan.templateId,
    RECOVERY_TEMPLATE_ID: replayId,
    LISTENER_FQDN: 'ingest.example.invalid',
    TRUST_BUNDLE_REF: 'ca',
    JOURNAL_HOST: 'journal.example.invalid',
    JOURNAL_STAGE: 'live',
    QUALIFICATION_REF: '',
  };
  for (const [key, value] of Object.entries(settings)) vi.stubEnv(key, value);
  const tags = (values: Record<string, string>) =>
    Object.entries(values).map(([Key, Value]) => ({ Key, Value }));
  const sdk = (client: object) =>
    vi.spyOn(client as { send(command: unknown): Promise<unknown> }, 'send');
  let current = 1;
  sdk(fleet(s)).mockImplementation(async (cmd) => {
    if (!(cmd instanceof DescribeAutoScalingGroupsCommand))
      throw new Error('unexpected ASG request');
    return {
      AutoScalingGroups: [
        {
          AutoScalingGroupName: plan.group,
          AutoScalingGroupARN:
            'arn:aws:autoscaling:' +
            s.region +
            ':' +
            s.account +
            ':autoScalingGroup:id:autoScalingGroupName/' +
            plan.group,
          Tags: tags({ DeploymentId: s.id, Fleet: 'ingress' }),
          MaxSize: plan.max,
          AvailabilityZones: zones,
          VPCZoneIdentifier: settings.APP_SUBNETS,
          TargetGroupARNs: inventory.targetGroups,
          LaunchTemplate: { LaunchTemplateId: plan.templateId, Version: String(current) },
        },
      ],
    };
  });
  const instanceId = 'i-0123456789abcdef0';
  const devices = [
    {
      DeviceName: root.DeviceName,
      Ebs: { VolumeId: 'vol-0123456789abcdef0', Status: 'attached', DeleteOnTermination: true },
    },
    {
      DeviceName: '/dev/sdf',
      Ebs: { VolumeId: 'vol-0123456789abcdef1', Status: 'attached', DeleteOnTermination: false },
    },
  ];
  const actual = {
    instanceType: plan.instanceType,
    oldType: plan.instanceType,
    iops: wal.iops,
    walSize: wal.walGiB,
    devices,
    nextToken: '',
  };
  const metadata = {
    HttpTokens: 'required',
    HttpPutResponseHopLimit: 1,
    HttpEndpoint: 'enabled',
    InstanceMetadataTags: 'disabled',
  };
  const privateIp = '10.1.1.1',
    subnet = network.subnetIds[0]!;
  const groups = [{ GroupId: network.securityGroupId }];
  let reads = 0;
  sdk(EC2Client.prototype).mockImplementation(async (cmd) => {
    if (cmd instanceof DescribeSubnetsCommand)
      return {
        Subnets: network.subnetIds.map((SubnetId, i) => ({
          SubnetId,
          OwnerId: s.account,
          VpcId: 'vpc',
          AvailabilityZone: zones[i],
          MapPublicIpOnLaunch: false,
        })),
      };
    if (cmd instanceof DescribeLaunchTemplateVersionsCommand) {
      const replay = cmd.input.LaunchTemplateId === replayId;
      const n = replay ? secondary : network;
      const version = cmd.input.Versions?.[0] === '$Latest' ? 2 : 1;
      const common = { DeploymentId: s.id, Fleet: replay ? 'replay' : 'ingress' };
      return {
        LaunchTemplateVersions: [
          {
            LaunchTemplateId: cmd.input.LaunchTemplateId,
            VersionNumber: version,
            LaunchTemplateData: {
              InstanceType: version === 1 ? actual.oldType : next,
              ImageId: plan.amiId,
              MetadataOptions: metadata,
              Monitoring: { Enabled: true },
              IamInstanceProfile: { Arn: n.instanceProfileArn },
              NetworkInterfaces: [
                { DeviceIndex: 0, AssociatePublicIpAddress: false, Groups: [n.securityGroupId] },
              ],
              BlockDeviceMappings: replay
                ? [root]
                : [
                    root,
                    {
                      DeviceName: '/dev/sdf',
                      Ebs: {
                        ...root.Ebs,
                        DeleteOnTermination: false,
                        VolumeSize: wal.walGiB,
                        Throughput: wal.throughputMiBps,
                        Iops: wal.iops,
                      },
                    },
                  ],
              TagSpecifications: [
                { ResourceType: 'volume', Tags: tags(common) },
                {
                  ResourceType: 'instance',
                  Tags: tags({
                    ...common,
                    HostRole: replay ? 'wal-replay' : 'ebs-ingress',
                    TemplateGeneration: String(version),
                  }),
                },
              ],
              UserData: Buffer.from(bootstrap).toString('base64'),
            },
          },
        ],
      };
    }
    if (cmd instanceof DescribeInstancesCommand)
      return {
        Reservations: [
          {
            OwnerId: s.account,
            Instances: [
              {
                InstanceId: instanceId,
                InstanceType: actual.instanceType,
                Architecture: 'x86_64',
                ImageId: plan.amiId,
                RootDeviceType: 'ebs',
                RootDeviceName: root.DeviceName,
                BlockDeviceMappings: actual.devices,
                LaunchTime: new Date(100000),
                State: { Name: 'running' },
                Placement: { AvailabilityZone: zones[0] },
                SecurityGroups: groups,
                PrivateIpAddress: privateIp,
                SubnetId: subnet,
                MetadataOptions: metadata,
                IamInstanceProfile: { Arn: network.instanceProfileArn },
                NetworkInterfaces: [
                  {
                    Attachment: { DeviceIndex: 0, Status: 'attached' },
                    Groups: groups,
                    SubnetId: subnet,
                    PrivateIpAddress: privateIp,
                    PrivateIpAddresses: [{ Primary: true, PrivateIpAddress: privateIp }],
                  },
                ],
                Tags: tags({
                  DeploymentId: s.id,
                  Fleet: 'ingress',
                  HostRole: 'ebs-ingress',
                  'aws:ec2launchtemplate:id': plan.templateId,
                  'aws:ec2launchtemplate:version': '1',
                  'aws:autoscaling:groupName': plan.group,
                }),
              },
            ],
          },
        ],
      };
    if (cmd instanceof DescribeVolumesCommand) {
      reads++;
      expect(cmd.input).toEqual({ VolumeIds: actual.devices.map((m) => m.Ebs.VolumeId) });
      return {
        NextToken: actual.nextToken,
        Volumes: actual.devices.map(({ DeviceName, Ebs }, i) => ({
          ...root.Ebs,
          VolumeId: Ebs.VolumeId,
          State: 'in-use',
          AvailabilityZone: zones[0],
          Iops: i ? actual.iops : 3000,
          Throughput: i ? wal.throughputMiBps : 125,
          Size: i ? actual.walSize : 32,
          Tags: tags({ DeploymentId: s.id, Fleet: 'ingress' }),
          Attachments: [
            {
              ...Ebs,
              InstanceId: instanceId,
              Device: DeviceName,
              State: 'attached',
            },
          ],
        })),
      };
    }
    throw new Error('unexpected EC2 request');
  });
  current = 2;
  await expect(handler(update, context)).rejects.toThrow('INVENTORY_MISMATCH');
  current = 1;
  actual.oldType = 't3.nano';
  await expect(handler(update, context)).rejects.toThrow('UNTRUSTED_PREDECESSOR');
  actual.oldType = plan.instanceType;
  const installed = await handler(update, context);
  await expect(handler(update, context)).resolves.toEqual(installed);
  const row = await db.get<Installed>(deployment(s.id, 'INVENTORY'));
  expect(row.value?.policies[0]).toMatchObject({
    template: { version: 2, capacity: { instanceType: next, wal } },
    previousTemplate: { version: 1, capacity: { ...capacity, wal } },
  });
  expect(row.value?.policies[1]?.template.capacity).toEqual({ ...capacity, instanceType: next });
  const observe = () => inspectInstance(s, instanceId, 'ingress', 'launch');
  const dispose = () => inspectInstance(s, instanceId, 'ingress', 'detached');
  await expect(dispose()).rejects.toThrow('HOST_CAPACITY_DRIFT');
  await expect(observe()).resolves.toMatchObject({ templateVersion: 1, maxWalGiB: wal.maxWalGiB });
  for (const change of [
    { instanceType: next },
    { instanceType: 't3.nano' },
    { iops: 3000 },
    { walSize: 65 },
    { nextToken: 'more' },
  ]) {
    const valid = { ...actual };
    Object.assign(actual, change);
    await expect(observe()).rejects.toThrow('HOST_CAPACITY_DRIFT');
    Object.assign(actual, valid);
  }
  const count = reads;
  actual.devices = [devices[0]!, devices[0]!];
  await expect(observe()).rejects.toThrow();
  expect(reads).toBe(count);
  actual.devices = devices.slice(0, 1);
  await expect(observe()).rejects.toThrow('HOST_CAPACITY_DRIFT');
  await expect(inspectInstance(s, instanceId, 'ingress')).rejects.toThrow('HOST_CAPACITY_DRIFT');
  await expect(dispose()).resolves.toMatchObject({ id: instanceId });
  actual.instanceType = 't3.nano';
  await expect(dispose()).rejects.toThrow('HOST_CAPACITY_DRIFT');
  actual.instanceType = plan.instanceType;
  await expect(inspectInstance(s, instanceId, 'ingress', 'recovery')).resolves.toMatchObject({
    id: instanceId,
  });
});
