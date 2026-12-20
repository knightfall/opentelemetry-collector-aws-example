import { readFileSync } from 'node:fs';
import { withDurableExecution } from '@aws/durable-execution-sdk-js';
import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { afterAll, afterEach, beforeAll, expect, it, vi } from 'vitest';
import { DescribeAutoScalingInstancesCommand } from '@aws-sdk/client-auto-scaling';
import {
  AttachVolumeCommand,
  CreateVolumeCommand,
  DescribeInstancesCommand,
  DescribeLaunchTemplateVersionsCommand,
  DescribeLockedSnapshotsCommand,
  DescribeSecurityGroupsCommand,
  DescribeSnapshotsCommand,
  DescribeVolumesCommand,
  DetachVolumeCommand,
  RunInstancesCommand,
  type Volume,
  type Tag,
} from '@aws-sdk/client-ec2';
import {
  GetObjectCommand,
  ListObjectVersionsCommand,
  PutObjectCommand,
  S3Client,
} from '@aws-sdk/client-s3';
import * as aws from '../../automation/aws.js';
import { fleet, type Release } from '../../automation/admission.js';
import { compute } from '../../automation/compute.js';
import {
  deployment,
  hash,
  releaseKey,
  operationKey,
  operation,
  type OperationRow,
} from '../../automation/contracts.js';
import { resumeHandoff } from '../../automation/dispatch.js';
import { History } from '../../automation/history.js';
import { recoveryInventory } from '../../automation/monitor-recovery.js';
import { execute } from '../../automation/runtime.js';
import * as drain from '../../automation/drain.js';
import * as quotas from '../../automation/quotas.js';
import * as commands from '../../automation/ssm.js';
import { recover } from '../../automation/recoverWalVolume.js';
import { recoveryApprovalKey } from '../../automation/recovery-approval.js';
import { canonical } from '../../automation/contracts.js';
import { reconciliationDigest } from '../../scripts/ubuntu/wal-reconciliation.js';
import { slotKey, startKey } from '../../automation/registry.js';
import { renderEbs } from '../../collector/render/ebs.js';
import { queueId } from '../../collector/render/routes.js';
import { calculateCapacity } from '../../lib/configuration/capacity.js';
import { resolveConfig } from '../../lib/configuration/resolve.js';
import { signals } from '../../lib/configuration/schema.js';
import { ebsEvidence } from '../../examples/capacity.js';
import { COLLECTOR_LOCK, READER_TOOLCHAIN } from '../../lib/releases/collector-lock.js';
import { parseManifest } from '../../lib/releases/manifest.js';
import { stageRelease, type ObjectStore } from '../../lib/releases/publish.js';
import type {
  HostInspection,
  HostPolicy,
  MountReceipt,
  ReaderEvidence,
  Recovery,
  Routes,
  Slot,
  StartPermit,
  Unit,
  UnitInspection,
} from '../../scripts/ubuntu/contract.js';
import { example, harness } from './harness.js';

// Simulate a different pinned build. The real runtime guard and all permit logic
// run unchanged. recovery.test.ts verifies the actual release remains blocked.
vi.mock('../../lib/releases/collector-lock.js', async (original) => {
  const actual = await original<typeof import('../../lib/releases/collector-lock.js')>();
  const { createHash } = await import('node:crypto');
  return {
    ...actual,
    COLLECTOR_LOCK: {
      ...actual.EXAMPLE_LOCK,
      binarySha256: '9'.repeat(64),
      archiveSha256: createHash('sha256').update('synthetic-archive').digest('hex'),
    },
  };
});
// The controller uses the SDK's promise overload, never its callback overload.
const sdkSend = (client: object) =>
  vi.spyOn(client as { send(command: { input: unknown }): Promise<unknown> }, 'send');
beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});
const volumeId = 'vol-33333333333333333',
  owner = 'i-0123456789abcdef0',
  instanceId = 'i-11111111111111111';
const inspection = 'vol-11111111111111111',
  clone = 'vol-22222222222222222',
  root = 'vol-44444444444444444';
const snapshotId = 'snap-1234567890abcdef0',
  az = 'ap-southeast-2a',
  subnet = 'subnet-11111111111111111';
const bootId = '12345678-0123-4567-89ab-cdef01234567',
  uuid = '89abcdef-0123-4567-89ab-cdef01234567';
const revision = 'r0041',
  ami = 'ami-11111111111111111',
  template = 'lt-11111111111111111',
  sg = 'sg-11111111111111111';
const profile = 'arn:aws:iam::111122223333:instance-profile/otel-example-replay';
const request = { kind: 'recover' as const, volumeId, approvalId: 'approval' };
const tags = (values: Record<string, string>) =>
  Object.entries(values).map(([Key, Value]) => ({ Key, Value }));
const artifact = (s: string | Buffer) => ({ bytes: Buffer.from(s), sha256: hash(s) });

function identities(id: string, count: number, wrapper = 'first-second-third') {
  const digest = hash(wrapper);
  const ids = Array.from({ length: count }, (_, i) => '2.' + digest + '.' + i);
  return hash([id, ...ids, ''].join('\0'));
}
const confirmed = { ordinal: 1, items: 2, wrapperSha256: hash('already-delivered') };
const overlapQueue = queueId('a', 'logs');
async function fixture(
  authorizationRevision: 'r0043' | typeof revision = 'r0043',
  preservedCrash = false,
  overlap = false,
) {
  const writerFence = preservedCrash ? 'COMPUTE_STOPPED' : 'ORDERLY';
  const t = await harness('recoverWalVolume', request, recover);
  const { db, seed } = t,
    operationId = t.ref.operationId;
  vi.spyOn(aws, 'ledger').mockReturnValue(db);
  const settings = resolveConfig(
    readFileSync(new URL('../../examples/ebs.yaml', import.meta.url), 'utf8'),
  );
  const { buffer } = calculateCapacity(settings, ebsEvidence);
  const data = new Map<string, Uint8Array>();
  const store: ObjectStore = {
    async put(k, v) {
      data.set(k, v);
      return 'v1';
    },
    async get(ref) {
      const v = data.get(ref.key);
      if (!v) throw new Error();
      return v;
    },
  };
  const elf = Buffer.alloc(32);
  elf.writeUInt32BE(0x7f454c46);
  elf[4] = 2;
  elf[5] = 1;
  elf.writeUInt16LE(62, 18);
  const offlineReader = {
    ...artifact(elf),
    version: '1.0.0',
    architecture: 'amd64' as const,
    goVersion: READER_TOOLCHAIN,
    sourceRevision: '2'.repeat(40),
    layout: 1,
  };
  const expiresAt = 4_000_000_000;
  async function release(rev: string, parameterVersion: number) {
    const s = structuredClone(settings);
    s.exporters.otlpUrl!.parameterVersion = parameterVersion;
    const candidate = await stageRelease(
      {
        settings: s,
        revision: rev,
        predecessor: null,
        artifacts: {
          archive: artifact('synthetic-archive'),
          renderer: artifact('renderer'),
          forwarder: artifact('forwarder'),
          schema: artifact('schema'),
          packageLock: artifact('{"lockfileVersion":3,"packages":{"":{}}}'),
        },
        trustBundles: { 'private-ca-v1': artifact('synthetic') },
        offlineReader,
        templates: { ingress: artifact(renderEbs(s, buffer)) },
      },
      store,
    );
    const m = parseManifest(data.get(candidate.manifestKey)!);
    await db.seed(releaseKey(example.id, rev), {
      deploymentId: example.id,
      durability: 'ebs',
      eligible: ['main', 'a', 'b'],
      candidate,
      walRuntime: { collector: COLLECTOR_LOCK, reader: m.offlineReader },
      expectedRevision: null,
      destinations: m.destinations,
      credentialRefs: m.credentialRefs,
      credentialVersions: m.credentialVersions,
      approvalExpiresAt: expiresAt,
    });
    return { m, candidate };
  }
  const original = await release(revision, 7);
  const authorized = authorizationRevision === revision ? original : await release('r0043', 8);
  const authorizedVersion = authorized.m.credentialVersions.a;
  const historical = original.m;
  const proof = {
    schemaVersion: 1,
    deploymentId: example.id,
    operationId,
    approvalId: 'approval',
    account: example.account,
    region: example.region,
    startId: 'writer',
    revision,
    volumeId,
    manifestDigest: original.candidate.sha256,
    readerDigest: offlineReader.sha256,
    authorizationRevision,
    authorizationDigest: authorized.candidate.sha256,
    routeGeneration: 8,
    routes: ['a'],
    writerFence,
    issuedAt: t.now() - 10,
    expiresAt: t.now() + 240000,
    evidenceDigest: hash('baseline'),
    ...(overlap
      ? { deliveryProofDigest: hash(canonical([{ id: overlapQueue, batches: [confirmed] }])) }
      : {}),
    document: { key: 'approvals/recovery/approval.json', versionId: 'v1', sha256: hash('proof') },
  };
  await db.seed(recoveryApprovalKey(example.id, 'approval'), proof);
  const policies = ['ebs-ingress', 'wal-replay'].map((role) => ({
    deploymentId: example.id,
    account: example.account,
    region: example.region,
    role,
    availabilityZones: [az],
    network: { securityGroupId: sg, instanceProfileArn: profile, subnetIds: [subnet] },
    amiId: ami,
    template: {
      id: template,
      version: 3,
      capacity: { instanceType: 'm7i.2xlarge', volumeKeyArn: 'kms' },
    },
    walKeyArn: 'kms',
    journal: { host: 'journal.example.invalid', stage: 'live' },
    runtimeProof: {
      role,
      binarySha256: COLLECTOR_LOCK.binarySha256,
      expiresAt,
      verified: [
        'dispatch-preserves-items',
        'journal-before-ack',
        'journal-before-release',
        'admission-bounds',
        'atomic-requeue',
        'first-insert',
        'sender-accounting',
      ],
    },
  }));
  await seed('INVENTORY', {
    ...example,
    policies,
    buffer,
    policy: { costCeilingRef: 'cost' },
    fleets: { ingress: { templateGeneration: 9 } },
    replay: { templateId: template, version: 3, generation: 9 },
  });
  await seed('HOST_POLICY#wal-replay', policies[1]!);
  await seed('ROUTES', {
    phase: 'OPEN',
    allowed: ['main', 'a'],
    ingress: ['main', 'a'],
    routeGeneration: 8,
  });
  await seed('BLOCK', { reasonCode: 'UNRELATED_ROLLOUT_HOLD' });
  const walRuntime = {
    releaseDigest: original.candidate.sha256,
    binaryDigest: COLLECTOR_LOCK.binarySha256,
    readerDigest: offlineReader.sha256,
  };
  await seed('WAL#' + volumeId, {
    ...walRuntime,
    volumeId,
    owner,
    revision,
    az,
    uuid,
    startId: 'writer',
    disposition: 'PARKED',
    mappingGeneration: 2,
    queueGeneration: 3,
    protectedBy: 'earlier',
    preservationId: 'earlier',
    writerFence,
    ...(preservedCrash ? { preservationDigest: hash('baseline') } : {}),
    snapshotId,
    lockExpiresAt: expiresAt,
    journalDigest: hash('baseline'),
    gateDigest: hash('gate'),
    lastDispositionAt: 900,
    unmountedAt: 1000,
    parked: ['a', 'b'],
    attachedAt: 101,
    createdAt: 100,
  });
  await seed('START#' + owner + '#writer', {
    walRuntime,
    instanceId: owner,
    startId: 'writer',
    unit: 'collector',
    state: 'STOPPED',
    bootId: uuid,
    revision,
    graphDigest: historical.templates.ingress.sha256,
    volumeId,
    filesystemUuid: uuid,
    queueGeneration: 3,
    routes: ['main', 'a', 'b'],
    invocationId: 'a'.repeat(32),
    processStart: '1234',
  });
  await seed('EXIT#' + owner + '#writer', {
    startId: 'writer',
    gateDigest: hash('gate'),
    digest: hash('exit'),
  });
  for (const [key, value] of Object.entries({
    ARTIFACT_BUCKET: 'fixture-bucket',
    ARTIFACT_KEY_ARN: 'artifact-key',
    WAL_KEY_ARN: 'kms',
    MAX_WAL_GIB: '700',
    RECOVERY_GROUP_ID: sg,
    RECOVERY_PROFILE_ARN: profile,
    RECOVERY_TEMPLATE_ID: template,
    RECOVERY_SUBNETS: JSON.stringify({ [az]: subnet }),
  }))
    vi.stubEnv(key, value);

  const faults = {
    lowerCeilingAt: '',
    lateReconcile: false,
    wrongReconcile: false,
    failedReconcile: false,
    alteredProof: false,

    wrongInstanceType: false,
    wrongRootIops: false,
    unknownInstance: false,
    launchReply: false,
    wrongZone: false,
    missingQueue: false,
    missingReceipt: false,
    substitutedItem: false,
    changedIdentity: false,
    hold: false,
    lateScan: false,
    regression: false,
    unresolved: false,
    rollback: false,
    lateDrain: false,
  };
  const queues = historical.routes.flatMap(({ role: route }) =>
    signals.map((signal) => {
      const id = queueId(route, signal);
      const pending = signal === 'logs' && route !== 'main' ? '3' : '0';
      return {
        route,
        signal,
        pending,
        admitted: pending,
        delivered: '0',
        itemDigest: identities(id, Number(pending)),
      };
    }),
  );
  const rows = queues
    .map((q) => ({
      id: queueId(q.route, q.signal),
      first: 2,
      next: q.pending === '0' ? 2 : 3,
      pending: q.pending === '0' ? 0 : 1,
      dispatched: 0,
      items: Number(q.pending),
      decodable: true,
      digest: hash(q.itemDigest),
      itemDigest: identities(queueId(q.route, q.signal), Number(q.pending)),
    }))
    .sort((a, b) => (a.id < b.id ? -1 : 1));
  vi.spyOn(aws, 'invokeControl').mockImplementation(async (_s, name, query) => {
    if (name !== 'readJournal' || !('volumeId' in query)) throw new Error();
    const prior = query.volumeId === volumeId;
    const selected = queues
      .filter((q) => q.route === 'a' && q.signal === 'logs')
      .map((q) => ({
        ...q,
        pending: '0',
        delivered: '3',
        itemDigest: faults.missingReceipt ? hash('unknown') : q.itemDigest,
      }));
    return {
      ...query,
      writerFenced: true,
      from: '1',
      through: '10',
      complete: true,
      gaps: 0,
      unknown: 0,
      permanent: 0,
      digest: hash(prior ? 'baseline' : 'replay'),
      queues: prior
        ? queues.map((q) =>
            overlap && queueId(q.route, q.signal) === overlapQueue
              ? {
                  ...q,
                  admitted: '5',
                  delivered: '2',
                  deliveredBatches: [
                    faults.alteredProof ? { ...confirmed, ordinal: 0 } : confirmed,
                  ],
                }
              : q,
          )
        : selected,
    };
  });
  sdkSend(S3Client.prototype).mockImplementation(async (cmd) => {
    if (cmd instanceof GetObjectCommand) {
      const bytes = data.get(cmd.input.Key!)!;
      return {
        VersionId: 'v1',
        ServerSideEncryption: 'aws:kms',
        ContentLength: bytes.length,
        Body: { transformToByteArray: async () => bytes },
      };
    }
    if (cmd instanceof PutObjectCommand) {
      if (
        !cmd.input.Key?.startsWith('recovery/') ||
        cmd.input.IfNoneMatch !== '*' ||
        !(cmd.input.Body instanceof Uint8Array)
      )
        throw new Error();
      data.set(cmd.input.Key, cmd.input.Body);
      t.effects.push('graph');
      throw new Error('dropped after versioned write');
    }
    if (cmd instanceof ListObjectVersionsCommand)
      return {
        IsTruncated: false,
        Versions: [{ Key: cmd.input.Prefix, IsLatest: true, VersionId: 'v1' }],
      };
    throw new Error('Unexpected artifact call');
  });
  vi.spyOn(quotas, 'limits').mockResolvedValue({
    storageQuotaGiB: 10000,
    modificationQuotaGiB: 10000,
  });
  vi.spyOn(quotas, 'storageUsage').mockResolvedValue(2500);
  vi.spyOn(drain, 'targets').mockResolvedValue(true);
  sdkSend(fleet(example)).mockImplementation(async (cmd) => {
    if (cmd instanceof DescribeAutoScalingInstancesCommand) return { AutoScalingInstances: [] };
    throw new Error();
  });
  const common = { DeploymentId: example.id, Fleet: 'replay' };
  const spec = {
    Size: 515,
    Throughput: 250,
    Iops: 8000,
    Encrypted: true,
    VolumeType: 'gp3' as const,
    KmsKeyId: 'kms',
    AvailabilityZone: az,
    MultiAttachEnabled: false,
  };
  const volumes: Volume[] = [
    {
      ...spec,
      VolumeId: volumeId,
      State: 'available',
      Attachments: [],
      Tags: tags({
        DeploymentId: example.id,
        Fleet: 'ingress',
        StorageRole: 'wal',
        AllowWalGrowth: 'true',
      }),
    },
  ];
  const rootVolume: Volume = {
    ...spec,
    VolumeId: root,
    State: 'in-use',
    Iops: 3000,
    Throughput: 125,
    Size: 32,
    Tags: tags(common),
    Attachments: [
      {
        Device: '/dev/sda1',
        InstanceId: instanceId,
        VolumeId: root,
        DeleteOnTermination: true,
        State: 'attached',
      },
    ],
  };
  let attached: string | undefined, token: string | undefined, hostTags: Tag[] | undefined;
  let atLaunch: unknown;
  const network = { DeviceIndex: 0, AssociatePublicIpAddress: false, Groups: [sg] };
  const metadata = {
    HttpTokens: 'required',
    HttpEndpoint: 'enabled',
    HttpPutResponseHopLimit: 1,
    InstanceMetadataTags: 'disabled',
  };
  const amiRoot = {
    DeviceName: '/dev/sda1',
    Ebs: {
      DeleteOnTermination: true,
      Encrypted: true,
      VolumeType: 'gp3',
      KmsKeyId: 'kms',
      VolumeSize: 32,
    },
  };
  const host = { ...common, HostRole: 'wal-replay', TemplateGeneration: '9' };
  const lowerCeiling = async () => {
    const current = await db.get<object>(deployment(example.id, 'INVENTORY'));
    await seed('INVENTORY', { ...current.value, buffer: { ...buffer, maxWalGiB: 400 } });
  };
  sdkSend(compute(example)).mockImplementation(async (cmd) => {
    if (cmd instanceof DescribeVolumesCommand) {
      const { VolumeIds, Filters } = cmd.input;
      if (
        Filters?.some((f) => f.Name === 'tag:Purpose' && f.Values?.includes(faults.lowerCeilingAt))
      ) {
        faults.lowerCeilingAt = '';
        await lowerCeiling();
      }
      return {
        Volumes: [...volumes, rootVolume].filter(
          (v) =>
            VolumeIds?.includes(v.VolumeId!) ??
            Filters?.every((f) =>
              v.Tags?.some((tag) => f.Name === 'tag:' + tag.Key && f.Values?.includes(tag.Value!)),
            ),
        ),
      };
    }
    if (cmd instanceof DescribeSnapshotsCommand)
      return {
        Snapshots: [
          {
            SnapshotId: snapshotId,
            VolumeId: volumeId,
            OwnerId: example.account,
            VolumeSize: 515,
            Encrypted: true,
            State: 'completed',
            KmsKeyId: 'kms',
            Tags: tags({
              DeploymentId: example.id,
              OperationId: 'earlier',
              SourceVolumeId: volumeId,
              StorageRole: 'snapshot',
            }),
          },
        ],
      };
    if (cmd instanceof DescribeLockedSnapshotsCommand)
      return {
        Snapshots: [
          {
            SnapshotId: snapshotId,
            OwnerId: example.account,
            LockState: 'compliance',
            LockExpiresOn: new Date(expiresAt * 1000),
          },
        ],
      };
    if (cmd instanceof DescribeSecurityGroupsCommand)
      return { SecurityGroups: [{ GroupId: sg, OwnerId: example.account, IpPermissions: [] }] };
    if (cmd instanceof DescribeLaunchTemplateVersionsCommand)
      return {
        LaunchTemplateVersions: [
          {
            LaunchTemplateId: template,
            VersionNumber: 3,
            LaunchTemplateData: {
              ImageId: ami,
              InstanceType: faults.wrongInstanceType ? 't3.nano' : 'm7i.2xlarge',
              IamInstanceProfile: { Arn: profile },
              MetadataOptions: metadata,
              NetworkInterfaces: [network],
              BlockDeviceMappings: [
                faults.wrongRootIops
                  ? { ...amiRoot, Ebs: { ...amiRoot.Ebs, Iops: 9000 } }
                  : amiRoot,
              ],
              TagSpecifications: [
                { ResourceType: 'instance', Tags: tags(host) },
                { ResourceType: 'volume', Tags: tags(common) },
              ],
            },
          },
        ],
      };
    if (cmd instanceof RunInstancesCommand) {
      if (
        cmd.input.LaunchTemplate?.Version !== '3' ||
        cmd.input.LaunchTemplate.LaunchTemplateId !== template
      )
        throw new Error('Unregistered launch template');
      token = cmd.input.ClientToken;
      hostTags = cmd.input.TagSpecifications?.find((x) => x.ResourceType === 'instance')?.Tags;
      const op = hostTags?.find((tag) => tag.Key === 'OperationId')?.Value;
      if (!op) throw new Error('Missing operation tag');
      const launch = (
        await db.get<{ actionId: string }>(deployment(example.id, 'RECOVERY_LAUNCH#' + op))
      ).value;
      const action = (
        await db.get(
          operation({ deploymentId: example.id, operationId: op }, 'ACTION#' + launch?.actionId),
        )
      ).value;
      atLaunch = { launch, action, token };
      t.effects.push('launch');
      if (faults.launchReply) return { Instances: [{ InstanceId: instanceId }] };
      throw new Error('dropped after instance creation');
    }
    if (cmd instanceof DescribeInstancesCommand) {
      if (!token) return { Reservations: [] };
      if (faults.unknownInstance) return { Reservations: [], NextToken: 'unknown' };
      const device = (DeviceName: string, VolumeId: string) => ({
        DeviceName,
        Ebs: { VolumeId, DeleteOnTermination: VolumeId === root, Status: 'attached' },
      });
      return {
        Reservations: [
          {
            OwnerId: example.account,
            Instances: [
              {
                InstanceId: instanceId,
                ClientToken: token,
                InstanceType: 'm7i.2xlarge',
                Architecture: 'x86_64',
                RootDeviceType: 'ebs',
                Tags: [
                  ...hostTags!,
                  ...tags({
                    'aws:ec2launchtemplate:id': template,
                    'aws:ec2launchtemplate:version': '3',
                  }),
                ],
                State: { Name: 'running' },
                Placement: { AvailabilityZone: faults.wrongZone ? 'ap-southeast-2c' : az },
                ImageId: ami,
                MetadataOptions: metadata,
                SubnetId: subnet,
                RootDeviceName: '/dev/sda1',
                LaunchTime: new Date(t.now() * 1000),
                SecurityGroups: [{ GroupId: sg }],
                IamInstanceProfile: { Arn: profile },
                PrivateIpAddress: '10.1.1.10',
                NetworkInterfaces: [
                  {
                    SubnetId: subnet,
                    Groups: [{ GroupId: sg }],
                    Attachment: { DeviceIndex: 0, Status: 'attached' },
                    PrivateIpAddress: '10.1.1.10',
                    PrivateIpAddresses: [{ Primary: true, PrivateIpAddress: '10.1.1.10' }],
                  },
                ],
                BlockDeviceMappings: [
                  device('/dev/sda1', root),
                  ...(attached ? [device('/dev/sdf', attached)] : []),
                ],
              },
            ],
          },
        ],
      };
    }
    if (cmd instanceof CreateVolumeCommand) {
      const i = cmd.input;
      const tags = i.TagSpecifications?.[0]?.Tags;
      const purpose = tags?.find((t) => t.Key === 'Purpose')?.Value;
      const id = purpose === 'INSPECT' ? inspection : clone;
      volumes.push({
        ...spec,
        VolumeId: id,
        Size: i.Size,
        Throughput: i.Throughput,
        Iops: i.Iops,
        SnapshotId: i.SnapshotId,
        Attachments: [],
        State: 'available',
        CreateTime: new Date(t.now() * 1000),
        Tags: tags,
      });
      t.effects.push('create-' + purpose);
      throw new Error('response dropped');
    }
    if (cmd instanceof AttachVolumeCommand || cmd instanceof DetachVolumeCommand) {
      const v = volumes.find((v) => v.VolumeId === cmd.input.VolumeId)!;
      if (cmd.input.InstanceId !== instanceId || v.VolumeId === volumeId) throw new Error('unsafe');
      if (cmd instanceof AttachVolumeCommand) {
        if (attached) throw new Error('duplicate UUID');
        attached = v.VolumeId;
        v.Attachments = [
          {
            InstanceId: instanceId,
            VolumeId: attached,
            Device: '/dev/sdf',
            State: 'attached',
            DeleteOnTermination: false,
          },
        ];
        v.State = 'in-use';
        t.effects.push('attach-' + attached);
      } else {
        if (cmd.input.Force || attached !== v.VolumeId || mount) throw new Error('unsafe detach');
        v.State = 'available';
        v.Attachments = [];
        t.effects.push('detach-' + attached);
        attached = undefined;
      }
      return {};
    }
    throw new Error('unexpected EC2 request');
  });
  const projection = async () =>
    (await db.get<Recovery>(deployment(example.id, 'RECOVERY#' + instanceId))).value!;
  const running: Partial<Record<Unit, StartPermit>> = {};
  const stopped = new Set<Unit>();
  let mount: MountReceipt | null = null,
    reader: ReaderEvidence | undefined,
    staged = false,
    writer: string | undefined;
  const invocation = 'b'.repeat(32);
  vi.spyOn(commands, 'online').mockResolvedValue(true);
  vi.spyOn(commands, 'command').mockImplementation((w, id, role, label, args) =>
    w.write('host-' + label, async () => {
      const r = await projection();
      if (
        id !== instanceId ||
        role !== 'replay' ||
        args.expectedRevision !== revision ||
        r.operationId !== w.ref.operationId
      )
        throw new Error('wrong host');
      const receipt = {
        schemaVersion: 1 as const,
        actionId: w.id(label),
        instanceId: id,
        hostGeneration: r.hostGeneration,
        status: 'OK' as const,
        observedRevision: revision,
      };
      t.effects.push(
        args.verb +
          (args.replayPhase ? '-' + args.replayPhase : '') +
          (args.unit ? '-' + args.unit : ''),
      );
      if (args.verb === 'stage') {
        staged = r.phase === 'REPLAY_MOUNTED';
        if (
          staged &&
          (!mount?.writable || !r.replayConfig || r.credentialVersions?.a !== authorizedVersion)
        )
          throw new Error('unstaged mount');
        return { ...receipt, stagedRevision: revision };
      }
      if (args.verb === 'unmount-wal') {
        mount = null;
        return receipt;
      }
      if (args.verb === 'inspect-wal-copy' || args.replayPhase === 'PREPARE_MOUNT') {
        const replay = attached === clone;
        if (
          !attached ||
          attached !== args.volumeId ||
          mount ||
          r.phase !== (replay ? 'PREPARE_MOUNT' : 'INSPECTING')
        )
          throw new Error();
        mount = {
          bootId,
          volumeId: attached,
          volumeGeneration: args.volumeGeneration!,
          serial: attached.replace('-', ''),
          filesystemUuid: uuid,
          device: '/dev/nvme1n1',
          majorMinor: '259:1',
          mountId: replay ? 7 : 6,
          writable: replay,
          uid: 981,
          gid: 981,
          mode: 0o700,
          actionId: receipt.actionId,
          deviceBytes: 515 * 2 ** 30,
          filesystemBytes: 514 * 2 ** 30,
        };
        if (replay) {
          if (!r.reconcile) return { ...receipt, mount };
          reader = {
            status: 'STARTED',
            volumeId: clone,
            snapshotId,
            sourceVolumeId: volumeId,
            readerDigest: offlineReader.sha256,
            reconciliationDigest: reconciliationDigest(r),
          };
          return { ...receipt, mount, reader };
        }
        reader = {
          status: 'STARTED',
          snapshotId,
          sourceVolumeId: volumeId,
          volumeId: inspection,
          readerDigest: offlineReader.sha256,
        };
        return { ...receipt, mount, reader };
      }
      if (args.unit && args.startId) {
        if (args.replayPhase === 'START_UNIT') {
          const p = (await db.get<StartPermit>(startKey(example.id, id, args.startId))).value!;
          if (
            !staged ||
            p.state !== 'STARTING' ||
            p.volumeId !== clone ||
            attached !== clone ||
            r.phase !== (args.unit === 'collector' ? 'OPEN' : 'REPLAY_READY')
          )
            throw new Error('unfenced start');
          running[args.unit] = p;
          if (args.unit === 'collector') writer = p.startId;
        } else if (args.verb === 'stop') {
          delete running[args.unit];
          stopped.add(args.unit);
        } else throw new Error('invalid action');
        return receipt;
      }
      throw new Error('unexpected command');
    }),
  );
  const inspect = async (): Promise<HostInspection> => {
    const r = await projection();
    const unit = async (unit: Unit): Promise<UnitInspection> => {
      const slot = (await db.get<Slot>(slotKey(example.id, instanceId, unit))).value ?? null;
      const p = running[unit];
      if (p)
        return {
          state: 'RUNNING',
          ready: true,
          slot,
          startId: p.startId,
          invocationId: invocation,
          processStart: '777',
          pid: 42,
          runningRevision: revision,
          runningGraphDigest: p.graphDigest,
          runningRoutes: p.routes,
          listeners: [14320],
        };
      const graphDigest =
        unit === 'collector'
          ? r.replayConfig?.sha256
          : hash(
              JSON.stringify([
                historical.artifacts.forwarder.sha256,
                historical.routes.filter((v) => v.role === 'a'),
                [['a', historical.credentialRefs.a, authorizedVersion]],
              ]),
            );
      return {
        state: 'STOPPED',
        queuedJob: false,
        listeners: [],
        slot,
        preparedRevision: revision,
        ...(staged && graphDigest
          ? { stagedRevision: revision, routes: ['a'], graphDigest, challenge: hash(unit) }
          : {}),
        ...(stopped.has(unit) ? { lastStoppedRevision: revision, cleanExit: true } : {}),
      };
    };
    if (reader?.status === 'STARTED') {
      if (reader.volumeId === clone) {
        if (faults.lateReconcile) faults.lateReconcile = false;
        else
          reader = {
            ...reader,
            status: faults.failedReconcile ? 'FAILED' : 'EXITED',
            ...(faults.wrongReconcile ? { reconciliationDigest: hash('other') } : {}),
          };
      } else if (faults.lateScan) faults.lateScan = false;
      else {
        const queues = faults.missingQueue
          ? rows.slice(1)
          : faults.substitutedItem
            ? rows.map((q) =>
                q.id === queueId('a', 'logs')
                  ? {
                      ...q,
                      digest: hash('physical-substitution'),
                      itemDigest: identities(q.id, q.items, 'first-first-third'),
                    }
                  : q,
              )
            : rows.map((q) =>
                overlap && q.id === overlapQueue
                  ? {
                      ...q,
                      dispatched: 1,
                      items: 5,
                      itemDigest: hash('physical-five'),
                      excluded: {
                        ordinals: [1],
                        items: 2,
                        batchDigest: hash(
                          [q.id, '1.' + confirmed.wrapperSha256 + '.2', ''].join('\0'),
                        ),
                        remainingDigest: q.itemDigest,
                      },
                    }
                  : q,
              );
        reader = {
          ...reader,
          status: 'EXITED',
          inventoryDigest: hash(JSON.stringify(queues)),
          queues,
        };
      }
    }
    const waiting = faults.hold || faults.lateDrain;
    if (writer) faults.lateDrain = false;
    return {
      bootId,
      sampledAt: t.now(),
      collector: await unit('collector'),
      forwarder: await unit('forwarder'),
      mount:
        faults.changedIdentity && mount
          ? { ...mount, filesystemUuid: bootId }
          : mount
            ? { ...mount, freeBytes: (writer ? 250 : 500) * 2 ** 30 }
            : mount,
      ...(reader ? { reader } : {}),
      ...(writer
        ? {
            drain: {
              accepted: 0,
              refused: 0,
              activeConnections: 0,
              uptime: 30,
              queues: [
                {
                  destination: 'a' as const,
                  signal: 'logs' as const,
                  capacityBytes: 100,
                  pendingBytes: waiting ? 1 : 0,
                  inFlight: 0,
                  failures: 0,
                },
              ],
              sender: {
                startId: writer,
                generation: invocation,
                sequence:
                  faults.regression || (faults.rollback && stopped.has('collector')) ? 6 : 7,
                handshake: true,
                sealed: stopped.has('collector'),
                gap: false,
                admitted: 1,
                acknowledged: 1,
                refused: 0,
                rejected: 0,
                unknown: faults.unresolved ? 1 : 0,
                outstanding: 0,
                oldestUnsettledSeconds: 0,
              },
            },
          }
        : {}),
    };
  };
  vi.spyOn(commands, 'inspect').mockImplementation((w) => w.read('host-inspect', inspect));
  return {
    ...t,
    faults,
    volumes,
    data,
    projection,
    proof,
    rows,
    lowerCeiling,
    atLaunch: () => atLaunch,
  };
}

it.each([240, 241])(
  'checks a sealed measured growth start of %i without needing live modification history',
  async (preservedChangeAt) => {
    const t = await fixture();
    const source = deployment(example.id, 'WAL#' + volumeId);
    await t.db.seed(source, {
      ...(await t.db.get<object>(source)).value,
      sourceSize: 515,
      attachedAt: 300,
      modificationTimes: [240],
      preservedChangeAt,
      growth: {
        phase: 'EXTENDED',
        mappingGeneration: 2,
        operationId: 'earlier-grow',
        size: 343,
        target: 515,
        originalBytes: 342 * 2 ** 30,
        geometryBytes: 514 * 2 ** 30,
        startedAt: 200,
        changedAt: 300,
        measuredAt: 350,
      },
    });
    const result = await t.invoke();
    if (preservedChangeAt === 240) {
      expect(result).toMatchObject({ status: 'SUCCEEDED', phase: 'PARKED' });
      expect(t.effects).toContain('create-REPLAY');
    } else {
      expect(result).toMatchObject({ status: 'BLOCKED', reasonCode: 'GROWTH_UNVERIFIED' });
      expect(t.effects).toEqual([]);
    }
  },
  30000,
);
it('rejects replay of a locked 515 GiB source above the new ceiling before taking its lease', async () => {
  const t = await fixture();
  vi.stubEnv('MAX_WAL_GIB', '400');
  await t.lowerCeiling();
  const source = deployment(example.id, 'WAL#' + volumeId);
  await t.db.seed(source, {
    ...(await t.db.get<object>(source)).value,
    sourceSize: 515,
    performance: { size: 515, iops: 8000, throughput: 250 },
  });
  const baseline = await t.db.get(source);
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'WAL_CAP' });
  expect(t.effects).toEqual([]);
  expect(await t.db.get(source)).toEqual(baseline);
  expect((await t.db.get(deployment(example.id, 'LOCK#WAL#' + volumeId))).value).toBeUndefined();
  expect((await t.db.get(operation(t.ref, 'PREFLIGHT_REJECTED'))).value).toMatchObject({
    reasonCode: 'WAL_CAP',
  });
}, 30000);
it.each(['INSPECT', 'REPLAY'])(
  'holds a lower ceiling racing the %s copy lookup before CreateVolume',
  async (purpose) => {
    const t = await fixture();
    t.faults.lowerCeilingAt = purpose;
    const result = await t.invoke();
    expect(t.faults.lowerCeilingAt).toBe('');
    expect(t.effects).not.toContain('create-' + purpose);
    expect(t.volumes).toHaveLength(purpose === 'INSPECT' ? 1 : 2);
    expect(result).toMatchObject({ status: 'BLOCKED' });
  },
  30000,
);

it('keeps all five physical identities in the audit but opens only the three pending items after clone reconciliation', async () => {
  const t = await fixture('r0043', false, true);
  t.faults.lateReconcile = true;
  const outcome = await t.invoke();
  expect(outcome, JSON.stringify([outcome, t.effects])).toMatchObject({
    status: 'SUCCEEDED',
    phase: 'PARKED',
  });
  const r = await t.projection();
  expect(r.reconciledDigest).toBe(reconciliationDigest(r));
  expect((await t.db.get(operation(t.ref, 'DISPOSITION'))).value).toMatchObject({
    entries: expect.arrayContaining([
      expect.objectContaining({
        id: overlapQueue,
        physicalItems: 5,
        items: 3,
        replayed: '3',
        disposition: 'CLEARED',
      }),
    ]),
  });
  expect(t.effects.filter((x) => x === 'replay-wal-PREPARE_MOUNT')).toHaveLength(1);
  expect(t.effects.filter((x) => x === 'replay-wal-START_UNIT-collector')).toHaveLength(1);
}, 30000);
it.each(['wrongReconcile', 'failedReconcile', 'alteredProof'] as const)(
  'refuses any replay graph or start after %s',
  async (fault) => {
    const t = await fixture('r0043', false, true);
    t.faults[fault] = true;
    const outcome = await t.invoke();
    expect(outcome?.status).not.toBe('SUCCEEDED');
    expect(t.effects).not.toContain('graph');
    expect(t.effects.some((x) => x.startsWith('replay-wal-START'))).toBe(false);
    expect(t.effects.includes('create-REPLAY')).toBe(fault !== 'alteredProof');
    expect(t.volumes[0]?.State).toBe('available');
  },
  30000,
);
it('replays only approved queues on a second same-zone copy and preserves all evidence through clean detach', async () => {
  const t = await fixture();
  t.faults.lateScan = true;
  t.faults.lateDrain = true;
  const outcome = await t.invoke();
  expect(outcome, JSON.stringify([outcome, t.effects])).toMatchObject({
    status: 'SUCCEEDED',
    phase: 'PARKED',
  });
  expect(t.effects).toEqual([
    'launch',
    'create-INSPECT',
    'attach-' + inspection,
    'stage',
    'inspect-wal-copy',
    'unmount-wal',
    'detach-' + inspection,
    'create-REPLAY',
    'attach-' + clone,
    'replay-wal-PREPARE_MOUNT',
    'graph',
    'stage',
    'replay-wal-START_UNIT-forwarder',
    'replay-wal-START_UNIT-collector',
    'stop-collector',
    'stop-forwarder',
    'unmount-wal',
    'detach-' + clone,
  ]);
  expect(t.volumes.every((v) => v.State === 'available' && v.Attachments?.length === 0)).toBe(true);
  expect(await t.projection()).toMatchObject({
    authorized: false,
    phase: 'HELD',
    credentialVersions: { a: 8 },
    queues: [queueId('a', 'logs')],
  });
  expect((await t.db.get(deployment(example.id, 'BLOCK'))).value).toEqual({
    reasonCode: 'UNRELATED_ROLLOUT_HOLD',
  });
  expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
    parked: ['b'],
    disposition: 'PARKED',
  });
}, 30000);

const digests = ['releaseDigest', 'readerDigest', 'binaryDigest'] as const;
const runtimeFaults = [
  ...digests.flatMap((name) => [
    { row: 'WAL', name, missing: true },
    { row: 'WAL', name, missing: false },
    { row: 'START', name, missing: false },
  ]),
  { row: 'START', name: 'walRuntime', missing: true },
  { row: 'RELEASE', name: 'walRuntime', missing: true },
  { row: 'RELEASE', name: 'readerDigest', missing: false },
  { row: 'RELEASE', name: 'binaryDigest', missing: false },
  { row: 'RELEASE', name: 'releaseDigest', missing: false },
  { row: 'START', name: 'graphDigest', missing: false },
  { row: 'START', name: 'state', missing: false },
];
async function alterRuntime(
  t: Awaited<ReturnType<typeof fixture>>,
  fault: (typeof runtimeFaults)[number],
) {
  if (fault.row === 'RELEASE') {
    const key = releaseKey(example.id, revision);
    const value = structuredClone((await t.db.get<Release>(key)).value!);
    if (fault.missing) delete value.walRuntime;
    else if (fault.name === 'releaseDigest')
      value.candidate = { ...value.candidate, sha256: hash('substitution') };
    else if (fault.name === 'candidateVersion')
      value.candidate = { ...value.candidate, versionId: 'other-version' };
    else if (['versionId', 'objectKey', 'sourceRevision', 'version'].includes(fault.name))
      value.walRuntime!.reader = { ...value.walRuntime!.reader, [fault.name]: 'other-version' };
    else if (fault.name === 'readerDigest')
      value.walRuntime!.reader = { ...value.walRuntime!.reader, sha256: hash('substitution') };
    else
      value.walRuntime!.collector = {
        ...value.walRuntime!.collector,
        binarySha256: hash('substitution'),
      };
    await t.db.seed(key, value);
    return;
  }
  const writer = fault.row === 'START';
  const key = deployment(example.id, writer ? 'START#' + owner + '#writer' : 'WAL#' + volumeId);
  const value = structuredClone((await t.db.get<Record<string, unknown>>(key)).value!);
  if (fault.missing) delete value[fault.name];
  else if (fault.name === 'graphDigest') value.graphDigest = hash('other');
  else if (fault.name === 'state') value.state = 'RUNNING';
  else {
    const data = writer ? (value.walRuntime as Record<string, unknown>) : value;
    data[fault.name] = hash('substitution');
  }
  await t.db.seed(key, value);
}
it.each(runtimeFaults)(
  'rejects $row field $name drift (missing $missing) before taking the parked source lease',
  async (fault) => {
    const t = await fixture();
    const key = deployment(example.id, 'WAL#' + volumeId);
    await alterRuntime(t, fault);
    const baseline = await t.db.get(key);
    const reasonCode =
      fault.row === 'RELEASE' && fault.name === 'releaseDigest'
        ? 'MANIFEST_DRIFT'
        : 'RUNTIME_NOT_APPROVED';
    expect(await t.invoke()).toMatchObject({
      status: 'BLOCKED',
      reasonCode,
    });
    expect(t.effects).toEqual([]);
    expect(await t.db.get(key)).toEqual(baseline);
    expect((await t.db.get(deployment(example.id, 'LOCK#WAL#' + volumeId))).value).toBeUndefined();
    expect((await t.db.get(operation(t.ref, 'PREFLIGHT_REJECTED'))).value).toMatchObject({
      volumeId,
      sourceStamp: baseline.stamp,
      reasonCode,
    });
  },
  30000,
);

it.each([
  'wrongZone',
  'missingQueue',
  'changedIdentity',
  'substitutedItem',
  'missingReceipt',
] as const)(
  'quarantines %s evidence without a second writer',
  async (fault) => {
    const t = await fixture();
    t.faults[fault] = true;
    const outcome = await t.invoke();
    expect(outcome).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects.filter((x) => x === 'replay-wal-START_UNIT-collector')).toHaveLength(
      fault === 'missingReceipt' ? 1 : 0,
    );
    if (fault === 'substitutedItem') {
      expect(outcome?.reasonCode).toBe('UNRECONCILED_QUEUE');
      expect(t.effects).not.toContain('create-REPLAY');
      expect(t.effects).not.toContain('graph');
    }
    expect(t.volumes[0]?.State).toBe('available');
    expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
      recoveryStatus: 'QUARANTINED',
    });
  },
  30000,
);

async function successor(t: Awaited<ReturnType<typeof fixture>>, inspectHandoff = false) {
  const ref = { ...t.ref, attempt: 2 };
  const op = await t.db.get<OperationRow>(operationKey(t.ref));
  const arn = await resumeHandoff(
    { ...example, db: t.db, start: async () => 'execution-2' },
    op.value!,
    t.now(),
  );
  if (inspectHandoff)
    expect(await recoveryInventory(example, t.db, t.now())).toEqual({
      HeldRecoveryHosts: 0,
      UnresolvedRecoveryHosts: 0,
    });
  const handler = withDurableExecution(
    async (_event: unknown, ctx) => {
      const history = new History(
        ctx,
        t.now,
        () => 0,
        () => 120000,
      );
      return execute(history, example, t.db, ref, 'recoverWalVolume', arn, recover);
    },
    { defaultRetryStrategy: () => ({ shouldRetry: false }) },
  );
  const runner = new LocalDurableTestRunner({ handlerFunction: handler });
  const next = await runner.run({ payload: ref });
  expect(next.getStatus()).toBe('SUCCEEDED');
  return next.getResult();
}
async function reconciliationHandoff() {
  const t = await fixture('r0043', false, true);
  t.faults.lateReconcile = true;
  const usage = vi
    .spyOn(History.prototype, 'usage', 'get')
    .mockReturnValue({ operations: 12500, bytes: 500 });
  const first = await t.invoke();
  expect(first, JSON.stringify([first, t.effects])).toMatchObject({
    status: 'SUCCEEDED',
    phase: 'HANDOFF_REQUESTED',
  });
  expect((await t.db.get(operation(t.ref, 'HANDOFF#root#1'))).value).toMatchObject({
    phase: 'REPLAY_MOUNTED',
    copyId: clone,
  });
  expect(t.effects).not.toContain('graph');
  usage.mockRestore();
  t.advance(23 * 3600);
  return t;
}
it('adopts an outstanding clone reconciliation without mounting, pruning or starting twice', async () => {
  const t = await reconciliationHandoff();
  const second = await successor(t, true);
  expect(second, JSON.stringify([second, t.effects])).toMatchObject({
    status: 'SUCCEEDED',
    phase: 'PARKED',
  });
  for (const effect of ['replay-wal-PREPARE_MOUNT', 'replay-wal-START_UNIT-collector', 'graph'])
    expect(t.effects.filter((x) => x === effect)).toHaveLength(1);
}, 30000);

it.each(['REPLAY_MOUNTED', 'OPEN'] as const)(
  'retains disabled queues when the %s inspection changes during handoff',
  async (phase) => {
    for (const mode of ['omitted', 'cleared']) {
      const t = phase === 'REPLAY_MOUNTED' ? await reconciliationHandoff() : await handoff(false);
      const key = operation(t.ref, 'INSPECTION');
      const receipt = (await t.db.get<{ selection: { entries: { disposition: string }[] } }>(key))
        .value!;
      const entries = receipt.selection.entries;
      expect(entries.some((entry) => entry.disposition === 'PARKED')).toBe(true);
      receipt.selection.entries =
        mode === 'omitted'
          ? entries.filter((entry) => entry.disposition !== 'PARKED')
          : entries.map((entry) =>
              entry.disposition === 'PARKED' ? { ...entry, disposition: 'CLEARED' } : entry,
            );
      await t.db.seed(key, receipt);
      const starts = t.effects.filter((e) => e.includes('START_UNIT'));
      expect(await successor(t)).toMatchObject({ status: 'BLOCKED' });
      expect(t.effects.filter((e) => e.includes('START_UNIT'))).toEqual(starts);
      expect((await t.db.get(operation(t.ref, 'DISPOSITION'))).value).toBeUndefined();
    }
  },
  30000,
);

function afterProjection(
  t: Awaited<ReturnType<typeof fixture>>,
  phase: 'INSPECTED' | 'REPLAY_READY',
  callback: () => Promise<void>,
) {
  const write = t.db.write.bind(t.db);
  const inject = vi.fn(callback);
  t.db.write = async (changes) => {
    await write(changes);
    if (
      changes.some(
        (c) =>
          c.before.key.sk === 'RECOVERY#' + instanceId &&
          (c.after as { phase?: string })?.phase === phase,
      )
    ) {
      t.db.write = write;
      await inject();
    }
  };
  return inject;
}

it.each(['evidence', 'fence', 'preserve', 'interval', 'missing', 'batch', 'inspection'] as const)(
  'stops before a start on changed replay evidence in %s',
  async (fault) => {
    const t = await fixture('r0043', true, true);
    const changed = afterProjection(t, 'REPLAY_READY', async () => {
      if (fault === 'inspection') {
        const key = operation(t.ref, 'INSPECTION');
        const receipt = (await t.db.get<{ selection: { entries: { disposition: string }[] } }>(key))
          .value!;
        receipt.selection.entries = receipt.selection.entries.filter(
          (entry) => entry.disposition !== 'PARKED',
        );
        await t.db.seed(key, receipt);
      } else if (fault === 'missing' || fault === 'interval' || fault === 'batch') {
        const key = operation(t.ref, 'BASELINE');
        const row = (
          await t.db.get<{
            baseline?: { digest: string; queues: { deliveredBatches?: { ordinal: number }[] }[] };
          }>(key)
        ).value!;
        if (fault === 'missing') delete row.baseline;
        else if (fault === 'interval') row.baseline!.digest = hash('other');
        else
          row.baseline!.queues.find(
            (q) => q.deliveredBatches?.length,
          )!.deliveredBatches![0]!.ordinal += 1;
        await t.db.seed(key, row);
      } else {
        const update =
          fault === 'preserve'
            ? { preserveOnly: true }
            : fault === 'fence'
              ? { writerFence: 'ORDERLY' }
              : { evidenceDigest: hash('other') };
        await t.db.seed(recoveryApprovalKey(example.id, 'approval'), { ...t.proof, ...update });
      }
    });
    const outcome = await t.invoke();
    expect(changed).toHaveBeenCalledTimes(1);
    expect(t.effects.filter((e) => e.includes('START_UNIT'))).toEqual([]);
    expect(outcome).toMatchObject({ status: 'BLOCKED' });
    expect((await t.db.get(operation(t.ref, 'DISPOSITION'))).value).toBeUndefined();
  },
  30000,
);

it.each(['wrongInstanceType', 'wrongRootIops'] as const)(
  'fences recovery launch capacity drift at %s without claiming the source',
  async (fault) => {
    const t = await fixture();
    const source = deployment(example.id, 'WAL#' + volumeId);
    const baseline = await t.db.get(source);
    t.faults[fault] = true;
    expect(await t.invoke()).toMatchObject({
      status: 'BLOCKED',
      reasonCode: 'UNSAFE_RECOVERY_TEMPLATE',
    });
    expect(t.effects).toEqual([]);
    expect(await t.db.get(source)).toEqual(baseline);
    expect((await t.db.get(operation(t.ref, 'PREFLIGHT_REJECTED'))).value).toMatchObject({
      volumeId,
      reasonCode: 'UNSAFE_RECOVERY_TEMPLATE',
    });
  },
  30000,
);
async function handoff(scan: boolean) {
  const t = await fixture();
  t.faults.hold = !scan;
  t.faults.lateScan = scan;
  const usage = vi
    .spyOn(History.prototype, 'usage', 'get')
    .mockReturnValue({ operations: 12500, bytes: 500 });
  const first = await t.invoke();
  expect(first).toMatchObject({ status: 'SUCCEEDED', phase: 'HANDOFF_REQUESTED' });
  const receipt = await t.db.get(operation(t.ref, 'HANDOFF#root#1'));
  expect(receipt.value).toMatchObject({
    attempt: 1,
    phase: scan ? 'INSPECTING' : 'OPEN',
    copyId: scan ? inspection : clone,
  });
  const locks = await t.db.list<{ owner?: string }>(deployment(example.id, '').pk, 'LOCK#');
  expect(locks.every((row) => !row.value.owner)).toBe(true);
  expect(t.effects.filter((v) => v === 'replay-wal-START_UNIT-collector')).toHaveLength(
    scan ? 0 : 1,
  );
  usage.mockRestore();
  t.faults.hold = false;
  t.advance(23 * 3600);
  return t;
}
it('refuses a stale start approval before acquiring the parked WAL lease', async () => {
  const t = await fixture();
  await t.db.seed(recoveryApprovalKey(example.id, 'approval'), { ...t.proof, startId: 'previous' });
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'RUNTIME_NOT_APPROVED' });
  expect((await t.db.get(deployment(example.id, 'LOCK#WAL#' + volumeId))).value).toBeUndefined();
  expect(t.effects).toEqual([]);
}, 30000);
it.each(runtimeFaults)(
  'refuses a handoff with $row field $name drift (missing $missing) before starting delivery',
  async (fault) => {
    const t = await handoff(true);
    await alterRuntime(t, fault);
    expect(await successor(t)).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects).not.toContain('replay-wal-START_UNIT-collector');
  },
  30000,
);
it.each([
  ...runtimeFaults,
  ...['candidateVersion', 'versionId', 'objectKey', 'sourceRevision', 'version'].map((name) => ({
    row: 'RELEASE',
    name,
    missing: false,
  })),
])(
  'refuses $row field $name drift (missing $missing) after REPLAY_READY and before sending START_UNIT',
  async (fault) => {
    const t = await fixture();
    const injected = afterProjection(t, 'REPLAY_READY', () => alterRuntime(t, fault));
    const result = await t.invoke();
    expect(injected).toHaveBeenCalledTimes(1);
    expect(t.effects).not.toContain('replay-wal-START_UNIT-collector');
    expect(result).toMatchObject({ status: 'BLOCKED' });
  },
  30000,
);
it.each(['INSPECTING', 'OPEN'])(
  'a linked successor adopts the same %s process and releases all copies without restarting',
  async (phase) => {
    const t = await handoff(phase === 'INSPECTING');
    const result = await successor(t, true);
    expect(result).toMatchObject({ status: 'SUCCEEDED', phase: 'PARKED' });
    expect(await t.projection()).toMatchObject({
      attempt: 2,
      phase: 'HELD',
      authorized: false,
      cleanupRequired: true,
      billable: true,
    });
    for (const effect of [
      'launch',
      'inspect-wal-copy',
      'replay-wal-PREPARE_MOUNT',
      'replay-wal-START_UNIT-collector',
      'replay-wal-START_UNIT-forwarder',
      'stop-collector',
      'stop-forwarder',
      'detach-' + inspection,
      'detach-' + clone,
    ])
      expect(t.effects.filter((e) => e === effect)).toHaveLength(1);
  },
  30000,
);
it.each(['route', 'projection', 'process', 'sender-regression'])(
  'quarantines a %s change during observation transfer without granting another start',
  async (fault) => {
    const t = await handoff(false);
    const r = await t.projection();
    if (fault === 'route')
      await t.seed('ROUTES', { phase: 'OPEN', routeGeneration: 9, allowed: ['main'] });
    if (fault === 'projection')
      await t.seed('RECOVERY#' + instanceId, { ...r, replayVolumeId: inspection });
    if (fault === 'sender-regression') t.faults.regression = true;
    if (fault === 'process') {
      const key = startKey(example.id, instanceId, r.startId!);
      const p = (await t.db.get<StartPermit>(key)).value!;
      await t.db.seed(key, { ...p, processStart: 'changed' });
    }
    expect(await successor(t)).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects.filter((e) => e === 'replay-wal-START_UNIT-collector')).toHaveLength(1);
    expect(t.effects).not.toContain('detach-' + clone);
    expect(await t.projection()).toMatchObject({
      phase: 'HELD',
      authorized: false,
      result: 'QUARANTINED',
    });
  },
  30000,
);

it.each(['rollback', 'unresolved'] as const)(
  'blocks a sender %s even when all queue depths are zero',
  async (fault) => {
    const t = await fixture();
    t.faults[fault] = true;
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects).not.toContain('detach-' + clone);
    expect((await t.db.get(operation(t.ref, 'DISPOSITION'))).value).toBeUndefined();
  },
  30000,
);

it.each(['confirmed', 'missing', 'changed baseline', 'changed inspection'] as const)(
  'reconciles a %s previous receipt before authorizing a second approved operation',
  async (previous) => {
    const t = await fixture();
    const key = deployment(example.id, 'WAL#' + volumeId);
    const source = (await t.db.get<object>(key)).value!;
    const id = queueId('a', 'logs');
    const prior = { deploymentId: example.id, operationId: 'completed' };
    const receiptDigest = hash('prior-closed');
    await t.db.seed(key, {
      ...source,
      parked: ['b'],
      protectedBy: prior.operationId,
      lastRecovery: prior.operationId,
      recoveryStatus: 'PARKED',
      recoveredQueues: {
        [id]: {
          operationId: prior.operationId,
          itemDigest: identities(id, 3),
          items: 3,
          receiptDigest,
        },
      },
    });
    await t.db.seed(operationKey(prior), {
      ...prior,
      phase: 'SUCCEEDED',
      request: { kind: 'recover', volumeId },
      outcome: { status: 'SUCCEEDED' },
    });
    if (previous !== 'missing')
      await t.db.seed(operation(prior, 'DISPOSITION'), {
        snapshotId,
        sourceVolumeId: volumeId,
        receiptDigest,
        baselineDigest: t.proof.evidenceDigest,
        entries: [
          {
            ...t.rows.find((q) => q.id === id),
            itemDigest: identities(id, 3),
            disposition: 'CLEARED',
            replayed: '3',
          },
        ],
      });
    const updated = previous.startsWith('changed')
      ? afterProjection(t, 'INSPECTED', async () => {
          const ref = operation(t.ref, previous === 'changed baseline' ? 'BASELINE' : 'INSPECTION');
          const receipt = await t.db.get<object>(ref);
          await t.db.seed(ref, { ...receipt.value, snapshotId: 'snap-99999999999999999' });
        })
      : undefined;
    const result = await t.invoke();
    if (updated) {
      expect(updated).toHaveBeenCalledTimes(1);
      expect((await t.db.get(operation(t.ref, 'DISPOSITION'))).value).toBeUndefined();
    }
    expect(result).toMatchObject(
      previous === 'confirmed' ? { status: 'SUCCEEDED', phase: 'PARKED' } : { status: 'BLOCKED' },
    );
    expect(t.effects).not.toContain('create-REPLAY');
    expect(t.effects).not.toContain('replay-wal-START_UNIT-collector');
  },
  30000,
);

it.each([
  null,
  { version: 0 },
  { version: 4 },
  { version: '$Latest' },
  { generation: 10 },
  { templateId: 'lt-22222222222222222' },
])(
  'rejects stale or missing recovery template registration %# before launch',
  async (patch) => {
    const t = await fixture();
    const source = deployment(example.id, 'WAL#' + volumeId);
    const baseline = await t.db.get(source);
    const key = deployment(example.id, 'INVENTORY');
    const inventory = (await t.db.get<object>(key)).value!;
    await t.db.seed(key, {
      ...inventory,
      replay: patch && { templateId: template, version: 3, generation: 9, ...patch },
    });
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects).toEqual([]);
    expect(await t.db.get(source)).toEqual(baseline);
    expect((await t.db.get(deployment(example.id, 'LOCK#WAL#' + volumeId))).value).toBeUndefined();
    expect((await t.db.get(operation(t.ref, 'QUARANTINE'))).value).toBeUndefined();
    expect((await t.db.get(operation(t.ref, 'PREFLIGHT_REJECTED'))).value).toMatchObject({
      approvalId: 'approval',
      volumeId,
    });
  },
  30000,
);

function onClaim(t: Awaited<ReturnType<typeof fixture>>, after: () => Promise<void>) {
  const { db } = t;
  const write = db.write.bind(db);
  db.write = async (changes) => {
    await write(changes);
    if (
      changes.some(
        (c) =>
          c.before.key.sk === 'WAL#' + volumeId &&
          (c.after as { recoveryStatus?: string })?.recoveryStatus === 'RECOVERING',
      )
    ) {
      db.write = write;
      await after();
    }
  };
}

function onLaunchPhase(
  t: Awaited<ReturnType<typeof fixture>>,
  phase: 'PREPARED' | 'ISSUING',
  after: () => Promise<void>,
) {
  const { db } = t;
  const write = db.write.bind(db);
  db.write = async (changes) => {
    await write(changes);
    if (
      changes.some((c) => {
        const action = c.after as { verb?: string; phase?: string } | undefined;
        return action?.verb === 'run-recovery' && action.phase === phase;
      })
    ) {
      db.write = write;
      await after();
    }
  };
}

async function changeReplayPolicy(
  t: Awaited<ReturnType<typeof fixture>>,
  fault: 'short expiry' | 'different AMI' | 'missing policy',
) {
  const key = deployment(example.id, 'HOST_POLICY#wal-replay');
  const row = await t.db.get<HostPolicy>(key);
  if (fault === 'missing policy') return t.db.write([{ before: row, after: null }]);
  const policy = row.value!;
  if (fault === 'different AMI')
    return t.db.seed(key, { ...policy, amiId: 'ami-22222222222222222' });
  // Match the wall-clock guard to the harness clock. This proof is still
  // current but cannot cover the 60-second worker authorization margin.
  const wall = Date.now;
  const offset = wall() - t.now() * 1000;
  vi.spyOn(Date, 'now').mockImplementation(() => wall() - offset);
  const inventory = deployment(example.id, 'INVENTORY');
  const installed = (await t.db.get<{ policies: HostPolicy[] }>(inventory)).value!;
  const shortened = {
    ...policy,
    runtimeProof: { ...policy.runtimeProof!, expiresAt: t.now() + 30 },
  };
  await t.db.seed(inventory, {
    ...installed,
    policies: installed.policies.map((p) => (p.role === 'wal-replay' ? shortened : p)),
  });
  await t.db.seed(key, shortened);
}

it.each([
  'short expiry',
  'different AMI',
  'missing policy',
  'historical binary',
  'historical release',
] as const)(
  'rejects a replay runtime mismatch before acquiring the source lease for %s',
  async (fault) => {
    const t = await fixture();
    const source = deployment(example.id, 'WAL#' + volumeId);
    if (fault === 'historical binary' || fault === 'historical release')
      await t.db.seed(source, {
        ...(await t.db.get<object>(source)).value,
        [fault === 'historical binary' ? 'binaryDigest' : 'releaseDigest']: hash('old'),
      });
    else await changeReplayPolicy(t, fault);
    const baseline = await t.db.get(source);
    expect(await t.invoke()).toMatchObject({
      status: 'BLOCKED',
      reasonCode: 'RUNTIME_NOT_APPROVED',
    });
    expect(t.effects).toEqual([]);
    expect(await t.db.get(source)).toEqual(baseline);
    expect((await t.db.get(deployment(example.id, 'LOCK#WAL#' + volumeId))).value).toBeUndefined();
    expect((await t.db.get(operation(t.ref, 'QUARANTINE'))).value).toBeUndefined();
    expect((await t.db.get(operation(t.ref, 'PREFLIGHT_REJECTED'))).value).toMatchObject({
      volumeId,
      sourceStamp: baseline.stamp,
      reasonCode: 'RUNTIME_NOT_APPROVED',
    });
  },
  30000,
);

it('guards replay once when the authorized and historical release are identical', async () => {
  const t = await fixture(revision);
  expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'PARKED' });
  expect(t.effects.filter((effect) => effect === 'launch')).toHaveLength(1);
  expect(await t.projection()).toMatchObject({
    authorizationRevision: revision,
    authorizationDigest: t.proof.manifestDigest,
    credentialVersions: { a: 7 },
    phase: 'HELD',
  });
}, 30000);

it.each([
  'short approval',
  'approval at margin',
  'wrong digest',
  'ineligible release',
  'mismatched release',
  'missing release',
  'missing policy',
  'closed policy',
  'wrong generation',
  'withdrawn route',
] as const)(
  'rejects invalid replay authorization before acquiring the source lease for %s',
  async (fault) => {
    const t = await fixture();
    const source = deployment(example.id, 'WAL#' + volumeId);
    const baseline = await t.db.get(source);
    const release = await t.db.get<Release>(releaseKey(example.id, t.proof.authorizationRevision));
    const routes = await t.db.get<Routes>(deployment(example.id, 'ROUTES'));
    if (fault === 'missing release' || fault === 'missing policy') {
      await t.db.write([{ before: fault === 'missing release' ? release : routes, after: null }]);
    } else if (fault === 'short approval' || fault === 'approval at margin') {
      await t.db.seed(release.key, {
        ...release.value,
        approvalExpiresAt: t.now() + (fault === 'short approval' ? 30 : 60),
      });
    } else if (fault === 'wrong digest') {
      await t.db.seed(release.key, {
        ...release.value,
        candidate: { ...release.value!.candidate, sha256: hash('other') },
      });
    } else if (fault === 'ineligible release') {
      await t.db.seed(release.key, { ...release.value, eligible: ['main', 'b'] });
    } else if (fault === 'mismatched release') {
      await t.db.seed(release.key, { ...release.value, durability: 'msk' });
    } else {
      const patch = {
        'closed policy': { phase: 'CLOSED' },
        'wrong generation': { routeGeneration: t.proof.routeGeneration + 1 },
        'withdrawn route': { allowed: ['main'] },
      };
      await t.db.seed(routes.key, { ...routes.value, ...patch[fault] });
    }
    const reasonCode =
      fault === 'missing release'
        ? 'UNREGISTERED_RELEASE'
        : fault === 'mismatched release'
          ? 'RELEASE_MISMATCH'
          : 'REPLAY_REVOKED';
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode });
    expect(t.effects).toEqual([]);
    expect(await t.db.get(source)).toEqual(baseline);
    expect((await t.db.get(deployment(example.id, 'LOCK#WAL#' + volumeId))).value).toBeUndefined();
    expect((await t.db.get(operation(t.ref, 'QUARANTINE'))).value).toBeUndefined();
    expect((await t.db.get(operation(t.ref, 'PREFLIGHT_REJECTED'))).value).toEqual({
      volumeId,
      approvalId: request.approvalId,
      sourceStamp: baseline.stamp,
      attempt: t.ref.attempt,
      reasonCode,
    });
  },
  30000,
);

it.each(['claimed', 'routes revoked', 'PREPARED', 'before issue transaction', 'ISSUING'] as const)(
  'preserves quarantine for a replay authorization change after claim at %s',
  async (phase) => {
    const t = await fixture();
    const source = deployment(example.id, 'WAL#' + volumeId);
    const release = await t.db.get<Release>(releaseKey(example.id, t.proof.authorizationRevision));
    const revoke = () =>
      t.db.seed(release.key, { ...release.value, approvalExpiresAt: t.now() + 30 });
    const withdrawRoute = async () => {
      const routes = await t.db.get<Routes>(deployment(example.id, 'ROUTES'));
      await t.db.seed(routes.key, { ...routes.value, allowed: ['main'] });
    };
    const conflicts: string[] = [];
    if (phase === 'claimed') onClaim(t, revoke);
    else if (phase === 'routes revoked') onClaim(t, withdrawRoute);
    else if (phase === 'before issue transaction') {
      const write = t.db.write.bind(t.db);
      t.db.write = async (changes) => {
        if (
          changes.some((c) => c.before.key.sk === 'RECOVERY_LAUNCH#' + t.ref.operationId && c.after)
        ) {
          t.db.write = write;
          await withdrawRoute();
          return write(changes).catch((error: unknown) => {
            if (error instanceof Error) conflicts.push(error.message);
            throw error;
          });
        }
        await write(changes);
      };
    } else onLaunchPhase(t, phase, revoke);
    expect(await t.invoke()).toMatchObject({
      status: 'BLOCKED',
      reasonCode: 'REPLAY_REVOKED',
    });
    // A transaction conflict triggers a fresh authorization read. The retry
    // must see the changed route and stop without issuing a launch.
    expect(conflicts).toEqual(phase === 'before issue transaction' ? ['CONFLICT'] : []);
    expect(t.effects).toEqual(phase === 'ISSUING' ? ['launch'] : []);
    expect((await t.db.get(operation(t.ref, 'PREFLIGHT_REJECTED'))).value).toBeUndefined();
    expect((await t.db.get(source)).value).toMatchObject({
      protectedBy: t.ref.operationId,
      disposition: 'RETAINED',
      recoveryStatus: 'QUARANTINED',
    });
    expect((await t.db.get(deployment(example.id, 'LOCK#WAL#' + volumeId))).value).toMatchObject({
      owner: t.ref.operationId,
    });
  },
  30000,
);

it('rejects an approval with a different historical reader digest before the WAL claim', async () => {
  const t = await fixture();
  const source = deployment(example.id, 'WAL#' + volumeId);
  const baseline = await t.db.get(source);
  await t.db.seed(recoveryApprovalKey(example.id, 'approval'), {
    ...t.proof,
    readerDigest: hash('different-reader'),
  });
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'UNQUALIFIED_READER' });
  expect(t.effects).toEqual([]);
  expect(await t.db.get(source)).toEqual(baseline);
  expect((await t.db.get(operation(t.ref, 'PREFLIGHT_REJECTED'))).value).toMatchObject({
    volumeId,
    reasonCode: 'UNQUALIFIED_READER',
  });
}, 30000);
it.each([
  'valid',
  'capacity',
  'routes',
  'claimed',
  'PREPARED',
  'ISSUING',
  'previously parked',
] as const)(
  'checks an independently preserved crash source before replay, %s',
  async (phase) => {
    const t = await fixture('r0043', true);
    const source = deployment(example.id, 'WAL#' + volumeId);
    if (phase === 'previously parked') {
      const row = await t.db.get<object>(source);
      await t.db.seed(source, {
        ...row.value,
        lastRecovery: 'previous-attempt',
        protectedBy: 'previous-attempt',
        recoveryStatus: 'PARKED',
      });
    }
    const baseline = await t.db.get(source);
    if (phase === 'capacity' || phase === 'previously parked') t.faults.wrongRootIops = true;
    if (phase === 'routes')
      await t.seed('ROUTES', { phase: 'OPEN', allowed: ['main'], routeGeneration: 8 });
    const drift = () => changeReplayPolicy(t, 'short expiry');
    if (phase === 'claimed') onClaim(t, drift);
    if (phase === 'PREPARED' || phase === 'ISSUING') onLaunchPhase(t, phase, drift);
    const outcome = await t.invoke();
    if (phase === 'valid') {
      expect(outcome).toMatchObject({ status: 'SUCCEEDED', phase: 'PARKED' });
      expect(t.effects.filter((x) => x === 'launch')).toHaveLength(1);
      return;
    }
    expect(outcome?.status).toBe('BLOCKED');
    const uncertain = phase === 'ISSUING';
    expect(t.effects).toEqual(uncertain ? ['launch'] : []);
    for (const resource of ['HOST#' + owner, 'HOST#' + instanceId, 'WAL#' + volumeId]) {
      const lease = await t.db.get<{ owner?: string }>(deployment(example.id, 'LOCK#' + resource));
      expect(lease.value?.owner).toBe(
        uncertain && resource !== 'HOST#' + owner ? t.ref.operationId : undefined,
      );
    }
    const result = await t.db.get(source);
    const receipt = await t.db.get(operation(t.ref, 'PREFLIGHT_REJECTED'));
    if (uncertain) {
      expect(receipt.value).toBeUndefined();
      expect(result.value).toMatchObject({
        recoveryStatus: 'QUARANTINED',
        protectedBy: t.ref.operationId,
      });
    } else {
      expect(result.value).toEqual(baseline.value);
      expect(receipt.value).toMatchObject({ sourceStamp: baseline.stamp, volumeId });
    }
  },
  30000,
);

it.each(['claimed', 'PREPARED', 'ISSUING'] as const)(
  'withdraws a replay runtime rejection only for a provably unissued worker at %s',
  async (phase) => {
    const t = await fixture();
    const source = deployment(example.id, 'WAL#' + volumeId);
    const lock = deployment(example.id, 'LOCK#WAL#' + volumeId);
    const baseline = await t.db.get(source);
    const drift = () =>
      changeReplayPolicy(t, phase === 'claimed' ? 'different AMI' : 'short expiry');
    if (phase === 'claimed') onClaim(t, drift);
    else onLaunchPhase(t, phase, drift);
    expect(await t.invoke()).toMatchObject({
      status: 'BLOCKED',
      reasonCode: 'RUNTIME_NOT_APPROVED',
    });
    const rejection = (await t.db.get(operation(t.ref, 'PREFLIGHT_REJECTED'))).value;
    const current = (await t.db.get(source)).value;
    if (phase === 'ISSUING') {
      expect(t.effects).toEqual(['launch']);
      expect(rejection).toBeUndefined();
      expect(current).toMatchObject({
        protectedBy: t.ref.operationId,
        disposition: 'RETAINED',
        recoveryStatus: 'QUARANTINED',
      });
      expect((await t.db.get(lock)).value).toMatchObject({ owner: t.ref.operationId });
      return;
    }
    expect(t.effects).toEqual([]);
    expect(current).toEqual(baseline.value);
    expect((await t.db.get<{ owner?: string }>(lock)).value?.owner).toBeUndefined();
    expect((await t.db.get(operation(t.ref, 'QUARANTINE'))).value).toBeUndefined();
    expect(rejection).toMatchObject({
      volumeId,
      sourceStamp: baseline.stamp,
      reasonCode: 'RUNTIME_NOT_APPROVED',
    });
    if (phase === 'PREPARED')
      expect((await t.db.list(operation(t.ref, '').pk, 'ACTION#')).map((r) => r.value)).toEqual([
        expect.objectContaining({
          phase: 'FAILED',
          result: { unissued: true, code: 'RUNTIME_NOT_APPROVED' },
        }),
      ]);
  },
  30000,
);

it.each(['before-claim', 'at-launch', 'reserved'] as const)(
  'allows a separately approved retry after template rejection %s',
  async (fault) => {
    const t = await fixture(),
      { db } = t;
    const key = deployment(example.id, 'INVENTORY'),
      source = deployment(example.id, 'WAL#' + volumeId);
    const inventory = (await db.get<object>(key)).value!,
      baseline = (await db.get(source)).value;
    const drift = () =>
      db.seed(key, { ...inventory, replay: { templateId: template, version: 4, generation: 9 } });
    if (fault === 'before-claim') await drift();
    else if (fault === 'at-launch') onClaim(t, drift);
    else onLaunchPhase(t, 'PREPARED', drift);
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects).toEqual([]);
    expect((await db.get(source)).value).toEqual(baseline);
    expect(
      (await db.get<{ owner?: string }>(deployment(example.id, 'LOCK#WAL#' + volumeId))).value
        ?.owner,
    ).toBeUndefined();
    expect((await db.get(operation(t.ref, 'PREFLIGHT_REJECTED'))).value).toMatchObject({
      approvalId: 'approval',
      volumeId,
    });
    if (fault === 'reserved')
      expect((await db.list(operation(t.ref, '').pk, 'ACTION#')).map((r) => r.value)).toEqual([
        expect.objectContaining({
          phase: 'FAILED',
          result: expect.objectContaining({ unissued: true }),
        }),
      ]);
    await db.seed(key, inventory);
    const retry = await harness(
      'recoverWalVolume',
      { ...request, approvalId: 'second' },
      recover,
      example,
      db,
      'corrected',
    );
    await db.seed(recoveryApprovalKey(example.id, 'second'), {
      ...t.proof,
      operationId: retry.ref.operationId,
      approvalId: 'second',
      document: { key: 'approvals/recovery/second.json', versionId: 'v2', sha256: hash('second') },
    });
    const result = await retry.invoke();
    expect(result, JSON.stringify(result)).toMatchObject({ status: 'SUCCEEDED' });
    expect(t.effects.filter((e) => e === 'launch')).toHaveLength(1);
    expect((await db.get(operationKey(t.ref))).value).toMatchObject({ phase: 'BLOCKED' });
  },
  30000,
);

it.each(['launch', 'worker', 'source', 'outstanding', 'issued'] as const)(
  'retains the original on a late template rejection with ambiguous %s evidence',
  async (fault) => {
    const t = await fixture(),
      { db, ref } = t;
    const source = deployment(example.id, 'WAL#' + volumeId);
    const lock = deployment(example.id, 'LOCK#WAL#' + volumeId);
    const inventory = deployment(example.id, 'INVENTORY');
    onClaim(t, async () => {
      if (fault === 'launch')
        await t.seed('RECOVERY_LAUNCH#' + ref.operationId, { phase: 'ISSUING' });
      if (fault === 'worker')
        await db.seed(operation(ref, 'WORKER'), { instanceId, sourceVolumeId: volumeId });
      if (fault === 'source')
        await db.seed(source, { ...(await db.get<object>(source)).value, reasonCode: 'DRIFT' });
      if (fault === 'outstanding')
        await db.seed(lock, { ...(await db.get<object>(lock)).value, outstanding: ['other'] });
      if (fault === 'issued') {
        const id =
          'launch-worker-' +
          hash(
            JSON.stringify([example.id, ref.operationId, ref.workId, ref.attempt, 'launch-worker']),
          ).slice(0, 32);
        await db.seed(operation(ref, 'ACTION#' + id), { phase: 'ISSUING', actionId: id });
      }
      await db.seed(inventory, {
        ...(await db.get<object>(inventory)).value,
        replay: { templateId: template, version: 4, generation: 9 },
      });
    });
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects).toEqual([]);
    expect((await db.get(operation(ref, 'PREFLIGHT_REJECTED'))).value).toBeUndefined();
    expect((await db.get(source)).value).toMatchObject({
      disposition: 'RETAINED',
      protectedBy: ref.operationId,
      recoveryStatus: 'QUARANTINED',
    });
    expect((await db.get(lock)).value).toMatchObject({ owner: ref.operationId });
  },
  30000,
);

it.each([
  'lost-response',
  'unknown',
  'service-id',
  'host-lock',
  'registered',
  'quarantined',
] as const)(
  'tracks the worker outside registration without granting cleanup on %s',
  async (fault) => {
    const t = await fixture(),
      { db, ref } = t;
    const launchKey = deployment(example.id, 'RECOVERY_LAUNCH#' + ref.operationId);
    t.faults.wrongZone = fault === 'lost-response';
    t.faults.unknownInstance = fault === 'unknown' || fault === 'service-id';
    t.faults.launchReply = fault === 'service-id';
    t.faults.missingQueue = fault === 'quarantined';
    if (fault === 'host-lock')
      await t.seed('LOCK#HOST#' + instanceId, {
        generation: 3,
        owner: 'another',
        expiresAt: t.now() + 120,
      });
    const result = await t.invoke();
    expect(result).toMatchObject({ status: fault === 'registered' ? 'SUCCEEDED' : 'BLOCKED' });
    const issued = t.atLaunch();
    expect(issued).toMatchObject({
      token: expect.stringMatching(/^[0-9a-f]{64}$/),
      action: { phase: 'ISSUING', verb: 'run-recovery' },
      launch: {
        phase: 'ISSUING',
        operationId: ref.operationId,
        approvalId: 'approval',
        sourceVolumeId: volumeId,
        snapshotId,
        az,
        templateId: template,
        templateVersion: 3,
        generation: 9,
        subnet,
        group: sg,
        profile,
        ami,
      },
    });
    const { token, launch } = issued as { token: string; launch: { launchToken: string } };
    expect(launch.launchToken).toBe(token);
    const registered = fault === 'registered' || fault === 'quarantined';
    const observed = registered || fault === 'host-lock';
    const marker = (await db.get(launchKey)).value;
    expect(marker).toMatchObject({
      ...launch,
      phase: registered ? 'REGISTERED' : observed ? 'OBSERVED' : 'ISSUING',
      ...(observed || fault === 'lost-response' ? { instanceId } : {}),
    });
    if (t.faults.unknownInstance) sdkSend(compute(example)).mockResolvedValue({ Reservations: [] });
    const version = db.version;
    expect(await recoveryInventory(example, db, t.now())).toEqual({
      HeldRecoveryHosts: fault === 'unknown' ? 0 : 1,
      UnresolvedRecoveryHosts: fault === 'registered' ? 0 : 1,
    });
    expect(db.version).toBe(version);
    if (!registered) {
      expect(t.effects).toEqual(['launch']);
      expect((await db.get(operation(ref, 'WORKER'))).value).toBeUndefined();
      expect(
        (await db.get(deployment(example.id, 'RECOVERY#' + instanceId))).value,
      ).toBeUndefined();
      expect((await db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
        recoveryStatus: 'QUARANTINED',
      });
      expect((await db.get(operation(ref, 'PREFLIGHT_REJECTED'))).value).toBeUndefined();
    }
    if (fault === 'lost-response') {
      sdkSend(compute(example)).mockResolvedValue({ Reservations: [] });
      expect(await recoveryInventory(example, db, t.now())).toEqual({
        HeldRecoveryHosts: 1,
        UnresolvedRecoveryHosts: 1,
      });
      expect(db.version).toBe(version);
    }
  },
  30000,
);

it('never overwrites a conflicting worker launch or issues a second request', async () => {
  const t = await fixture();
  const key = deployment(example.id, 'RECOVERY_LAUNCH#' + t.ref.operationId);
  const prior = { launchToken: hash('previous'), phase: 'ISSUING' };
  await t.db.seed(key, prior);
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
  expect(t.effects).toEqual([]);
  expect((await t.db.get(key)).value).toEqual(prior);
  expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
    recoveryStatus: 'QUARANTINED',
  });
}, 30000);

it('refuses a changed launch identity after EC2 verification but before registration', async () => {
  const t = await fixture();
  const { db, ref } = t;
  const launchKey = deployment(example.id, 'RECOVERY_LAUNCH#' + ref.operationId);
  const write = db.write.bind(db);
  db.write = async (changes) => {
    await write(changes);
    if (
      !changes.some(
        (c) =>
          c.before.key.sk === launchKey.sk && (c.after as { phase?: string })?.phase === 'OBSERVED',
      )
    )
      return;
    db.write = write;
    await db.seed(launchKey, { ...(await db.get<object>(launchKey)).value, instanceId: owner });
  };
  expect(await t.invoke()).toMatchObject({
    status: 'BLOCKED',
    reasonCode: 'RECOVERY_LAUNCH_CHANGED',
  });
  expect(t.effects).toEqual(['launch']);
  expect((await db.get(operation(ref, 'WORKER'))).value).toBeUndefined();
  expect((await db.get(deployment(example.id, 'RECOVERY#' + instanceId))).value).toBeUndefined();
  expect((await db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
    recoveryStatus: 'QUARANTINED',
  });
}, 30000);
