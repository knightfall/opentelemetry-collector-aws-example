import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { afterAll, afterEach, beforeAll, expect, it, vi } from 'vitest';
import {
  CreateSnapshotCommand,
  DescribeInstancesCommand,
  DescribeVolumesModificationsCommand,
  type VolumeModification,
  DescribeSnapshotsCommand,
  DescribeLockedSnapshotsCommand,
  LockSnapshotCommand,
  type Tag,
  type Volume,
  EC2Client,
  AttachVolumeCommand,
  DetachVolumeCommand,
  CreateVolumeCommand,
  CreateTagsCommand,
  RebootInstancesCommand,
  DescribeVolumesCommand,
} from '@aws-sdk/client-ec2';
import { STSClient, AssumeRoleCommand } from '@aws-sdk/client-sts';
import { createChild } from '../../automation/dispatch.js';
import { execute, type Flow } from '../../automation/runtime.js';
import { Blocked } from '../../automation/contracts.js';
import * as drain from '../../automation/drain.js';
import * as metrics from '../../automation/metrics.js';
import * as quotas from '../../automation/quotas.js';
import * as starts from '../../automation/start.js';
import * as commands from '../../automation/ssm.js';
import { harness, example } from './harness.js';
import { MemoryStore } from '../automation/memory.js';
import { recoveryApprovalKey } from '../../automation/recovery-approval.js';
import { recover } from '../../automation/recoverWalVolume.js';
import {
  deployment,
  hash,
  operationKey,
  releaseKey,
  type WorkflowInput,
} from '../../automation/contracts.js';
import { preserveId } from '../../automation/monitor-wal.js';
import * as disks from '../../automation/compute.js';
import * as admission from '../../automation/admission.js';
import { COLLECTOR_LOCK } from '../../lib/releases/collector-lock.js';
import type { WalRecord } from '../../automation/growth.js';
import { expand } from '../../automation/expandWalVolume.js';

// The controller uses the SDK's promise overload, never its callback overload.
const sdkSend = (client: object) =>
  vi.spyOn(client as { send(command: { input: unknown }): Promise<unknown> }, 'send');
beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});

const volumeId = 'vol-1234567890abcdef0',
  instanceId = 'i-0123456789abcdef0';
const snapshotId = 'snap-1234567890abcdef0',
  az = 'ap-southeast-2a';
const bootId = '12345678-0123-4567-89ab-cdef01234567',
  uuid = '89abcdef-0123-4567-89ab-cdef01234567';
const writer = 'writer',
  revision = 'r0041',
  protection = 'termination';
const wal: WalRecord = {
  volumeId,
  owner: instanceId,
  az,
  uuid,
  createdAt: 100,
  attachedAt: 110,
  unmountedAt: 350,
  protectedBy: protection,
  startId: writer,
  disposition: 'PARKED',
  mappingGeneration: 1,
  queueGeneration: 1,
  revision,
  parked: ['a'],
  lastDispositionAt: 320,
  gateDigest: hash('gate'),
  journalDigest: hash('receipts'),
};
const preserve = { kind: 'preserve' as const, volumeId, instanceId };
const request = { kind: 'recover' as const, volumeId, approvalId: 'approval' };
const proof = {
  ...request,
  schemaVersion: 1,
  deploymentId: example.id,
  operationId: 'test-operation',
  account: example.account,
  region: example.region,
  startId: writer,
  revision,
  manifestDigest: hash('manifest'),
  readerDigest: hash('reader'),
  authorizationRevision: 'r0043',
  authorizationDigest: hash('new'),
  routeGeneration: 8,
  routes: ['a'],
  writerFence: 'ORDERLY',
  issuedAt: 1699999990,
  expiresAt: 1700005000,
  evidenceDigest: wal.journalDigest,
  document: { key: 'approvals/recovery/approval.json', versionId: 'v1', sha256: hash('proof') },
};
async function setup(input: WorkflowInput = preserve, flow: Flow = recover) {
  const db = new MemoryStore();
  const op = input.kind === 'preserve' ? preserveId(example, wal) : 'test-operation';
  const t = await harness('recoverWalVolume', input, flow, example, db, op);
  await t.seed('WAL#' + volumeId, wal);
  await t.seed('INVENTORY', {
    ...example,
    buffer: { durability: 'ebs', walGiB: 343, maxWalGiB: 700, iops: 6000, throughputMiBps: 250 },
    policy: { costCeilingRef: 'cost' },
    policies: [{ role: 'ebs-ingress' }, { role: 'wal-replay' }],
  });
  await t.seed('START#' + instanceId + '#' + writer, {
    state: 'STOPPED',
    instanceId,
    startId: writer,
    bootId,
    revision,
    volumeId,
    filesystemUuid: uuid,
    unit: 'collector',
    routes: ['main', 'a'],
    queueGeneration: 1,
    invocationId: 'a'.repeat(32),
    processStart: '1234',
  });
  await t.seed('DRAIN#' + instanceId + '#' + protection, {
    instanceId,
    operationId: protection,
    role: 'ingress',
    startId: writer,
    revision,
    at: 360,
    volumeId,
    gateDigest: wal.gateDigest,
    journalDigest: wal.journalDigest,
    disposition: 'PARKED',
  });
  await t.seed('HOOK#' + instanceId + '#terminate', {
    deploymentId: example.id,
    role: 'ingress',
    instanceId,
    transition: 'terminate',
    attemptId: protection,
    phase: 'ACKNOWLEDGED',
    decision: 'CONTINUE',
    verified: true,
    completedAt: 400,
  });
  await t.seed('ROUTES', {
    routeGeneration: 8,
    phase: 'OPEN',
    allowed: ['main', 'a'],
    ingress: ['main', 'a'],
  });
  await db.seed(releaseKey(example.id, revision), {
    deploymentId: example.id,
    durability: 'ebs',
    eligible: ['main', 'a'],
    candidate: {
      revision,
      manifestKey: 'releases/' + revision + '/manifest.json',
      versionId: 'v1',
      sha256: proof.manifestDigest,
    },
    destinations: { main: 'main-one', a: 'tenant-one' },
  });
  vi.stubEnv('WAL_KEY_ARN', 'kms');
  vi.stubEnv('MAX_WAL_GIB', '700');
  vi.stubEnv('SNAPSHOT_RETENTION_DAYS', '90');
  vi.spyOn(admission, 'group').mockResolvedValue({ Instances: [] } as unknown as Awaited<
    ReturnType<typeof admission.group>
  >);
  const v: Volume = {
    VolumeId: volumeId,
    Size: 515,
    Iops: 9000,
    Throughput: 300,
    State: 'available',
    Encrypted: true,
    VolumeType: 'gp3',
    KmsKeyId: 'kms',
    AvailabilityZone: az,
    MultiAttachEnabled: false,
    Attachments: [],
    Tags: [
      { Key: 'DeploymentId', Value: example.id },
      { Key: 'Fleet', Value: 'ingress' },
      { Key: 'StorageRole', Value: 'wal' },
      { Key: 'AllowWalGrowth', Value: 'true' },
    ],
  };
  vi.spyOn(disks, 'describeVolume').mockImplementation(async () => v);
  let tags: Tag[] | undefined;
  let locked = false;
  const behavior = {
    ambiguous: false,
    cooling: false,
    ownerState: 'stopped',
    change: undefined as VolumeModification | undefined,
  };
  const expires = t.now() + 90 * 86400;
  const copies: Volume[] = [];
  const send = sdkSend(disks.compute(example)).mockImplementation(async (cmd) => {
    if (cmd instanceof DescribeVolumesCommand) return { Volumes: copies };
    if (cmd instanceof DescribeVolumesModificationsCommand) {
      expect(cmd.input.VolumeIds).toEqual([volumeId]);
      return { VolumesModifications: behavior.change ? [behavior.change] : [] };
    }
    if (cmd instanceof DescribeInstancesCommand && cmd.input.InstanceIds?.[0] === instanceId) {
      return {
        Reservations: [
          {
            OwnerId: example.account,
            Instances: [
              {
                InstanceId: instanceId,
                State: { Name: behavior.ownerState },
                Placement: { AvailabilityZone: az },
                Tags: [
                  { Key: 'DeploymentId', Value: example.id },
                  { Key: 'Fleet', Value: 'ingress' },
                ],
                RootDeviceName: '/dev/sda1',
                BlockDeviceMappings: [
                  {
                    DeviceName: '/dev/sdf',
                    Ebs: { VolumeId: volumeId, DeleteOnTermination: false },
                  },
                ],
              },
            ],
          },
        ],
      };
    }
    if (cmd instanceof CreateSnapshotCommand) {
      t.effects.push('snapshot');
      tags = cmd.input.TagSpecifications?.[0]?.Tags;
      throw Object.assign(new Error('dropped'), { name: 'TimeoutError' });
    }
    if (cmd instanceof DescribeSnapshotsCommand) {
      const snapshot = {
        SnapshotId: snapshotId,
        VolumeId: volumeId,
        OwnerId: example.account,
        Encrypted: true,
        State: 'completed',
        KmsKeyId: 'kms',
        VolumeSize: 515,
        StartTime: new Date(t.now() * 1000),
        Tags: tags,
      };
      return {
        Snapshots: !tags
          ? []
          : behavior.ambiguous
            ? [snapshot, { ...snapshot, SnapshotId: 'snap-00000000000000001' }]
            : [snapshot],
      };
    }
    if (cmd instanceof LockSnapshotCommand) {
      t.effects.push('lock');
      locked = true;
      throw Object.assign(new Error('dropped'), { name: 'TimeoutError' });
    }
    if (cmd instanceof DescribeLockedSnapshotsCommand)
      return {
        Snapshots: !locked
          ? []
          : [
              {
                SnapshotId: snapshotId,
                OwnerId: example.account,
                LockState: behavior.cooling ? 'compliance-cooloff' : 'compliance',
                LockExpiresOn: new Date(expires * 1000),
              },
            ],
      };
    throw new Error('Unexpected RPC');
  });
  return {
    ...t,
    v,
    behavior,
    expires,
    send,
    copies,
    proof: async () => {
      const { kind: _kind, ...approved } = proof;
      await db.seed(recoveryApprovalKey(example.id, 'approval'), approved);
    },
  };
}
it('adopts lost snapshot and compliance lock responses, leaves the source parked and never launches a writer', async () => {
  const t = await setup();
  expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'PRESERVED' });
  expect(t.effects).toEqual(['snapshot', 'lock']);
  expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
    disposition: 'PARKED',
    snapshotId,
    lockExpiresAt: t.expires,
    owner: instanceId,
    uuid,
    binaryDigest: COLLECTOR_LOCK.binarySha256,
  });
  const request = t.send.mock.calls.find(([c]) => c instanceof LockSnapshotCommand)?.[0];
  expect(request?.input).toEqual({
    SnapshotId: snapshotId,
    LockDuration: 90,
    LockMode: 'compliance',
  });
}, 30000);

it.each(['ambiguous', 'cooling'] as const)(
  'holds the source on %s preservation evidence',
  async (fault) => {
    const t = await setup();
    t.behavior[fault] = true;
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects).toEqual(fault === 'ambiguous' ? ['snapshot'] : ['snapshot', 'lock']);
    expect(
      (await t.db.get<WalRecord>(deployment(example.id, 'WAL#' + volumeId))).value?.lockExpiresAt,
    ).toBeUndefined();
  },
  30000,
);
it.each(['attachment', 'owner', 'hook', 'slot', 'zone'] as const)(
  'refuses preservation on %s drift',
  async (fault) => {
    const t = await setup();
    if (fault === 'attachment') t.v.Attachments = [{ InstanceId: instanceId }];
    if (fault === 'owner')
      await t.seed('WAL#' + volumeId, { ...wal, owner: 'i-11111111111111111' });
    if (fault === 'hook') await t.seed('HOOK#' + instanceId + '#terminate', { verified: false });
    if (fault === 'slot') await t.seed('SLOT#' + instanceId + '#collector', { startId: 'new' });
    if (fault === 'zone') t.v.AvailabilityZone = 'wrong';
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects).toEqual([]);
  },
  30000,
);
it('rejects missing or expired approval before touching EC2', async () => {
  const t = await setup(request);
  expect(await t.invoke()).toMatchObject({
    status: 'BLOCKED',
    reasonCode: 'RECOVERY_NOT_APPROVED',
  });
  expect(t.send).not.toHaveBeenCalled();
});
it('rejects replacement outside the pending rollout and delegated host generation', async () => {
  const t = await setup({
    kind: 'replace-standby',
    instanceId,
    bootId,
    volumeId,
    revision: 'r0042',
  });
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
  expect(t.send).not.toHaveBeenCalled();
});

const replacement = {
  kind: 'replace-standby' as const,
  instanceId,
  bootId,
  volumeId,
  revision: 'r0042',
  drainWorkId: 'drain-ssm',
};
const replacementId = 'vol-2234567890abcdef0';
const childFlow: Flow = async (parent) => {
  await parent.lock('ROLLOUT', 'rollout');
  await parent.lock('HOST#' + instanceId, 'host');
  const child = await parent.read('dispatch', (now) =>
    createChild(
      { ...parent.s, db: parent.db, start: async () => 'execution-child' },
      parent.ref,
      [...parent.leases],
      'disk-replacement',
      'recoverWalVolume',
      replacement,
      now,
    ),
  );
  const outcome = await execute(
    parent.h,
    parent.s,
    parent.db,
    child.ref,
    'recoverWalVolume',
    child.executionArn,
    recover,
  );
  return { ...outcome, workId: parent.ref.workId };
};
async function replacementCase(maxWalGiB = 700) {
  const t = await setup(replacement, childFlow);
  const op = t.ref.operationId;
  await t.seed('WAL#' + volumeId, { ...wal, protectedBy: op });
  await t.seed('PENDING', {
    operationId: op,
    generation: 1,
    role: 'ingress',
    strategy: 'ssm',
    grantsState: 'OPEN',
    overrideEnabled: true,
    revision: 'r0042',
    targetRevision: 'r0042',
    targetTemplate: 'lt-123',
    targetVersion: 1,
    granted: [],
  });
  await t.seed('ENROLL#' + instanceId, {
    instanceId,
    volumeId,
    role: 'ebs-ingress',
    phase: 'REGISTERED',
    hostGeneration: 1,
    bootId,
    starts: { collector: writer },
  });
  await t.seed('DRAIN#' + instanceId + '#' + op + '#drain-ssm', {
    instanceId,
    operationId: op,
    role: 'ingress',
    startId: writer,
    revision,
    at: 360,
    volumeId,
    gateDigest: wal.gateDigest,
    journalDigest: wal.journalDigest,
    disposition: 'PARKED',
  });
  const hook = await t.db.get(deployment(example.id, 'HOOK#' + instanceId + '#terminate'));
  await t.db.write([{ before: hook, after: null }]);
  vi.mocked(admission.group).mockResolvedValue({
    Instances: [{ InstanceId: instanceId, AvailabilityZone: az, LifecycleState: 'Standby' }],
  } as Awaited<ReturnType<typeof admission.group>>);
  vi.spyOn(drain, 'targets').mockResolvedValue(true);
  vi.spyOn(quotas, 'limits').mockResolvedValue({
    storageQuotaGiB: 10000,
    modificationQuotaGiB: 10000,
  });
  vi.spyOn(quotas, 'storageUsage').mockResolvedValue(5000);
  const newBoot = '87654321-0123-4567-89ab-cdef01234567';
  let attached: string | undefined = volumeId;
  let rebooted = false;
  const attach = (id: string) => ({
    VolumeId: id,
    InstanceId: instanceId,
    AttachTime: new Date(t.now() * 1000),
    State: 'attached' as const,
    Device: '/dev/sdf',
    DeleteOnTermination: false,
  });
  t.v.State = 'in-use';
  t.v.Attachments = [attach(volumeId)];
  vi.mocked(disks.describeVolume).mockImplementation(async (_s, id) =>
    id === volumeId ? t.v : t.copies[0]!,
  );
  vi.spyOn(disks, 'inspectInstance').mockImplementation(async () => ({
    id: instanceId,
    maxWalGiB,
    state: 'running',
    fleet: 'ingress',
    subnet: 'subnet',
    amiId: 'ami',
    az,
    root: 'vol-00000000000000000',
    templateId: 'lt-123',
    templateVersion: 1,
    launchedAt: 20,
    ...(attached ? { wal: attached } : {}),
  }));
  vi.stubEnv('REPLACEMENT_ROLE_ARN', 'arn:aws:iam::111122223333:role/replacement');
  vi.stubEnv('ENROLLMENT_ROLE_ARN', 'arn:aws:iam::111122223333:role/enrollment');
  const sessions: string[] = [];
  const policies: {
    Statement: { Action: string | string[]; Resource: string | string[]; Condition?: object }[];
  }[] = [];
  sdkSend(STSClient.prototype).mockImplementation(async (cmd) => {
    if (!(cmd instanceof AssumeRoleCommand) || !cmd.input.Policy) throw new Error();
    policies.push(JSON.parse(cmd.input.Policy));
    sessions.push(cmd.input.RoleArn!.split('/')[1]!);
    return {
      Credentials: { AccessKeyId: 'fixture', SecretAccessKey: 'fixture', SessionToken: 'fixture' },
    };
  });
  sdkSend(EC2Client.prototype).mockImplementation(async (cmd) => {
    if (cmd instanceof DetachVolumeCommand && cmd.input.VolumeId === volumeId && !cmd.input.Force) {
      t.effects.push('detach');
      t.v.State = 'available';
      t.v.Attachments = [];
      attached = undefined;
    } else if (cmd instanceof CreateVolumeCommand && !cmd.input.SnapshotId) {
      t.effects.push('new');
      const i = cmd.input;
      t.copies.push({
        VolumeId: replacementId,
        State: 'available',
        Attachments: [],
        Encrypted: i.Encrypted,
        KmsKeyId: i.KmsKeyId,
        VolumeType: i.VolumeType,
        Size: i.Size,
        Iops: i.Iops,
        Throughput: i.Throughput,
        AvailabilityZone: i.AvailabilityZone,
        CreateTime: new Date(t.now() * 1000),
        Tags: i.TagSpecifications?.[0]?.Tags,
      });
    } else if (
      cmd instanceof AttachVolumeCommand &&
      cmd.input.VolumeId === replacementId &&
      !attached
    ) {
      t.effects.push('attach');
      attached = replacementId;
      t.copies[0]!.State = 'in-use';
      t.copies[0]!.Attachments = [attach(replacementId)];
    } else if (cmd instanceof CreateTagsCommand && cmd.input.Resources?.[0] === replacementId) {
      t.effects.push('enroll');
      const v = t.copies[0]!;
      v.Tags = [...v.Tags!.filter((t) => t.Key !== 'StorageRole'), ...cmd.input.Tags!];
    } else if (cmd instanceof RebootInstancesCommand && cmd.input.InstanceIds?.[0] === instanceId) {
      t.effects.push('reboot');
      rebooted = true;
    } else if (cmd instanceof CreateSnapshotCommand || cmd instanceof LockSnapshotCommand) {
      return disks.compute(example).send(cmd as CreateSnapshotCommand);
    } else throw new Error('Unknown scoped API');
    throw Object.assign(new Error('response dropped after effect'), { name: 'TimeoutError' });
  });
  vi.spyOn(starts, 'startPlan').mockResolvedValue({
    revision: 'r0042',
    graphDigest: hash('graph'),
    routes: ['main'],
    schema: hash('schema'),
  });
  vi.spyOn(commands, 'online').mockResolvedValue(true);
  const stopped = { state: 'STOPPED' as const, slot: null, queuedJob: false, listeners: [] };
  vi.spyOn(commands, 'inspect').mockImplementation(async () => ({
    sampledAt: t.now(),
    bootId: rebooted ? newBoot : bootId,
    collector: {
      ...stopped,
      challenge: hash('challenge'),
      graphDigest: hash('graph'),
      routes: ['main'],
      stagedRevision: 'r0042',
    },
    forwarder: stopped,
    mount: !rebooted
      ? null
      : {
          volumeId: replacementId,
          volumeGeneration: 1,
          filesystemUuid: '12345678-0123-4567-89ab-cdef01234444',
          bootId: newBoot,
          serial: replacementId.replace('-', ''),
          device: '/dev/nvme2n1',
          majorMinor: '259:2',
          mode: 0o700,
          uid: 981,
          gid: 981,
          mountId: 99,
          writable: true,
          creation: 'COMPLETE',
          actionId: op,
        },
  }));
  vi.spyOn(metrics, 'readDiskSeries').mockImplementation(async (_s, _w, d) => {
    if (d.device?.startsWith('/dev/')) throw new Blocked('MISSING_DISK_SERIES');
    return {
      trigger: false,
      reason: 'NONE',
      severity: 'OK',
      runway: null,
      trend: 'unknown',
      bytesPerSecond: 0,
      latest: {
        identity: 'fixture',
        usedPercent: 1,
        free: 510 * 2 ** 30,
        total: 514 * 2 ** 30,
        time: t.now(),
      },
    };
  });
  return { ...t, sessions, policies };
}

it('replaces a grown WAL in delegated Standby exactly once, preserving performance and proof without starting any service', async () => {
  const t = await replacementCase();
  const outcome = await t.invoke();
  expect(outcome, JSON.stringify([outcome, t.effects])).toMatchObject({
    status: 'SUCCEEDED',
    phase: 'NEW_EMPTY',
    observedRevision: 'r0042',
  });
  expect(t.effects).toEqual(['detach', 'snapshot', 'lock', 'new', 'attach', 'enroll', 'reboot']);
  expect(t.sessions).toEqual([
    'replacement',
    'replacement',
    'replacement',
    'replacement',
    'replacement',
    'enrollment',
    'replacement',
  ]);
  expect(t.copies[0]).toMatchObject({ Size: 515, Iops: 9000, Throughput: 300 });
  for (const action of ['ec2:CreateVolume', 'ec2:AttachVolume', 'ec2:DetachVolume']) {
    const matches = t.policies.filter((p) => p.Statement.flatMap((s) => s.Action).includes(action));
    expect(matches).toHaveLength(1);
    const grants = matches[0]!.Statement.filter((s) =>
      [s.Action].flat().includes('kms:CreateGrant'),
    );
    expect(grants, action).toEqual(
      action === 'ec2:DetachVolume'
        ? []
        : [
            {
              Effect: 'Allow',
              Action: 'kms:CreateGrant',
              Resource: 'kms',
              Condition: { Bool: { 'kms:GrantIsForAWSResource': 'true' } },
            },
          ],
    );
  }
  expect((await t.db.get(deployment(example.id, 'WAL#' + replacementId))).value).toMatchObject({
    disposition: 'NEW_EMPTY',
    mount: { creation: 'COMPLETE' },
  });
  expect((await t.db.get(deployment(example.id, 'ENROLL#' + instanceId))).value).toMatchObject({
    phase: 'PREPARED',
    previousBootId: bootId,
    volumeId: replacementId,
  });
  expect(
    (await t.db.get(deployment(example.id, 'SLOT#' + instanceId + '#collector'))).value,
  ).toBeUndefined();
}, 30000);

it('blocks a Standby allocation above the approved host template limit', async () => {
  const t = await replacementCase(515);
  const current = await t.db.get<object>(deployment(example.id, 'INVENTORY'));
  await t.seed('INVENTORY', {
    ...current.value,
    buffer: { durability: 'ebs', walGiB: 600, maxWalGiB: 700, iops: 6000, throughputMiBps: 250 },
  });
  const result = await t.invoke();
  expect(t.effects).toEqual(['detach', 'snapshot', 'lock']);
  expect(result).toMatchObject({ status: 'BLOCKED', reasonCode: 'WAL_CAP' });
}, 30000);

it('retains an approved, locked predecessor under the stock Collector hold before launching a worker', async () => {
  const t = await setup(request);
  await t.proof();
  await t.seed('WAL#' + volumeId, {
    ...wal,
    snapshotId,
    lockExpiresAt: t.expires,
    preservationId: protection,
    writerFence: 'ORDERLY',
  });
  await t.seed('EXIT#' + instanceId + '#' + writer, {
    startId: writer,
    gateDigest: wal.gateDigest,
    digest: hash('exit'),
  });
  t.send.mockImplementation(async (cmd) => {
    if (cmd instanceof DescribeLockedSnapshotsCommand)
      return {
        Snapshots: [
          {
            SnapshotId: snapshotId,
            OwnerId: example.account,
            LockState: 'compliance',
            LockExpiresOn: new Date(t.expires * 1000),
          },
        ],
      };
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
            Tags: [
              { Key: 'DeploymentId', Value: example.id },
              { Key: 'StorageRole', Value: 'snapshot' },
              { Key: 'OperationId', Value: protection },
              { Key: 'SourceVolumeId', Value: volumeId },
            ],
          },
        ],
      };
    throw new Error('No mutation allowed');
  });
  expect(await t.invoke()).toMatchObject({
    status: 'BLOCKED',
    reasonCode: 'COLLECTOR_NOT_QUALIFIED',
  });
  expect(
    t.send.mock.calls.every(
      ([cmd]) =>
        cmd instanceof DescribeSnapshotsCommand || cmd instanceof DescribeLockedSnapshotsCommand,
    ),
  ).toBe(true);
}, 30000);

async function crash() {
  const t = await setup(request);
  const { kind: _kind, ...approved } = proof;
  await t.db.seed(recoveryApprovalKey(example.id, request.approvalId), {
    ...approved,
    writerFence: 'COMPUTE_STOPPED',
  });
  const open = {
    volumeId,
    owner: instanceId,
    az,
    uuid,
    createdAt: 100,
    attachedAt: 110,
    startId: writer,
    revision,
    queueGeneration: 1,
    mappingGeneration: 1,
    disposition: 'OPEN',
    parked: [],
    mount: {
      bootId,
      volumeId,
      filesystemUuid: uuid,
      volumeGeneration: 1,
      serial: volumeId.replace('-', ''),
      device: '/dev/nvme1n1',
      majorMinor: '259:1',
      mountId: 7,
      uid: 981,
      gid: 981,
      mode: 0o700,
      writable: true,
    },
  };
  await t.seed('WAL#' + volumeId, open);
  const slot = { instanceId, startId: writer, state: 'RUNNING', unit: 'collector' };
  await t.seed('SLOT#' + instanceId + '#collector', slot);
  await t.seed('START#' + instanceId + '#' + writer, {
    ...slot,
    bootId,
    volumeId,
    revision,
    filesystemUuid: uuid,
    queueGeneration: 1,
    routes: ['main', 'a'],
    invocationId: 'a'.repeat(32),
    processStart: '1234',
  });
  t.v.State = 'in-use';
  t.v.Attachments = [
    {
      InstanceId: instanceId,
      VolumeId: volumeId,
      Device: '/dev/sdf',
      State: 'attached',
      DeleteOnTermination: false,
    },
  ];
  vi.spyOn(drain, 'targets').mockResolvedValue(true);
  vi.stubEnv('REPLACEMENT_ROLE_ARN', 'arn:aws:iam::111122223333:role/replacement');
  sdkSend(STSClient.prototype).mockImplementation(async (cmd) => {
    if (
      !(cmd instanceof AssumeRoleCommand) ||
      !cmd.input.Policy?.includes(volumeId) ||
      !cmd.input.Policy.includes(instanceId)
    )
      throw new Error('Unscoped session');
    return {
      Credentials: { AccessKeyId: 'fixture', SecretAccessKey: 'fixture', SessionToken: 'fixture' },
    };
  });
  sdkSend(EC2Client.prototype).mockImplementation(async (cmd) => {
    if (
      !(cmd instanceof DetachVolumeCommand) ||
      cmd.input.Force ||
      cmd.input.VolumeId !== volumeId ||
      cmd.input.InstanceId !== instanceId
    )
      throw new Error('Wrong detachment');
    t.effects.push('detach');
    t.v.Attachments = [];
    t.v.State = 'available';
    throw new Error('lost detach response');
  });
  return { ...t, open };
}

async function interrupted(
  state: 'open' | 'parked' | 'lost-host' | 'pending-unmount' | 'pending-detach',
) {
  const t = await crash();
  const { kind: _kind, ...approved } = proof;
  await t.db.seed(recoveryApprovalKey(example.id, 'approval'), {
    ...approved,
    preserveOnly: true,
    writerFence: state === 'parked' ? 'ORDERLY' : 'COMPUTE_STOPPED',
  });
  if (state !== 'pending-detach') {
    t.v.State = 'available';
    t.v.Attachments = [];
  }
  await t.seed('HOOK#' + instanceId + '#terminate', { verified: false });
  if (state === 'lost-host') {
    await t.seed('TERMINATED#' + instanceId, {
      deploymentId: example.id,
      account: example.account,
      region: example.region,
      instanceId,
      role: 'ingress',
      state: 'terminated',
      observedAt: 540,
    });
    return t;
  }
  if (state === 'parked' || state === 'pending-detach') await t.seed('WAL#' + volumeId, wal);
  if (state === 'pending-unmount') {
    const { unmountedAt: _at, ...pending } = wal;
    await t.seed('WAL#' + volumeId, { ...pending, mount: t.open.mount });
  }
  const slot = await t.db.get(deployment(example.id, 'SLOT#' + instanceId + '#collector'));
  const start = await t.db.get(deployment(example.id, 'START#' + instanceId + '#' + writer));
  await t.db.write([
    { before: slot, after: null },
    { before: start, after: { ...(start.value as object), state: 'STOPPED' } },
  ]);
  await t.seed('STOP#' + instanceId + '#' + writer, {
    phase: 'STOP_ALLOWED',
    unit: 'collector',
    operationId: protection,
    startId: writer,
    bootId,
    invocationId: 'a'.repeat(32),
    revision,
    volumeId,
    queueGeneration: 1,
    gateDigest: wal.gateDigest,
    at: 200,
  });
  await t.seed('EXIT#' + instanceId + '#' + writer, {
    startId: writer,
    operationId: protection,
    gateDigest: wal.gateDigest,
    at: 280,
    digest: hash('exit'),
  });
  return t;
}

it.each(['open', 'parked', 'lost-host', 'pending-unmount', 'pending-detach'] as const)(
  'can separately approve preservation after a confirmed interruption (%s) without replay',
  async (state) => {
    const t = await interrupted(state);
    expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'PRESERVED' });
    expect(t.effects).toEqual(
      state === 'pending-detach' ? ['detach', 'snapshot', 'lock'] : ['snapshot', 'lock'],
    );
    expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
      disposition: 'PARKED',
      snapshotId,
      preservationId: t.ref.operationId,
      preservationDigest: proof.evidenceDigest,
    });
    expect(
      (await t.db.get(deployment(example.id, 'SLOT#' + instanceId + '#collector'))).value,
    ).toBeUndefined();
  },
  30000,
);
it.each([
  'ok',
  'foreign-forwarder',
  'new-collector',
  'wrong-generation',
  'missing-proof',
  'missing-exit',
] as const)(
  'fences the original forwarder after collector retirement only with positive isolated compute evidence (%s)',
  async (state) => {
    const t = await interrupted('open');
    const forwarder = 'old-forwarder';
    const slot = { unit: 'forwarder', instanceId, state: 'RUNNING', startId: forwarder };
    await t.seed('SLOT#' + instanceId + '#forwarder', slot);
    await t.seed('START#' + instanceId + '#' + forwarder, {
      ...slot,
      bootId,
      revision,
      volumeId,
      filesystemUuid: uuid,
      queueGeneration: state === 'wrong-generation' ? 2 : 1,
    });
    await t.seed('ENROLL#' + instanceId, {
      instanceId,
      bootId,
      volumeId,
      revision,
      role: 'ebs-ingress',
      phase: 'REGISTERED',
      starts: {
        collector: state === 'new-collector' ? 'other' : writer,
        forwarder: state === 'foreign-forwarder' ? 'new-forwarder' : forwarder,
      },
    });
    if (state !== 'missing-proof')
      await t.seed('TERMINATED#' + instanceId, {
        deploymentId: example.id,
        account: example.account,
        region: example.region,
        instanceId,
        role: 'ingress',
        state: 'terminated',
        observedAt: 540,
      });
    if (state === 'missing-exit') await t.seed('EXIT#' + instanceId + '#' + writer, {});
    const outcome = await t.invoke();
    const key = (sk: string) => deployment(example.id, sk);
    const remaining = (await t.db.get(key('SLOT#' + instanceId + '#forwarder'))).value;
    if (state === 'ok') {
      expect(outcome).toMatchObject({ status: 'SUCCEEDED', phase: 'PRESERVED' });
      expect(remaining).toBeUndefined();
      expect((await t.db.get(key('START#' + instanceId + '#' + forwarder))).value).toMatchObject({
        state: 'STOPPED',
        exitEvidence: 'COMPUTE_STOPPED',
        fencedBy: t.ref.operationId,
      });
      expect((await t.db.get(key('START#' + instanceId + '#' + writer))).value).not.toHaveProperty(
        'fencedBy',
      );
      expect(t.effects).toEqual(['snapshot', 'lock']);
    } else {
      expect(outcome).toMatchObject({ status: 'BLOCKED' });
      expect(remaining).toEqual(slot);
      expect(t.effects).toEqual([]);
    }
  },
  30000,
);
it.each(['running', 'missing-exit', 'wrong-journal', 'mounted', 'early', 'mapping'] as const)(
  'holds an interrupted detach on %s',
  async (fault) => {
    const t = await interrupted('pending-detach');
    if (fault === 'running') t.behavior.ownerState = 'running';
    if (fault === 'missing-exit') await t.seed('EXIT#' + instanceId + '#' + writer, {});
    if (fault === 'wrong-journal')
      await t.seed('WAL#' + volumeId, { ...wal, journalDigest: hash('other') });
    if (fault === 'mounted') await t.seed('WAL#' + volumeId, { ...wal, mount: t.open.mount });
    if (fault === 'early') await t.seed('WAL#' + volumeId, { ...wal, unmountedAt: 300 });
    if (fault === 'mapping') t.v.Attachments![0]!.InstanceId = 'i-00000000000000000';
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).not.toHaveProperty(
      'preservationId',
    );
    expect(t.effects).toEqual([]);
  },
  30000,
);
it.each([
  'missing-exit',
  'foreign-stop',
  'new-slot',
  'missing-termination',
  'stale-termination',
  'active-target',
  'reassigned',
  'unapproved',
] as const)(
  'denies preservation of an interrupted source on %s',
  async (fault) => {
    const t = await interrupted(fault.endsWith('termination') ? 'lost-host' : 'parked');
    if (fault === 'missing-exit') await t.seed('EXIT#' + instanceId + '#' + writer, {});
    if (fault === 'foreign-stop')
      await t.seed('STOP#' + instanceId + '#' + writer, { startId: 'other' });
    if (fault === 'new-slot') await t.seed('SLOT#' + instanceId + '#collector', { startId: 'new' });
    if (fault === 'stale-termination' || fault === 'missing-termination') {
      const prior = await t.db.get(deployment(example.id, 'TERMINATED#' + instanceId));
      await t.db.write([
        {
          before: prior,
          after:
            fault === 'missing-termination' ? null : { ...(prior.value as object), observedAt: 50 },
        },
      ]);
    }
    if (fault === 'active-target') vi.mocked(drain.targets).mockResolvedValue(false);
    if (fault === 'reassigned') await t.seed('WAL#' + volumeId, { ...wal, protectedBy: 'other' });
    if (fault === 'unapproved') await t.proof();
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects).toEqual([]);
  },
  30000,
);

function resize(phase: 'REQUESTED' | 'USABLE' | 'EXTENDED') {
  const growth = {
    phase,
    mappingGeneration: 1,
    operationId: 'earlier-grow',
    size: 343,
    target: 515,
    originalBytes: 342 * 2 ** 30,
    startedAt: 360,
    ...(phase === 'REQUESTED' ? {} : { changedAt: 480 }),
    ...(phase === 'EXTENDED' ? { geometryBytes: 515 * 2 ** 30 } : {}),
  };
  const change: VolumeModification = {
    VolumeId: volumeId,
    OriginalSize: 343,
    TargetSize: 515,
    StartTime: new Date(480000),
    ModificationState: phase === 'REQUESTED' ? 'optimizing' : 'completed',
  };
  return { growth, change };
}
async function interruptedGrowth(phase: 'REQUESTED' | 'USABLE' | 'EXTENDED') {
  const t = await interrupted('lost-host');
  const { growth, change } = resize(phase);
  await t.seed('WAL#' + volumeId, { ...t.open, growth });
  t.behavior.change = change;
  return { ...t, growth };
}
function measuredExtension(measuredAt: number) {
  const prior = resize('EXTENDED');
  const growth = { ...prior.growth, startedAt: 200, changedAt: 300, measuredAt };
  // The first post-XFS measurement advances the CloudWatch baseline, then
  // dequeues the reservation while EC2 is still optimizing.
  const change: VolumeModification = {
    ...prior.change,
    StartTime: new Date(240000),
    ModificationState: 'optimizing',
  };
  return { change, disk: { attachedAt: growth.changedAt, growth, modificationTimes: [240] } };
}
async function measuredGrowth() {
  const t = await interrupted('lost-host');
  const { change, disk } = measuredExtension(350);
  const measured = { ...t.open, ...disk };
  await t.seed('WAL#' + volumeId, measured);
  t.behavior.change = change;
  return { ...t, measured, growth: disk.growth };
}
async function lowerCeiling(t: Awaited<ReturnType<typeof setup>>) {
  const current = { walGiB: 343, maxWalGiB: 400, iops: 6000, throughputMiBps: 250 };
  const previous = { ...current, maxWalGiB: 700, iops: 9000, throughputMiBps: 300 };
  vi.stubEnv('MAX_WAL_GIB', '400');
  await t.seed('INVENTORY', {
    ...example,
    buffer: { durability: 'ebs', ...current },
    policy: { costCeilingRef: 'cost' },
    policies: [
      {
        role: 'ebs-ingress',
        template: { id: 'lt-123', version: 2, capacity: { wal: current } },
        previousTemplate: { id: 'lt-123', version: 1, capacity: { wal: previous } },
      },
      { role: 'wal-replay' },
    ],
  });
}
it('replaces a parked Standby WAL after measured XFS growth while EC2 is optimizing', async () => {
  const t = await replacementCase();
  const { change, disk } = measuredExtension(310);
  t.behavior.change = change;
  await t.seed('WAL#' + volumeId, { ...wal, ...disk, protectedBy: t.ref.operationId });
  const outcome = await t.invoke();
  expect(outcome, JSON.stringify([outcome, t.effects])).toMatchObject({
    status: 'SUCCEEDED',
    phase: 'NEW_EMPTY',
  });
  expect(t.effects).toEqual(['detach', 'snapshot', 'lock', 'new', 'attach', 'enroll', 'reboot']);
  expect(t.copies[0]).toMatchObject({ Size: 515, Iops: 9000, Throughput: 300 });
  expect(
    t.send.mock.calls.filter(([cmd]) => cmd instanceof DescribeVolumesModificationsCommand),
  ).toHaveLength(2);
  expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
    ...disk,
    disposition: 'PARKED',
    parked: ['a'],
    snapshotId,
    lockExpiresAt: t.expires,
    preservedChangeAt: 240,
  });
  expect((await t.db.get(deployment(example.id, 'WAL#' + replacementId))).value).toMatchObject({
    disposition: 'NEW_EMPTY',
  });
  expect((await t.db.get(deployment(example.id, 'GROWING#' + volumeId))).value).toBeUndefined();
}, 30000);
it.each([
  'requested',
  'usable',
  'unmeasured',
  'after-disposition',
  'wrong-baseline',
  'wrong-generation',
  'wrong-geometry',
  'other-modification',
  'still-modifying',
  'reservation',
  'over-cap',
] as const)(
  'keeps the original attached in Standby on ambiguous or unapproved growth (%s)',
  async (fault) => {
    const t = await replacementCase();
    const { change, disk } = measuredExtension(310);
    if (fault === 'requested' || fault === 'usable' || fault === 'unmeasured') {
      disk.attachedAt = wal.attachedAt;
      Reflect.deleteProperty(disk.growth, 'measuredAt');
      if (fault === 'requested') disk.growth.phase = 'REQUESTED';
      if (fault === 'usable') disk.growth.phase = 'USABLE';
    }
    if (fault === 'after-disposition') disk.growth.measuredAt = 330;
    if (fault === 'wrong-baseline') disk.attachedAt = wal.attachedAt;
    if (fault === 'wrong-generation') disk.growth.mappingGeneration++;
    if (fault === 'wrong-geometry') disk.growth.geometryBytes = disk.growth.originalBytes;
    if (fault === 'other-modification') change.StartTime = new Date(241000);
    if (fault === 'still-modifying') change.ModificationState = 'modifying';
    if (fault === 'reservation') {
      const id = { deploymentId: example.id, operationId: disk.growth.operationId };
      const request = { kind: 'grow', volumeId, instanceId, mappingGeneration: 1 };
      await t.db.seed(operationKey(id), { ...id, phase: 'BLOCKED', request });
      await t.seed('GROWING#' + volumeId, {
        ...request,
        growthOperationId: id.operationId,
        startId: writer,
        reservedAt: 190,
      });
    }
    if (fault === 'over-cap') await lowerCeiling(t);
    t.behavior.change = change;
    const source = { ...wal, ...disk, protectedBy: t.ref.operationId };
    await t.seed('WAL#' + volumeId, source);
    const outcome = await t.invoke();
    expect(outcome).toMatchObject({ status: 'BLOCKED' });
    if (fault === 'over-cap') expect(outcome).toHaveProperty('reasonCode', 'WAL_CAP');
    expect(t.effects).toEqual([]);
    expect(t.v.State).toBe('in-use');
    expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toEqual(source);
  },
  30000,
);
it.each(['terminated', 'parked', 'lost-host'] as const)(
  'locks the larger historical disk after a lower fleet ceiling (%s)',
  async (state) => {
    const t =
      state === 'terminated'
        ? await setup()
        : state === 'lost-host'
          ? await measuredGrowth()
          : await interrupted(state);
    await lowerCeiling(t);
    const outcome = await t.invoke();
    expect(outcome, JSON.stringify([outcome, t.effects])).toMatchObject({
      status: 'SUCCEEDED',
      phase: 'PRESERVED',
    });
    expect(t.effects).toEqual(['snapshot', 'lock']);
    expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
      disposition: 'PARKED',
      sourceSize: 515,
      performance: { size: 515, iops: 9000, throughput: 300 },
      snapshotId,
      lockExpiresAt: t.expires,
    });
  },
  30000,
);
it('preserves a measured EXTENDED disk during EC2 optimization after the baseline advanced', async () => {
  const t = await measuredGrowth();
  expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'PRESERVED' });
  expect(t.effects).toEqual(['snapshot', 'lock']);
  expect(
    t.send.mock.calls.filter(([cmd]) => cmd instanceof DescribeVolumesModificationsCommand),
  ).toHaveLength(2);
  expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
    attachedAt: 300,
    growth: t.measured.growth,
    sourceSize: 515,
    snapshotId,
    preservedChangeAt: 240,
  });
}, 30000);
it.each([
  'other-baseline',
  'unmeasured',
  'before-extension',
  'future-measurement',
  'wrong-phase',
  'later-change',
] as const)(
  'rejects a measured growth record with %s before preservation',
  async (fault) => {
    const t = await measuredGrowth();
    const record = structuredClone(t.measured);
    if (fault === 'other-baseline') record.attachedAt++;
    if (fault === 'unmeasured') Reflect.deleteProperty(record.growth, 'measuredAt');
    if (fault === 'before-extension') record.growth.measuredAt = 300;
    if (fault === 'future-measurement') record.growth.measuredAt = t.now() + 60;
    if (fault === 'wrong-phase') record.growth.phase = 'USABLE';
    if (fault === 'later-change') t.behavior.change!.StartTime = new Date(380000);
    await t.seed('WAL#' + volumeId, record);
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects).toEqual([]);
  },
  30000,
);
it.each([
  'claimed',
  'lease-race',
  'drain',
  'expired-lock',
  'unmounted',
  'recovering',
  'quarantined',
  'partial',
  'cleared',
  'wrong-operation',
  'wrong-status',
  'wrong-change',
] as const)(
  'checks preservation before a late optimization write (%s)',
  async (state) => {
    const t = await measuredGrowth();
    const grow = await harness(
      'expandWalVolume',
      { kind: 'grow', instanceId, volumeId, mappingGeneration: 1 },
      expand,
      example,
      new MemoryStore(),
      t.growth.operationId,
    );
    const key = 'WAL#' + volumeId;
    await grow.seed(key, t.measured);
    const preserved = {
      ...t.measured,
      disposition: 'PARKED',
      preservationId: 'recovery',
      protectedBy: 'recovery',
      preservedChangeAt: 240,
    };
    const cases = {
      recovering: { disposition: 'RETAINED', recoveryStatus: 'RECOVERING' },
      quarantined: { disposition: 'RETAINED', recoveryStatus: 'QUARANTINED' },
      partial: { disposition: 'PARKED', recoveryStatus: 'PARKED', lastRecovery: 'attempt' },
      cleared: { disposition: 'CLEARED', recoveryStatus: 'CLEARED', lastRecovery: 'attempt' },
      'wrong-operation': {
        disposition: 'CLEARED',
        recoveryStatus: 'CLEARED',
        lastRecovery: 'other',
      },
      'wrong-status': { disposition: 'CLEARED', recoveryStatus: 'PARKED', lastRecovery: 'attempt' },
      'wrong-change': {
        disposition: 'CLEARED',
        recoveryStatus: 'CLEARED',
        lastRecovery: 'attempt',
        preservedChangeAt: 241,
      },
    };
    const custody =
      state in cases
        ? {
            ...preserved,
            protectedBy: 'attempt',
            snapshotId,
            ...cases[state as keyof typeof cases],
          }
        : undefined;
    let polls = 0;
    t.send.mockImplementation(async (cmd) => {
      if (!(cmd instanceof DescribeVolumesModificationsCommand))
        throw new Error('Unexpected EC2 mutation');
      polls++;
      if (state === 'drain' || state === 'expired-lock') {
        if (polls === 1)
          await grow.seed('LOCK#' + key, {
            generation: 2,
            owner: 'drain',
            expiresAt: grow.now() + (state === 'drain' ? 120 : -1),
          });
        else {
          expect((await grow.db.get(deployment(example.id, key))).value).toEqual(t.measured);
          await grow.seed('LOCK#' + key, { generation: 2 });
        }
      }
      if (state === 'lease-race' && polls === 2) {
        expect((await grow.db.get(deployment(example.id, key))).value).toEqual(t.measured);
        await grow.seed(key, preserved);
        await grow.seed('LOCK#' + key, { generation: 2 });
      }
      if (state === 'claimed') await grow.seed(key, preserved);
      if (custody) await grow.seed(key, custody);
      if (state === 'unmounted') {
        const { mount: _mount, ...parked } = t.measured;
        await grow.seed(key, {
          ...parked,
          disposition: 'PARKED',
          protectedBy: 'drain',
          unmountedAt: 360,
        });
      }
      return { VolumesModifications: [{ ...t.behavior.change, ModificationState: 'completed' }] };
    });
    // Race a preservation lease against the completion transaction, after the
    // growth worker has read the original WAL record.
    let raced = false;
    const write = grow.db.write.bind(grow.db);
    vi.spyOn(grow.db, 'write').mockImplementation(async (changes) => {
      if (
        state === 'lease-race' &&
        !raced &&
        changes.some((change) => change.before.key.sk === key && change.after)
      ) {
        raced = true;
        await grow.seed('LOCK#' + key, {
          generation: 2,
          owner: 'recovery',
          expiresAt: grow.now() + 120,
        });
      }
      return write(changes);
    });
    const outcome = await grow.invoke();
    if (state === 'drain') {
      expect(outcome).toMatchObject({ status: 'SUCCEEDED', phase: 'FILESYSTEM_VERIFIED' });
      expect(polls).toBe(2);
      expect((await grow.db.get(deployment(example.id, key))).value).toMatchObject({
        growth: { phase: 'COMPLETED', measuredAt: 350 },
      });
      return;
    }
    if (state === 'unmounted') {
      expect(outcome).toMatchObject({ status: 'SUCCEEDED', phase: 'FILESYSTEM_VERIFIED' });
      expect((await grow.db.get(deployment(example.id, key))).value).toMatchObject({
        unmountedAt: 360,
        growth: { phase: 'COMPLETED', measuredAt: 350 },
      });
      return;
    }
    if (state === 'expired-lock' || state.startsWith('wrong-'))
      expect(outcome).toMatchObject({ status: 'BLOCKED', reasonCode: 'GROWTH_FENCED' });
    else expect(outcome).toMatchObject({ status: 'NO_OP', phase: 'PRESERVATION_OWNS_GROWTH' });
    expect(polls).toBe(state === 'lease-race' ? 2 : 1);
    expect(raced).toBe(state === 'lease-race');
    expect((await grow.db.get(deployment(example.id, key))).value).toEqual(
      state === 'expired-lock' ? t.measured : (custody ?? preserved),
    );
    expect(
      (await grow.db.get(deployment(example.id, 'GROWING#' + volumeId))).value,
    ).toBeUndefined();
  },
  30000,
);
it.each(['BLOCKED', 'RUNNING'] as const)(
  'settles a %s growth reservation only after safe preservation',
  async (phase) => {
    const t = await interruptedGrowth('USABLE');
    const id = { deploymentId: example.id, operationId: t.growth.operationId };
    const request = { kind: 'grow', volumeId, instanceId, mappingGeneration: 1 };
    await t.db.seed(operationKey(id), { ...id, phase, request });
    const reservation = deployment(example.id, 'GROWING#' + volumeId);
    await t.db.seed(reservation, {
      volumeId,
      instanceId,
      mappingGeneration: 1,
      startId: writer,
      growthOperationId: id.operationId,
      reservedAt: 340,
    });
    const outcome = await t.invoke();
    if (phase === 'BLOCKED') {
      expect(outcome).toMatchObject({ status: 'SUCCEEDED', phase: 'PRESERVED' });
      expect(t.effects).toEqual(['snapshot', 'lock']);
      expect((await t.db.get(reservation)).value).toBeUndefined();
    } else {
      expect(outcome).toMatchObject({ status: 'BLOCKED' });
      expect(t.effects).toEqual([]);
      expect((await t.db.get(reservation)).value).toBeDefined();
    }
  },
  30000,
);

it.each(['REQUESTED', 'USABLE', 'EXTENDED'] as const)(
  'preserves exact EC2 growth at %s without completing or repeating the resize',
  async (phase) => {
    const t = await interruptedGrowth(phase);
    expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'PRESERVED' });
    expect(t.effects).toEqual(['snapshot', 'lock']);
    expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
      growth: t.growth,
      sourceSize: 515,
      snapshotId,
      preservedChangeAt: 480,
    });
  },
  30000,
);
it.each([
  'unknown',
  'failed',
  'stale',
  'conflict',
  'wrong-size',
  'superseded',
  'wrong-generation',
] as const)(
  'refuses %s evidence of interrupted growth before a snapshot',
  async (fault) => {
    const t = await interruptedGrowth('USABLE');
    const m = t.behavior.change!;
    if (fault === 'unknown') t.behavior.change = undefined;
    if (fault === 'failed') m.ModificationState = 'failed';
    if (fault === 'stale') m.StartTime = new Date(230000);
    if (fault === 'conflict') m.TargetSize = 600;
    if (fault === 'wrong-size') t.v.Size = 343;
    if (fault === 'superseded') m.StartTime = new Date(540000);
    if (fault === 'wrong-generation')
      await t.seed('WAL#' + volumeId, { ...t.open, growth: { ...t.growth, mappingGeneration: 2 } });
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects).toEqual([]);
  },
  30000,
);

it('fences a stopped writer before ordinary detachment and retains its crash image even when the binary is unqualified', async () => {
  const t = await crash();
  const result = await t.invoke();
  expect(result).toMatchObject({ status: 'BLOCKED', reasonCode: 'COLLECTOR_NOT_QUALIFIED' });
  expect(t.effects).toEqual(['detach', 'snapshot', 'lock']);
  expect(
    (await t.db.get(deployment(example.id, 'SLOT#' + instanceId + '#collector'))).value,
  ).toBeUndefined();
  expect(
    (await t.db.get(deployment(example.id, 'START#' + instanceId + '#' + writer))).value,
  ).toMatchObject({
    state: 'STOPPED',
    exitEvidence: 'COMPUTE_STOPPED',
    fencedBy: t.ref.operationId,
  });
  expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
    disposition: 'RETAINED',
    writerFence: 'COMPUTE_STOPPED',
    snapshotId,
    recoveryStatus: 'QUARANTINED',
  });
}, 30000);
it.each([
  'running',
  'targets',
  'competing-operation',
  'slot',
  'wrong-mount',
  'delete-on-termination',
])(
  'leaves the source attached on uncertain writer evidence (%s)',
  async (fault) => {
    const t = await crash();
    if (fault === 'running') t.behavior.ownerState = 'running';
    if (fault === 'targets') vi.mocked(drain.targets).mockResolvedValue(false);
    if (fault === 'competing-operation')
      await t.seed('WAL#' + volumeId, { ...t.open, protectedBy: 'another-operation' });
    if (fault === 'slot') await t.seed('SLOT#' + instanceId + '#collector', { startId: 'other' });
    if (fault === 'wrong-mount')
      await t.seed('WAL#' + volumeId, { ...t.open, mount: { ...t.open.mount, bootId: uuid } });
    if (fault === 'delete-on-termination') t.v.Attachments![0]!.DeleteOnTermination = true;
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.v.State).toBe('in-use');
    expect(t.effects).toEqual([]);
  },
  30000,
);

import { retired } from '../../automation/convergence.js';
it.each([
  'verified',
  'missing-lock',
  'expired',
  'attached',
  'wrong-writer',
  'ongoing',
  'replay',
] as const)(
  'consumes an exact preservation receipt at the refresh gate (%s)',
  async (fault) => {
    const t = await setup();
    await t.seed('HOOK#' + instanceId + '#terminate', {
      deploymentId: example.id,
      role: 'ingress',
      instanceId,
      transition: 'terminate',
      attemptId: protection,
      phase: 'ACKNOWLEDGED',
      decision: 'CONTINUE',
      verified: true,
      maxGap: 20,
      startedAt: 300,
      completedAt: 400,
      deadline: 900,
    });
    await t.seed('HOOK_DECISION#' + protection, {
      instanceId,
      attemptId: protection,
      gate: 'DRAINED',
      decision: 'CONTINUE',
    });
    await t.seed('OP#' + protection, { phase: 'SUCCEEDED' });
    expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'PRESERVED' });
    const key = deployment(example.id, 'WAL#' + volumeId);
    const source = (await t.db.get<WalRecord>(key)).value!;
    if (fault === 'missing-lock') t.behavior.cooling = true;
    if (fault === 'attached') t.v.Attachments = [{ InstanceId: instanceId }];
    if (fault === 'expired') await t.db.seed(key, { ...source, lockExpiresAt: t.now() });
    if (fault === 'wrong-writer')
      await t.db.seed(key, { ...source, writerFence: 'COMPUTE_STOPPED' });
    if (fault === 'replay')
      await t.db.seed(key, { ...source, disposition: 'RETAINED', recoveryStatus: 'RECOVERING' });
    if (fault === 'ongoing') await t.seed('OP#' + t.ref.operationId, { phase: 'RUNNING' });
    const observer = await harness(
      'refreshCollectors',
      {
        kind: 'refresh',
        role: 'ingress',
        rollback: false,
        variant: '00',
        request: {
          deploymentId: example.id,
          operationId: 'refresh',
          revision: 'r0042',
          expectedRevision: 'r0041',
          strategy: 'instance-refresh',
          schemaVersion: 1,
        },
      },
      async (w) => {
        const digest = await retired(w, instanceId, 'ingress', 300, w.at + 10);
        return w.success('RETIRED', digest);
      },
      example,
      t.db,
      'refresh',
    );
    const result = await observer.invoke();
    if (fault === 'verified') {
      expect(result).toMatchObject({ status: 'SUCCEEDED', phase: 'RETIRED' });
      expect((await t.db.get(key)).value).toEqual(source);
    } else expect(result).toMatchObject({ status: 'BLOCKED' });
    expect(t.effects).toEqual(['snapshot', 'lock']);
  },
  30000,
);
