import { promiseCommands } from '../fixtures/commands.js';
import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { afterEach, afterAll, beforeAll, it, expect, vi } from 'vitest';
import { ModifyVolumeCommand, DescribeVolumesModificationsCommand } from '@aws-sdk/client-ec2';
import { expand } from '../../automation/expandWalVolume.js';
import { growthKey } from '../../automation/growth-queue.js';
import { GiB, type GrowthIntent, type WalRecord } from '../../automation/growth.js';
import { deployment, hash } from '../../automation/contracts.js';
import { actionKey } from '../../automation/intents.js';
import { harness, example } from './harness.js';
import * as disks from '../../automation/compute.js';
import * as metrics from '../../automation/metrics.js';
import * as quotas from '../../automation/quotas.js';
import * as commands from '../../automation/ssm.js';
import { compute } from '../../automation/compute.js';

beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});
const instanceId = 'i-0123456789abcdef0';
const volumeId = 'vol-1234567890abcdef0';
const uuid = '89abcdef-0123-4567-89ab-cdef01234567';
const bootId = '12345678-0123-4567-89ab-cdef01234567';
const input = { kind: 'grow' as const, instanceId, volumeId, mappingGeneration: 1 };
const mount = {
  bootId,
  volumeId,
  volumeGeneration: 1,
  serial: volumeId.replace('-', ''),
  filesystemUuid: uuid,
  device: '/dev/nvme1n1',
  majorMinor: '259:1',
  mountId: 81,
  writable: true,
  uid: 981,
  gid: 981,
  mode: 0o700,
};
const wal: WalRecord = {
  owner: instanceId,
  volumeId,
  uuid,
  az: 'ap-southeast-2a',
  createdAt: 1,
  attachedAt: 2,
  parked: [],
  startId: 'first',
  queueGeneration: 1,
  revision: 'r0001',
  mappingGeneration: 1,
  disposition: 'OPEN',
  mount,
};
async function setup(
  prior?: GrowthIntent,
  firstRead:
    | 'ready'
    | 'absent'
    | 'device-pending'
    | 'conflict'
    | 'remapped'
    | 'no-history'
    | 'guard'
    | 'changed-history'
    | 'after-service' = 'ready',
) {
  const test = await harness('expandWalVolume', input, expand);
  await test.seed('INVENTORY', {
    ...example,
    policy: { costCeilingRef: 'approval' },
    buffer: { durability: 'ebs', maxWalGiB: 700 },
  });
  await test.seed('WAL#' + volumeId, prior ? { ...wal, growth: prior } : wal);
  vi.stubEnv('WAL_KEY_ARN', 'key');
  vi.stubEnv('MAX_WAL_GIB', '700');
  let size = prior?.target ?? 343,
    extended = prior?.phase === 'EXTENDED';
  const observed: string[] = [];
  const instance = vi.spyOn(disks, 'inspectInstance').mockResolvedValue({
    id: instanceId,
    fleet: 'ingress',
    az: wal.az,
    subnet: 'subnet',
    templateId: 'template',
    templateVersion: 1,
    amiId: 'ami',
    state: 'running',
    launchedAt: 1,
    root: 'vol-00000000000000000',
    wal: volumeId,
    maxWalGiB: 700,
  });
  vi.spyOn(disks, 'describeVolume').mockImplementation(async () => ({
    VolumeId: volumeId,
    Size: observed.at(-1) === 'device-pending' ? 343 : size,
    State: 'in-use',
    AvailabilityZone: wal.az,
    KmsKeyId: 'key',
    Tags: [
      { Key: 'StorageRole', Value: 'wal' },
      { Key: 'AllowWalGrowth', Value: 'true' },
      { Key: 'Fleet', Value: 'ingress' },
    ],
    Attachments: [
      {
        InstanceId: instanceId,
        Device: '/dev/sdf',
        DeleteOnTermination: false,
        State: 'attached',
        VolumeId: volumeId,
      },
    ],
  }));
  vi.spyOn(commands, 'inspect').mockImplementation(async () => ({
    bootId,
    sampledAt: test.now(),
    mount,
    collector: { state: 'RUNNING', startId: 'first', runningRevision: 'r0001' },
    forwarder: { state: 'ABSENT' },
  }));
  vi.spyOn(commands, 'command').mockImplementation(async (w, id, _role, label, args) => {
    expect(args.targetGiB).toBe(515);
    expect(args.volumeGeneration).toBe(w.lease('WAL#' + volumeId).generation);
    test.effects.push('xfs');
    extended = true;
    return {
      schemaVersion: 1,
      actionId: w.id(label),
      instanceId: id,
      hostGeneration: 1,
      status: 'OK',
      geometry: {
        deviceBytes: size * GiB,
        blockSize: 4096,
        blocks: ((size - 1) * GiB) / 4096,
        freeBytes: 250 * GiB,
      },
    };
  });
  vi.spyOn(metrics, 'emit').mockResolvedValue(undefined);
  vi.spyOn(metrics, 'diskPressure').mockImplementation(async () => {
    if (extended) test.advance(60);
    return {
      trigger: !extended,
      reason: 'UTILIZATION',
      severity: 'WARNING',
      runway: null,
      trend: 'flat',
      bytesPerSecond: 0,
      latest: {
        time: test.now(),
        usedPercent: 70,
        free: 100 * GiB,
        total: (size - 1) * GiB,
        identity: 'test',
      },
    };
  });
  vi.spyOn(quotas, 'limits').mockResolvedValue({
    storageQuotaGiB: 10000,
    modificationQuotaGiB: 10000,
  });
  vi.spyOn(quotas, 'storageUsage').mockResolvedValue(1000);
  vi.spyOn(quotas, 'changesInProgress').mockResolvedValue(0);
  promiseCommands(compute(example)).mockImplementation(async (cmd) => {
    if (cmd instanceof ModifyVolumeCommand) {
      expect(cmd.input.Size).toBe(515);
      test.effects.push('modify');
      size = 515;
      throw Object.assign(new Error('response dropped after resize'), { name: 'TimeoutError' });
    }
    if (cmd instanceof DescribeVolumesModificationsCommand) {
      const view = observed.length ? 'ready' : firstRead;
      observed.push(view);
      if ((firstRead === 'no-history' && size === 343) || (view === 'no-history' && prior)) {
        throw Object.assign(new Error('No history'), {
          name: 'InvalidVolumeModification.NotFound',
        });
      }
      if (firstRead === 'guard' && observed.length === 2)
        throw Object.assign(new Error('No access'), { name: 'UnauthorizedOperation' });
      if (firstRead === 'changed-history' && observed.length === 2)
        return {
          VolumesModifications: [
            {
              VolumeId: volumeId,
              StartTime: new Date(test.now() * 1000),
              ModificationState: 'completed',
              TargetSize: size,
            },
          ],
        };
      if (firstRead === 'after-service' && size !== 343)
        throw Object.assign(new Error('Unavailable'), { name: 'AccessDenied' });
      if (view === 'absent') return { VolumesModifications: [] };
      if (view === 'remapped')
        await test.seed('WAL#' + volumeId, { ...wal, mappingGeneration: 2, growth: prior });
      return {
        VolumesModifications:
          size === 343
            ? []
            : [
                {
                  VolumeId: volumeId,
                  OriginalSize: 343,
                  TargetSize: view === 'conflict' ? 600 : size,
                  StartTime: new Date(test.now() * 1000),
                  ModificationState: extended ? 'completed' : 'optimizing',
                },
              ],
      };
    }
    throw new Error('Unexpected RPC');
  });
  return { ...test, instance, observed };
}

it('reconciles a lost EBS response and grows XFS on a new fenced generation exactly once', async () => {
  const t = await setup();
  expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'FILESYSTEM_VERIFIED' });
  expect(t.effects).toEqual(['modify', 'xfs']);
  expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
    growth: { phase: 'COMPLETED', target: 515 },
  });
}, 30000);

it.each(['planning', 'issue', 'missing'] as const)(
  'respects the predecessor WAL ceiling during %s before any modification',
  async (phase) => {
    const t = await setup();
    const read = t.instance.getMockImplementation()!;
    let count = 0;
    t.instance.mockImplementation(async (...args) => {
      const host = await read(...args);
      if (phase === 'missing') {
        const { maxWalGiB: _missing, ...without } = host;
        return without;
      }
      return { ...host, maxWalGiB: phase === 'issue' && ++count === 1 ? 700 : 500 };
    });
    expect(await t.invoke()).toMatchObject(
      phase === 'missing'
        ? { status: 'BLOCKED', reasonCode: 'MISSING_CEILING' }
        : { status: 'NO_OP', phase: 'RESIZE_NOT_ISSUED' },
    );
    expect(t.effects).toEqual([]);
    expect((await t.db.get(growthKey(example.id, volumeId))).value).toBeUndefined();
    expect(
      (await t.db.get(deployment(example.id, 'LOCK#WAL#' + volumeId))).value,
    ).not.toHaveProperty('owner');
    if (phase !== 'missing')
      expect(metrics.emit).toHaveBeenCalledWith(
        expect.anything(),
        expect.objectContaining({ WalGrowthCapped: 1 }),
      );
    expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).not.toHaveProperty(
      'growth',
    );
  },
  30000,
);
it('keeps the growth reservation when an existing resize could have been issued', async () => {
  const t = await setup();
  const read = t.instance.getMockImplementation()!;
  t.instance.mockImplementation(async (...args) => ({ ...(await read(...args)), maxWalGiB: 500 }));
  const label = 'resize-' + volumeId;
  const id =
    label +
    '-' +
    hash(JSON.stringify([example.id, t.ref.operationId, t.ref.workId, t.ref.attempt, label])).slice(
      0,
      32,
    );
  const key = actionKey(t.ref, id);
  await t.db.seed(key, { phase: 'ISSUING' });
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'GROWTH_FENCED' });
  expect(t.effects).toEqual([]);
  expect((await t.db.get(key)).value).toEqual({ phase: 'ISSUING' });
  expect((await t.db.get(growthKey(example.id, volumeId))).value).toHaveProperty(
    'growthOperationId',
    t.ref.operationId,
  );
  expect((await t.db.get(deployment(example.id, 'LOCK#WAL#' + volumeId))).value).toHaveProperty(
    'owner',
    t.ref.operationId,
  );
}, 30000);
const interrupted = {
  operationId: 'test-operation',
  size: 343,
  target: 515,
  mappingGeneration: 1,
  originalBytes: 342 * GiB,
  startedAt: 1699999800,
} as const;

it.each(['REQUESTED', 'USABLE', 'EXTENDED', 'MEASURED'] as const)(
  'resumes a %s expansion without another EC2 modification or a stranded maintenance block',
  async (state) => {
    const extended = state === 'EXTENDED' || state === 'MEASURED';
    const t = await setup({
      ...interrupted,
      phase: state === 'MEASURED' ? 'EXTENDED' : state,
      ...(extended && { geometryBytes: 514 * GiB, changedAt: 1699999850 }),
      ...(state === 'MEASURED' && { measuredAt: 1699999950 }),
    });
    expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'FILESYSTEM_VERIFIED' });
    expect(t.effects).toEqual(extended ? [] : ['xfs']);
    expect((await t.db.get(growthKey(example.id, volumeId))).value).toBeUndefined();
    expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
      growth: { phase: 'COMPLETED', target: 515 },
    });
  },
);

it.each(['absent', 'device-pending', 'no-history'] as const)(
  'waits on %s readback without issuing another resize',
  async (first) => {
    const t = await setup({ ...interrupted, phase: 'REQUESTED' }, first);
    expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'FILESYSTEM_VERIFIED' });
    expect(t.observed.slice(0, 2)).toEqual([first, 'ready']);
    expect(t.effects).toEqual(['xfs']);
  },
);

it('treats explicit missing history as empty only for a verified disk', async () => {
  const t = await setup(undefined, 'no-history');
  expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'FILESYSTEM_VERIFIED' });
  expect(t.effects).toEqual(['modify', 'xfs']);
});

it('withdraws a reservation when modification history changes after the budget check', async () => {
  const t = await setup(undefined, 'changed-history');
  expect(await t.invoke()).toMatchObject({ status: 'NO_OP', phase: 'RESIZE_NOT_ISSUED' });
  expect(t.effects).toEqual([]);
  expect((await t.db.get(growthKey(example.id, volumeId))).value).toBeUndefined();
  const disk = (await t.db.get<WalRecord>(deployment(example.id, 'WAL#' + volumeId))).value!;
  expect(disk.growth).toBeUndefined();
});

it.each(['guard', 'after-service'] as const)(
  'settles only provably unissued growth on a %s error',
  async (phase) => {
    const t = await setup(undefined, phase);
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'ACCESS_DENIED' });
    const record = (await t.db.get<WalRecord>(deployment(example.id, 'WAL#' + volumeId))).value!;
    const slot = (await t.db.get(growthKey(example.id, volumeId))).value;
    const lock = (await t.db.get(deployment(example.id, 'LOCK#WAL#' + volumeId))).value;
    if (phase === 'guard') {
      expect(t.effects).toEqual([]);
      expect(record.growth).toBeUndefined();
      expect(slot).toBeUndefined();
      expect(lock).not.toHaveProperty('owner');
    } else {
      expect(t.effects).toEqual(['modify']);
      expect(record.growth).toMatchObject({ phase: 'REQUESTED', target: 515 });
      expect(slot).toBeDefined();
      expect(lock).toHaveProperty('owner');
    }
  },
);

it.each(['HOST#' + instanceId, 'WAL#' + volumeId])(
  'takes over %s only after exact settlement of its expired owner',
  async (resource) => {
    for (const valid of [false, true]) {
      const t = await setup();
      const prior = {
        owner: 'previous',
        workId: 'root',
        attempt: 1,
        generation: 1,
        claimId: 'old',
        expiresAt: t.now() - 120,
        outstanding: [],
      };
      await t.seed('LOCK#' + resource, prior);
      await t.seed('FENCE#' + resource + '#1', {
        resource,
        prior: valid ? prior : { ...prior, claimId: 'stale' },
        observedAt: t.now() - 90,
        executionStopped: true,
        commandsSettled: true,
        effectsVerified: true,
        proofDigest: 'a'.repeat(64),
      });
      expect(await t.invoke()).toMatchObject(
        valid ? { status: 'SUCCEEDED' } : { status: 'BLOCKED', reasonCode: 'UNPROVEN_FENCE' },
      );
      expect(t.effects).toEqual(valid ? ['modify', 'xfs'] : []);
      vi.restoreAllMocks();
    }
  },
  30000,
);

it('preserves an unresolved resize without extending the original deadline', async () => {
  const t = await setup({ ...interrupted, phase: 'REQUESTED', startedAt: 1700000000 - 43200 });
  expect(await t.invoke()).toMatchObject({
    status: 'BLOCKED',
    reasonCode: 'MODIFICATION_UNRESOLVED',
  });
  expect(t.observed).toEqual([]);
  expect(t.effects).toEqual([]);
});

it('holds an interrupted resize if EC2 reports a different target', async () => {
  const t = await setup({ ...interrupted, phase: 'REQUESTED' }, 'conflict');
  expect(await t.invoke()).toMatchObject({
    status: 'BLOCKED',
    reasonCode: 'MODIFICATION_CONFLICT',
  });
  expect(t.observed).toEqual(['conflict']);
  expect(t.effects).toEqual([]);
});

it('cannot complete against a replacement mapping that arrives during the last EC2 poll', async () => {
  const t = await setup(
    {
      ...interrupted,
      phase: 'EXTENDED',
      changedAt: 1699999850,
      geometryBytes: 514 * GiB,
      measuredAt: 1699999950,
    },
    'remapped',
  );
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'GROWTH_MAPPING' });
  expect(t.effects).toEqual([]);
  expect((await t.db.get(deployment(example.id, 'WAL#' + volumeId))).value).toMatchObject({
    mappingGeneration: 2,
    growth: { phase: 'EXTENDED' },
  });
});

it('refuses to resume an expansion attached to a different mapping generation', async () => {
  const t = await setup({ ...interrupted, phase: 'USABLE', mappingGeneration: 2 });
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'GROWTH_MAPPING' });
  expect(t.effects).toEqual([]);
  expect((await t.db.get(growthKey(example.id, volumeId))).value).toBeUndefined();
});

it('rejects a root device without changing either the volume or the filesystem', async () => {
  const t = await setup();
  t.instance.mockResolvedValue({
    id: instanceId,
    fleet: 'ingress',
    az: wal.az,
    subnet: 'subnet',
    templateId: 'template',
    templateVersion: 1,
    amiId: 'ami',
    state: 'running',
    launchedAt: 1,
    wal: volumeId,
    root: volumeId,
  });
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'DISK_IDENTITY' });
  expect(t.effects).toEqual([]);
}, 30000);
