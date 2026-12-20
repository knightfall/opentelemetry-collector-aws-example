import { DescribeInstancesCommand } from '@aws-sdk/client-ec2';
import { afterEach, expect, it, vi } from 'vitest';
import { compute } from '../../automation/compute.js';
import { hash } from '../../automation/contracts.js';
import { recoveryInventory } from '../../automation/monitor-recovery.js';
import { promiseCommands } from '../fixtures/commands.js';
import { disk, id, key, s, services } from './fixtures.js';
import { knownWorker } from './recovery-fixture.js';

afterEach(() => vi.restoreAllMocks());
const operationId = 'orphan';
const launchToken = hash('worker');
const launch = {
  operationId,
  deploymentId: s.id,
  attempt: 1,
  workId: 'root',
  actionId: 'launch-worker-' + hash('orphan').slice(0, 32),
  sourceVolumeId: disk,
  phase: 'ISSUING',
  issuedAt: 1000,
  launchToken,
};
const launchKey = key('RECOVERY_LAUNCH#' + operationId);
const other = 'i-1234567890abcdef1';
function activeOwner() {
  const { launch } = knownWorker();
  return {
    deploymentId: s.id,
    operationId: launch.operationId,
    phase: 'RUNNING',
    attempt: 1,
    deadline: 2300,
    request: { kind: 'recover', volumeId: launch.sourceVolumeId, approvalId: launch.approvalId },
  };
}
it.each([
  'healthy',
  'fabricated',
  'blocked',
  'failed',
  'terminal',
  'missing',
  'mismatch',
  'stale',
  'expired',
  'unlinked',
  'read-error',
] as const)('checks active worker ownership when controller state is %s', async (fault) => {
  const { db } = services();
  const { launch, instance } = knownWorker();
  const op = activeOwner();
  await db.seed(key('RECOVERY_LAUNCH#' + launch.operationId), launch);
  await db.seed(key('RECOVERY#' + launch.instanceId), {
    ...launch,
    phase: fault === 'fabricated' || fault === 'unlinked' ? 'INSPECTING' : 'PREPARING',
    authorized: true,
    expiresAt: 2100,
  });
  if (fault === 'blocked') op.phase = 'BLOCKED';
  if (fault === 'failed') op.phase = 'FAILED';
  if (fault === 'terminal') op.phase = 'SUCCEEDED';
  if (fault === 'mismatch') op.request.approvalId = 'other-review';
  if (fault === 'stale') op.attempt = 3;
  if (fault === 'expired') op.deadline = 1400;
  if (fault === 'fabricated' || fault === 'unlinked') op.attempt = 2;
  const ownerKey = key('OP#' + launch.operationId);
  if (fault !== 'missing')
    await db.seed(ownerKey, {
      ...op,
      ...(fault === 'fabricated'
        ? {
            outcome: {
              operationId: launch.operationId,
              workId: 'root',
              status: 'SUCCEEDED',
              phase: 'HANDOFF_REQUESTED',
            },
          }
        : {}),
    });
  if (fault === 'read-error') vi.spyOn(db, 'get').mockRejectedValue(new Error('unavailable'));
  const before = db.version;
  for (let i = 0; i < 2; i++) {
    const actual = await recoveryInventory(s, db, 1500, async () => ({
      Reservations: [{ OwnerId: s.account, Instances: [instance] }],
    }));
    expect(actual).toEqual({
      HeldRecoveryHosts: 0,
      UnresolvedRecoveryHosts: fault === 'healthy' ? 0 : 1,
    });
  }
  expect(db.version).toBe(before);
});
const machine = (InstanceId: string, ClientToken = launchToken) => ({
  InstanceId,
  ClientToken,
  State: { Name: 'running' },
  Tags: [
    { Key: 'DeploymentId', Value: s.id },
    { Key: 'Fleet', Value: 'replay' },
    { Key: 'OperationId', Value: operationId },
  ],
});
const tagFilters = [
  { Name: 'tag:DeploymentId', Values: [s.id] },
  { Name: 'tag:Fleet', Values: ['replay'] },
];
const reservations = (...Instances: ReturnType<typeof machine>[]) => ({
  Reservations: [{ OwnerId: s.account, Instances }],
});

it('reports a tagged worker outside the ledger on a later page without granting ownership', async () => {
  const { db } = services();
  const api = promiseCommands(compute(s));
  api
    .mockResolvedValueOnce({ Reservations: [], NextToken: 'later' })
    .mockResolvedValueOnce(reservations(machine(id)));
  expect(await recoveryInventory(s, db, 1500)).toEqual({
    HeldRecoveryHosts: 1,
    UnresolvedRecoveryHosts: 1,
  });
  expect(api.mock.calls.map(([c]) => (c as DescribeInstancesCommand).input)).toEqual([
    { Filters: tagFilters, MaxResults: 100 },
    { Filters: tagFilters, MaxResults: 100, NextToken: 'later' },
  ]);
  expect(db.version).toBe(0);
});

it('scans launch tokens independently of mutable tags and counts unique unresolved instances once', async () => {
  const { db } = services();
  await db.seed(launchKey, launch);
  const before = db.version;
  const api = promiseCommands(compute(s));
  const byToken = [{ Name: 'client-token', Values: [launchToken] }];
  api.mockImplementation(async (c) => {
    if (!(c instanceof DescribeInstancesCommand)) throw new Error('Unexpected mutation');
    if (c.input.Filters?.[0]?.Name === 'tag:DeploymentId') return reservations(machine(id));
    if (!c.input.NextToken) return { ...reservations(machine(id)), NextToken: 'second' };
    return reservations({ ...machine(other), Tags: [] });
  });
  expect(await recoveryInventory(s, db, 1500)).toEqual({
    HeldRecoveryHosts: 2,
    UnresolvedRecoveryHosts: 2,
  });
  expect(api.mock.calls.map(([c]) => (c as DescribeInstancesCommand).input)).toEqual(
    expect.arrayContaining([
      { Filters: tagFilters, MaxResults: 100 },
      { Filters: byToken, MaxResults: 100 },
      { Filters: byToken, MaxResults: 100, NextToken: 'second' },
    ]),
  );
  expect(api.mock.calls.every(([c]) => c instanceof DescribeInstancesCommand)).toBe(true);
  expect(db.version).toBe(before);
});

it.each(['empty', 'error', 'cycle', 'invalid', 'no-identity'] as const)(
  'preserves an unknown launch during %s discovery',
  async (fault) => {
    const { db } = services();
    await db.seed(launchKey, launch);
    const before = db.version;
    const api = promiseCommands(compute(s));
    if (fault === 'error') api.mockRejectedValue(new Error('timeout'));
    else if (fault === 'cycle') api.mockResolvedValue({ Reservations: [], NextToken: 'repeated' });
    else if (fault === 'invalid') api.mockResolvedValue({});
    else if (fault === 'no-identity') api.mockResolvedValue(reservations(machine('invalid')));
    else api.mockResolvedValue({ Reservations: [] });
    expect(await recoveryInventory(s, db, 1500)).toEqual({
      HeldRecoveryHosts: 0,
      UnresolvedRecoveryHosts: 1,
    });
    expect(api.mock.calls.length).toBeGreaterThanOrEqual(2);
    expect(api.mock.calls.length).toBeLessThanOrEqual(4);
    expect(db.version).toBe(before);
  },
);
it('surfaces a discovery outage even without pending ledger entries', async () => {
  const { db } = services();
  promiseCommands(compute(s)).mockRejectedValue(new Error('timeout'));
  expect(await recoveryInventory(s, db, 1500)).toEqual({
    HeldRecoveryHosts: 0,
    UnresolvedRecoveryHosts: 1,
  });
});
it('preserves a verified instance ID lost between launch and registration even when EC2 is unavailable', async () => {
  const { db } = services();
  await db.seed(launchKey, { ...launch, phase: 'OBSERVED', instanceId: id });
  promiseCommands(compute(s)).mockRejectedValue(new Error('timeout'));
  expect(await recoveryInventory(s, db, 1500)).toEqual({
    HeldRecoveryHosts: 1,
    UnresolvedRecoveryHosts: 1,
  });
});

it.each([
  'active',
  'held',
  'identity',
  'operation',
  'profile',
  'zone',
  'public',
  'owner',
  'duplicate',
  'missing',
  'stale-token',
  'missing-launch',
  'missing-worker',
  'expired',
  'wrong-source',
  'restored-attachment',
  'mixed-views',
] as const)('requires a consistent registration and live EC2 evidence for %s', async (fault) => {
  const { db } = services();
  const { launch, instance } = knownWorker();
  const api = promiseCommands(compute(s));
  const active = fault === 'active' || fault === 'expired';
  if (active) await db.seed(key('OP#' + launch.operationId), activeOwner());
  const worker = {
    ...launch,
    ...(active
      ? { phase: 'OPEN', authorized: true, expiresAt: fault === 'expired' ? 800 : 2000 }
      : {
          phase: 'HELD',
          authorized: false,
          billable: true,
          cleanupRequired: true,
          result: 'CLEARED',
          heldAt: 900,
        }),
  };
  if (fault !== 'missing-launch')
    await db.seed(key('RECOVERY_LAUNCH#' + launch.operationId), {
      ...launch,
      ...(fault === 'wrong-source' ? { sourceVolumeId: 'vol-1234567890abcdef3' } : {}),
    });
  if (fault !== 'missing-worker') await db.seed(key('RECOVERY#' + worker.instanceId), worker);
  if (fault === 'identity') instance.InstanceId = id;
  if (fault === 'operation') instance.Tags!.find((t) => t.Key === 'OperationId')!.Value = 'unknown';
  if (fault === 'profile') instance.IamInstanceProfile = { Arn: 'other' };
  if (fault === 'zone') instance.Placement = { AvailabilityZone: 'ap-southeast-2b' };
  if (fault === 'public') instance.PublicIpAddress = '192.0.2.1';
  if (fault === 'stale-token') instance.ClientToken = hash('different');
  if (fault === 'restored-attachment')
    instance.BlockDeviceMappings!.push({
      DeviceName: '/dev/sdf',
      Ebs: { VolumeId: disk, DeleteOnTermination: false },
    });
  const instances =
    fault === 'duplicate' ? [instance, { ...instance, InstanceId: id }] : [instance];
  if (fault === 'mixed-views')
    api.mockResolvedValueOnce({
      Reservations: [
        { OwnerId: s.account, Instances: [{ ...instance, ClientToken: hash('drift') }] },
      ],
    });
  api.mockResolvedValue({
    Reservations:
      fault === 'missing'
        ? []
        : [{ OwnerId: fault === 'owner' ? '000000000000' : s.account, Instances: instances }],
  });
  const before = db.version;
  const two = fault === 'identity' || fault === 'duplicate';
  expect(await recoveryInventory(s, db, 1000)).toEqual({
    HeldRecoveryHosts: active ? 0 : two ? 2 : 1,
    UnresolvedRecoveryHosts: fault === 'held' || fault === 'active' ? 0 : two ? 2 : 1,
  });
  expect(db.version).toBe(before);
  expect(api.mock.calls.every(([c]) => c instanceof DescribeInstancesCommand)).toBe(true);
});

it('retains the allocated ID when the launch token is damaged and both views are unavailable', async () => {
  const { db } = services();
  await db.seed(launchKey, {
    ...launch,
    phase: 'OBSERVED',
    instanceId: id,
    launchToken: 'invalid',
  });
  const api = promiseCommands(compute(s)).mockRejectedValue(new Error('offline'));
  expect(await recoveryInventory(s, db, 1500)).toEqual({
    HeldRecoveryHosts: 1,
    UnresolvedRecoveryHosts: 1,
  });
  expect(api).toHaveBeenCalledTimes(1);
});

it('keeps every unresolved token across bounded query batches', async () => {
  const { db } = services();
  const expected = Array.from({ length: 101 }, (_, i) => hash(String(i)));
  for (const [i, launchToken] of expected.entries())
    await db.seed(key('RECOVERY_LAUNCH#worker-' + i), {
      ...launch,
      operationId: 'worker-' + i,
      launchToken,
    });
  const api = promiseCommands(compute(s)).mockResolvedValue({ Reservations: [] });
  expect(await recoveryInventory(s, db, 1500)).toEqual({
    HeldRecoveryHosts: 0,
    UnresolvedRecoveryHosts: 101,
  });
  const filters = api.mock.calls
    .map(([cmd]) => (cmd as DescribeInstancesCommand).input.Filters![0]!)
    .filter((f) => f.Name === 'client-token');
  expect(filters.map((f) => f.Values?.length)).toEqual([100, 1]);
  expect(filters.flatMap((f) => f.Values)).toEqual(expected);
});
