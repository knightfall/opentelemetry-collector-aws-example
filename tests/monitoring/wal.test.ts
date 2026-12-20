import { expect, it, vi } from 'vitest';
import { compute } from '../../automation/compute.js';
import { promiseCommands } from '../fixtures/commands.js';
import type { MetricAlarm } from '@aws-sdk/client-cloudwatch';
import { canonical, operationKey, type OperationRow } from '../../automation/contracts.js';
import { diskBinding, type WalRecord } from '../../automation/growth.js';
import { hookKey, initialHook } from '../../automation/hooks.js';
import { reconcileWal, walServices, type WalApi } from '../../automation/monitor-wal.js';
import { disk, id, key, op, s, services } from './fixtures.js';
import { knownWorker } from './recovery-fixture.js';

const mount = {
  volumeId: disk,
  filesystemUuid: 'uuid',
  serial: disk.replace('-', ''),
  device: '/dev/nvme1n1',
  writable: true,
  volumeGeneration: 2,
  bootId: 'boot',
  mountId: 2,
  majorMinor: '259:2',
  uid: 981,
  gid: 981,
  mode: 0o700,
};
const wal: WalRecord = {
  volumeId: disk,
  owner: id,
  uuid: 'uuid',
  disposition: 'OPEN',
  mount,
  az: 'ap-southeast-2a',
  mappingGeneration: 4,
  queueGeneration: 1,
  revision: 'r0001',
  createdAt: 1,
  attachedAt: 100,
  startId: 'writer',
  parked: [],
};
const signal = { volumeId: disk, generation: 4 };
const walKey = key('WAL#' + disk);
async function fixture() {
  const state = services();
  await state.db.seed(walKey, wal);
  const slot = { instanceId: id, unit: 'collector', state: 'RUNNING', startId: 'writer' };
  await state.db.seed(key('SLOT#' + id + '#collector'), slot);
  await state.db.seed(key('START#' + id + '#writer'), {
    ...slot,
    bootId: 'boot',
    volumeId: disk,
    filesystemUuid: 'uuid',
    revision: 'r0001',
  });
  const alarms = new Map<string, MetricAlarm>();
  const calls: { read: string[][]; writes: string[]; deletes: string[][] } = {
    read: [],
    writes: [],
    deletes: [],
  };
  const api: WalApi = {
    recoveryPage: async () => ({ Reservations: [] }),
    alarms: {
      topic: 'arn:aws:sns:ap-southeast-2:111122223333:operations',
      async dimensions(w) {
        return { ...diskBinding(w).dimensions, host: 'private' };
      },
      async describe(names) {
        calls.read.push(names);
        return names.flatMap((name) => (alarms.has(name) ? [alarms.get(name)!] : []));
      },
      async write(alarm) {
        calls.writes.push(alarm.AlarmName!);
        alarms.set(alarm.AlarmName!, alarm);
      },
      async remove(names) {
        calls.deletes.push(names);
        names.forEach((name) => alarms.delete(name));
      },
    },
    async capacity() {
      return { size: 343, maxWalGiB: 700 };
    },
    async pressure(w) {
      const identity = canonical([diskBinding(w).identity, await api.alarms.dimensions(w)]);
      return {
        trigger: true,
        severity: 'WARNING',
        reason: 'UTILIZATION',
        trend: 'flat',
        bytesPerSecond: 0,
        runway: null,
        latest: { identity, time: 960, usedPercent: 70, total: 2000, free: 600 },
      };
    },
    async departed() {
      return true;
    },
    async detached() {
      return true;
    },
    async verifyLock(w) {
      return w.lockExpiresAt!;
    },
    async monitorChange() {},
    now: () => 1000,
    ceiling: 700,
  };
  return { ...state, alarms, alarmCalls: calls, api };
}
it('installs all six exact alarms, repairs drift on reread and suppresses duplicate growth', async () => {
  const { dispatch, api, calls, alarmCalls, alarms } = await fixture();
  expect((await reconcileWal(s, dispatch, api, signal)).WalAlarmGaps).toBe(0);
  expect(alarmCalls.writes).toHaveLength(6);
  expect(alarms.size).toBe(6);
  expect(alarmCalls.read).toHaveLength(2);
  for (const alarm of alarms.values()) {
    expect(alarm.Dimensions).toHaveLength(6);
    expect(alarm.AlarmActions).toEqual([api.alarms.topic]);
  }
  const name = alarmCalls.writes[0]!;
  alarms.get(name)!.AlarmActions = ['wrong'];
  await reconcileWal(s, dispatch, api);
  expect(alarms.get(name)?.AlarmActions).toEqual([api.alarms.topic]);
  expect(alarmCalls.writes).toHaveLength(7);
  await reconcileWal(s, dispatch, api);
  expect(alarmCalls.writes).toHaveLength(7);
  expect(calls).toHaveLength(1);
});
it('an alarm is only a wakeup and a quiet stale generation cannot start growth', async () => {
  const { dispatch, api, calls, alarmCalls } = await fixture();
  await reconcileWal(s, dispatch, api, { volumeId: disk, generation: 3 });
  expect(alarmCalls.read).toEqual([]);
  const fresh = api.pressure;
  api.pressure = async (w) => ({ ...(await fresh(w)), trigger: false });
  await reconcileWal(s, dispatch, api, signal);
  expect(calls).toEqual([]);
  api.pressure = fresh;
  await reconcileWal(s, dispatch, api);
  expect(calls).toHaveLength(1);
});
it.each(['drift', 'identity', 'metric', 'clock', 'remap', 'missing'] as const)(
  'fails closed for %s ambiguity before dispatch',
  async (failure) => {
    const { db, api, calls, dispatch } = await fixture();
    const fresh = api.pressure;
    if (failure === 'drift') api.alarms.write = async () => {};
    if (failure === 'identity') await db.seed(walKey, { ...wal, uuid: 'other' });
    if (failure === 'missing')
      api.alarms.dimensions = async () => {
        throw new Error('missing');
      };
    if (failure === 'clock' || failure === 'metric' || failure === 'remap')
      api.pressure = async (w) => {
        const p = await fresh(w);
        if (failure === 'remap') await db.seed(walKey, { ...wal, mappingGeneration: 5 });
        if (failure === 'metric') p.latest.identity = 'old';
        if (failure === 'clock') p.latest.time = 100;
        return p;
      };
    expect((await reconcileWal(s, dispatch, api)).WalAlarmGaps).toBe(1);
    expect(calls).toEqual([]);
  },
);
it('replaces alarms only when the mapping generation advances', async () => {
  const { db, api, dispatch, alarmCalls, alarms } = await fixture();
  const fresh = api.pressure;
  api.pressure = async (w) => ({ ...(await fresh(w)), trigger: false });
  await reconcileWal(s, dispatch, api);
  const moved = { ...wal, mount: { ...mount, device: '/dev/nvme2n1', mountId: 3 } };
  await db.seed(walKey, moved);
  expect((await reconcileWal(s, dispatch, api)).WalAlarmGaps).toBe(1);
  expect(alarmCalls.deletes).toHaveLength(0);
  await db.seed(walKey, { ...moved, mappingGeneration: 5 });
  expect((await reconcileWal(s, dispatch, api)).WalAlarmGaps).toBe(0);
  expect(alarmCalls.deletes).toHaveLength(1);
  expect(alarms.size).toBe(6);
  expect([...alarms.keys()].every((name) => name.includes('-g5-'))).toBe(true);
});
it('reports an old template limit before dispatching growth under a larger fleet ceiling', async () => {
  const { api, dispatch, calls } = await fixture();
  api.ceiling = 1200;
  api.capacity = async () => ({ size: 515, maxWalGiB: 700 });
  expect((await reconcileWal(s, dispatch, api)).WalGrowthCapped).toBe(1);
  expect(calls).toHaveLength(0);
});
it('reports a cap even with no pressure and observes an old in-flight change without dispatch', async () => {
  const { db, api, dispatch, calls } = await fixture();
  api.capacity = async () => ({ size: 515, maxWalGiB: 700 });
  expect((await reconcileWal(s, dispatch, api)).WalGrowthCapped).toBe(1);
  await db.seed(walKey, { ...wal, growth: { operationId: 'original', phase: 'REQUESTED' } });
  api.monitorChange = async () => {
    throw new Error('expired change');
  };
  expect((await reconcileWal(s, dispatch, api)).WalGrowthStalled).toBe(1);
  expect(calls).toEqual([]);
});

it.each([
  ['missing', 'REQUESTED', 119, 0],
  ['previous', 'REQUESTED', 119, 0],
  ['missing', 'REQUESTED', 120, 1],
  ['previous', 'REQUESTED', 120, 1],
  ['missing', 'USABLE', 1, 1],
  ['different', 'REQUESTED', 10, 1],
  ['failed', 'REQUESTED', 10, 1],
  ['optimizing', 'USABLE', 500, 0],
] as const)('evaluates %s EC2 evidence in %s at age %i', async (view, phase, age, expected) => {
  const { db, api, dispatch, calls } = await fixture();
  const startedAt = api.now() - age;
  await db.seed(walKey, {
    ...wal,
    growth: {
      mappingGeneration: wal.mappingGeneration,
      operationId: 'original',
      phase,
      size: 343,
      target: 515,
      startedAt,
      originalBytes: 342 * 2 ** 30,
    },
  });
  const ec2 = promiseCommands(compute(s));
  ec2.mockResolvedValue({
    VolumesModifications:
      view === 'missing'
        ? []
        : [
            {
              VolumeId: disk,
              StartTime: new Date(1000 * (view === 'previous' ? startedAt - 500 : startedAt)),
              OriginalSize: view === 'previous' ? 200 : 343,
              TargetSize: view === 'previous' ? 343 : view === 'different' ? 600 : 515,
              ModificationState:
                view === 'previous' ? 'completed' : view === 'failed' ? 'failed' : 'optimizing',
            },
          ],
  });
  vi.stubEnv('ALARM_TOPIC_ARN', api.alarms.topic);
  vi.stubEnv('MAX_WAL_GIB', '700');
  try {
    api.monitorChange = walServices(s, api.now).monitorChange;
    expect((await reconcileWal(s, dispatch, api)).WalGrowthStalled).toBe(expected);
    expect(ec2).toHaveBeenCalledTimes(1);
    expect(calls).toEqual([]);
  } finally {
    ec2.mockRestore();
    vi.unstubAllEnvs();
  }
});

async function closed() {
  const state = await fixture();
  const { mount: _mount, ...source } = wal;
  const parked: WalRecord = {
    ...source,
    disposition: 'PARKED',
    parked: ['a'],
    protectedBy: 'departure',
    gateDigest: 'a'.repeat(64),
    journalDigest: 'b'.repeat(64),
    unmountedAt: 860,
  };
  const hook = {
    ...initialHook(
      { deploymentId: s.id, instanceId: id, role: 'ingress', transition: 'terminate' },
      'departure',
      600,
    ),
    phase: 'ACKNOWLEDGED',
    decision: 'CONTINUE',
    verified: true,
    completedAt: 900,
  };
  await state.db.seed(walKey, parked);
  const old = await state.db.get(key('SLOT#' + id + '#collector'));
  await state.db.write([{ before: old, after: null }]);
  return { ...state, parked, hook };
}
it('preserves only after verified termination and detachment and never creates a replay', async () => {
  const { api, db, dispatch, hook, calls } = await closed();
  await reconcileWal(s, dispatch, api);
  expect(calls).toEqual([]);
  await db.seed(hookKey(hook), hook);
  api.departed = async () => false;
  expect((await reconcileWal(s, dispatch, api)).BlockedRecoveries).toBe(1);
  expect(calls).toEqual([]);
  api.departed = async () => true;
  await reconcileWal(s, dispatch, api);
  await reconcileWal(s, dispatch, api);
  expect(calls).toHaveLength(1);
  const { operationId } = JSON.parse(calls[0]!.payload) as { operationId: string };
  const operation = await db.get<OperationRow>(operationKey(op(operationId)));
  expect(operation.value?.request).toEqual({ kind: 'preserve', volumeId: disk, instanceId: id });
});
it.each([
  ['CLEAN_EMPTY', []],
  ['RETAINED', ['a']],
  ['ENROLLING', []],
] as const)('does not create another owner for %s', async (disposition, parked) => {
  const { api, db, dispatch, hook, calls, parked: record } = await closed();
  await db.seed(hookKey(hook), hook);
  await db.seed(walKey, { ...record, disposition, parked });
  await reconcileWal(s, dispatch, api);
  expect(calls).toHaveLength(0);
});
async function snapshotted() {
  const t = await fixture();
  t.api.ceiling = 400;
  await reconcileWal(s, t.dispatch, t.api);
  expect(t.alarms.size).toBe(6);
  const { mount: _mount, ...source } = wal;
  const frozen = {
    ...source,
    disposition: 'PARKED' as const,
    parked: ['a' as const],
    protectedBy: 'standby',
    unmountedAt: 860,
    snapshotId: 'snap-1234567890abcdef0',
    lockExpiresAt: 1000 + 30 * 86400,
  };
  await t.db.seed(walKey, frozen);
  const slot = await t.db.get(key('SLOT#' + id + '#collector'));
  await t.db.write([{ before: slot, after: null }]);
  t.api.departed = async () => false;
  return { ...t, frozen };
}
it('retires exact alarms on a detached standby source after snapshot and retries a failed deletion', async () => {
  const { api, alarmCalls, alarms, db, dispatch, calls } = await snapshotted();
  const remove = api.alarms.remove;
  api.alarms.remove = async () => {
    throw new Error('interrupted');
  };
  expect((await reconcileWal(s, dispatch, api)).BlockedRecoveries).toBe(1);
  expect(alarms.size).toBe(6);
  api.alarms.remove = remove;
  expect((await reconcileWal(s, dispatch, api)).BlockedRecoveries).toBe(0);
  expect(alarms.size).toBe(0);
  expect((await db.get(key('ALARMS#' + disk))).value).toMatchObject({
    retiredAt: 1000,
    generation: 4,
  });
  await reconcileWal(s, dispatch, api);
  expect(alarmCalls.deletes).toHaveLength(1);
  expect(calls).toEqual([]);
});
it.each(['attached', 'remapped', 'unlocked', 'mounted'] as const)(
  'keeps existing alarms for an unresolved %s source',
  async (failure) => {
    const { api, alarms, dispatch, db, frozen } = await snapshotted();
    if (failure === 'attached') api.detached = async () => false;
    if (failure === 'remapped') await db.seed(walKey, { ...frozen, mappingGeneration: 5 });
    if (failure === 'unlocked')
      api.verifyLock = async () => {
        throw new Error('missing lock');
      };
    if (failure === 'mounted') await db.seed(walKey, { ...frozen, mount });
    expect((await reconcileWal(s, dispatch, api)).BlockedRecoveries).toBe(1);
    expect(alarms.size).toBe(6);
  },
);
it('reports each unresolved locked source at seven days, preserving all copies', async () => {
  const { api, db, dispatch, parked, calls } = await closed();
  await db.seed(walKey, {
    ...parked,
    snapshotId: 'snap-1234567890abcdef0',
    lockExpiresAt: 1000 + 7 * 86400,
  });
  expect((await reconcileWal(s, dispatch, api)).WalLockExpiring).toBe(1);
  api.verifyLock = async () => {
    throw new Error('wrong snapshot owner');
  };
  expect((await reconcileWal(s, dispatch, api)).BlockedRecoveries).toBe(1);
  expect(calls).toEqual([]);
});

it.each(['STARTING', 'STOPPING'] as const)(
  'keeps disk alarms through a bounded %s transition and defers growth',
  async (state) => {
    const { db, api, dispatch, calls, alarms } = await fixture();
    const slot = { instanceId: id, unit: 'collector', state, startId: 'writer' };
    const permitKey = key('START#' + id + '#writer');
    const permit = {
      ...slot,
      volumeId: disk,
      bootId: 'boot',
      filesystemUuid: 'uuid',
      revision: 'r0001',
      queueGeneration: 1,
      expiresAt: 1100,
      ...(state === 'STOPPING' ? { stopRequestedAt: 970, stopExpiresAt: 1060 } : {}),
    };
    await db.seed(key('SLOT#' + id + '#collector'), slot);
    await db.seed(permitKey, permit);
    const results = await Promise.all([
      reconcileWal(s, dispatch, api),
      reconcileWal(s, dispatch, api, signal),
    ]);
    expect(results.map((r) => r.WalAlarmGaps)).toEqual([0, 0]);
    expect(alarms.size).toBe(6);
    for (const bad of [
      { expiresAt: 1000, stopExpiresAt: 1000 },
      { expiresAt: 1121, stopExpiresAt: 1061 },
      { queueGeneration: 2 },
      { bootId: 'stale' },
      { state: 'RUNNING' },
    ]) {
      await db.seed(permitKey, { ...permit, ...bad });
      expect((await reconcileWal(s, dispatch, api)).WalAlarmGaps).toBeGreaterThan(0);
    }
    expect(calls).toEqual([]);
  },
);
it('keeps alarms while the exact retired writer settles and never grants growth without a slot', async () => {
  const { db, api, dispatch, calls, alarms } = await fixture();
  const slot = await db.get(key('SLOT#' + id + '#collector'));
  await db.write([{ before: slot, after: null }]);
  const identity = {
    unit: 'collector',
    instanceId: id,
    startId: 'writer',
    bootId: 'boot',
    volumeId: disk,
    revision: 'r0001',
    queueGeneration: 1,
    invocationId: 'a'.repeat(32),
  };
  await db.seed(key('START#' + id + '#writer'), {
    ...identity,
    state: 'STOPPED',
    filesystemUuid: 'uuid',
    processStart: '1234',
    stopRequestedAt: 970,
    stopExpiresAt: 1060,
  });
  const exitKey = key('EXIT#' + id + '#writer');
  const stopKey = key('STOP#' + id + '#writer');
  const decision = { operationId: 'drain', startId: 'writer', gateDigest: 'b'.repeat(64) };
  const stop = { ...identity, ...decision, at: 970, phase: 'STOP_ALLOWED' };
  const exit = { ...decision, digest: 'd'.repeat(64), at: 985 };
  await db.seed(stopKey, stop);
  expect((await reconcileWal(s, dispatch, api)).WalAlarmGaps).toBe(1);
  await db.seed(exitKey, exit);
  expect((await reconcileWal(s, dispatch, api)).WalAlarmGaps).toBe(0);
  expect(alarms.size).toBe(6);
  for (const change of [
    { at: 955 },
    { at: 1010 },
    { gateDigest: 'a'.repeat(64) },
    { operationId: 'other' },
  ]) {
    await db.seed(exitKey, { ...exit, ...change });
    expect((await reconcileWal(s, dispatch, api)).WalAlarmGaps).toBe(1);
  }
  await db.seed(exitKey, exit);
  await db.seed(stopKey, { ...stop, queueGeneration: 4 });
  expect((await reconcileWal(s, dispatch, api)).WalAlarmGaps).toBe(1);
  await db.seed(stopKey, stop);
  api.now = () => 1060;
  expect((await reconcileWal(s, dispatch, api)).WalAlarmGaps).toBe(1);
  expect(calls).toEqual([]);
});

it('keeps an unbound running writer visible and denies growth without exact active evidence', async () => {
  const { db, api, dispatch, calls } = await fixture();
  await db.seed(key('SLOT#' + id + '#collector'), {
    instanceId: id,
    unit: 'collector',
    state: 'RUNNING',
    startId: 'superseded',
  });
  expect((await reconcileWal(s, dispatch, api)).WalAlarmGaps).toBeGreaterThan(0);
  expect(calls).toHaveLength(0);
  const clean = services();
  await clean.db.seed(key('SLOT#' + id + '#collector'), {
    instanceId: id,
    unit: 'collector',
    state: 'RUNNING',
    startId: 'orphan',
  });
  expect((await reconcileWal(s, clean.dispatch, api)).WalAlarmGaps).toBeGreaterThan(0);
});

it('converges concurrent alarm deliveries and sweeps on one mapping and one launch', async () => {
  const { dispatch, api, calls, alarms } = await fixture();
  const results = await Promise.all([
    reconcileWal(s, dispatch, api),
    reconcileWal(s, dispatch, api, signal),
    reconcileWal(s, dispatch, api, signal),
  ]);
  expect(results.map((r) => r.WalAlarmGaps)).toEqual([0, 0, 0]);
  expect(calls).toHaveLength(1);
  expect(alarms.size).toBe(6);
});
it('will not dispatch an expansion if the writer is revoked immediately after claiming pressure', async () => {
  const { db, dispatch, api, calls } = await fixture();
  const write = db.write.bind(db);
  db.write = async (changes) => {
    await write(changes);
    if (changes.some((c) => c.before.key.sk === 'PRESSURE#' + disk)) {
      const writer = key('SLOT#' + id + '#collector');
      await write([{ before: await db.get(writer), after: null }]);
    }
  };
  const result = await reconcileWal(s, dispatch, api, signal);
  expect(calls).toHaveLength(0);
  expect(result.WalAlarmGaps).toBe(1);
});
it('resumes a lost pressure reservation without issuing a duplicate start during the dispatch window', async () => {
  const { db, dispatch, api, calls } = await fixture();
  const write = db.write.bind(db);
  db.write = async (changes) => {
    await write(changes);
    if (changes.some((c) => c.before.key.sk === 'PRESSURE#' + disk)) {
      db.write = write;
      throw new Error('lost reply');
    }
  };
  expect((await reconcileWal(s, dispatch, api, signal)).WalAlarmGaps).toBe(1);
  await reconcileWal(s, dispatch, api);
  expect(calls).toHaveLength(0);
  api.now = () => 1020;
  await reconcileWal(s, dispatch, api);
  expect(calls).toHaveLength(1);
});

it.each([
  ['CLEARED', 0],
  ['PARKED', 0],
  ['QUARANTINED', 1],
  ['UNKNOWN', 1],
] as const)(
  'keeps a billable %s recovery visible until separately dispositioned',
  async (result, unresolved) => {
    const { db, dispatch, api } = await fixture();
    const { launch, instance } = knownWorker();
    api.recoveryPage = async () => ({
      Reservations: [{ OwnerId: s.account, Instances: [instance] }],
    });
    await db.seed(key('RECOVERY_LAUNCH#' + launch.operationId), launch);
    await db.seed(key('RECOVERY#' + launch.instanceId), {
      ...launch,
      phase: 'HELD',
      result,
      heldAt: 900,
      billable: true,
      authorized: false,
      cleanupRequired: true,
    });
    expect(await reconcileWal(s, dispatch, api)).toMatchObject({
      HeldRecoveryHosts: 1,
      UnresolvedRecoveryHosts: unresolved,
    });
  },
);
it('escalates expired active recovery and quarantined sources even if host receipt was lost', async () => {
  const { db, dispatch, api } = await fixture();
  await db.seed(key('RECOVERY#' + id), {
    instanceId: id,
    phase: 'INSPECTING',
    authorized: true,
    expiresAt: 999,
  });
  await db.seed(walKey, { ...wal, disposition: 'RETAINED', recoveryStatus: 'QUARANTINED' });
  expect(await reconcileWal(s, dispatch, api)).toMatchObject({
    HeldRecoveryHosts: 0,
    UnresolvedRecoveryHosts: 1,
    BlockedRecoveries: 1,
  });
});
