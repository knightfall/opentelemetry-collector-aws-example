import { expect, it, vi } from 'vitest';
import {
  operation,
  operationKey,
  workKey,
  type WorkRef,
  type LeaseRef,
  type WorkRow,
} from '../../automation/contracts.js';
import { accept, createChild, reference, type Target } from '../../automation/dispatch.js';
import { growthKey, type Extension } from '../../automation/growth-queue.js';
import { hookKey, initialHook } from '../../automation/hooks.js';
import { acquire, reserve } from '../../automation/leases.js';
import { validateStorageRetry, type WalApi } from '../../automation/monitor-wal.js';
import { reconcileWork } from '../../automation/monitor-work.js';
import { remove, required, type Key } from '../../automation/store.js';
import { disk, id, key, op, s, services, msk } from './fixtures.js';

const growth = op('grow');
const volume = key('WAL#' + disk),
  hostClaim = key('LOCK#HOST#' + id),
  walClaim = key('LOCK#WAL#' + disk);
const queue = growthKey(s.id, disk),
  writer = key('START#' + id + '#writer'),
  slot = key('SLOT#' + id + '#collector');
const common = { instanceId: id, volumeId: disk, mappingGeneration: 4 };
const hook = initialHook(
  { deploymentId: s.id, role: 'ingress', instanceId: id, transition: 'terminate' },
  'draining',
  950,
);
const drain = { kind: 'drain' as const, instanceId: id, role: 'ingress' as const, parked: [] };
const blocked = { reasonCode: 'UNRELATED_INCIDENT', at: 990 };
const request = {
  schemaVersion: 1,
  deploymentId: s.id,
  operationId: 'draining',
  revision: 'r0002',
  expectedRevision: 'r0001',
  strategy: 'ssm',
} as const;

async function delegated(standby = false, ordinary = false) {
  const t = services();
  const { db, dispatch, work } = t;
  const patch = async (key: Key, change: object) =>
    db.seed(key, { ...(await required<object>(db, key)).value, ...change });
  const run = async (ref: WorkRef) => patch(workKey(ref), { phase: 'RUNNING' });
  const root = reference(request);
  const leases: LeaseRef[] = [];
  let parent = root;
  if (standby) {
    await accept(dispatch, request, 'deployConfiguration', { kind: 'deploy', request }, 940);
    await run(root);
    const rollout = await acquire(db, await reserve(db, root, 'ROLLOUT', 'rollout', 945), 945);
    leases.push(rollout);
    const { ref: update } = await createChild(
      dispatch,
      root,
      leases,
      'update',
      'updateCollectors',
      { kind: 'update', role: 'ingress', variant: 'ssm', request, rollback: false },
      950,
    );
    await run(update);
    leases.push(
      await acquire(db, await reserve(db, update, 'HOST#' + id, 'host', 955, leases), 955),
    );
    parent = (
      await createChild(
        dispatch,
        update,
        leases,
        'drain',
        'drainCollector',
        { ...drain, targetRevision: 'r0002' },
        956,
      )
    ).ref;
    await run(parent);
  } else {
    await db.seed(hookKey(hook), hook);
    await accept(
      dispatch,
      root,
      'drainCollector',
      { ...drain, hookAttempt: root.operationId },
      950,
    );
    await run(root);
    leases.push(await acquire(db, await reserve(db, root, 'HOST#' + id, 'drain', 955), 955));
  }
  await accept(dispatch, growth, 'expandWalVolume', { kind: 'grow', ...common }, 920);
  await run(reference(growth));
  const window = operation(parent, 'DRAIN_WINDOW#' + parent.workId);
  await db.seed(window, { instanceId: id, startId: 'writer', openedAt: 958, deadline: 1400 });
  await db.seed(queue, {
    ...common,
    startId: 'writer',
    growthOperationId: growth.operationId,
    reservedAt: 925,
  });
  const intent = {
    operationId: growth.operationId,
    mappingGeneration: 4,
    size: 343,
    target: 515,
    startedAt: 930,
    originalBytes: 342 * 2 ** 30,
    phase: 'USABLE',
  };
  await db.seed(volume, {
    volumeId: disk,
    owner: id,
    startId: 'writer',
    revision: 'r0001',
    uuid: 'uuid',
    attachedAt: 100,
    disposition: 'OPEN',
    mappingGeneration: 4,
    queueGeneration: 1,
    growth: intent,
    mount: {
      device: '/dev/nvme1n1',
      volumeId: disk,
      filesystemUuid: 'uuid',
      bootId: 'boot',
      mountId: 2,
      serial: disk.replace('-', ''),
      writable: true,
    },
  });
  const active = { unit: 'collector', state: 'RUNNING', instanceId: id, startId: 'writer' };
  await db.seed(slot, active);
  await db.seed(writer, {
    ...active,
    revision: 'r0001',
    bootId: 'boot',
    volumeId: disk,
    filesystemUuid: 'uuid',
    queueGeneration: 1,
  });
  const input: Extension = {
    ...common,
    kind: 'extend',
    startId: 'writer',
    growthOperationId: growth.operationId,
    hostGeneration: 1,
    target: 515,
    through: 1400,
  };
  let initial: Target | undefined;
  await expect(
    createChild(
      {
        ...dispatch,
        start: async (target) => {
          initial = target;
          throw new Error('lost response');
        },
      },
      parent,
      leases,
      'extend',
      ordinary ? 'drainCollector' : 'expandWalVolume',
      ordinary ? { ...drain, targetRevision: 'r0002' } : input,
      970,
    ),
  ).rejects.toThrow('lost response');
  const child = workKey(reference(root, 'extend'));
  const before = t.calls.length;
  await db.seed(key('BLOCK'), blocked);
  await db.seed(key('PENDING'), {
    operationId: root.operationId,
    grantsState: 'BLOCKED',
    grantGeneration: 4,
    revision: 'r0002',
  });
  const api: WalApi = {
    alarms: {
      topic: 'unused',
      dimensions: async () => ({}),
      describe: async () => [],
      write: async () => {},
      remove: async () => {},
    },
    capacity: vi.fn(async () => ({ size: 515, maxWalGiB: 700 })),
    monitorChange: vi.fn(async () => {}),
    pressure: async () => {
      throw new Error('no pressure measurement needed');
    },
    departed: async () => false,
    detached: async () => false,
    verifyLock: async () => 0,
    now: () => work.now(),
    ceiling: 700,
  };
  work.validateStorage = (w) => validateStorageRetry(s, db, api, w, work.status);
  return { ...t, api, initial, before, patch, parent, child, window, intent, input, leases };
}

it('does not recreate a missing delegated worker under a retained child receipt', async () => {
  const { db, dispatch, child, parent, leases, input, calls, before } = await delegated();
  await db.write([remove(await db.get(child))]);
  await expect(
    createChild(dispatch, parent, leases, 'extend', 'expandWalVolume', input, 1000),
  ).rejects.toThrow('CHILD_CONFLICT');
  expect((await db.get(child)).value).toBeUndefined();
  expect(calls).toHaveLength(before);
});

it.each([false, true])(
  'retries only the same authorised XFS extension through an incident (standby=%s)',
  async (standby) => {
    const { work, db, api, calls, initial, before, child } = await delegated(standby);
    await reconcileWork(s, work);
    await reconcileWork(s, work);
    expect(calls.slice(before)).toEqual([initial]);
    expect(api.capacity).toHaveBeenCalledTimes(1);
    expect(api.monitorChange).toHaveBeenCalledTimes(1);
    expect((await db.get(child)).value).toMatchObject({
      phase: 'DISPATCHED',
      executionName: initial!.executionName,
      deadline: 1400,
    });
    expect((await db.get(key('BLOCK'))).value).toEqual(blocked);
    expect((await db.get(key('PENDING'))).value).toMatchObject({
      grantsState: 'BLOCKED',
      grantGeneration: 4,
    });
    expect((await db.get(walClaim)).value).toBeUndefined();
  },
);

it.each([
  'ordinary',
  'mode',
  'workflow',
  'host',
  'lease',
  'unrelated-claim',
  'parent',
  'through',
  'deadline',
  'window',
  'hook',
  'owner',
  'growth',
  'queue',
  'target',
  'writer',
  'slot',
  'binding',
  'protected',
  'wal-lock',
  'size',
  'modification',
  'race',
  'changed-dispatch',
  'paused-parent',
  'paused-growth',
  'late',
] as const)('does not widen storage recovery authority on %s conflict', async (fault) => {
  const { work, db, api, patch, parent, child, window, leases, input, calls, before } =
    await delegated(false, fault === 'ordinary');
  switch (fault) {
    case 'ordinary':
      break;
    case 'mode':
      work.validateStorage = (w) => validateStorageRetry(msk, db, api, w, work.status);
      break;
    case 'workflow':
      await patch(child, { workflow: 'drainCollector' });
      break;
    case 'host':
      await patch(hostClaim, { generation: 2 });
      break;
    case 'lease':
      await patch(hostClaim, { expiresAt: 1060 });
      break;
    case 'unrelated-claim':
      await patch(child, { parentLeases: [...leases, { ...leases[0], resource: 'WAL#' + disk }] });
      break;
    case 'parent':
      await patch(workKey(parent), { phase: 'BLOCKED' });
      break;
    case 'through':
      await patch(child, { input: { ...input, through: 1500 } });
      break;
    case 'deadline':
      await patch(child, { deadline: 1061, input: { ...input, through: 1061 } });
      break;
    case 'window':
      await patch(window, { deadline: 999 });
      break;
    case 'hook':
      await patch(hookKey(hook), { phase: 'COMPLETING' });
      break;
    case 'owner':
      await patch(operationKey(growth), { phase: 'BLOCKED' });
      break;
    case 'growth':
      await patch(workKey(reference(growth)), { phase: 'FAILED' });
      break;
    case 'queue':
      await patch(queue, { startId: 'other' });
      break;
    case 'target':
      await patch(child, { input: { ...input, target: 600 } });
      break;
    case 'writer':
      await patch(writer, { bootId: 'other' });
      break;
    case 'slot':
      await patch(slot, { state: 'STOPPING' });
      break;
    case 'binding':
      await patch(volume, { mappingGeneration: 5 });
      break;
    case 'protected':
      await patch(volume, { protectedBy: 'another' });
      break;
    case 'wal-lock':
      await db.seed(walClaim, { generation: 1, owner: 'other', outstanding: ['effect'] });
      break;
    case 'size':
      api.capacity = async () => ({ size: 343, maxWalGiB: 700 });
      break;
    case 'modification':
      api.monitorChange = async () => {
        throw new Error('modifying');
      };
      break;
    case 'race':
      api.monitorChange = async () => patch(volume, { protectedBy: 'later' });
      break;
    case 'changed-dispatch': {
      const verify = work.validateStorage;
      work.validateStorage = async (w) => {
        await verify(w);
        await patch(child, { input: { ...input, target: 600 } });
      };
      break;
    }
    case 'paused-parent':
    case 'paused-growth':
      work.status = async (_arn, w) =>
        w.operationId === (fault === 'paused-parent' ? parent.operationId : growth.operationId)
          ? 'PAUSED'
          : 'RUNNING';
      break;
    case 'late':
      api.monitorChange = async () => {
        work.now = () => 1300;
      };
      break;
  }
  if (fault === 'race') await reconcileWork(s, work);
  else await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
  expect(calls).toHaveLength(before);
  expect((await db.get<WorkRow>(child)).value?.phase).toBe('PREPARED');
});
