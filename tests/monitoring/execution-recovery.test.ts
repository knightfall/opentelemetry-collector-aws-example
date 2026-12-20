import { expect, it } from 'vitest';
import { Blocked, operationKey, workKey, type WorkRow } from '../../automation/contracts.js';
import { accept, reference } from '../../automation/dispatch.js';
import { reconcileWork } from '../../automation/monitor-work.js';
import { complete, disk, id, key, op, s, services } from './fixtures.js';

const grow = { kind: 'grow' as const, volumeId: disk, instanceId: id, mappingGeneration: 1 };
const who = op('expand');
const worker = workKey(reference(who));
const operation = operationKey(who);
const pending = { grantsState: 'OPEN', grantGeneration: 3 };
function unavailable(name = 'ThrottlingException') {
  return async (): Promise<string> => {
    throw Object.assign(new Error('unavailable'), { name });
  };
}

it.each(['ThrottlingException', 'TooManyRequestsException', 'ServiceException', 'TimeoutError'])(
  'preserves a completed worker and a live grant through one %s',
  async (name) => {
    const { work, db, dispatch, calls } = services();
    await accept(dispatch, who, 'expandWalVolume', grow, 950);
    await complete(db, who.operationId);
    await db.seed(key('PENDING'), pending);
    const before = await db.get(worker);
    work.status = unavailable(name);
    await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
    expect((await db.get(operation)).value).not.toHaveProperty('reconciledAt');
    expect(await db.get(worker)).toEqual(before);
    expect(await db.list(worker.pk, 'STATUS#')).toEqual([]);
    expect((await db.get(key('BLOCK'))).value).toBeUndefined();
    work.now = () => 1060;
    work.status = async () => 'SUCCEEDED';
    await reconcileWork(s, work);
    expect((await db.get(operation)).value).toMatchObject({
      phase: 'SUCCEEDED',
      reconciledAt: 1060,
    });
    expect((await db.get(key('PENDING'))).value).toEqual(pending);
    expect(await db.list(operation.pk, 'INCIDENT#')).toEqual([]);
    expect(calls).toHaveLength(1);
  },
);

it('bounds consecutive failed reads without extending the original window, deadline or progress', async () => {
  const { work, db, dispatch } = services();
  await accept(dispatch, who, 'expandWalVolume', grow, 950);
  await complete(db, who.operationId);
  await db.seed(key('PENDING'), pending);
  const before = await db.get(worker);
  work.status = unavailable();
  for (const at of [1000, 1060, 1119, 1120, 1180]) {
    work.now = () => at;
    await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
    expect((await db.get(key('BLOCK'))).value !== undefined).toBe(at >= 1120);
    expect(await db.get(worker)).toEqual(before);
  }
  expect((await db.get(key('PENDING'))).value).toMatchObject({
    grantsState: 'BLOCKED',
    grantGeneration: 4,
  });
  expect(await db.list(operation.pk, 'INCIDENT#')).toHaveLength(1);
  expect((await db.get(operation)).value).not.toHaveProperty('reconciledAt');
  work.status = async () => 'SUCCEEDED';
  await reconcileWork(s, work);
  expect((await db.get(operation)).value).toMatchObject({ phase: 'SUCCEEDED', reconciledAt: 1180 });
  expect((await db.get(key('BLOCK'))).value).toMatchObject({
    reasonCode: 'EXECUTION_UNKNOWN',
    at: 1120,
  });
});

it('gives a new transient read its own window after a positive running observation', async () => {
  const { work, db, dispatch } = services();
  await accept(dispatch, who, 'expandWalVolume', grow, 950);
  await complete(db, who.operationId);
  work.status = unavailable();
  await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
  work.now = () => 1060;
  work.status = async () => 'RUNNING';
  await reconcileWork(s, work);
  work.now = () => 1150;
  work.status = unavailable();
  await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
  expect((await db.get(key('BLOCK'))).value).toBeUndefined();
  expect((await db.get(operation)).value).not.toHaveProperty('reconciledAt');
});

it('caps a transient observation by the original work deadline', async () => {
  const { work, db, dispatch } = services();
  await accept(dispatch, who, 'expandWalVolume', grow, 950, undefined, 1010);
  await complete(db, who.operationId);
  work.status = unavailable();
  await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
  expect((await db.get(key('BLOCK'))).value).toBeUndefined();
  work.now = () => 1010;
  await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
  expect((await db.get(key('BLOCK'))).value).toMatchObject({ reasonCode: 'EXECUTION_UNKNOWN' });
});

it('does not fence a late throttle after a concurrent observer verifies success', async () => {
  const { work, db, dispatch } = services();
  await accept(dispatch, who, 'expandWalVolume', grow, 950);
  await complete(db, who.operationId);
  work.status = unavailable();
  await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
  work.now = () => 1120;
  work.status = async () => {
    await reconcileWork(s, { ...work, status: async () => 'SUCCEEDED' });
    return unavailable()();
  };
  await reconcileWork(s, work);
  expect((await db.get(key('BLOCK'))).value).toBeUndefined();
  expect((await db.get(operation)).value).toMatchObject({ phase: 'SUCCEEDED', reconciledAt: 1120 });
});

it.each(['execution', 'record', 'failure'] as const)(
  'immediately fences a young %s conflict or failure',
  async (fault) => {
    const { work, db, dispatch } = services();
    await accept(dispatch, who, 'expandWalVolume', grow, 995);
    if (fault === 'record') {
      const row = await db.get<WorkRow>(worker);
      await db.seed(worker, { ...row.value, executionName: 'wrong' });
    }
    work.status = async () => {
      if (fault === 'execution') throw new Blocked('EXECUTION_IDENTITY');
      return 'FAILED';
    };
    if (fault === 'failure') await reconcileWork(s, work);
    else await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
    expect((await db.get(key('BLOCK'))).value).toMatchObject({
      reasonCode: fault === 'failure' ? 'EXECUTION_FAILED' : 'EXECUTION_UNKNOWN',
    });
  },
);
