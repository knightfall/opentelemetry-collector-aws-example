import { expect, it } from 'vitest';
import {
  Blocked,
  operationKey,
  workKey,
  type WorkRow,
  type OperationRow,
} from '../../automation/contracts.js';
import { accept, reference } from '../../automation/dispatch.js';
import { reconcileWork } from '../../automation/monitor-work.js';
import { complete, disk, id, key, op, s, services } from './fixtures.js';

const grow = { kind: 'grow' as const, volumeId: disk, instanceId: id, mappingGeneration: 1 };
const who = op('expand');
const worker = workKey(reference(who));
const operation = operationKey(who);
const pending = { grantsState: 'OPEN', grantGeneration: 3 };
async function lostReceipt() {
  const t = services();
  let arn = '';
  await expect(
    accept(
      {
        ...t.dispatch,
        start: async (target) => {
          arn = await t.dispatch.start(target);
          throw new Error('lost response');
        },
      },
      who,
      'expandWalVolume',
      grow,
      950,
      undefined,
      1010,
    ),
  ).rejects.toThrow('lost response');
  await t.db.seed(key('PENDING'), pending);
  const lock = { owner: who.operationId, expiresAt: 1500, generation: 4, outstanding: ['intent'] };
  await t.db.seed(key('LOCK#WAL#' + disk), lock);
  const wal = { owner: id, protectedBy: who.operationId, disposition: 'OPEN' };
  await t.db.seed(key('WAL#' + disk), wal);
  t.work.now = () => 1010;
  return { ...t, arn, lock, wal };
}

it('preserves expired unacknowledged work while observing independent operations and a late service receipt', async () => {
  const { db, work, dispatch, calls, arn, lock, wal } = await lostReceipt();
  let lookups = 0;
  work.lookup = async (target) => {
    expect(target.executionName).toBe(calls[0]!.executionName);
    ++lookups;
    return lookups < 3 ? undefined : arn;
  };
  await reconcileWork(s, work);
  expect((await db.get(worker)).value).toMatchObject({
    phase: 'BLOCKED',
    outcome: { status: 'BLOCKED', phase: 'PRESERVED', reasonCode: 'DISPATCH_UNCONFIRMED' },
  });
  expect((await db.get(operation)).value).toMatchObject({ phase: 'BLOCKED', attempt: 1 });
  expect((await db.get(operation)).value).not.toHaveProperty('reconciledAt');
  expect((await db.get(key('BLOCK'))).value).toMatchObject({ reasonCode: 'DISPATCH_UNCONFIRMED' });
  expect((await db.get(key('PENDING'))).value).toMatchObject({
    grantsState: 'BLOCKED',
    grantGeneration: 4,
  });
  expect(await db.list(worker.pk, 'STATUS#')).toEqual([]);
  await accept(
    dispatch,
    op('other'),
    'expandWalVolume',
    { ...grow, volumeId: 'vol-00000000000000002' },
    991,
  );
  await complete(db, 'other');
  work.status = async (actual, target) => {
    if (target.operationId === 'other') return 'SUCCEEDED';
    expect(actual).toBe(arn);
    return 'RUNNING';
  };
  work.now = () => 1075;
  await reconcileWork(s, work);
  expect((await db.get(operationKey(op('other')))).value).toMatchObject({ reconciledAt: 1075 });
  expect((await db.get(operation)).value).not.toHaveProperty('reconciledAt');
  expect(await db.list(operation.pk, 'INCIDENT#')).toHaveLength(1);
  work.now = () => 1140;
  await reconcileWork(s, work);
  expect((await db.get(worker)).value).toMatchObject({ phase: 'BLOCKED', executionArn: arn });
  expect((await db.get(operation)).value).not.toHaveProperty('reconciledAt');
  work.status = async () => 'FAILED';
  await reconcileWork(s, work);
  await reconcileWork(s, work);
  expect((await db.get(operation)).value).toMatchObject({
    phase: 'BLOCKED',
    reconciledAt: 1140,
    attempt: 1,
  });
  expect((await db.list(worker.pk, 'STATUS#'))[0]?.value).toMatchObject({
    status: 'FAILED',
    executionArn: arn,
  });
  expect((await db.get(key('LOCK#WAL#' + disk))).value).toEqual(lock);
  expect((await db.get(key('WAL#' + disk))).value).toEqual(wal);
  expect(lookups).toBe(3);
  expect(calls).toHaveLength(2);
});

it.each([
  'running',
  'terminal',
  'event',
  'paused',
  'changed',
  'wrong-arn',
  'wrong-name',
  'concurrent',
] as const)('checks service identity before attaching a late %s receipt', async (fault) => {
  const { db, work, calls, arn } = await lostReceipt();
  let reads = 0,
    lookups = 0;
  const event = { arn, name: calls[0]!.executionName };
  work.lookup = async () => {
    lookups++;
    if (fault === 'wrong-arn') return arn.replace('otel-example-', 'otel-other-');
    if (fault === 'concurrent') {
      const current = await db.get<WorkRow>(worker);
      await db.seed(worker, { ...current.value, phase: 'DISPATCHED', executionArn: arn });
    }
    return arn;
  };
  work.status = async (candidate, target) => {
    expect(candidate).toBe(arn);
    expect(target.executionName).toBe(event.name);
    reads++;
    if (fault === 'wrong-name') throw new Blocked('EXECUTION_IDENTITY');
    if (fault === 'changed') {
      const current = await db.get<WorkRow>(worker);
      await db.seed(worker, { ...current.value, executionName: 'other' });
    }
    return fault === 'paused' ? 'PAUSED' : fault === 'running' ? 'RUNNING' : 'SUCCEEDED';
  };
  const first = reconcileWork(s, work, fault === 'event' ? event : undefined);
  if (fault === 'wrong-arn' || fault === 'wrong-name') {
    await expect(first).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
    expect((await db.get(worker)).value).not.toHaveProperty('executionArn');
    expect((await db.get(key('BLOCK'))).value).toBeDefined();
  } else if (fault === 'changed' || fault === 'concurrent') {
    await first;
    expect(await db.list(worker.pk, 'STATUS#')).toEqual([]);
    expect((await db.get(operation)).value).not.toHaveProperty('reconciledAt');
    if (fault === 'concurrent')
      expect((await db.get(worker)).value).toMatchObject({
        phase: 'DISPATCHED',
        executionArn: arn,
      });
  } else {
    await first;
    expect((await db.get(worker)).value).toMatchObject({ phase: 'BLOCKED', executionArn: arn });
    const result = (await db.get(operation)).value;
    if (fault === 'running' || fault === 'paused') {
      expect(result).not.toHaveProperty('reconciledAt');
      expect(await db.list(worker.pk, 'STATUS#')).toEqual([]);
    } else {
      expect(result).toMatchObject({ phase: 'BLOCKED', reconciledAt: 1010 });
      expect((await db.list(worker.pk, 'STATUS#'))[0]?.value).toMatchObject({
        executionArn: arn,
        status: 'SUCCEEDED',
      });
    }
  }
  expect(lookups).toBe(fault === 'event' ? 0 : 1);
  expect(reads).toBe(fault === 'wrong-arn' ? 0 : 1);
  expect(calls).toHaveLength(1);
});

it.each([500, 121, 120, 60, 0, -100])(
  'settles a verified handoff observed with %i seconds left',
  async (remaining) => {
    const { db, work, dispatch, calls } = services();
    const input = { kind: 'recover' as const, approvalId: 'permit', volumeId: disk };
    const replay = op('replay');
    await accept(dispatch, replay, 'recoverWalVolume', input, 960);
    await complete(db, 'replay');
    const root = await db.get<WorkRow>(workKey(reference(replay)));
    const operation = await db.get<OperationRow>(operationKey(replay));
    const deadline = root.value!.deadline;
    const outcome = {
      workId: 'root',
      operationId: 'replay',
      phase: 'HANDOFF_REQUESTED',
      status: 'SUCCEEDED',
    };
    await db.seed(root.key, { ...root.value, outcome, updatedAt: deadline - 520 });
    await db.seed(operation.key, {
      ...operation.value,
      phase: 'RUNNING',
      outcome,
      updatedAt: deadline - 520,
    });
    const receipt = {
      attempt: 1,
      operationId: 'replay',
      approvalId: 'permit',
      phase: 'OPEN',
      volumeId: disk,
      copyId: 'vol-00000000000000001',
      instanceId: id,
      through: deadline,
      observedAt: deadline - 525,
      startId: 'permitted-writer',
    };
    const receiptKey = { pk: root.key.pk, sk: 'HANDOFF#root#1' };
    await db.seed(receiptKey, receipt);
    work.status = async () => 'SUCCEEDED';
    work.now = () => deadline - remaining;
    await reconcileWork(s, work);
    if (remaining > 120) {
      expect(calls).toHaveLength(2);
      expect((await db.get(operation.key)).value).toMatchObject({
        phase: 'RUNNING',
        attempt: 2,
        deadline,
      });
      expect((await db.get(key('BLOCK'))).value).toBeUndefined();
    } else {
      await reconcileWork(s, work);
      expect(calls).toHaveLength(1);
      expect((await db.get(operation.key)).value).toMatchObject({
        phase: 'BLOCKED',
        attempt: 1,
        reconciledAt: deadline - remaining,
        outcome: { reasonCode: 'HANDOFF_EXPIRED' },
      });
      expect((await db.get(root.key)).value).toMatchObject({ phase: 'SUCCEEDED', outcome });
      expect((await db.get(receiptKey)).value).toEqual(receipt);
      expect((await db.get(key('BLOCK'))).value).toMatchObject({ reasonCode: 'HANDOFF_EXPIRED' });
      expect(await db.list(operation.key.pk, 'INCIDENT#')).toHaveLength(1);
      expect((await db.list(root.key.pk, 'STATUS#'))[0]?.value).toMatchObject({
        status: 'SUCCEEDED',
        reasonCode: 'HANDOFF_EXPIRED',
        attempt: 1,
      });
    }
  },
);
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
