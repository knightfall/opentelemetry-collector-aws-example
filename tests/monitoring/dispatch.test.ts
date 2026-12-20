import { expect, it } from 'vitest';
import {
  operationKey,
  workKey,
  type WorkRow,
  type OperationRow,
} from '../../automation/contracts.js';
import { accept, reference } from '../../automation/dispatch.js';
import { fence } from '../../automation/monitor-guard.js';
import { requestRecovery } from '../../automation/monitor-recovery.js';
import { reconcileWork } from '../../automation/monitor-work.js';
import { parseTrigger, fullSweep } from '../../automation/reconciler.js';
import { complete, disk, id, key, msk, op, s, services } from './fixtures.js';

const request = {
  schemaVersion: 1,
  kind: 'recover',
  deploymentId: s.id,
  operationId: 'replay',
  volumeId: disk,
  approvalId: 'permit',
};
const proof = {
  ...request,
  kind: undefined,
  account: s.account,
  region: s.region,
  startId: 'writer',
  revision: 'r0001',
  manifestDigest: 'a'.repeat(64),
  readerDigest: 'b'.repeat(64),
  evidenceDigest: 'c'.repeat(64),
  authorizationRevision: 'r0002',
  authorizationDigest: 'd'.repeat(64),
  routeGeneration: 8,
  routes: ['main'],
  writerFence: 'ORDERLY',
  issuedAt: 500,
  expiresAt: 1100,
  document: { key: 'approvals/recovery/permit.json', versionId: 'v1', sha256: '1'.repeat(64) },
};
const approvalKey = { pk: 'APPROVAL#example', sk: 'RECOVERY#permit' };
const valid = JSON.parse(JSON.stringify(proof)) as Record<string, unknown>;

it('rechecks a complete current approval before joining or dispatching a named replay', async () => {
  const { dispatch, db, calls } = services();
  const run = () => requestRecovery(s, dispatch, request, () => 1000);
  await expect(run()).rejects.toThrow('RECOVERY_NOT_APPROVED');
  for (const bad of [
    { operationId: 'other' },
    { volumeId: 'vol-11111111111111111' },
    { approvalId: 'another' },
    { issuedAt: 1001 },
    { expiresAt: 1000 },
    { account: '123400001234' },
    { region: 'us-west-2' },
    { document: {} },
  ]) {
    await db.seed(approvalKey, { ...valid, ...bad });
    await expect(run()).rejects.toThrow();
  }
  await db.seed(approvalKey, valid);
  await expect(requestRecovery(msk, dispatch, request, () => 1000)).rejects.toThrow(
    'INVALID_RECOVERY',
  );
  await expect(
    requestRecovery(s, dispatch, { ...request, force: true }, () => 1000),
  ).rejects.toThrow('INVALID_RECOVERY');
  expect(calls).toEqual([]);
  expect((await run()).disposition).toBe('ACCEPTED');
  expect((await run()).disposition).toBe('JOINED');
  await expect(requestRecovery(s, dispatch, request, () => 1100)).rejects.toThrow();
  expect(calls).toHaveLength(1);
});

it('revokes a grant exactly once and keeps the first cause through retries and later incidents', async () => {
  const { db } = services();
  await db.seed(key('PENDING'), { grantsState: 'OPEN', grantGeneration: 7, phase: 'ACTIVE' });
  const cause = { at: 1000, reasonCode: 'RETAINED_INSTANCE', instanceId: id };
  await Promise.all([fence(db, s.id, cause), fence(db, s.id, cause)]);
  await fence(db, s.id, { at: 1002, reasonCode: 'STALE_WORK' });
  expect((await db.get(key('BLOCK'))).value).toEqual(cause);
  expect((await db.get(key('PENDING'))).value).toMatchObject({
    grantGeneration: 8,
    grantsState: 'BLOCKED',
    phase: 'BLOCKED',
  });
  expect(await db.list('DEPLOY#example', 'INCIDENT#')).toHaveLength(2);
});

const grow = { kind: 'grow' as const, volumeId: disk, instanceId: id, mappingGeneration: 1 };
it.each([
  ['TIMED_OUT', 'TimedOut'],
  ['STOPPED', 'Stopped'],
  ['FAILED', 'Failed'],
  ['SUCCEEDED', 'Blocked'],
] as const)(
  'reconciles %s without inventing an outcome or replaying effects',
  async (status, metric) => {
    const { work, db, dispatch, calls, metrics } = services();
    const receipt = await accept(dispatch, op('expand'), 'expandWalVolume', grow, 950);
    work.status = async (arn, target) => {
      expect(target.executionArn).toBe(arn);
      return status;
    };
    const event = { arn: receipt.executionArn, name: calls[0]!.executionName };
    await reconcileWork(s, work, event);
    await reconcileWork(s, work, event);
    expect((await db.get(operationKey(op('expand')))).value).toMatchObject({ phase: 'BLOCKED' });
    expect((await db.get(key('BLOCK'))).value).toBeDefined();
    expect(calls).toHaveLength(1);
    expect(metrics.filter((m) => m.values[metric] === 1)).toEqual([
      { values: { [metric]: 1 }, dims: { Workflow: 'expandWalVolume' } },
    ]);
  },
);
it.each(['BLOCKED', 'NO_OP', 'SUCCEEDED'] as const)(
  'combines service success with %s worker evidence',
  async (result) => {
    const { work, db, dispatch, metrics } = services();
    await accept(dispatch, op('expand'), 'expandWalVolume', grow, 950);
    await complete(db, 'expand', result);
    work.status = async () => 'SUCCEEDED';
    await reconcileWork(s, work);
    expect(metrics.some((m) => m.values.Blocked)).toBe(result === 'BLOCKED');
    expect((await db.get(key('BLOCK'))).value !== undefined).toBe(result === 'BLOCKED');
    expect((await db.get(key('OP#expand'))).value).toMatchObject({ reconciledAt: 1000 });
  },
);

it('retries an uncertain named start only after revalidating authority, retaining the canonical request', async () => {
  const { work, dispatch, db, calls } = services();
  await expect(
    accept(
      {
        ...dispatch,
        start: async (command) => {
          calls.push(command);
          throw new Error('lost');
        },
      },
      op('expand'),
      'expandWalVolume',
      grow,
      960,
    ),
  ).rejects.toThrow('lost');
  await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
  expect(calls).toHaveLength(1);
  const key = workKey(reference(op('expand')));
  const row = await db.get<WorkRow>(key);
  work.validateStorage = async () => {};
  await db.seed(key, { ...row.value, payload: '{}' });
  await expect(reconcileWork(s, work)).rejects.toThrow();
  expect(calls).toHaveLength(1);
  await db.seed(key, row.value!);
  await reconcileWork(s, work);
  expect(calls).toEqual([calls[0], calls[0]]);
});
it('raises progress and expired lease alarms without taking ownership', async () => {
  const { db, work, dispatch, metrics } = services();
  await accept(dispatch, op('expand'), 'expandWalVolume', grow, 800);
  const lock = { owner: 'expand', expiresAt: 1000, generation: 4, outstanding: ['intent'] };
  await db.seed(key('LOCK#WAL#' + disk), lock);
  const report = await reconcileWork(s, work);
  expect(report.stale).toBe(2);
  expect(metrics).toContainEqual({
    dims: { Workflow: 'expandWalVolume' },
    values: { ProgressAgeSeconds: 200 },
  });
  expect((await db.get(key('LOCK#WAL#' + disk))).value).toEqual(lock);
});
it('cannot report a good sweep when independent checks fail', async () => {
  const { work, db, metrics } = services();
  await db.seed(key('LOCK#ROLLOUT'), { owner: 'original', expiresAt: 100 });
  await expect(
    fullSweep(s, work, async () => {
      throw new Error('one system down');
    }),
  ).rejects.toThrow('SWEEP_INCOMPLETE');
  expect(metrics).toContainEqual({ values: { ReconciliationSuccess: 0 } });
  expect(metrics).toContainEqual({ values: { StaleOperations: 1 } });
});

const bridge = { account: s.account, region: s.region, time: new Date(1000 * 1000).toISOString() };
it('validates the full alarm ARN and generation and rejects stale, foreign or forged events', () => {
  const alarmName = 'otel-example-wal-' + disk + '-g4-growth';
  const alarm = {
    ...bridge,
    source: 'aws.cloudwatch',
    'detail-type': 'CloudWatch Alarm State Change',
    resources: ['arn:aws:cloudwatch:' + s.region + ':' + s.account + ':alarm:' + alarmName],
    detail: { alarmName, state: { value: 'ALARM' } },
  };
  expect(parseTrigger(s, alarm, 1000)).toEqual({ kind: 'pressure', volumeId: disk, generation: 4 });
  for (const patch of [
    { region: 'wrong' },
    { account: 'wrong' },
    { resources: [] },
    { resources: ['other'] },
    { time: new Date(0).toISOString() },
    { source: 'custom' },
    { detail: { alarmName, state: { value: 'OK' } } },
  ]) {
    expect(() => parseTrigger(s, { ...alarm, ...patch }, 1000)).toThrow();
  }
  expect(() => parseTrigger(msk, alarm, 1000)).toThrow();
  expect(() =>
    parseTrigger(s, { kind: 'preserve', volumeId: disk, deploymentId: s.id }, 1000),
  ).toThrow();
});
it('requires a qualified, mode-specific execution and a matching recorded name', async () => {
  const { work, calls, dispatch } = services();
  const receipt = await accept(dispatch, op('expand'), 'expandWalVolume', grow, 950);
  const detail = {
    functionArn: receipt.executionArn.split('/')[0],
    durableExecutionArn: receipt.executionArn,
    status: 'SUCCEEDED',
    durableExecutionName: calls[0]!.executionName,
  };
  const event = {
    ...bridge,
    source: 'aws.lambda',
    'detail-type': 'Durable Execution Status Change',
    detail,
  };
  expect(parseTrigger(s, event, 1000)).toMatchObject({
    kind: 'execution',
    arn: receipt.executionArn,
  });
  expect(() => parseTrigger(msk, event, 1000)).toThrow();
  expect(() =>
    parseTrigger(s, { ...event, detail: { ...detail, functionArn: 'arn:wrong' } }, 1000),
  ).toThrow();
  await expect(
    reconcileWork(s, work, { arn: receipt.executionArn, name: '0'.repeat(64) }),
  ).rejects.toThrow();
});

it('delegates a handoff only after the exact prior root service and worker both succeeded', async () => {
  const { work, db, dispatch, calls } = services();
  const input = { kind: 'recover' as const, approvalId: 'permit', volumeId: disk };
  const identity = op('replay');
  await accept(dispatch, identity, 'recoverWalVolume', input, 960);
  await complete(db, 'replay');
  const root = await db.get<WorkRow>(workKey(reference(identity)));
  const operation = await db.get<object>(operationKey(identity));
  const outcome = {
    workId: 'root',
    operationId: 'replay',
    phase: 'HANDOFF_REQUESTED',
    status: 'SUCCEEDED',
  };
  await db.seed(root.key, { ...root.value, outcome });
  await db.seed(operation.key, { ...operation.value, phase: 'RUNNING', outcome });
  await db.seed(
    { pk: root.key.pk, sk: 'HANDOFF#root#1' },
    {
      attempt: 1,
      operationId: 'replay',
      approvalId: 'permit',
      phase: 'OPEN',
      volumeId: disk,
      copyId: 'vol-00000000000000001',
      instanceId: id,
      through: root.value!.deadline,
      observedAt: 990,
      startId: 'permitted-writer',
    },
  );
  await reconcileWork(s, work);
  expect(calls).toHaveLength(1);
  work.status = async () => 'SUCCEEDED';
  await db.seed(root.key, { ...root.value, outcome: { ...outcome, operationId: 'unrelated' } });
  await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
  expect(calls).toHaveLength(1);
  await db.seed(root.key, { ...root.value, outcome });
  await reconcileWork(s, work);
  expect((await db.get(operation.key)).value).toMatchObject({ phase: 'RUNNING', attempt: 2 });
  expect(await db.list(root.key.pk, 'STATUS#')).toHaveLength(0);
  expect(calls).toHaveLength(2);
  const next = await db.get<WorkRow>(workKey(reference(identity, 'root', 2)));
  expect(next.value).toMatchObject({
    attempt: 2,
    previousAttempt: 1,
    deadline: root.value!.deadline,
    input,
  });
  await reconcileWork(s, work, { arn: root.value!.executionArn!, name: root.value!.executionName });
  expect(calls).toHaveLength(2);
});

it('rereads work completed concurrently with terminal service observation before blocking', async () => {
  const { db, dispatch, work } = services();
  await accept(dispatch, op('expand'), 'expandWalVolume', grow, 950);
  work.status = async () => {
    await complete(db, 'expand');
    return 'SUCCEEDED';
  };
  await reconcileWork(s, work);
  expect((await db.get(key('BLOCK'))).value).toBeUndefined();
  expect((await db.get(key('OP#expand'))).value).toMatchObject({
    phase: 'SUCCEEDED',
    reconciledAt: 1000,
  });
});
it('caps a recovery business deadline at the approved expiry across multiple 24-hour executions', async () => {
  const { db, dispatch } = services();
  const expiresAt = 1000 + 36 * 3600;
  await db.seed(approvalKey, { ...valid, expiresAt });
  await requestRecovery(s, dispatch, request, () => 1000);
  expect((await db.get(key('OP#replay'))).value).toMatchObject({ deadline: expiresAt });
  expect((await db.get(workKey(reference(op('replay'))))).value).toMatchObject({
    deadline: expiresAt,
  });
});

const deployment = {
  schemaVersion: 1,
  deploymentId: 'example',
  operationId: 'publish',
  revision: 'r0042',
  expectedRevision: 'r0041',
  strategy: 'ssm',
} as const;
async function lostDeployment() {
  const f = services();
  f.work.dispatch = {
    ...f.dispatch,
    start: async () => {
      throw new Error('private deploy forbidden');
    },
  };
  await expect(
    accept(
      {
        ...f.dispatch,
        start: async () => {
          throw new Error('lost');
        },
      },
      deployment,
      'deployConfiguration',
      { kind: 'deploy', request: deployment },
      950,
    ),
  ).rejects.toThrow('lost');
  return f;
}
it('rejoins a recorded deployment through its trusted dispatcher only', async () => {
  const { work, db, calls, dispatch } = await lostDeployment();
  let sent = 0;
  work.dispatchDeployment = async (request) => {
    sent++;
    expect(request).toEqual(deployment);
    return accept(dispatch, request, 'deployConfiguration', { kind: 'deploy', request }, 1000);
  };
  await reconcileWork(s, work);
  await reconcileWork(s, work);
  const { value: w } = await db.get<WorkRow>(workKey(reference(deployment)));
  expect(w?.executionArn).toContain(calls[0]!.executionName);
  expect(sent).toBe(1);
  expect(calls).toHaveLength(1);
});
it.each(['unrecorded', 'mismatch', 'expired', 'blocked'] as const)(
  'rejects %s deployment retry authority',
  async (fault) => {
    const { work, db, calls, dispatch } = await lostDeployment();
    let sent = 0;
    if (fault === 'blocked') await db.seed(key('BLOCK'), { at: 988 });
    if (fault === 'expired') {
      const op = await db.get<OperationRow>(operationKey(deployment));
      await db.seed(op.key, { ...op.value, deadline: 999 });
    }
    work.dispatchDeployment = async (request) => {
      sent++;
      if (fault === 'unrecorded')
        return {
          operationId: request.operationId,
          disposition: 'JOINED',
          executionArn: 'fabricated',
        };
      const receipt = await accept(
        dispatch,
        request,
        'deployConfiguration',
        { kind: 'deploy', request },
        1000,
      );
      return { ...receipt, operationId: 'different' };
    };
    await expect(reconcileWork(s, work)).rejects.toThrow('WORK_OBSERVATION_INCOMPLETE');
    expect(sent).toBe(['expired', 'blocked'].includes(fault) ? 0 : 1);
    expect(calls).toHaveLength(fault === 'mismatch' ? 1 : 0);
  },
);
