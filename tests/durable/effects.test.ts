import * as aws from '../../automation/aws.js';
import { beforeAll, afterEach, afterAll, expect, it, vi } from 'vitest';
import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { withDurableExecution } from '@aws/durable-execution-sdk-js';
import { accept, reference } from '../../automation/dispatch.js';
import { deployment, operationKey, workKey, type WorkRow } from '../../automation/contracts.js';
import { actionKey } from '../../automation/intents.js';
import { History } from '../../automation/history.js';
import { execute, type Flow } from '../../automation/runtime.js';
import { MemoryStore } from '../automation/memory.js';

beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
afterEach(() => vi.restoreAllMocks());

const request = {
  schemaVersion: 1 as const,
  deploymentId: 'example',
  operationId: 'change',
  expectedRevision: 'r0001',
  revision: 'r0002',
  strategy: 'ssm' as const,
};
const s = {
  id: 'example',
  mode: 'ebs' as const,
  region: 'ap-southeast-2',
  account: '111122223333',
  partition: 'aws',
};
const ref = reference(request);
async function setup(flow: Flow) {
  const db = new MemoryStore();
  const dispatch = { ...s, db, start: async () => 'execution-1' };
  await accept(dispatch, request, 'deployConfiguration', { kind: 'deploy', request }, 100);
  let now = 100;
  const handler = withDurableExecution(
    async (_event: unknown, ctx) => {
      const history = new History(
        ctx,
        () => now,
        () => 0,
        () => 120000,
      );
      return execute(history, s, db, ref, 'deployConfiguration', 'execution-1', flow);
    },
    { defaultRetryStrategy: () => ({ shouldRetry: false }) },
  );
  return {
    db,
    runner: new LocalDurableTestRunner({ handlerFunction: handler }),
    advance: () => {
      now += 10;
    },
  };
}
it('persists one intent, reconciles a lost effect, and verifies it before release', async () => {
  const calls: string[] = [];
  let observed = false;
  let actionId = '';
  const { db, runner, advance } = await setup(async (w) => {
    await w.lock('ROLLOUT', 'first');
    actionId = w.id('promote');
    const verified = await w.effect({
      id: 'promote',
      verb: 'publish-active',
      parameters: { candidate: 'r0002' },
      interval: 5,
      seconds: 30,
      issue: async () => {
        calls.push('write');
        throw Object.assign(new Error('private'), { name: 'TimeoutError' });
      },
      observe: async () => {
        calls.push('inspect');
        if (!observed) {
          observed = true;
          advance();
          return { state: 'waiting' };
        }
        return { state: 'verified', result: { version: 2 } };
      },
    });
    expect(verified).toEqual({ version: 2 });
    return w.success('PROMOTED');
  });
  const result = await runner.run({ payload: ref });
  expect(result.getResult()).toMatchObject({ status: 'SUCCEEDED', phase: 'PROMOTED' });
  expect(calls).toEqual(['write', 'inspect', 'inspect']);
  expect((await db.get(actionKey(ref, actionId))).value).toMatchObject({ phase: 'VERIFIED' });
  expect((await db.get(deployment(s.id, 'LOCK#ROLLOUT'))).value).toEqual({ generation: 1 });
  expect((await db.get(operationKey(ref))).value).toMatchObject({ phase: 'SUCCEEDED' });
}, 30000);

it('keeps an unverified mutation fenced, blocks the parent and returns no raw exception', async () => {
  const { db, runner } = await setup(async (w) => {
    await w.lock('ROLLOUT', 'first');
    await w.effect({
      id: 'promote',
      verb: 'publish-active',
      parameters: {},
      interval: 5,
      seconds: 10,
      issue: async () => {
        throw new Error('private');
      },
      observe: async () => ({ state: 'waiting' }),
    });
    return w.success('UNREACHABLE');
  });
  const result = await runner.run({ payload: ref });
  expect(result.getResult()).toMatchObject({ status: 'BLOCKED' });
  expect(JSON.stringify(result.getResult())).not.toContain('private');
  expect((await db.get(deployment(s.id, 'LOCK#ROLLOUT'))).value).toMatchObject({
    owner: 'change',
    outstanding: [expect.any(String)],
  });
  const row = await db.get<WorkRow>(workKey(ref));
  expect(row.value?.phase).toBe('BLOCKED');
}, 30000);

it.each([false, true])(
  'reloads the child after service success and verifies the final identity, changed=%s',
  async (changed) => {
    const { runner, db } = await setup(async (w) => {
      await w.lock('ROLLOUT', 'rollout');
      const child = await w.child(
        'roll-ingress',
        'updateCollectors',
        {
          kind: 'update',
          role: 'ingress',
          request,
          variant: '00',
          rollback: false,
        },
        300,
      );
      expect(child.phase).toBe('CONVERGED');
      return w.success('COMPLETE');
    });
    const arn = 'execution-2';
    vi.spyOn(aws, 'dispatcher').mockReturnValue({ ...s, db, start: async () => arn });
    const key = workKey(reference(ref, 'roll-ingress'));
    const check = vi.spyOn(aws, 'serviceStatus').mockImplementation(async () => {
      const observed = (await db.get<WorkRow>(key)).value!;
      expect(observed.phase).toBe('DISPATCHED');
      const completed: WorkRow = {
        ...observed,
        phase: 'SUCCEEDED',
        parent: changed ? { ...ref, attempt: 9 } : ref,
        outcome: {
          operationId: ref.operationId,
          workId: observed.workId,
          status: 'SUCCEEDED',
          phase: 'CONVERGED',
        },
      };
      await db.seed(key, completed);
      return 'SUCCEEDED';
    });
    const result = await runner.run({ payload: ref });
    expect(result.getResult()).toMatchObject(
      changed
        ? { status: 'BLOCKED', reasonCode: 'CHILD_IDENTITY' }
        : { status: 'SUCCEEDED', phase: 'COMPLETE' },
    );
    expect(check).toHaveBeenCalledTimes(1);
  },
  30000,
);
