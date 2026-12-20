import { beforeAll, afterAll, expect, it } from 'vitest';
import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { withDurableExecution } from '@aws/durable-execution-sdk-js';
import { Blocked } from '../../automation/contracts.js';
import { History } from '../../automation/history.js';

beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());

it('runs checkpointed reads with controlled retries, yielding safely and suppressing service details', async () => {
  const calls: string[] = [];
  const handler = withDurableExecution(
    async (_input: unknown, ctx) => {
      const history = new History(
        ctx,
        () => 12,
        () => 0,
        () => (calls.length === 0 && yielded++ === 0 ? 25_000 : 120_000),
      );
      try {
        return await history.read('inventory', async () => {
          calls.push('read');
          if (calls.length < 3)
            throw Object.assign(new Error('private upstream response'), {
              name: 'ThrottlingException',
            });
          return { count: 2 };
        });
      } catch (error) {
        if (error instanceof Blocked) return { code: error.code };
        throw error;
      }
    },
    { defaultRetryStrategy: () => ({ shouldRetry: false }) },
  );
  let yielded = 0;
  const runner = new LocalDurableTestRunner({ handlerFunction: handler });
  const execution = await runner.run({ payload: {} });
  expect(execution.getStatus()).toBe('SUCCEEDED');
  expect(execution.getResult()).toEqual({ count: 2 });
  expect(calls).toEqual(['read', 'read', 'read']);
  expect(runner.getOperation('inventory-1').getStepDetails()?.result).toMatchObject({
    kind: 'yield',
  });
  expect(JSON.stringify(runner.getOperation('inventory-2').getStepDetails())).not.toContain(
    'private upstream',
  );
}, 30000);

it('does not retry permanent errors, mutation failures or oversized checkpoint results', async () => {
  const effects: string[] = [];
  const handler = withDurableExecution(async (_input: unknown, ctx) => {
    const history = new History(
      ctx,
      () => 12,
      () => 0,
      () => 120000,
    );
    const reasons: string[] = [];
    for (const key of ['permanent', 'mutation', 'oversize', 'late']) {
      try {
        await history.perform(
          key,
          async () => {
            effects.push(key);
            if (key === 'oversize') return 'x'.repeat(100000);
            throw Object.assign(new Error('sensitive upstream details'), {
              name: key === 'permanent' ? 'AccessDeniedException' : 'TimeoutError',
            });
          },
          key !== 'mutation',
          key === 'late' ? 11 : 20,
        );
      } catch (error) {
        if (error instanceof Blocked) reasons.push(error.code);
        else throw error;
      }
    }
    return reasons;
  });
  const runner = new LocalDurableTestRunner({ handlerFunction: handler });
  const result = await runner.run({ payload: {} });
  expect(result.getResult()).toEqual([
    'ACCESS_DENIED',
    'MUTATION_UNCERTAIN',
    'CHECKPOINT_LIMIT',
    'DEADLINE_EXCEEDED',
  ]);
  expect(effects).toEqual(['permanent', 'mutation', 'oversize']);
}, 30000);
