import { setTimeout as wait } from 'node:timers/promises';
import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { withDurableExecution } from '@aws/durable-execution-sdk-js';
import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import * as aws from '../../automation/aws.js';
import { heartbeat, initialHook } from '../../automation/hooks.js';
import { accept, reference } from '../../automation/dispatch.js';
import { History } from '../../automation/history.js';
import { execute } from '../../automation/runtime.js';
import { MemoryStore } from '../automation/memory.js';
import { example } from '../durable/harness.js';

beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: false }));
afterAll(async () => {
  vi.restoreAllMocks();
  await LocalDurableTestRunner.teardownTestEnvironment();
});

it('keeps heartbeats within 30 real seconds through durable waits and a timed-out marker read', async () => {
  const db = new MemoryStore();
  const instanceId = 'i-0123456789abcdef0';
  const ref = reference({ operationId: 'wall-clock', deploymentId: example.id });
  const start = performance.now();
  const at = aws.clock();
  let last = initialHook(
    { deploymentId: example.id, instanceId, transition: 'launch', role: 'ingress' },
    ref.operationId,
    at,
  );
  const intervals: number[] = [];
  let previous = start;
  const calls: string[] = [];
  await accept(
    { ...example, db, start: async () => 'local-execution' },
    ref,
    'refreshCollectors',
    { kind: 'launch', instanceId, role: 'ingress', hookAttempt: ref.operationId },
    at,
  );
  vi.spyOn(aws, 'invokeControl').mockImplementation(async (_scope, name, request) => {
    if (name === 'hook') {
      expect(request).toEqual({
        kind: 'heartbeat',
        deploymentId: example.id,
        attemptId: ref.operationId,
      });
      const now = performance.now();
      intervals.push(now - previous);
      previous = now;
      last = heartbeat(last, aws.clock());
      return { accepted: true };
    }
    expect(name).toBe('verifyMarkers');
    calls.push('marker');
    // Exercise the same per-request abort signal as a real synchronous invocation.
    await wait(12_000, undefined, { signal: aws.bounded().abortSignal });
    throw new Error('Unexpected completion');
  });
  const handler = withDurableExecution(
    async (_event: unknown, ctx) => {
      const h = new History(
        ctx,
        aws.clock,
        () => 0,
        () => 120_000,
      );
      return execute(h, example, db, ref, 'refreshCollectors', 'local-execution', async (w) => {
        for (let slot = 0; slot < 2; slot++) {
          await w.read('warmup', async () => {
            calls.push('read' + slot);
            return true;
          });
          await w.wait(15);
        }
        await w.read('marker', () => aws.invokeControl(example, 'verifyMarkers', { instanceId }));
        return w.success('VERIFIED');
      });
    },
    { defaultRetryStrategy: () => ({ shouldRetry: false }) },
  );
  const runner = new LocalDurableTestRunner({ handlerFunction: handler });
  const result = await runner.run({ payload: ref });
  expect(result.getResult()).toMatchObject({
    status: 'BLOCKED',
    phase: 'PRESERVED',
    reasonCode: 'READ_RETRY_EXHAUSTED',
  });
  expect(calls).toEqual(['read0', 'read1', 'marker', 'marker', 'marker']);
  expect(performance.now() - start).toBeGreaterThanOrEqual(45_000);
  expect(intervals.length).toBeGreaterThanOrEqual(3);
  intervals.push(performance.now() - previous);
  expect(Math.max(...intervals)).toBeLessThanOrEqual(30_000);
  expect(last.maxGap).toBeLessThanOrEqual(30);
  console.info('Wall-clock heartbeat gaps including final hold (ms)', intervals.map(Math.round));
}, 95_000);
