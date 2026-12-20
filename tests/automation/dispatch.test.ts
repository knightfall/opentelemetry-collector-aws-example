import { expect, it } from 'vitest';
import { accept, startPrepared, type Dispatch } from '../../automation/dispatch.js';
import { deployment, workKey } from '../../automation/contracts.js';
import { MemoryStore } from './memory.js';

const request = {
  schemaVersion: 1 as const,
  deploymentId: 'example',
  operationId: 'test',
  expectedRevision: 'r0041',
  revision: 'r0042',
  strategy: 'ssm' as const,
};
const input = { kind: 'deploy' as const, request };
function fixture() {
  const db = new MemoryStore();
  const starts: string[] = [];
  const dispatcher: Dispatch = {
    db,
    account: '111122223333',
    region: 'ap-southeast-2',
    partition: 'aws',
    start: async (command) => {
      starts.push(JSON.stringify(command));
      return command.functionArn + ':durable-execution:' + command.executionName;
    },
  };
  return { dispatcher, starts, db };
}

it('matches a completed duplicate before rechecking an obsolete predecessor', async () => {
  const { dispatcher, starts } = fixture();
  const first = await accept(dispatcher, request, 'deployConfiguration', input, 100);
  const joined = await accept(dispatcher, request, 'deployConfiguration', input, 120, async () => {
    throw new Error('stale');
  });
  expect(first.disposition).toBe('ACCEPTED');
  expect(joined).toEqual({ ...first, disposition: 'JOINED' });
  expect(starts).toHaveLength(1);
  await expect(
    accept(
      dispatcher,
      request,
      'deployConfiguration',
      { ...input, request: { ...request, revision: 'r0043' } },
      121,
    ),
  ).rejects.toThrow('OPERATION_CONFLICT');
});

it('persists named bytes before dispatch and retries that same name on response loss', async () => {
  const { dispatcher, db, starts } = fixture();
  const broken: Dispatch = {
    ...dispatcher,
    start: async (command) => {
      await dispatcher.start(command);
      throw new Error('lost');
    },
  };
  await expect(accept(broken, request, 'deployConfiguration', input, 100)).rejects.toThrow('lost');
  const work = {
    schemaVersion: 1 as const,
    deploymentId: 'example',
    operationId: 'test',
    workId: 'root',
    attempt: 1,
  };
  expect((await db.get(workKey(work))).value).toMatchObject({
    phase: 'PREPARED',
    payload: JSON.stringify(work),
  });
  await startPrepared(dispatcher, work, 120);
  expect(starts).toHaveLength(2);
  expect(starts[0]).toEqual(starts[1]);
  expect((await db.get(deployment('example', 'OP#test'))).value).toMatchObject({ startedAt: 100 });
});

it('does not regress a fast worker or reissue an expired named start', async () => {
  const { dispatcher, db } = fixture();
  const w = {
    schemaVersion: 1 as const,
    deploymentId: 'example',
    operationId: 'test',
    workId: 'root',
    attempt: 1,
  };
  const fast: Dispatch = {
    ...dispatcher,
    start: async (command) => {
      const row = await db.get<object>(workKey(w));
      await db.seed(row.key, { ...row.value, phase: 'RUNNING' });
      return dispatcher.start(command);
    },
  };
  await accept(fast, request, 'deployConfiguration', input, 100);
  expect((await db.get(workKey(w))).value).toMatchObject({ phase: 'RUNNING' });
  const second = fixture();
  await expect(
    accept(
      {
        ...second.dispatcher,
        start: async () => {
          throw new Error('lost');
        },
      },
      request,
      'deployConfiguration',
      input,
      100,
    ),
  ).rejects.toThrow();
  await expect(startPrepared(second.dispatcher, w, 500000)).rejects.toThrow('DEADLINE');
});
