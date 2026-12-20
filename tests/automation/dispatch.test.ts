import { afterEach, expect, it, vi } from 'vitest';
import { GetParameterCommand, SSMClient } from '@aws-sdk/client-ssm';
import * as aws from '../../automation/aws.js';
import { handler } from '../../automation/dispatchDeployment.js';
import { promiseCommands } from '../fixtures/commands.js';
import { accept, startPrepared, type Dispatch } from '../../automation/dispatch.js';
import { deployment, workKey, releaseKey } from '../../automation/contracts.js';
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

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});

it.each([
  [undefined, undefined, false],
  [undefined, 1024, false],
  [1024, undefined, false],
  [1024, 2048, false],
  [0, 0, false],
  [-1, -1, false],
  [1.5, 1.5, false],
  [Number.MAX_SAFE_INTEGER + 1, Number.MAX_SAFE_INTEGER + 1, false],
  ['1024', '1024', false],
  [1024, 1024, true],
  [Number.MAX_SAFE_INTEGER, Number.MAX_SAFE_INTEGER, true],
] as const)(
  'checks registered EBS caps %j and %j before dispatching SSM',
  async (current, target, accepted) => {
    const { db, dispatcher, starts } = fixture();
    vi.spyOn(aws, 'dispatcher').mockReturnValue(dispatcher);
    vi.spyOn(aws, 'clock').mockReturnValue(100);
    vi.stubEnv('DEPLOYMENT_ID', request.deploymentId);
    vi.stubEnv('MODE', 'ebs');
    vi.stubEnv('AWS_REGION', dispatcher.region);
    const context = {
      invokedFunctionArn:
        'arn:aws:lambda:ap-southeast-2:111122223333:function:otel-example-dispatchDeployment:live',
    };
    const ref = (revision: string) => ({
      revision,
      manifestKey: 'releases/' + revision + '/manifest.json',
      versionId: 'v1',
      sha256: 'a'.repeat(64),
    });
    const row = (revision: string, queueBytesPerSignal: unknown) => ({
      deploymentId: request.deploymentId,
      candidate: ref(revision),
      durability: 'ebs',
      eligible: ['main'],
      strategy: 'ssm',
      expectedRevision: revision === request.revision ? request.expectedRevision : 'r0040',
      compatibility: 'b'.repeat(64),
      approvalExpiresAt: 200,
      ...(queueBytesPerSignal === undefined ? {} : { queueBytesPerSignal }),
    });
    await db.seed(
      releaseKey(request.deploymentId, request.expectedRevision),
      row(request.expectedRevision, current),
    );
    await db.seed(
      releaseKey(request.deploymentId, request.revision),
      row(request.revision, target),
    );
    promiseCommands(SSMClient.prototype).mockImplementation(async (cmd) => {
      if (!(cmd instanceof GetParameterCommand)) throw new Error('Unexpected SSM mutation');
      return {
        Parameter: {
          Name: '/otel/example/active',
          Type: 'String',
          Version: 4,
          Value: JSON.stringify(ref(request.expectedRevision)),
        },
      };
    });
    const prior = structuredClone(db.rows);
    if (accepted) {
      await expect(handler(request, context)).resolves.toMatchObject({ disposition: 'ACCEPTED' });
      expect(starts).toHaveLength(1);
    } else {
      await expect(handler(request, context)).rejects.toThrow('INCOMPATIBLE_RELEASE');
      expect(starts).toEqual([]);
      expect(db.rows).toEqual(prior);
    }
  },
);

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
