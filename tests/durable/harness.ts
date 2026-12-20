import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { withDurableExecution } from '@aws/durable-execution-sdk-js';
import type { Workflow } from '../../lib/types.js';
import type { Scope } from '../../automation/aws.js';
import { deployment, type WorkflowInput } from '../../automation/contracts.js';
import { accept, reference } from '../../automation/dispatch.js';
import { History } from '../../automation/history.js';
import { execute, type Flow } from '../../automation/runtime.js';
import { MemoryStore } from '../automation/memory.js';
export const example: Scope = {
  id: 'example',
  mode: 'ebs',
  region: 'ap-southeast-2',
  account: '111122223333',
  partition: 'aws',
};
export async function harness(
  workflow: Workflow,
  input: WorkflowInput,
  flow: Flow,
  s = example,
  db = new MemoryStore(),
  identity = 'test-operation',
) {
  const operationId = input.kind === 'deploy' ? input.request.operationId : identity;
  const ref = reference({ operationId, deploymentId: s.id });
  let time = 1700000000;
  const effects: string[] = [];
  const dispatch = { ...s, db, start: async () => 'execution-1' };
  await accept(dispatch, ref, workflow, input, time);
  const handler = withDurableExecution(
    async (_event: unknown, ctx) => {
      const history = new History(
        ctx,
        () => time,
        () => 0,
        () => 120000,
      );
      return execute(history, s, db, ref, workflow, 'execution-1', flow);
    },
    { defaultRetryStrategy: () => ({ shouldRetry: false }) },
  );
  const runner = new LocalDurableTestRunner({ handlerFunction: handler });
  return {
    db,
    s,
    runner,
    ref,
    effects,
    seed: (sk: string, value: object) => db.seed(deployment(s.id, sk), value),
    now: () => time,
    advance: (seconds: number) => {
      time += seconds;
    },
    invoke: async () => {
      const result = await runner.run({ payload: ref });
      if (result.getStatus() !== 'SUCCEEDED')
        throw new Error('Durable SDK execution did not finish');
      return result.getResult();
    },
  };
}
