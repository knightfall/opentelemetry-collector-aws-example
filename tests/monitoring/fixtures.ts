import type { Scope } from '../../automation/aws.js';
import {
  deployment,
  operationKey,
  workKey,
  type WorkRow,
  type OperationRow,
} from '../../automation/contracts.js';
import { reference, type Dispatch, type Target } from '../../automation/dispatch.js';
import type { WorkServices } from '../../automation/monitor-work.js';
import { MemoryStore } from '../automation/memory.js';

export const s: Scope = {
  account: '111122223333',
  region: 'ap-southeast-2',
  id: 'example',
  partition: 'aws',
  mode: 'ebs',
};
export const msk: Scope = { ...s, mode: 'msk' };
export const id = 'i-1234567890abcdef0';
export const disk = 'vol-1234567890abcdef0';
export const key = (sk: string) => deployment(s.id, sk);

export function services() {
  const db = new MemoryStore();
  const calls: Target[] = [];
  const metrics: { values: Record<string, number>; dims?: Record<string, string> }[] = [];
  const dispatch: Dispatch = {
    ...s,
    db,
    start: async (target) => {
      calls.push(target);
      return (
        target.functionArn.replace(/:live$/, ':7') +
        '/durable-execution/' +
        target.executionName +
        '/abc'
      );
    },
  };
  const work: WorkServices = {
    dispatch,
    async dispatchDeployment() {
      throw new Error('unexpected deployment');
    },
    now: () => 1000,
    async status() {
      return 'RUNNING';
    },
    async lookup() {
      return undefined;
    },
    async validateStorage() {
      throw new Error('storage unverified');
    },
    async metric(values, dims) {
      metrics.push({ values, ...(dims ? { dims } : {}) });
    },
  };
  return { db, calls, metrics, dispatch, work };
}
export const op = (operationId: string) => ({ deploymentId: s.id, operationId });
export async function complete(
  db: MemoryStore,
  operationId: string,
  status: 'SUCCEEDED' | 'BLOCKED' | 'NO_OP' = 'SUCCEEDED',
) {
  const root = reference(op(operationId));
  const work = await db.get<WorkRow>(workKey(root)),
    operation = await db.get<OperationRow>(operationKey(root));
  const end = {
    phase: status === 'BLOCKED' ? 'BLOCKED' : 'SUCCEEDED',
    updatedAt: 995,
    outcome: { status, operationId, workId: 'root', phase: 'FINISHED' },
  };
  await db.seed(work.key, { ...work.value, ...end });
  await db.seed(operation.key, { ...operation.value, ...end });
}
