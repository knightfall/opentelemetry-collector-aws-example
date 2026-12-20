import { it, expect } from 'vitest';
import { accept, reference, resumeHandoff } from '../../automation/dispatch.js';
import {
  operationKey,
  operation,
  workKey,
  type WorkRow,
  type OperationRow,
} from '../../automation/contracts.js';
import { MemoryStore } from './memory.js';
async function fixture(through?: number) {
  const db = new MemoryStore();
  let starts = 0;
  const d = {
    account: '111122223333',
    region: 'ap-southeast-2',
    partition: 'aws',
    db,
    start: async () => 'execution-' + ++starts,
  };
  const work = reference({ deploymentId: 'example', operationId: 'original' });
  const input = {
    kind: 'recover' as const,
    approvalId: 'approved',
    volumeId: 'vol-0123456789abcdef0',
  };
  await accept(d, work, 'recoverWalVolume', input, 100, undefined, through);
  const row = (await db.get<WorkRow>(workKey(work))).value!;
  const op = (await db.get<OperationRow>(operationKey(work))).value!;
  const outcome = {
    operationId: work.operationId,
    workId: 'root',
    status: 'SUCCEEDED' as const,
    phase: 'HANDOFF_REQUESTED',
  };
  await db.seed(workKey(work), { ...row, phase: 'SUCCEEDED', outcome });
  const pending = { ...op, outcome };
  await db.seed(operationKey(work), pending);
  const receipt = {
    attempt: 1,
    phase: 'OPEN',
    operationId: 'original',
    volumeId: input.volumeId,
    copyId: 'vol-1123456789abcdef0',
    through: op.deadline,
    approvalId: 'approved',
    instanceId: 'i-0123456789abcdef0',
    observedAt: 120,
    startId: 'running',
  };
  const key = operation(work, 'HANDOFF#root#1');
  await db.seed(key, receipt);
  return { db, d, work, pending, receipt, key, starts: () => starts };
}
it('links a single observational successor to the approved operation and original deadline', async () => {
  const t = await fixture();
  await resumeHandoff(t.d, t.pending, 150);
  const next = await t.db.get<WorkRow>(workKey({ ...t.work, attempt: 2 }));
  expect(next.value).toMatchObject({
    attempt: 2,
    previousAttempt: 1,
    deadline: t.pending.deadline,
    input: t.pending.request,
  });
  expect(t.starts()).toBe(2);
  await expect(resumeHandoff(t.d, t.pending, 151)).rejects.toThrow();
  expect(t.starts()).toBe(2);
});
it('keeps a shorter approval deadline through a full 24-hour Lambda execution', async () => {
  const horizon = 100 + 36 * 3600;
  const t = await fixture(horizon);
  const observedAt = 100 + 24 * 3600 - 300;
  await t.db.seed(t.key, { ...t.receipt, observedAt });
  await resumeHandoff(t.d, t.pending, observedAt + 360);
  expect(t.pending.deadline).toBe(horizon);
  expect((await t.db.get<WorkRow>(workKey({ ...t.work, attempt: 2 }))).value?.deadline).toBe(
    horizon,
  );
  expect((await fixture()).pending.deadline).toBe(100 + 72 * 3600);
});
it('rejects a replacement source, absent process identity, deadline reset or expired handoff', async () => {
  for (const patch of [
    { volumeId: 'other' },
    { startId: undefined },
    { through: 123456789 },
    { approvalId: 'stale' },
  ]) {
    const t = await fixture();
    await t.db.seed(t.key, { ...t.receipt, ...patch });
    await expect(resumeHandoff(t.d, t.pending, 150)).rejects.toThrow();
    expect(t.starts()).toBe(1);
  }
  const t = await fixture();
  await expect(resumeHandoff(t.d, t.pending, t.pending.deadline)).rejects.toThrow();
});
