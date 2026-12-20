import { expect, it } from 'vitest';
import { reviewFailure, type FailureInspection } from '../../automation/failures.js';
import { operation, workKey, type WorkRow } from '../../automation/contracts.js';
import { accept, childKey, createChild, reference } from '../../automation/dispatch.js';
import { acquire, reserve } from '../../automation/leases.js';
import { remove, required } from '../../automation/store.js';
import { complete, disk, id, op, s, services } from './fixtures.js';

const ref = reference(op('resize'));
const arn = (kind: string) =>
  'arn:aws:sqs:ap-southeast-2:111122223333:otel-example-' + kind + '-failures';
const step = operation(ref, 'ACTION#resize-action');
const secret = 'artificial-sensitive-data';
const effect = {
  actionId: 'resize-action',
  operationId: ref.operationId,
  attempt: 1,
  workId: 'root',
  verb: 'grow',
  fingerprint: 'a'.repeat(64),
  phase: 'VERIFIED',
  parameters: { confidential: secret },
};
async function scenario() {
  const { dispatch, db } = services();
  const { executionArn } = await accept(
    dispatch,
    ref,
    'expandWalVolume',
    { kind: 'grow', volumeId: disk, instanceId: id, mappingGeneration: 2 },
    900,
  );
  await complete(db, ref.operationId, 'BLOCKED');
  await db.seed(step, effect);
  const w = (await db.get<WorkRow>(workKey(ref))).value!;
  const service = { executionArn, status: 'FAILED', name: w.executionName };
  const inspection: FailureInspection = {
    db,
    now: () => 1000,
    status: async () => service,
    inspect: async (evidence) => ({ ...evidence, observedAt: 999, result: 'CONFIRMED' }),
  };
  const queued = {
    queueArn: arn('execution'),
    work: ref,
    body: {
      requestContext: { functionArn: w.functionArn, condition: 'RetriesExhausted' },
      requestPayload: ref,
      responsePayload: { errorMessage: secret },
    },
  };
  const delivery = {
    queueArn: arn('delivery'),
    work: ref,
    body: {
      source: 'aws.lambda',
      'detail-type': 'Durable Execution Status Change',
      account: s.account,
      region: s.region,
      detail: {
        functionArn: executionArn.split('/')[0],
        status: 'FAILED',
        durableExecutionArn: executionArn,
        durableExecutionName: w.executionName,
      },
    },
  };
  return { db, inspection, queued, delivery, service };
}
it('returns only scoped diagnostic references after live service and effect inspection', async () => {
  const { db, inspection, queued, delivery } = await scenario();
  const before = db.version;
  for (const event of [queued, delivery]) {
    const result = await reviewFailure(s, event, inspection);
    expect(result).toMatchObject({
      operationId: 'resize',
      workflow: 'expandWalVolume',
      status: 'FAILED',
      disposition: 'REVIEW_ONLY',
      effects: 1,
    });
    expect(JSON.stringify(result)).not.toContain(secret);
    expect(db.version).toBe(before);
  }
});

async function family() {
  const { dispatch, db } = services();
  const parent = reference(op('draining'));
  await accept(
    dispatch,
    parent,
    'drainCollector',
    { kind: 'drain', instanceId: id, role: 'ingress', parked: [], hookAttempt: parent.operationId },
    900,
  );
  const root = await required<WorkRow>(db, workKey(parent));
  await db.seed(root.key, { ...root.value, phase: 'RUNNING' });
  const lease = await acquire(db, await reserve(db, parent, 'HOST#' + id, 'host-claim', 950), 950);
  const input = {
    kind: 'extend' as const,
    instanceId: id,
    volumeId: disk,
    mappingGeneration: 1,
    startId: 'writer',
    growthOperationId: 'growth',
    hostGeneration: lease.generation,
    target: 515,
    through: 2000,
  };
  const child = await createChild(
    dispatch,
    parent,
    [lease],
    'extension',
    'expandWalVolume',
    input,
    965,
  );
  const before = await required<WorkRow>(db, workKey(child.ref));
  await db.seed(before.key, {
    ...before.value,
    phase: 'SUCCEEDED',
    outcome: {
      workId: child.ref.workId,
      operationId: parent.operationId,
      status: 'SUCCEEDED',
      phase: 'XFS_EXTENDED',
    },
  });
  const extension = await required<WorkRow>(db, before.key);
  await complete(db, parent.operationId, 'BLOCKED');
  const calls: string[] = [];
  const inspection: FailureInspection = {
    db,
    now: () => 1000,
    status: async (executionArn) => {
      calls.push(executionArn);
      const row = executionArn === child.executionArn ? extension : root;
      return {
        executionArn,
        name: row.value.executionName,
        status: row === root ? 'FAILED' : 'SUCCEEDED',
      };
    },
    inspect: async (e) => ({ ...e, observedAt: 999, result: 'CONFIRMED' }),
  };
  const queue = (row: typeof root, work: typeof parent) => ({
    queueArn: arn('execution'),
    work,
    body: {
      requestContext: { functionArn: row.value.functionArn, condition: 'RetriesExhausted' },
      requestPayload: work,
    },
  });
  return {
    db,
    inspection,
    root,
    parent,
    extension,
    calls,
    event: queue(root, parent),
    childEvent: queue(extension, child.ref),
  };
}

it.each(['parent', 'child'] as const)(
  'inspects the complete stable attempt for a queued %s',
  async (selected) => {
    const { db, inspection, event, childEvent, calls, extension, root } = await family();
    await db.seed(operation(event.work, 'ACTION#resize-action'), {
      ...effect,
      operationId: event.work.operationId,
      workId: 'extension',
    });
    const before = db.version;
    const summary = await reviewFailure(s, selected === 'child' ? childEvent : event, inspection);
    expect(summary).toMatchObject({ disposition: 'REVIEW_ONLY', effects: 1, workers: 2 });
    expect(calls.sort()).toEqual([root.value.executionArn, extension.value.executionArn].sort());
    expect(db.version).toBe(before);
    expect(JSON.stringify(summary)).not.toContain(secret);
  },
);

it.each([
  'live',
  'absent',
  'missing-receipt',
  'changed-receipt',
  'roster-during-status',
  'changed',
  'removed',
  'added',
  'root-missing',
  'unrelated',
  'wrong-name',
  'wrong-id',
  'unavailable',
  'service-running',
  'no-arn',
  'missing-action-owner',
  'unverified-effect',
] as const)('preserves a blocked drain and its delegation on %s evidence', async (fault) => {
  const { db, inspection, event, childEvent, extension, root, parent } = await family();
  const child = extension.value;
  if (fault === 'live') await db.seed(extension.key, { ...child, phase: 'RUNNING' });
  if (fault === 'absent') await db.write([remove(extension)]);
  if (fault === 'missing-receipt') await db.write([remove(await db.get(childKey(child)))]);
  if (fault === 'changed-receipt') await db.seed(childKey(child), { fingerprint: 'f'.repeat(64) });
  if (fault === 'root-missing') await db.write([remove(await db.get(root.key))]);
  if (fault === 'unrelated')
    await db.seed(extension.key, { ...child, input: { ...child.input, target: 900 } });
  if (fault === 'no-arn') {
    const { executionArn: _arn, ...prepared } = child;
    await db.seed(extension.key, prepared);
  }
  if (fault !== 'absent')
    await db.seed(operation(parent, 'ACTION#resize-action'), {
      ...effect,
      operationId: parent.operationId,
      workId: fault === 'missing-action-owner' ? 'other' : 'extension',
      phase: fault === 'unverified-effect' ? 'OBSERVING' : 'VERIFIED',
    });
  const status = inspection.status;
  inspection.status = async (address) => {
    const service = await status(address);
    if (fault === 'roster-during-status' && address === root.value.executionArn)
      await db.write([remove(extension)]);
    if (address !== child.executionArn) return service;
    if (fault === 'wrong-name') return { ...service, name: 'unrelated' };
    if (fault === 'wrong-id') return { ...service, executionArn: address + '-other' };
    if (fault === 'unavailable') throw new Error(secret);
    if (fault === 'service-running') return { ...service, status: 'RUNNING' };
    return service;
  };
  const inspect = inspection.inspect;
  inspection.inspect = async (e) => {
    if (fault === 'changed') await db.seed(extension.key, child);
    if (fault === 'removed') await db.write([remove(extension)]);
    if (fault === 'added')
      await db.seed(workKey(reference(parent, 'late')), { ...child, workId: 'late' });
    return inspect(e);
  };
  const summary = await reviewFailure(s, fault === 'root-missing' ? childEvent : event, inspection);
  expect(summary.disposition).toBe('PRESERVE');
  expect(JSON.stringify(summary)).not.toContain(secret);
});
it.each(['hook', 'account', 'identity', 'stale-turn', 'inject', 'bound'] as const)(
  'rejects %s evidence before revealing payloads',
  async (fault) => {
    const { inspection, queued, service } = await scenario();
    if (fault === 'hook') queued.queueArn = arn('hook');
    if (fault === 'account') queued.queueArn = arn('delivery').replace(s.account, '111122223334');
    if (fault === 'identity') service.name = 'f'.repeat(64);
    if (fault === 'stale-turn') queued.work = { ...ref, attempt: 2 };
    if (fault === 'inject') Object.assign((queued.body.requestPayload = { ...ref }), { secret });
    if (fault === 'bound')
      queued.body.requestContext.functionArn = queued.body.requestContext.functionArn.replace(
        'expandWalVolume',
        'recoverWalVolume',
      );
    await expect(reviewFailure(s, queued, inspection)).rejects.toThrow(/FAILURE_/);
  },
);
it.each(['stale', 'replaced', 'unknown', 'unfinished', 'outage', 'payload'] as const)(
  'preserves %s effects, making no redrive decision',
  async (fault) => {
    const { db, inspection, queued } = await scenario();
    if (fault === 'unfinished') await db.seed(step, { ...effect, phase: 'ISSUING' });
    inspection.inspect = async (key) => {
      if (fault === 'replaced') await db.seed(step, { ...effect, phase: 'BLOCKED' });
      if (fault === 'outage') throw new Error(secret);
      return {
        ...key,
        observedAt: fault === 'stale' ? 979 : 999,
        result: fault === 'unknown' ? 'UNKNOWN' : 'CONFIRMED',
        ...(fault === 'payload' && { fingerprint: 'c'.repeat(64) }),
      };
    };
    const result = await reviewFailure(s, queued, inspection);
    expect(result.disposition).toBe('PRESERVE');
    expect(JSON.stringify(result)).not.toContain(secret);
  },
);
