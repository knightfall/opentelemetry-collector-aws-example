import { it, expect } from 'vitest';
import { deployment } from '../../automation/contracts.js';
import { dispositionRequest, type DispositionRequest } from '../../automation/partition.js';
import {
  authenticate,
  dispatchRecord,
  reconcileOwnership,
  submitEvent,
  ownerKey,
} from '../../automation/dispositions.js';
import { MemoryStore } from './memory.js';
const s = {
  id: 'example',
  region: 'ap-southeast-2',
  mode: 'msk' as const,
  account: '111122223333',
  partition: 'aws',
};
const caller = { instanceId: 'i-0123456789abcdef0', roleId: 'AROAXXXXXXXXXXXXXXXXX' };
const clusterArn = 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/otel-example/1234';
const base = {
  deploymentId: s.id,
  clusterArn,
  topic: 'example.logs',
  topicId: 'topic-1',
  group: 'example.a.logs',
  partition: 0,
  bootId: 'boot',
  startId: 'start',
  memberId: 'member',
  routeGeneration: 2,
};
const first = { ...base, operation: 'assign' as const, sequence: 1, eventId: 'assign1' };
const claim = { ...base, operation: 'claim' as const, attemptId: 'attempt', epoch: 1, offset: 21 };
const settle = { ...claim, operation: 'settle' as const, result: 'delivered' as const };
const proof = {
  ...base,
  observedAt: 99,
  logStartOffset: '10',
  logEndOffset: '25',
  committedNextOffset: '21',
  state: 'Stable' as const,
};
async function fixture() {
  const db = new MemoryStore();
  const name = (key: string) => deployment(s.id, key);
  const active = {
    instanceId: caller.instanceId,
    unit: 'collector',
    state: 'RUNNING',
    startId: 'start',
  };
  await db.seed(name('SLOT#' + caller.instanceId + '#collector'), active);
  await db.seed(name('START#' + caller.instanceId + '#start'), {
    ...active,
    bootId: 'boot',
    routeGeneration: 2,
    routes: ['main', 'a'],
    invocationId: 'proc',
    processStart: '1',
  });
  await db.seed(name('ROUTES'), { phase: 'OPEN', routeGeneration: 2, allowed: ['main', 'a'] });
  await db.seed(name('GROUP#example.a.logs#0'), {
    ...base,
    established: true,
    expectedNextOffset: '21',
  });
  const context = { s, db, caller, clusterArn };
  await submitEvent(context, first, 100);
  await reconcileOwnership(context, first, proof, 100);
  return { db, context };
}

it('uses signed API context and excludes caller input from the message schema', () => {
  const event = {
    httpMethod: 'POST',
    path: '/dispositions',
    requestContext: { identity: { caller: caller.roleId + ':' + caller.instanceId } },
    isBase64Encoded: false,
    body: JSON.stringify(first),
  };
  expect(authenticate(event, caller.roleId)).toEqual({ caller, request: first });
  expect(() => authenticate({ ...event, requestContext: {} }, caller.roleId)).toThrow();
  expect(() => authenticate(event, 'OTHER')).toThrow();
  expect(() =>
    authenticate(
      { ...event, body: JSON.stringify({ ...first, instanceId: caller.instanceId }) },
      caller.roleId,
    ),
  ).toThrow();
  expect(() =>
    authenticate({ ...event, body: '{"operation":"assign",' + event.body.slice(1) }, caller.roleId),
  ).toThrow();
});

it('reuses receipts without deployment reads and seals before granting a new epoch to the same member', async () => {
  const { db, context } = await fixture();
  db.reads = [];
  expect(await submitEvent(context, first, 100)).toEqual({ epoch: 1, status: 'granted' });
  expect(db.reads.every((k) => k.pk.startsWith('DISPOSITION#'))).toBe(true);
  const next = { ...first, eventId: 'assign2', sequence: 3 };
  await expect(submitEvent(context, next, 100)).rejects.toThrow('OWNER_UNSEALED');
  const revoke = { ...first, operation: 'revoke' as const, eventId: 'revoke1', sequence: 2 };
  await submitEvent(context, revoke, 100);
  await expect(dispatchRecord(context, claim)).rejects.toThrow();
  await reconcileOwnership(context, revoke, undefined, 100);
  expect(await submitEvent(context, revoke, 100)).toEqual({ epoch: 1, status: 'sealed' });
  await submitEvent(context, next, 100);
  await reconcileOwnership(context, next, proof, 100);
  expect(await submitEvent(context, next, 101)).toEqual({ epoch: 2, status: 'granted' });
  await expect(dispatchRecord(context, claim)).rejects.toThrow();
  await expect(submitEvent(context, { ...first, eventId: 'delayed' }, 101)).rejects.toThrow();
});

it('atomically claims and settles an ordered offset and replays proven success without a second send', async () => {
  const { db, context } = await fixture();
  db.reads = [];
  const run = (event: Extract<DispositionRequest, { operation: 'claim' | 'settle' }>) =>
    dispatchRecord(context, event);
  expect((await run(claim)).status).toBe('send');
  expect((await run(claim)).status).toBe('send');
  await expect(run({ ...claim, attemptId: 'conflict' })).rejects.toThrow();
  await expect(run({ ...claim, offset: 22 })).rejects.toThrow();
  await expect(run({ ...settle, attemptId: 'other' })).rejects.toThrow();
  expect((await run(settle)).status).toBe('mark');
  expect((await run(settle)).status).toBe('mark');
  await expect(run({ ...settle, result: 'unknown' })).rejects.toThrow();
  expect((await run({ ...claim, attemptId: 'replayed' })).status).toBe('mark');
  expect(db.reads.every((k) => k.pk.startsWith('DISPOSITION#'))).toBe(true);
});

it('retains a permanent rejection across revocation and requires independent reconciliation', async () => {
  const { context } = await fixture();
  await dispatchRecord(context, claim);
  expect((await dispatchRecord(context, { ...settle, result: 'permanent' })).status).toBe('hold');
  await expect(dispatchRecord(context, { ...claim, attemptId: 'bypass' })).rejects.toThrow();
  const revoke = { ...first, operation: 'revoke' as const, eventId: 'revoke1', sequence: 2 };
  await submitEvent(context, revoke, 100);
  await expect(reconcileOwnership(context, revoke, undefined, 100)).rejects.toThrow(
    'OUTSTANDING_OFFSET',
  );
});

it('rejects unsigned identity changes, stale broker samples and route closure', async () => {
  const { db, context } = await fixture();
  await expect(
    dispatchRecord({ ...context, caller: { ...caller, instanceId: 'i-00000000000000001' } }, claim),
  ).rejects.toThrow();
  await expect(dispatchRecord(context, { ...claim, memberId: 'other' })).rejects.toThrow();
  const initial = await db.get(ownerKey(first));
  expect(initial.value).toMatchObject({ epoch: 1 });
  const revoke = { ...first, operation: 'revoke' as const, eventId: 'revoke1', sequence: 2 };
  await submitEvent(context, revoke, 100);
  await reconcileOwnership(context, revoke, undefined, 100);
  const next = { ...first, eventId: 'assign2', sequence: 3 };
  await submitEvent(context, next, 100);
  await expect(reconcileOwnership(context, next, proof, 120)).rejects.toThrow('BROKER_PROOF');
  await db.seed(deployment(s.id, 'ROUTES'), {
    phase: 'CLOSING',
    allowed: ['main'],
    routeGeneration: 2,
  });
  await expect(reconcileOwnership(context, next, proof, 100)).rejects.toThrow();
});

it('keeps Kafka offsets lossless and nonnegative', () => {
  for (const offset of ['21', '9223372036854775807', 0])
    expect(dispositionRequest.safeParse({ ...claim, offset }).success).toBe(true);
  for (const offset of [-1, 2 ** 53, '01', '-1', '9223372036854775808'])
    expect(dispositionRequest.safeParse({ ...claim, offset }).success).toBe(false);
});
