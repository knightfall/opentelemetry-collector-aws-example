import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import * as aws from '../../automation/aws.js';
import { deployment } from '../../automation/contracts.js';
import { brokerOutcomeKey, reconcileGroup } from '../../automation/broker-reconcile.js';
import {
  dispatchRecord,
  eventKey,
  groupKey,
  handler,
  identity,
  ownerKey,
  pendingOwnership,
  submitEvent,
} from '../../automation/dispositions.js';
import type { KafkaSample } from '../../automation/kafka.js';
import { remove } from '../../automation/store.js';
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
const position = {
  deploymentId: s.id,
  clusterArn,
  topic: 'example.logs',
  topicId: 'uuid',
  group: 'example.a.logs',
  partition: 0,
};
const grant = {
  ...position,
  bootId: 'boot',
  startId: 'start',
  memberId: 'member',
  routeGeneration: 2,
};
const assign = { ...grant, operation: 'assign' as const, sequence: 1, eventId: 'assign-1' };
const claim = {
  ...grant,
  operation: 'claim' as const,
  attemptId: 'deliver1',
  epoch: 1,
  offset: '21',
};
const slot = deployment(s.id, 'SLOT#' + caller.instanceId + '#collector');
const start = deployment(s.id, 'START#' + caller.instanceId + '#start');
const process = {
  instanceId: caller.instanceId,
  unit: 'collector',
  state: 'RUNNING',
  startId: 'start',
};
const permit = {
  ...process,
  bootId: 'boot',
  routeGeneration: 2,
  routes: ['main', 'a'],
  invocationId: 'proc',
  processStart: '1',
};
const observe = vi.fn<typeof aws.invokeControl>();
beforeEach(() => {
  vi.stubEnv('EGRESS_ROLE_ID', caller.roleId);
  vi.stubEnv('CLUSTER_ARN', clusterArn);
  vi.spyOn(aws, 'invokeControl').mockImplementation(observe);
  vi.spyOn(aws, 'clock').mockReturnValue(100);
});
afterEach(() => {
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
  observe.mockReset();
});
async function fixture(n = 1, pending = true) {
  const db = new MemoryStore();
  const ctx = { s, db, caller, clusterArn };
  await db.seed(deployment(s.id, 'INVENTORY'), {
    ...s,
    clusterArn,
    mskDestinations: { main: 'primary', a: 'tenant-a' },
    buffer: { durability: 'msk', partitions: n },
  });
  await db.seed(slot, process);
  await db.seed(start, permit);
  await db.seed(deployment(s.id, 'ROUTES'), {
    phase: 'OPEN',
    routeGeneration: 2,
    allowed: ['main', 'a'],
  });
  const sample: KafkaSample = {
    deploymentId: s.id,
    clusterArn,
    topic: position.topic,
    topicId: position.topicId,
    group: position.group,
    observedAt: 100,
    state: 'Stable',
    members: ['member'],
    partitions: [],
  };
  for (let partition = 0; partition < n; partition++) {
    const row = {
      ...position,
      partition,
      established: true,
      createdBy: 'bootstrap',
      expectedNextOffset: '21',
      routeGeneration: 2,
    };
    await db.seed(groupKey(row), row);
    if (pending) await submitEvent(ctx, { ...assign, partition }, 99);
    sample.partitions.push({
      partition,
      memberId: 'member',
      logStartOffset: '10',
      logEndOffset: '25',
      committedNextOffset: '21',
    });
  }
  observe.mockResolvedValue(sample);
  const sweep = () => reconcileGroup(s, db, position.group, 100);
  function gone() {
    sample.state = 'Empty';
    sample.members = [];
    for (const partition of sample.partitions) delete partition.memberId;
  }
  const fence = async () => {
    await db.seed(start, { ...permit, state: 'STOPPED' });
    await db.write([remove(await db.get(slot))]);
  };
  return { db, ctx, sample, sweep, gone, fence };
}

async function callback() {
  const t = await fixture(1, false);
  vi.stubEnv('DEPLOYMENT_ID', s.id);
  vi.stubEnv('MODE', s.mode);
  vi.stubEnv('AWS_REGION', s.region);
  vi.spyOn(aws, 'ledger').mockReturnValue(t.db);
  const wake = vi.spyOn(aws, 'wake').mockRejectedValue(new Error('private service detail'));
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
  const invoke = (event: object = assign, role = caller.roleId) =>
    handler(
      {
        httpMethod: 'POST',
        path: '/dispositions',
        requestContext: { identity: { caller: role + ':' + caller.instanceId } },
        isBase64Encoded: false,
        body: JSON.stringify(event),
      },
      {
        invokedFunctionArn:
          'arn:aws:lambda:ap-southeast-2:111122223333:function:otel-example-dispositions:live',
      },
    );
  return { ...t, invoke, wake, warn };
}

it('returns the committed assignment and revocation receipts through a wake outage', async () => {
  const t = await callback();
  const pending = { statusCode: 200, body: JSON.stringify({ status: 'pending', epoch: 0 }) };
  expect(await t.invoke()).toEqual(pending);
  const committed = await t.db.get(eventKey(assign));
  expect(committed.value).toMatchObject({ response: { status: 'pending', epoch: 0 } });
  expect(await t.invoke()).toEqual(pending);
  expect(await t.db.get(eventKey(assign))).toEqual(committed);
  expect(t.wake).toHaveBeenCalledTimes(2);
  expect(t.warn.mock.calls).toEqual([
    ['ASSIGNMENT_WAKE_UNAVAILABLE'],
    ['ASSIGNMENT_WAKE_UNAVAILABLE'],
  ]);
  await expect(dispatchRecord(t.ctx, claim)).rejects.toThrow('OWNER_FENCED');
  await t.sweep();
  expect(await t.invoke()).toEqual({
    statusCode: 200,
    body: JSON.stringify({ status: 'granted', epoch: 1 }),
  });
  const revoke = { ...assign, operation: 'revoke', eventId: 'withdraw', sequence: 2 };
  expect(await t.invoke(revoke)).toEqual({
    statusCode: 200,
    body: JSON.stringify({ status: 'pending', epoch: 1 }),
  });
  await expect(dispatchRecord(t.ctx, claim)).rejects.toThrow('OWNER_FENCED');
  t.gone();
  await t.sweep();
  expect(await t.invoke(revoke)).toEqual({
    statusCode: 200,
    body: JSON.stringify({ status: 'sealed', epoch: 1 }),
  });
  expect(t.wake).toHaveBeenCalledTimes(3);
});

it('returns no pending success for an untrusted caller, conflicting ID or unconfirmed write', async () => {
  const t = await callback();
  expect(await t.invoke(assign, 'AROA000000000000')).toMatchObject({ statusCode: 403 });
  vi.spyOn(t.db, 'write').mockRejectedValueOnce(new Error('unconfirmed write'));
  expect(await t.invoke()).toEqual({
    statusCode: 503,
    body: '{"error":"DISPOSITION_UNCONFIRMED"}',
  });
  expect((await t.db.get(eventKey(assign))).value).toBeUndefined();
  await submitEvent(t.ctx, assign, 100);
  expect(await t.invoke({ ...assign, memberId: 'another' })).toMatchObject({ statusCode: 403 });
  expect(t.wake).not.toHaveBeenCalled();
  expect(t.warn).not.toHaveBeenCalled();
});

it.each([false, true])(
  'records historical ownership only after a real grant (granted = %s)',
  async (granted) => {
    const t = await fixture();
    if (granted) {
      await t.sweep();
      await submitEvent(
        t.ctx,
        { ...assign, operation: 'revoke', eventId: 'withdraw', sequence: 2 },
        100,
      );
      await t.sweep();
      await submitEvent(t.ctx, { ...assign, eventId: 'pending', sequence: 3 }, 100);
    }
    t.gone();
    await t.fence();
    expect(await t.sweep()).toEqual({ lag: 4, gaps: 0 });
    expect((await t.db.get(groupKey(position))).value).toMatchObject({
      lastSealedEpoch: granted ? 1 : 0,
      hadOwner: granted,
    });
  },
);

it('rejects an epoch zero seal that contradicts a prior owner', async () => {
  const t = await fixture();
  const group = await t.db.get<object>(groupKey(position));
  await t.db.seed(group.key, { ...group.value, hadOwner: true, lastSealedEpoch: 2 });
  t.gone();
  await t.fence();
  expect((await t.sweep()).gaps).toBe(1);
  expect((await t.db.get(group.key)).value).not.toHaveProperty('lastSealedEpoch');
});

it('reconciles a lost notification once and requires fresh callback on reassignment to the same member', async () => {
  const { db, sweep, ctx } = await fixture();
  expect(await sweep()).toEqual({ lag: 4, gaps: 0 });
  expect(observe).toHaveBeenCalledWith(s, 'observeKafka', {
    schemaVersion: 1,
    deploymentId: s.id,
    group: position.group,
  });
  expect(await sweep()).toEqual({ lag: 4, gaps: 0 });
  expect(await submitEvent(ctx, assign, 101)).toEqual({ status: 'granted', epoch: 1 });
  const revoke = { ...assign, operation: 'revoke' as const, eventId: 'revoke', sequence: 2 };
  await submitEvent(ctx, revoke, 100);
  await sweep();
  expect(await submitEvent(ctx, revoke, 101)).toEqual({ status: 'sealed', epoch: 1 });
  await submitEvent(ctx, { ...assign, eventId: 'resumed', sequence: 3 }, 100);
  await sweep();
  expect(await pendingOwnership(db, position)).toMatchObject({ status: 'granted', epoch: 2 });
  await expect(dispatchRecord(ctx, claim)).rejects.toThrow();
});

it('closes a vanished membership and requires positive process fencing before sealing it', async () => {
  const { db, ctx, gone, sweep, fence } = await fixture();
  await sweep();
  gone();
  expect((await sweep()).gaps).toBe(1);
  expect((await submitEvent(ctx, assign, 100)).status).toBe('hold');
  await expect(dispatchRecord(ctx, claim)).rejects.toThrow();
  await db.seed(start, { ...permit, state: 'STOPPED' });
  expect((await sweep()).gaps).toBe(1);
  await fence();
  expect(await sweep()).toEqual({ lag: 4, gaps: 0 });
  expect((await pendingOwnership(db, position))?.status).toBe('sealed');
  expect((await submitEvent(ctx, assign, 100)).status).toBe('sealed');
});

it('preserves an unresolved attempt until an independent versioned receipt matches the fenced epoch', async () => {
  const { db, ctx, gone, sweep, fence } = await fixture();
  await sweep();
  await dispatchRecord(ctx, claim);
  gone();
  await fence();
  expect((await sweep()).gaps).toBe(1);
  const key = brokerOutcomeKey(position, 1, '21', claim.attemptId);
  const evidence = {
    schemaVersion: 1,
    partitionKey: ownerKey(position).pk,
    epoch: 1,
    offset: '21',
    attemptId: claim.attemptId,
    owner: identity(caller, assign),
    eventId: assign.eventId,
    verifiedAt: 100,
    result: 'delivered',
    evidence: { key: 'outcomes/synthetic', versionId: 'v1', sha256: '1'.repeat(64) },
  };
  await db.seed(key, { ...evidence, epoch: 2 });
  expect((await sweep()).gaps).toBe(1);
  await db.seed(key, evidence);
  expect((await sweep()).gaps).toBe(0);
  expect(await pendingOwnership(db, position)).toMatchObject({ status: 'sealed', next: '22' });
  expect((await db.get({ ...ownerKey(position), sk: 21 })).value).toMatchObject({
    state: 'delivered',
  });
});

it('keeps a permanent rejection held while a healthy partition receives a new epoch', async () => {
  const { db, ctx, sweep, sample } = await fixture(2);
  await sweep();
  await dispatchRecord(ctx, claim);
  await dispatchRecord(ctx, { ...claim, operation: 'settle', result: 'permanent' });
  await submitEvent(
    ctx,
    { ...assign, partition: 1, operation: 'revoke', eventId: 'revoked', sequence: 2 },
    100,
  );
  await sweep();
  await submitEvent(ctx, { ...assign, partition: 1, eventId: 'new', sequence: 3 }, 100);
  sample.partitions[0]!.logEndOffset = '31';
  expect(await sweep()).toEqual({ lag: 14, gaps: 1 });
  expect(await pendingOwnership(db, { ...position, partition: 1 })).toMatchObject({
    status: 'granted',
    epoch: 2,
  });
  expect(await pendingOwnership(db, position)).toMatchObject({ held: '21' });
});

it('blocks missing or stale observations before any grants', async () => {
  for (const fault of ['truncated', 'unknown', 'stale', 'wrong-topic', 'scope']) {
    const { sample, sweep, db } = await fixture(2);
    if (fault === 'truncated') sample.partitions.pop();
    else if (fault === 'unknown') sample.members.push('other');
    else if (fault === 'stale') sample.observedAt = 84;
    else if (fault === 'scope') sample.deploymentId = 'other';
    else sample.topicId = 'recreated';
    await expect(sweep()).rejects.toThrow();
    expect((await pendingOwnership(db, position))?.status).toBe('pending');
  }
});

it('rejects unaccounted commits, expired history and missing offsets without advancing expected positions', async () => {
  for (const fault of [
    { committedNextOffset: '22' },
    { logStartOffset: '22' },
    { committedNextOffset: null },
  ]) {
    const { sample, sweep, db } = await fixture();
    Object.assign(sample.partitions[0]!, fault);
    expect((await sweep()).gaps).toBe(1);
    expect((await db.get(groupKey(position))).value).toMatchObject({ expectedNextOffset: '21' });
    expect((await pendingOwnership(db, position))?.status).not.toBe('granted');
  }
});

it('does not reuse a membership snapshot taken before the callback it is meant to confirm', async () => {
  const { sample, sweep, db } = await fixture();
  sample.observedAt = 98;
  expect((await sweep()).gaps).toBe(1);
  expect((await pendingOwnership(db, position))?.status).toBe('pending');
  sample.observedAt = 100;
  expect((await sweep()).gaps).toBe(0);
  expect((await pendingOwnership(db, position))?.status).toBe('granted');
});

it('retains only fresh, matched grant proof and clears it on revocation', async () => {
  const { ctx, sweep, db } = await fixture();
  await sweep();
  expect((await db.get(groupKey(position))).value).toMatchObject({
    ownerInstanceId: caller.instanceId,
    ownerStartId: 'start',
    ownerEpoch: 1,
    ownerVerifiedAt: 100,
  });
  await submitEvent(ctx, { ...assign, operation: 'revoke', eventId: 'revoke', sequence: 2 }, 100);
  await sweep();
  const row = (await db.get(groupKey(position))).value;
  for (const field of ['ownerInstanceId', 'ownerStartId', 'ownerEpoch', 'ownerVerifiedAt'])
    expect(row).not.toHaveProperty(field);
});

it('binds an unchanged worker across a route change only while its specific continuity approval is current', async () => {
  const { ctx, sweep, db } = await fixture();
  await sweep();
  const routes = deployment(s.id, 'ROUTES');
  const continuity = deployment(s.id, 'CONTINUITY#' + caller.instanceId + '#start');
  await db.seed(routes, { phase: 'CLOSING', routeGeneration: 3, allowed: ['main', 'a'] });
  await db.seed(continuity, {
    bootId: assign.bootId,
    from: 2,
    previous: 2,
    to: 3,
    routes: ['main', 'a'],
    expiresAt: 101,
  });
  expect((await sweep()).gaps).toBe(0);
  expect((await pendingOwnership(db, position))?.status).toBe('granted');
  await db.seed(routes, { phase: 'CLOSING', routeGeneration: 3, allowed: ['main'] });
  expect((await sweep()).gaps).toBe(1);
  expect((await db.get(groupKey(position))).value).not.toHaveProperty('ownerEpoch');
  await expect(dispatchRecord(ctx, claim)).rejects.toThrow();
});
it.each([{ expiresAt: 100 }, { bootId: 'other' }, { from: 1 }, { to: 4 }, { routes: ['main'] }])(
  'denies stale continuity %j',
  async (invalid) => {
    const { sweep, db } = await fixture();
    await db.seed(deployment(s.id, 'ROUTES'), {
      phase: 'CLOSING',
      routeGeneration: 3,
      allowed: ['main', 'a'],
    });
    await db.seed(deployment(s.id, 'CONTINUITY#' + caller.instanceId + '#start'), {
      bootId: assign.bootId,
      from: 2,
      previous: 2,
      to: 3,
      routes: ['main', 'a'],
      expiresAt: 101,
      ...invalid,
    });
    expect((await sweep()).gaps).toBe(1);
    expect((await pendingOwnership(db, position))?.status).not.toBe('granted');
  },
);

it('permits an authenticated STOPPING worker to revoke without allowing a new assignment', async () => {
  const { ctx, sweep, db } = await fixture();
  await sweep();
  await db.seed(start, { ...permit, state: 'STOPPING' });
  await db.seed(slot, { ...process, state: 'STOPPING' });
  await submitEvent(ctx, { ...assign, operation: 'revoke', sequence: 2, eventId: 'revoked' }, 100);
  await sweep();
  await expect(
    submitEvent(ctx, { ...assign, sequence: 3, eventId: 'assignment2' }, 100),
  ).rejects.toThrow(/NOT_LIVE/);
});

it('allows only known retiring starts during CLOSING with a matching pending disable', async () => {
  const { ctx, sweep, db, gone } = await fixture();
  await sweep();
  const policy = deployment(s.id, 'ROUTES');
  const continuity = deployment(s.id, 'CONTINUITY#' + caller.instanceId + '#start');
  await db.seed(policy, { phase: 'CLOSING', routeGeneration: 3, allowed: ['main'] });
  await db.seed(continuity, {
    bootId: assign.bootId,
    from: 2,
    previous: 2,
    to: 3,
    routes: ['main'],
    retiring: ['a'],
    expiresAt: 110,
  });
  await db.seed(deployment(s.id, 'PENDING'), { disabled: ['a'] });
  expect((await sweep()).gaps).toBe(0);
  await submitEvent(ctx, { ...assign, operation: 'revoke', sequence: 2, eventId: 'clear' }, 100);
  gone();
  expect((await sweep()).gaps).toBe(0);
  expect((await db.get(groupKey(position))).value).toMatchObject({ lastSealedEpoch: 1 });
  await db.seed(policy, { phase: 'OPEN', routeGeneration: 3, allowed: ['main'] });
  await expect(
    submitEvent(ctx, { ...assign, eventId: 'late', sequence: 3 }, 100),
  ).rejects.toThrow();
});

it('refuses a mismatched retiring route and identifies a never-used empty partition with epoch zero', async () => {
  const { sweep, db } = await fixture();
  await db.seed(deployment(s.id, 'ROUTES'), {
    phase: 'CLOSING',
    routeGeneration: 3,
    allowed: ['main'],
  });
  await db.seed(deployment(s.id, 'CONTINUITY#' + caller.instanceId + '#start'), {
    bootId: assign.bootId,
    from: 2,
    previous: 2,
    to: 3,
    routes: ['main'],
    retiring: ['a'],
    expiresAt: 110,
  });
  await db.seed(deployment(s.id, 'PENDING'), { disabled: ['b'] });
  expect((await sweep()).gaps).toBe(1);
  const unused = await fixture();
  await unused.db.write([remove(await unused.db.get(ownerKey(position)))]);
  unused.gone();
  expect((await unused.sweep()).gaps).toBe(0);
  expect((await unused.db.get(groupKey(position))).value).toMatchObject({ lastSealedEpoch: 0 });
});

it('keeps a live binding for the exact predecessor during two consecutive route changes', async () => {
  const { db, sweep } = await fixture();
  const key = groupKey(position);
  const routes = deployment(s.id, 'ROUTES');
  const continuity = deployment(s.id, 'CONTINUITY#' + caller.instanceId + '#start');
  expect((await sweep()).gaps).toBe(0);
  for (const generation of [3, 4]) {
    await db.seed(routes, { phase: 'OPEN', routeGeneration: generation, allowed: ['main', 'a'] });
    await db.seed(continuity, {
      bootId: assign.bootId,
      from: 2,
      previous: generation - 1,
      to: generation,
      routes: ['main', 'a'],
      expiresAt: 150,
    });
    expect((await sweep()).gaps).toBe(0);
    const before = (await db.get<object>(key)).value;
    expect(before).toMatchObject({ ownerEpoch: 1, routeGeneration: generation - 1 });
    await db.seed(key, { ...before, routeGeneration: generation });
    expect((await sweep()).gaps).toBe(0);
  }
  await db.seed(key, { ...(await db.get<object>(key)).value, routeGeneration: 2 });
  expect((await sweep()).gaps).toBe(1);
  expect((await db.get(key)).value).not.toHaveProperty('ownerEpoch');
});
