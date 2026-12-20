import { expect, it } from 'vitest';
import { operation, operationKey, workKey } from '../../automation/contracts.js';
import { reference } from '../../automation/dispatch.js';
import { renew } from '../../automation/leases.js';
import { brokerSweep } from '../../automation/monitor-broker.js';
import { grantKey } from '../../automation/registry.js';
import { planRevision } from '../../lib/releases/promote.js';
import { id, key, msk, op, services } from './fixtures.js';

type Strategy = 'ssm' | 'instance-refresh';
const start = 1700000000;
const ref = reference(op('change'));
const lease = { ...ref, resource: 'ROLLOUT', claimId: 'reservation', generation: 7 };
async function joining(strategy: Strategy = 'instance-refresh', rollback = false, early = false) {
  const { db } = services();
  const before = {
    phase: 'OPEN',
    allowed: ['main'],
    ingress: ['main'],
    routeGeneration: 3,
  } as const;
  const original = {
    phase: 'OPEN',
    routeGeneration: 2,
    allowed: ['main', 'a'],
    ingress: ['main', 'a'],
  } as const;
  const closing = planRevision('msk', original, ['main']).first;
  const { first, final } = planRevision('msk', early ? closing : before, ['main', 'a']);
  const input = {
    kind: 'deploy',
    request: {
      ...op('change'),
      schemaVersion: 1,
      strategy,
      expectedRevision: 'r0041',
      revision: 'r0042',
    },
  };
  const work = {
    ...ref,
    input,
    phase: 'RUNNING',
    workflow: 'deployConfiguration',
    deadline: start + 3600,
  };
  await db.seed(operationKey(ref), { ...work, request: input });
  await db.seed(workKey(ref), work);
  const lock = { ...lease, owner: ref.operationId, expiresAt: start + 180 };
  await db.seed(key('LOCK#ROLLOUT'), lock);
  await db.seed(key('INVENTORY'), {
    ...msk,
    phase: 'serving',
    digest: 'installed',
    mskDestinations: { main: 'primary', a: 'tenant-a' },
    clusterArn: 'cluster',
    buffer: { durability: 'msk', partitions: 1, retentionMs: 3600000 },
    policy: { drainTimeoutSeconds: 900 },
  });
  const until = start + (strategy === 'ssm' ? 2340 : 600);
  const pending = {
    operationId: ref.operationId,
    generation: lease.generation,
    grantGeneration: 4,
    grantsState: 'OPEN',
    strategy,
    phase: strategy === 'ssm' ? 'UPDATING' : 'REFRESHING',
    role: 'egress',
    overrideEnabled: true,
    targetTemplate: 'lt-00000000000000000',
    targetVersion: 2,
    granted: [],
    rollback,
    expectedRevision: 'r0041',
    revision: rollback ? 'r0041' : 'r0042',
    targetRevision: rollback ? 'r0041' : 'r0042',
    previousRoutes: before.allowed,
    approved: first.allowed,
    disabled: [],
    inventoryDigest: 'installed',
    validUntil: start + 3500,
    joining: { routeGeneration: first.routeGeneration, openedAt: start, expiresAt: until },
  };
  await db.seed(key('PENDING'), pending);
  const receipt = {
    base: { manifest: { revision: 'r0041' } },
    candidate: { revision: 'r0042' },
    policy: original,
    first: closing,
    generation: lease.generation,
    rollbackRevision: 'r0041',
    validUntil: start + 3500,
  };
  if (early) await db.seed(operation(ref, 'ORIGINAL'), receipt);
  await db.seed(key('ROUTES'), first);
  let at = start;
  const row = (role: string, signal: string, mode: 'waiting' | 'joined' | 'frozen') => {
    const live = mode === 'joined';
    const frozen = mode === 'frozen';
    return {
      group: 'example.' + role + '.' + signal,
      topic: 'example.' + signal,
      topicId: 'id-' + signal,
      deploymentId: msk.id,
      clusterArn: 'cluster',
      partition: 0,
      established: true,
      observedAt: at,
      establishedAt: start - 60,
      routeGeneration: frozen ? before.routeGeneration : first.routeGeneration,
      frozen,
      logStartOffset: '0',
      logEndOffset: '10',
      expectedNextOffset: role === 'main' ? '10' : '8',
      ...(live
        ? {
            memberId: 'node',
            ownerVerifiedAt: at,
            ownerInstanceId: id,
            ownerStartId: 'start',
            ownerEpoch: 5,
          }
        : {
            lastSealedEpoch: 4,
            hadOwner: true,
            ...(!frozen ? { joiningEpoch: 4, joiningOffset: '8' } : {}),
          }),
    };
  };
  async function sweep(
    age: number,
    mode: 'waiting' | 'joined' | 'frozen' = 'waiting',
    patch: object = {},
    refresh = true,
    lag = 2,
  ) {
    if (refresh)
      while (at + 60 <= start + age) {
        at += 60;
        await renew(db, lease, at);
      }
    at = start + age;
    for (const role of ['main', 'a'])
      for (const signal of ['metrics', 'logs', 'traces']) {
        const entry = row(role, signal, role === 'main' ? 'joined' : mode);
        await db.seed(
          key('GROUP#' + entry.group + '#0'),
          role === 'a' ? { ...entry, ...patch } : entry,
        );
      }
    return brokerSweep(
      msk,
      db,
      async (group) => ({ gaps: 0, lag: group.includes('.main.') ? 0 : lag }),
      () => at,
    );
  }
  return { db, lock, work, pending, first, final, sweep, receipt };
}

it.each(['instance-refresh', 'ssm'] as const)(
  'observes a stopped %s group during an approved rollback before ingress changes',
  async (strategy) => {
    const t = await joining(strategy, true, true);
    expect(t.receipt.first).toMatchObject({
      phase: 'CLOSING',
      allowed: ['main'],
      ingress: ['main', 'a'],
    });
    expect(t.first).toEqual({
      phase: 'OPEN',
      routeGeneration: 4,
      allowed: ['main', 'a'],
      ingress: ['main', 'a'],
    });
    expect(
      await t.sweep(
        0,
        'frozen',
        { frozen: false, establishedAt: start - 6 * 24 * 3600, logEndOffset: '8' },
        true,
        0,
      ),
    ).toMatchObject({ gaps: 0, atRisk: 3, offsetRunway: 86400 });
    expect(await t.sweep(300, 'waiting', { logEndOffset: '11' }, true, 3)).toMatchObject({
      gaps: 0,
      lag: 0,
      retainedLag: 9,
      atRisk: 3,
      offsetRunway: 86100,
    });
    expect(await t.sweep(320, 'waiting', { expectedNextOffset: '9', logEndOffset: '11' })).toEqual({
      groups: 6,
      gaps: 3,
    });
    expect(await t.sweep(370, 'joined', { logEndOffset: '11' }, true, 3)).toMatchObject({
      gaps: 0,
      lag: 9,
    });
    expect(await t.sweep(380, 'waiting', { logEndOffset: '11' }, true, 3)).toEqual({
      groups: 6,
      gaps: 3,
    });
  },
);

it.each([
  { hadOwner: false },
  { lastSealedEpoch: 0, joiningEpoch: 0 },
  { lastSealedEpoch: 5 },
  { ownerEpoch: 4 },
  { joiningOffset: '7' },
  { joiningOffset: undefined },
  { routeGeneration: 2 },
  { logStartOffset: '9' },
])('will not compensate an unsealed or changed prior assignment %j', async (patch) => {
  const t = await joining('instance-refresh', true, true);
  expect(await t.sweep(0, 'waiting', patch)).toEqual({ groups: 6, gaps: 3 });
});

it.each([
  { rollbackRevision: 'r0043' },
  { candidate: { revision: 'r0001' } },
  { generation: 6 },
  { validUntil: start },
  { first: { phase: 'OPEN', allowed: ['main'], ingress: ['main', 'a'], routeGeneration: 3 } },
  { first: { phase: 'CLOSING', allowed: ['main'], ingress: ['main', 'a'], routeGeneration: 2 } },
  {
    first: { phase: 'CLOSING', allowed: ['main', 'a'], ingress: ['main', 'a'], routeGeneration: 3 },
  },
])('rejects an unproved or unrelated closing transition %j', async (patch) => {
  const t = await joining('ssm', true, true);
  await t.db.seed(operation(ref, 'ORIGINAL'), { ...t.receipt, ...patch });
  expect(await t.sweep(0)).toEqual({ groups: 6, gaps: 3 });
});
it('never compensates an ordinary active reader or renews an expired rollback', async () => {
  const forward = await joining('instance-refresh', false, true);
  expect(await forward.sweep(0)).toEqual({ groups: 6, gaps: 3 });
  const rollback = await joining('instance-refresh', true, true);
  expect(await rollback.sweep(600)).toEqual({ groups: 6, gaps: 3 });
});
it('allows a final accounted commit since the last active closing sample but never advances the seal', async () => {
  const t = await joining('instance-refresh', true, true);
  const k = key('BROKER_LAG#example.a.logs');
  await t.db.seed(k, {
    clusterArn: 'cluster',
    topicId: 'id-logs',
    at: start - 60,
    enabled: false,
    routeGeneration: 3,
    empty: false,
    positions: [{ next: '7', end: '10', lag: 3, boundary: '10', boundaryAt: start - 60 }],
  });
  expect(await t.sweep(0)).toMatchObject({ gaps: 0, retainedLag: 6 });
  expect(
    await t.sweep(60, 'waiting', {
      expectedNextOffset: '9',
      joiningOffset: '9',
      logEndOffset: '11',
    }),
  ).toEqual({ groups: 6, gaps: 3 });
});

async function closingLag(rollback: boolean) {
  const t = await joining('instance-refresh', rollback);
  const k = key('BROKER_LAG#example.a.logs');
  await t.db.seed(k, {
    clusterArn: 'cluster',
    topicId: 'id-logs',
    at: start - 60,
    enabled: false,
    routeGeneration: 2,
    empty: false,
    positions: [{ next: '7', end: '10', lag: 3, boundary: '10', boundaryAt: start - 60 }],
  });
  const closure = {
    routeGeneration: 2,
    epoch: 4,
    offset: '8',
    at: start - 30,
    lagStamp: (await t.db.get(k)).stamp,
  };
  return { ...t, closure };
}

it.each([false, true])(
  'accepts only the exact final commit observed at freeze after cutover (rollback = %s)',
  async (rollback) => {
    for (const mode of ['frozen', 'waiting'] as const) {
      const { sweep, closure } = await closingLag(rollback);
      expect(await sweep(0, mode, { closure })).toMatchObject({ gaps: 0, retainedLag: 6 });
      expect(await sweep(60, 'waiting', { closure })).toMatchObject({ gaps: 0, retainedLag: 6 });
      expect(
        await sweep(120, 'waiting', {
          closure: { ...closure, offset: '9' },
          expectedNextOffset: '9',
          joiningOffset: '9',
          logEndOffset: '11',
        }),
      ).toEqual({ groups: 6, gaps: 3 });
    }
  },
);

it.each([
  { epoch: 5 },
  { epoch: 0 },
  { offset: '7' },
  { routeGeneration: 1 },
  { routeGeneration: 4 },
  { at: start - 80 },
  { at: start + 1 },
  { lagStamp: 'other' },
  { lagStamp: null },
])('rejects an unproven final commit with a mismatched closure %j', async (patch) => {
  const { sweep, closure } = await closingLag(false);
  for (const age of [0, 60]) {
    expect(
      (await sweep(age, 'waiting', { closure: { ...closure, ...patch } })).gaps,
    ).toBeGreaterThan(0);
  }
});

it.each([{ closure: undefined }, { hadOwner: false }, { joiningOffset: '7' }, { ownerEpoch: 2 }])(
  'retains the seal requirements during an accounted closing advance %j',
  async (patch) => {
    const { sweep, closure } = await closingLag(true);
    expect((await sweep(0, 'waiting', { closure, ...patch })).gaps).toBeGreaterThan(0);
  },
);

it.each(['instance-refresh', 'ssm'] as const)(
  'monitors a multi-minute %s join and rollback without waiving the first owner',
  async (strategy) => {
    for (const rollback of [false, true]) {
      const t = await joining(strategy, rollback);
      expect(await t.sweep(0, 'frozen')).toMatchObject({
        groups: 6,
        gaps: 0,
        lag: 0,
        retainedLag: 6,
      });
      for (const age of [60, 120, 180, 240, 300, 360]) {
        expect(await t.sweep(age)).toMatchObject({
          groups: 6,
          gaps: 0,
          lag: 0,
          retainedLag: 6,
          stalled: 0,
        });
      }
      expect(await t.sweep(420, 'joined')).toMatchObject({ groups: 6, gaps: 0, lag: 6 });
      expect(await t.sweep(430)).toEqual({ groups: 6, gaps: 3 });
      await t.db.seed(key('ROUTES'), t.final);
      expect(await t.sweep(440)).toEqual({ groups: 6, gaps: 3 });
    }
  },
);
it.each(['instance-refresh', 'ssm'] as const)(
  'never renews the %s deadline when the rollout lease advances',
  async (strategy) => {
    const t = await joining(strategy);
    const end = t.pending.joining.expiresAt - start;
    expect(await t.sweep(end - 1)).toMatchObject({ gaps: 0, retainedLag: 6 });
    expect(await t.sweep(end)).toEqual({ groups: 6, gaps: 3 });
  },
);
it('keeps retention alarms active while the sealed group is joining', async () => {
  const t = await joining();
  expect(
    await t.sweep(
      0,
      'waiting',
      { establishedAt: start - 6 * 24 * 3600, logEndOffset: '8' },
      true,
      0,
    ),
  ).toMatchObject({ gaps: 0, atRisk: 3, offsetRunway: 86400 });
  expect(await t.sweep(300, 'waiting', { logEndOffset: '11' }, true, 3)).toMatchObject({
    gaps: 0,
    retainedLag: 9,
    atRisk: 3,
    offsetRunway: 86100,
  });
  expect(await t.sweep(320, 'waiting', { logStartOffset: '9' })).toEqual({ groups: 6, gaps: 3 });
  expect(await t.sweep(340, 'waiting', { expectedNextOffset: '9', logEndOffset: '11' })).toEqual({
    groups: 6,
    gaps: 3,
  });
  expect(
    await t.sweep(360, 'waiting', { lastSealedEpoch: 5, logEndOffset: '11' }, true, 3),
  ).toEqual({ groups: 6, gaps: 3 });
});
it('requires a live matching grant whenever a new egress grant is outstanding', async () => {
  const t = await joining();
  const row = grantKey(msk.id, ref.operationId, id, 'egress');
  const grant = {
    operationId: ref.operationId,
    instanceId: id,
    role: 'egress',
    phase: 'APPROVED',
    revision: t.pending.revision,
    routeGeneration: t.first.routeGeneration,
    templateId: t.pending.targetTemplate,
    templateVersion: t.pending.targetVersion,
    grantGeneration: t.pending.grantGeneration,
    expiresAt: start + 80,
  };
  await t.db.seed(key('PENDING'), { ...t.pending, granted: [id] });
  expect(await t.sweep(0)).toEqual({ groups: 6, gaps: 3 });
  await t.db.seed(row, grant);
  expect(await t.sweep(60)).toMatchObject({ gaps: 0, retainedLag: 6 });
  await t.db.seed(row, { ...grant, grantGeneration: 3 });
  expect(await t.sweep(70)).toEqual({ groups: 6, gaps: 3 });
  await t.db.seed(row, grant);
  expect(await t.sweep(80)).toEqual({ groups: 6, gaps: 3 });
});
it.each([
  { grantsState: 'BLOCKED' },
  { phase: 'RECONCILING' },
  { operationId: 'other' },
  { generation: 8 },
  { role: 'ingress' },
  { approved: ['main'] },
  { previousRoutes: ['main', 'a'] },
  { inventoryDigest: 'changed' },
  { validUntil: start },
  { joining: undefined },
  { joining: { routeGeneration: 3, openedAt: start, expiresAt: start + 600 } },
  { joining: { routeGeneration: 4, openedAt: start, expiresAt: start + 601 } },
])('denies empty ownership with a stale or unbound rollout %j', async (patch) => {
  const t = await joining();
  await t.db.seed(key('PENDING'), { ...t.pending, ...patch });
  expect(await t.sweep(0)).toEqual({ groups: 6, gaps: 3 });
});
it('closes on expired lease, controller exit or ingress activation before the first worker joins', async () => {
  const t = await joining();
  expect(await t.sweep(181, 'waiting', {}, false)).toEqual({ groups: 6, gaps: 3 });
  await t.db.seed(key('LOCK#ROLLOUT'), { ...t.lock, expiresAt: start + 360 });
  await t.db.seed(workKey(ref), { ...t.work, phase: 'FAILED' });
  expect(await t.sweep(182)).toEqual({ groups: 6, gaps: 3 });
  await t.db.seed(workKey(ref), t.work);
  await t.db.seed(key('ROUTES'), t.final);
  expect(await t.sweep(183)).toEqual({ groups: 6, gaps: 3 });
  await t.db.seed(key('ROUTES'), t.first);
  await t.db.seed(key('BLOCK'), { reasonCode: 'HELD' });
  expect(await t.sweep(184)).toEqual({ groups: 6, gaps: 3 });
});
