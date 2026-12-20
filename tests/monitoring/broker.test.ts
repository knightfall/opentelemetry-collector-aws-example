import { expect, it } from 'vitest';
import { brokerSweep, checkAssignment } from '../../automation/monitor-broker.js';
import { parseTrigger } from '../../automation/reconciler.js';
import { id, key, msk, s, services } from './fixtures.js';

const group = 'example.main.logs';
const row = {
  group,
  partition: 0,
  deploymentId: s.id,
  established: true,
  memberId: 'node',
  ownerInstanceId: id,
  ownerEpoch: 1,
  ownerStartId: 'start',
  ownerVerifiedAt: 999,
  observedAt: 999,
  topicId: 'id-logs',
  logStartOffset: '0',
  expectedNextOffset: '8',
  logEndOffset: '10',
  routeGeneration: 1,
  clusterArn: 'test-cluster',
  topic: 'example.logs',
};
const assignment = { kind: 'assignment' as const, deploymentId: s.id, group, partition: 0 };
async function fixture(disabled?: 'a' | 'b') {
  const { db } = services();
  await db.seed(key('INVENTORY'), {
    ...msk,
    phase: 'serving',
    mskDestinations: { main: 'primary', ...(disabled ? { [disabled]: 'tenant-' + disabled } : {}) },
    clusterArn: row.clusterArn,
    buffer: { durability: 'msk', partitions: 1, retentionMs: 3600000 },
  });
  await db.seed(key('ROUTES'), { phase: 'OPEN', allowed: ['main'], routeGeneration: 1 });
  for (const signal of ['logs', 'traces', 'metrics']) {
    const name = 'example.main.' + signal;
    await db.seed(key('GROUP#' + name + '#0'), {
      ...row,
      group: name,
      topic: 'example.' + signal,
      topicId: 'id-' + signal,
    });
    if (disabled) {
      const frozen = 'example.' + disabled + '.' + signal;
      await db.seed(key('GROUP#' + frozen + '#0'), {
        ...row,
        group: frozen,
        topic: 'example.' + signal,
        topicId: 'id-' + signal,
        frozen: true,
        memberId: undefined,
        ownerInstanceId: undefined,
        ownerVerifiedAt: undefined,
        lastSealedEpoch: 0,
      });
    }
  }
  return db;
}
it('limits assignment notifications to a commissioned group and partition', async () => {
  const db = await fixture();
  const seen: string[] = [];
  const observe = async (name: string) => {
    seen.push(name);
    return { gaps: 0, lag: 6 };
  };
  expect(parseTrigger(msk, assignment, 1000)).toEqual(assignment);
  expect(() => parseTrigger(s, assignment, 1000)).toThrow();
  expect(() => parseTrigger(msk, { ...assignment, group: 'other.main.logs' }, 1000)).toThrow();
  await checkAssignment(msk, db, assignment, observe);
  await expect(
    checkAssignment(msk, db, { ...assignment, partition: 1 }, observe),
  ).rejects.toThrow();
  expect(seen).toEqual([group]);
});
it('sweeps all cohorts including frozen groups, excluding missing observations from lag', async () => {
  const db = await fixture('b');
  const frozen = 'example.b.logs';
  await db.seed(key('GROUP#' + frozen + '#0'), {
    ...row,
    group: frozen,
    frozen: true,
    memberId: undefined,
    ownerInstanceId: undefined,
    ownerVerifiedAt: undefined,
    lastSealedEpoch: 1,
  });
  const seen: string[] = [];
  const summary = await brokerSweep(
    msk,
    db,
    async (name) => {
      seen.push(name);
      if (name === group) throw new Error('unavailable');
      return { gaps: 0, lag: 2 };
    },
    () => 1000,
  );
  expect(seen.sort()).toEqual([
    frozen,
    'example.b.metrics',
    'example.b.traces',
    'example.main.logs',
    'example.main.metrics',
    'example.main.traces',
  ]);
  expect(summary).toEqual({ groups: 6, gaps: 1 });
  expect(
    await brokerSweep(
      msk,
      db,
      async () => ({ gaps: 0, lag: 2 }),
      () => 1000,
    ),
  ).toMatchObject({ groups: 6, gaps: 0, lag: 6, retainedLag: 6, worst: 2, stalled: 0 });
});

it('treats every missing frozen group as a gap and rejects a retained row outside the provisioned roles', async () => {
  const db = await fixture();
  const installed = (await db.get<object>(key('INVENTORY'))).value!;
  await db.seed(key('INVENTORY'), {
    ...installed,
    mskDestinations: { main: 'primary', a: 'tenant-a' },
  });
  const seen: string[] = [];
  const observe = async (name: string) => {
    seen.push(name);
    return { gaps: 0, lag: 2 };
  };
  expect(await brokerSweep(msk, db, observe, () => 1000)).toEqual({ groups: 6, gaps: 3 });
  expect(seen.sort()).toEqual(['example.main.logs', 'example.main.metrics', 'example.main.traces']);
  const group = 'example.b.logs';
  await db.seed(key('GROUP#' + group + '#0'), { ...row, group });
  await expect(brokerSweep(msk, db, observe, () => 1000)).rejects.toThrow('UNKNOWN_GROUP');
  await expect(checkAssignment(msk, db, { ...assignment, group }, observe)).rejects.toThrow();
  expect(seen).toHaveLength(3);
});
it.each([
  { observedAt: 980 },
  { logStartOffset: '9' },
  { logEndOffset: '7' },
  { logEndOffset: '11' },
  { ownerVerifiedAt: 980 },
  { ownerInstanceId: undefined },
  { frozen: true },
  { established: false },
])('fails closed on missing ownership, omitted inventory, or stale evidence %j', async (patch) => {
  const db = await fixture();
  await db.seed(key('GROUP#' + group + '#0'), { ...row, ...patch });
  const report = await brokerSweep(
    msk,
    db,
    async () => ({ gaps: 0, lag: 2 }),
    () => 1000,
  );
  expect(report).toEqual({ groups: 3, gaps: 1 });
});

it('refuses active membership or movement after a verified disable', async () => {
  const db = await fixture('a');
  const name = 'example.a.logs';
  const run = () =>
    brokerSweep(
      msk,
      db,
      async () => ({ lag: 2, gaps: 0 }),
      () => 1000,
    );
  for (const frozen of [false, true]) {
    await db.seed(key('GROUP#' + name + '#0'), { ...row, group: name, frozen });
    expect(await run()).toEqual({ groups: 6, gaps: 1 });
  }
});

it('reports one stalled partition despite a decreasing aggregate and tracks retention independently', async () => {
  const db = await fixture();
  const names = ['logs', 'metrics', 'traces'];
  async function read(at: number, progress: number) {
    const observe = async (name: string) => {
      const signal = name.split('.')[2]!;
      const committed = signal === 'logs' ? 8 : 8 + progress;
      const end = at === 1000 ? 8 : 25;
      await db.seed(key('GROUP#' + name + '#0'), {
        ...row,
        group: name,
        topic: 'example.' + signal,
        topicId: 'id-' + signal,
        ownerVerifiedAt: at,
        observedAt: at,
        logEndOffset: String(end),
        expectedNextOffset: String(committed),
      });
      return { lag: end - committed, gaps: 0 };
    };
    return brokerSweep(msk, db, observe, () => at);
  }
  for (const signal of names) {
    const name = 'example.main.' + signal;
    await db.seed(key('GROUP#' + name + '#0'), {
      ...row,
      group: name,
      topic: 'example.' + signal,
      topicId: 'id-' + signal,
      logEndOffset: '8',
    });
  }
  expect(await read(1000, 0)).toMatchObject({ lag: 0, stalled: 0, atRisk: 0 });
  expect(await read(1060, 1)).toMatchObject({ lag: 49, stalled: 0, atRisk: 0 });
  expect(await read(1240, 6)).toMatchObject({ lag: 39, lagChange: -10, stalled: 1, worst: 17 });
  expect(await read(3750, 17)).toMatchObject({ lag: 17, stalled: 1, atRisk: 1, dataRunway: 850 });
  expect((await db.get(key('BROKER_LAG#example.main.metrics'))).value).toMatchObject({
    positions: [{ next: '25', lag: 0, advancedAt: 3750 }],
  });
});

it('does not report current lag after a policy race, or unobserved zero lag on an empty deployment', async () => {
  const db = await fixture();
  const result = await brokerSweep(
    msk,
    db,
    async (name) => {
      if (name === group)
        await db.seed(key('ROUTES'), { phase: 'OPEN', allowed: ['main'], routeGeneration: 2 });
      return { lag: 2, gaps: 0 };
    },
    () => 1000,
  );
  expect(result.gaps).toBeGreaterThan(0);
  expect(result.lag).toBeUndefined();
  const empty = services().db;
  await empty.seed(key('INVENTORY'), {
    ...msk,
    phase: 'empty',
    mskDestinations: { main: 'primary' },
    buffer: { durability: 'msk', partitions: 1, retentionMs: 3600000 },
  });
  expect(
    await brokerSweep(
      msk,
      empty,
      async () => {
        throw new Error('unexpected');
      },
      () => 1000,
    ),
  ).toEqual({ groups: 0, gaps: 0 });
});

it('keeps disabled offsets independent of record progress and signals the final quarter of their horizon', async () => {
  const db = await fixture('a');
  const group = 'example.a.traces';
  const at = 1000 + 6 * 24 * 3600;
  for (const name of ['example.a.logs', 'example.a.metrics']) {
    const k = key('GROUP#' + name + '#0');
    await db.seed(k, {
      ...(await db.get<object>(k)).value!,
      observedAt: at,
      establishedAt: at - 1,
      expectedNextOffset: '10',
    });
  }
  for (const name of ['example.main.traces', 'example.main.metrics', 'example.main.logs']) {
    const signal = name.split('.')[2]!;
    await db.seed(key('GROUP#' + name + '#0'), {
      ...row,
      group: name,
      topic: 'example.' + signal,
      topicId: 'id-' + signal,
      ownerVerifiedAt: at,
      observedAt: at,
      expectedNextOffset: '10',
    });
  }
  await db.seed(key('GROUP#' + group + '#0'), {
    ...row,
    group,
    topic: 'example.traces',
    topicId: 'id-traces',
    frozen: true,
    memberId: undefined,
    ownerInstanceId: undefined,
    ownerVerifiedAt: undefined,
    lastSealedEpoch: 0,
    createdBy: 'seed',
    establishedAt: 1000,
    observedAt: at,
    expectedNextOffset: '10',
  });
  const summary = await brokerSweep(
    msk,
    db,
    async () => ({ lag: 0, gaps: 0 }),
    () => at,
  );
  expect(summary).toMatchObject({
    lag: 0,
    retainedLag: 0,
    stalled: 0,
    atRisk: 1,
    offsetRunway: 86400,
  });
});
