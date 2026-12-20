import { afterEach, expect, it, vi } from 'vitest';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, TransactWriteCommand } from '@aws-sdk/lib-dynamodb';
import { closeGrant, DynamoStore } from '../../automation/store.js';
import { promiseCommands } from '../fixtures/commands.js';
import * as aws from '../../automation/aws.js';
import { readGroup } from '../../automation/broker.js';
import { reconcileGroup } from '../../automation/broker-reconcile.js';
import { deployment } from '../../automation/contracts.js';
import {
  dispatchRecord,
  eventKey,
  groupKey,
  ownerKey,
  reconcileOwnership,
  submitEvent,
  type GroupRow,
} from '../../automation/dispositions.js';
import type { KafkaSample } from '../../automation/kafka.js';
import { brokerMetrics, brokerSweep, checkAssignment } from '../../automation/monitor-broker.js';
import { MemoryStore } from './memory.js';

const s = {
  id: 'example',
  account: '111122223333',
  region: 'ap-southeast-2',
  partition: 'aws',
  mode: 'msk' as const,
};
const caller = { instanceId: 'i-11111111111111111', roleId: 'AROA1234567890ABCDEF' };
const clusterArn = 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/example/1234';
const group = 'example.a.logs',
  topic = 'example.logs',
  topicId = 'topic-1',
  memberId = 'member';
const common = { deploymentId: s.id, clusterArn, group, topic, topicId };
const start = {
  instanceId: caller.instanceId,
  bootId: 'boot',
  startId: 'start',
  unit: 'collector',
  state: 'RUNNING',
  routeGeneration: 1,
  invocationId: 'invocation',
  processStart: 'start-time',
  routes: ['a'],
};
const assign = (partition: number) => ({
  ...common,
  partition,
  bootId: start.bootId,
  startId: start.startId,
  memberId,
  routeGeneration: 1,
  operation: 'assign' as const,
  eventId: 'assign-' + partition,
  sequence: 1,
});

const key = (sk: string) => deployment(s.id, sk);
afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});

async function fixture(count = 1, initialize = true) {
  const db = new MemoryStore(),
    ctx = { s, db, caller, clusterArn };
  vi.stubEnv('CLUSTER_ARN', clusterArn);
  vi.stubEnv('EGRESS_ROLE_ID', caller.roleId);
  const clock = vi.spyOn(aws, 'clock').mockReturnValue(100);
  const sample = (observedAt: number): KafkaSample => ({
    ...common,
    state: 'Stable',
    members: [memberId],
    observedAt,
    partitions: Array.from({ length: count }, (_, partition) => ({
      partition,
      memberId,
      logStartOffset: '0',
      logEndOffset: '5',
      committedNextOffset: '3',
    })),
  });
  const observer = vi.spyOn(aws, 'invokeControl').mockResolvedValue(sample(100));
  await db.seed(key('INVENTORY'), {
    ...s,
    clusterArn,
    mskDestinations: { main: 'primary', a: 'tenant-a' },
    buffer: { durability: 'msk', partitions: count, retentionMs: 86400000 },
  });
  await db.seed(key('ROUTES'), { phase: 'OPEN', routeGeneration: 1, allowed: ['main', 'a'] });
  await db.seed(key('SLOT#' + caller.instanceId + '#collector'), start);
  await db.seed(key('START#' + caller.instanceId + '#start'), start);
  for (let i = 0; i < count; i++) {
    const e = assign(i);
    await db.seed(groupKey(e), {
      ...common,
      partition: i,
      established: true,
      createdBy: 'seed',
      lastSealedEpoch: 0,
      joiningEpoch: 0,
      expectedNextOffset: '3',
      routeGeneration: 1,
    });
    await submitEvent(ctx, e, 99);
  }
  const observe = (group: string, partition?: number) =>
    reconcileGroup(s, db, group, clock(), partition);
  const sweep = () => observe(group);
  const snapshot = async (partition = 0) => {
    const e = assign(partition);
    return Promise.all([db.get(groupKey(e)), db.get(ownerKey(e)), db.get(eventKey(e))]);
  };
  if (initialize) await sweep();
  clock.mockReturnValue(105);
  const pause = async () => {
    const arrived = Promise.withResolvers<void>(),
      answer = Promise.withResolvers<KafkaSample>();
    observer.mockImplementationOnce(async () => {
      arrived.resolve();
      return answer.promise;
    });
    const waiting = sweep();
    await arrived.promise;
    return { waiting, complete: answer.resolve };
  };
  return { db, ctx, sample, observer, observe, sweep, snapshot, pause };
}

it.each(['earlier', 'same-second', 'missing-offset', 'departed-member'] as const)(
  'discards a slower %s group response without closing a newer grant or rewriting its proof',
  async (fault) => {
    const t = await fixture();
    const stale = t.sample(fault === 'same-second' ? 103 : 101);
    stale.partitions[0]!.logEndOffset = '4';
    if (fault === 'missing-offset') stale.partitions[0]!.committedNextOffset = null;
    if (fault === 'departed-member') {
      stale.state = 'Empty';
      stale.members = [];
      delete stale.partitions[0]!.memberId;
    }
    const { waiting, complete } = await t.pause();
    t.observer.mockResolvedValue(t.sample(103));
    expect(await t.sweep()).toEqual({ lag: 2, gaps: 0 });
    const latest = await t.snapshot();
    complete(stale);
    expect(await waiting).toMatchObject({ superseded: 1, gaps: 0 });
    expect(await t.snapshot()).toEqual(latest);
    expect((await submitEvent(t.ctx, assign(0), 105)).status).toBe('granted');
  },
);

it('discards a reading older than the stored broker timestamp even with no intervening write', async () => {
  const t = await fixture();
  const latest = await t.snapshot();
  t.observer.mockResolvedValue(t.sample(99));
  expect(await t.sweep()).toMatchObject({ superseded: 1, gaps: 0 });
  expect(await t.snapshot()).toEqual(latest);
});

it('checks the exact group version in the transaction that would close the callback and assignment', async () => {
  const t = await fixture();
  const stale = t.sample(101);
  stale.partitions[0]!.committedNextOffset = null;
  t.observer.mockResolvedValueOnce(stale).mockResolvedValue(t.sample(103));
  const commit = t.db.write.bind(t.db);
  let latest: Awaited<ReturnType<typeof t.snapshot>> | undefined;
  vi.spyOn(t.db, 'write').mockImplementation(async (changes) => {
    if (
      !latest &&
      changes.some((x) => x.after && 'status' in x.after && x.after.status === 'closing')
    ) {
      await t.sweep();
      latest = await t.snapshot();
    }
    return commit(changes);
  });
  expect(await t.sweep()).toMatchObject({ superseded: 1, gaps: 0 });
  expect(latest).toBeDefined();
  expect(await t.snapshot()).toEqual(latest);
});

it('does not apply a pre-revocation broker answer to a new callback in the same second', async () => {
  const t = await fixture();
  const { waiting, complete } = await t.pause();
  const revoke = { ...assign(0), operation: 'revoke' as const, sequence: 2, eventId: 'revoked' };
  await submitEvent(t.ctx, revoke, 103);
  const pending = await t.snapshot();
  complete(t.sample(103));
  expect(await waiting).toMatchObject({ superseded: 1, gaps: 0 });
  expect(await t.snapshot()).toEqual(pending);
  expect((await submitEvent(t.ctx, revoke, 104)).status).toBe('pending');
  t.observer.mockResolvedValue(t.sample(104));
  await t.sweep();
  expect((await submitEvent(t.ctx, revoke, 105)).status).toBe('sealed');
});

it('never seals a revocation after another operation replaced its sampled partition', async () => {
  const t = await fixture();
  const revoke = { ...assign(0), operation: 'revoke' as const, sequence: 2, eventId: 'revoked' };
  await submitEvent(t.ctx, revoke, 101);
  t.observer.mockResolvedValue(t.sample(102));
  const commit = t.db.write.bind(t.db);
  let raced = false;
  vi.spyOn(t.db, 'write').mockImplementation(async (changes) => {
    if (changes.some((x) => x.after && 'status' in x.after && x.after.status === 'sealed')) {
      raced = true;
      const row = await t.db.get<GroupRow>(groupKey(revoke));
      await t.db.seed(row.key, { ...row.value, observedAt: 104 });
    }
    return commit(changes);
  });
  expect(await t.sweep()).toMatchObject({ superseded: 1, gaps: 0 });
  expect(raced).toBe(true);
  expect((await submitEvent(t.ctx, revoke, 105)).status).toBe('pending');
});

it('limits a wakeup to its commissioned partition, while requiring a complete broker sample', async () => {
  const t = await fixture(2, false),
    other = await t.snapshot(1);
  const event = { kind: 'assignment' as const, deploymentId: s.id, group, partition: 0 };
  expect(await checkAssignment(s, t.db, event, t.observe)).toEqual({ lag: 2, gaps: 0 });
  expect(await t.snapshot(1)).toEqual(other);
  expect((await submitEvent(t.ctx, assign(0), 105)).status).toBe('granted');
  expect((await t.db.get<GroupRow>(groupKey(assign(0)))).value?.joiningEpoch).toBeUndefined();
  expect((await t.db.get<GroupRow>(groupKey(assign(1)))).value?.joiningEpoch).toBe(0);
  const partial = t.sample(105);
  partial.partitions.pop();
  t.observer.mockResolvedValue(partial);
  await expect(checkAssignment(s, t.db, event, t.observe)).rejects.toThrow('BROKER_INVENTORY');
  expect(await t.snapshot(1)).toEqual(other);
});

it.each(['missing-assignment', 'unknown-member', 'empty-with-member'])(
  'refuses %s in another partition of an assignment wakeup',
  async (fault) => {
    const t = await fixture(2, false);
    const partial = t.sample(103);
    if (fault === 'missing-assignment') delete partial.partitions[1]!.memberId;
    else if (fault === 'empty-with-member') partial.state = 'Empty';
    else partial.partitions[1]!.memberId = 'unknown';
    const prior = await t.snapshot(0);
    t.observer.mockResolvedValue(partial);
    await expect(t.observe(group, 0)).rejects.toThrow('BROKER_INVENTORY');
    expect(await t.snapshot(0)).toEqual(prior);
  },
);

it('withholds aggregate lag and trend updates for any superseded group', async () => {
  const t = await fixture();
  const result = await brokerSweep(
    s,
    t.db,
    async () => ({ lag: 2, gaps: 0, superseded: 1 }),
    () => 105,
  );
  expect(result).toMatchObject({ groups: 1, gaps: 0, superseded: 1 });
  expect(result).not.toHaveProperty('lag');
  expect(brokerMetrics(result)).toEqual({});
  expect(brokerMetrics({ ...result, gaps: 1 })).toEqual({ BrokerObservationGaps: 1 });
  expect((await t.db.get(key('BROKER_LAG#' + group))).value).toBeUndefined();
});

it.each([-1, 0.5, 2])('rejects an impossible superseded count %d', async (superseded) => {
  const t = await fixture();
  const result = await brokerSweep(
    s,
    t.db,
    async () => ({ lag: 2, gaps: 0, superseded }),
    () => 105,
  );
  expect(result).toEqual({ groups: 1, gaps: 1 });
});

it('cannot grant a pending assignment after a superseding sweep updated its partition', async () => {
  const t = await fixture(1, false);
  const stale = t.sample(101);
  t.observer.mockImplementationOnce(async () => {
    const row = await t.db.get<GroupRow>(groupKey(assign(0)));
    await t.db.seed(row.key, { ...row.value, observedAt: 103, logEndOffset: '6' });
    return stale;
  });
  expect(await t.sweep()).toMatchObject({ superseded: 1, gaps: 0 });
  expect(await submitEvent(t.ctx, assign(0), 105)).toEqual({ status: 'pending', epoch: 0 });
  expect((await t.snapshot())[0].value).toMatchObject({ observedAt: 103, logEndOffset: '6' });
});

it.each([
  { name: 'expired commit', fault: { committedNextOffset: null } },
  { name: 'reset to earliest', fault: { committedNextOffset: '0' } },
  { name: 'reset to latest', fault: { committedNextOffset: '5' } },
  { name: 'truncated history', fault: { logStartOffset: '4' } },
])('keeps an older healthy sweep from undoing a current fence for $name', async ({ fault }) => {
  const t = await fixture(2);
  const { waiting, complete } = await t.pause();
  const unsafe = t.sample(104);
  Object.assign(unsafe.partitions[0]!, fault);
  t.observer.mockResolvedValue(unsafe);
  expect(await t.observe(group, 0)).toMatchObject({ gaps: 1 });
  const fenced = await t.snapshot();
  expect(fenced[0].value).toMatchObject({ expectedNextOffset: '3' });
  expect(fenced[0].value).not.toHaveProperty('ownerVerifiedAt');
  expect(fenced[1].value).toMatchObject({ status: 'closing', epoch: 1 });
  complete(t.sample(103));
  expect(await waiting).toEqual({ superseded: 1, lag: 2, gaps: 0 });
  expect(await t.snapshot()).toEqual(fenced);
  expect((await t.snapshot(1))[0].value).toMatchObject({ ownerVerifiedAt: 103 });
});

it('reports a distinct current gap even while the other partition is superseded', async () => {
  const t = await fixture(2);
  const { waiting, complete } = await t.pause();
  t.observer.mockResolvedValue(t.sample(104));
  expect(await t.observe(group, 0)).toEqual({ lag: 2, gaps: 0 });
  const newer = await t.snapshot();
  const delayed = t.sample(103);
  for (const p of delayed.partitions) p.committedNextOffset = null;
  complete(delayed);
  expect(await waiting).toEqual({ superseded: 1, lag: 0, gaps: 1 });
  expect(await t.snapshot()).toEqual(newer);
  expect((await t.snapshot(1))[1].value).toMatchObject({ status: 'closing', epoch: 1 });
});

it('cannot publish stale proof when another sweep grants the sampled pending owner first', async () => {
  const t = await fixture(1, false);
  const e = assign(0);
  const previous = await t.snapshot();
  t.observer.mockResolvedValue(t.sample(101));
  const read = t.db.get.bind(t.db);
  let ownerReads = 0;
  vi.spyOn(t.db, 'get').mockImplementation(async (lookup) => {
    const snapshot = await read(lookup);
    if (lookup.pk === ownerKey(e).pk && ++ownerReads === 2) {
      // The other controller has committed its grant but has yet to publish its GROUP row.
      await reconcileOwnership(
        t.ctx,
        e,
        {
          ...e,
          state: 'Stable',
          observedAt: 104,
          logStartOffset: '0',
          logEndOffset: '5',
          committedNextOffset: '3',
        },
        105,
      );
    }
    return snapshot;
  });
  expect(await t.sweep()).toMatchObject({ superseded: 1, gaps: 0 });
  expect((await t.snapshot())[0]).toEqual(previous[0]);
  expect(await submitEvent(t.ctx, e, 105)).toEqual({ status: 'granted', epoch: 1 });
});

// A broker can append and commit the next offset between ListOffsets and OffsetFetch.
// Rechecking the end after that commit must still use the original assignment.
function broker(firstEnd: bigint, lastEnd: bigint, commit: bigint, change?: string) {
  let descriptions = 0,
    metadataReads = 0;
  const calls: string[] = [];
  const admin = {
    async metadata() {
      const id = ++metadataReads > 1 && change === 'topic' ? 'new-topic' : topicId;
      return { topics: new Map([[topic, { id, partitionsCount: 1 }]]) };
    },
    async describeGroups() {
      const changed = ++descriptions > 1;
      const id = changed && change === 'member' ? 'another-member' : memberId;
      const partitions = changed && change === 'assignment' ? [] : [0];
      const assignments = new Map([[topic, { topic, partitions }]]);
      const members = new Map([[id, { id, assignments }]]);
      const state = changed && change === 'rebalance' ? 'PreparingRebalance' : 'Stable';
      return new Map([[group, { id: group, state, members }]]);
    },
    async listConsumerGroupOffsets() {
      if (firstEnd < commit) await Promise.resolve();
      calls.push('commit');
      const partitions = [{ partitionIndex: 0, committedOffset: commit }];
      return [{ groupId: group, topics: [{ name: topic, partitions }] }];
    },
    async listOffsets({ topics }: { topics: { partitions: { timestamp: bigint }[] }[] }) {
      const high = topics[0]!.partitions[0]!.timestamp === -1n;
      const offset = high ? (calls.includes('end') ? lastEnd : firstEnd) : 0n;
      if (high) calls.push('end');
      return [{ name: topic, partitions: [{ partitionIndex: 0, offset }] }];
    },
  };
  return {
    calls,
    read: (now = () => 105) => readGroup(admin as never, s.id, clusterArn, group, now),
  };
}

it.each([
  { first: 5n, last: 6n, order: ['end', 'commit', 'end'] },
  { first: 6n, last: 6n, order: ['commit', 'end'] },
])(
  'preserves a valid owner when the first end is $first and an accounted commit reaches 6',
  async ({ first, last, order }) => {
    const t = await fixture();
    const previous = (await t.snapshot())[1];
    await t.db.seed(previous.key, { ...(previous.value as object), next: '6' });
    const b = broker(first, last, 6n);
    t.observer.mockResolvedValueOnce(await b.read());
    expect(await t.sweep()).toEqual({ gaps: 0, lag: 0 });
    expect(b.calls).toEqual(order);
    const [row, owner] = await t.snapshot();
    expect(row.value).toMatchObject({ expectedNextOffset: '6', logEndOffset: '6', ownerEpoch: 1 });
    expect(owner.value).toMatchObject({ status: 'granted', epoch: 1 });
  },
);

it('fences a commit still beyond the end after one ordered recheck', async () => {
  const t = await fixture();
  const previous = (await t.snapshot())[1];
  await t.db.seed(previous.key, { ...(previous.value as object), next: '6' });
  const b = broker(5n, 5n, 6n);
  t.observer.mockResolvedValueOnce(await b.read());
  expect(await t.sweep()).toMatchObject({ gaps: 1 });
  expect(b.calls).toEqual(['end', 'commit', 'end']);
  const [row, owner, receipt] = await t.snapshot();
  expect(row.value).toMatchObject({ expectedNextOffset: '3' });
  expect(owner.value).toMatchObject({ status: 'closing', epoch: 1 });
  expect(receipt.value).toMatchObject({ response: { status: 'hold', epoch: 1 } });
});

it.each(['member', 'assignment', 'topic', 'rebalance'])(
  'withholds a sample when %s changes during the offset read',
  async (change) => {
    await expect(broker(5n, 6n, 6n, change).read()).rejects.toThrow('BROKER_UNSTABLE');
  },
);

it('keeps the original five second budget across an offset recheck', async () => {
  const now = vi.fn().mockReturnValueOnce(100).mockReturnValue(106);
  await expect(broker(5n, 6n, 6n).read(now)).rejects.toThrow('BROKER_UNSTABLE');
});

it.each(['before', 'after', 'publishing'])(
  'prevents stale access when a writer stops at the %s stage of grant confirmation',
  async (when) => {
    const t = await fixture(1, false);
    const write = t.db.write.bind(t.db);
    let stopped = false;
    const stop = async () => {
      stopped = true;
      const after = { ...start, state: 'STOPPING', stopRequestedAt: 105, stopExpiresAt: 195 };
      await write([
        { before: await t.db.get(key('SLOT#' + caller.instanceId + '#collector')), after },
        { before: await t.db.get(key('START#' + caller.instanceId + '#start')), after },
      ]);
    };
    vi.spyOn(t.db, 'write').mockImplementation(async (changes) => {
      const granting = changes.some(
        (c) => c.after && 'status' in c.after && c.after.status === 'granted',
      );
      const publishing = changes.some((c) => c.after && 'ownerVerifiedAt' in c.after);
      if (!stopped && ((when === 'before' && granting) || (when === 'publishing' && publishing)))
        await stop();
      await write(changes);
      if (!stopped && when === 'after' && granting) await stop();
    });
    t.observer.mockResolvedValueOnce(t.sample(105));
    expect(await t.sweep()).toMatchObject({ gaps: 1 });
    expect(stopped).toBe(true);
    const [row, owner, receipt] = await t.snapshot();
    expect(row.value).not.toHaveProperty('ownerVerifiedAt');
    if (when === 'before') {
      expect(owner.value).toMatchObject({ status: 'pending', epoch: 0 });
      expect(receipt.value).toMatchObject({ response: { status: 'pending', epoch: 0 } });
    } else {
      expect(owner.value).toMatchObject({ status: 'closing', epoch: 1 });
      expect(receipt.value).toMatchObject({ response: { status: 'hold', epoch: 1 } });
    }
    await expect(
      dispatchRecord(t.ctx, {
        ...assign(0),
        operation: 'claim',
        epoch: 1,
        offset: '3',
        attemptId: 'try',
      }),
    ).rejects.toThrow('OWNER_FENCED');
  },
);

it.each(['new observation', 'record claim', 'sustained traffic'] as const)(
  'closes only the exact stopped epoch despite a concurrent %s',
  async (race) => {
    const t = await fixture(1, false);
    const write = t.db.write.bind(t.db);
    const claim = {
      ...assign(0),
      operation: 'claim' as const,
      epoch: 1,
      offset: '3',
      attemptId: 'overlap',
    };
    let closures = 0;
    let granted = false,
      claimed = false;
    vi.spyOn(t.db, 'write').mockImplementation(async (changes) => {
      if (
        race === 'sustained traffic' &&
        changes.some((c) => c.after && 'status' in c.after && c.after.status === 'closing')
      ) {
        closures++;
        if (closures === 1) await dispatchRecord(t.ctx, claim);
        else if (closures === 2)
          await dispatchRecord(t.ctx, { ...claim, operation: 'settle', result: 'delivered' });
        else if (closures === 3)
          await dispatchRecord(t.ctx, { ...claim, offset: '4', attemptId: 'next-attempt' });
      }
      if (
        race === 'record claim' &&
        !claimed &&
        changes.some((c) => c.after && 'status' in c.after && c.after.status === 'closing')
      ) {
        claimed = true;
        expect(await dispatchRecord(t.ctx, claim)).toEqual({ status: 'send', epoch: 1 });
      }
      await write(changes);
      if (
        !granted &&
        changes.some((c) => c.after && 'status' in c.after && c.after.status === 'granted')
      ) {
        granted = true;
        if (race === 'new observation') expect(await t.sweep()).toEqual({ gaps: 0, lag: 2 });
        const stopped = { ...start, state: 'STOPPING', stopRequestedAt: 105, stopExpiresAt: 195 };
        await write([
          {
            before: await t.db.get(key('SLOT#' + caller.instanceId + '#collector')),
            after: stopped,
          },
          { before: await t.db.get(key('START#' + caller.instanceId + '#start')), after: stopped },
        ]);
      }
    });
    t.observer.mockResolvedValue(t.sample(105));
    await t.sweep();
    expect(granted).toBe(true);
    const [, owner, receipt] = await t.snapshot();
    expect(owner.value).toMatchObject({ status: 'closing', epoch: 1 });
    expect(receipt.value).toMatchObject({ response: { status: 'hold', epoch: 1 } });
    if (race === 'sustained traffic') {
      expect(closures).toBe(1);
      expect(owner.value).toMatchObject({ open: '3', next: '3' });
    }
    if (race === 'record claim') {
      expect(claimed).toBe(true);
      expect(owner.value).toMatchObject({ open: '3' });
    }
    await expect(dispatchRecord(t.ctx, claim)).rejects.toThrow('OWNER_FENCED');
  },
);

it('closes only an exact assignment in the AWS transaction while leaving offsets and attempts untouched', async () => {
  const client = DynamoDBDocumentClient.from(new DynamoDBClient({ region: s.region }));
  const send = promiseCommands(client).mockResolvedValue({});
  const db = new DynamoStore(client, 'dispositions', 'offset', () => ({}), 'control');
  const event = assign(0);
  const owner = {
    key: ownerKey(event),
    stamp: 'prior',
    value: { event, caller, epoch: 1, status: 'granted', next: '3', open: '3' },
  };
  await db.write([closeGrant(owner, 109)]);
  const request = send.mock.calls[0]![0];
  expect(request).toBeInstanceOf(TransactWriteCommand);
  const operations = (request as TransactWriteCommand).input.TransactItems!;
  expect(operations).toHaveLength(1);
  const update = operations[0]!.Update!;
  expect(update).toMatchObject({
    TableName: 'dispositions',
    Key: { pk: owner.key.pk, offset: -1 },
    ExpressionAttributeValues: {
      ':event': event,
      ':caller': caller,
      ':epoch': 1,
      ':granted': 'granted',
      ':closing': 'closing',
      ':now': 109,
    },
  });
  for (const field of ['event', 'caller', 'epoch', 'status'])
    expect(update.ConditionExpression).toContain('#' + field + ' = :');
  expect(update.UpdateExpression).toBe('SET #status = :closing, #time = :now, #stamp = :stamp');
  expect(update.ExpressionAttributeValues![':stamp']).not.toBe(owner.stamp);
  expect(() => closeGrant({ ...owner, key: eventKey(event) }, 109)).toThrow(
    'INVALID_GRANT_CLOSURE',
  );
  expect(() => closeGrant({ ...owner, key: { ...owner.key, sk: 3 } }, 109)).toThrow(
    'INVALID_GRANT_CLOSURE',
  );
  client.destroy();
});

it('holds the new grant when its confirmation cannot read the start', async () => {
  const t = await fixture(1, false);
  const write = t.db.write.bind(t.db),
    get = t.db.get.bind(t.db);
  let granted = false;
  vi.spyOn(t.db, 'write').mockImplementation(async (changes) => {
    await write(changes);
    if (changes.some((c) => c.after && 'status' in c.after && c.after.status === 'granted'))
      granted = true;
  });
  vi.spyOn(t.db, 'get').mockImplementation(async (lookup) => {
    if (granted && String(lookup.sk).startsWith('START#')) throw new Error('control unavailable');
    return get(lookup);
  });
  t.observer.mockResolvedValueOnce(t.sample(105));
  await expect(t.sweep()).rejects.toThrow('control unavailable');
  const [, owner, receipt] = await t.snapshot();
  expect(owner.value).toMatchObject({ status: 'closing', epoch: 1 });
  expect(receipt.value).toMatchObject({ response: { status: 'hold', epoch: 1 } });
});

it('does not close a replacement event when a writer loses its grant during confirmation', async () => {
  const t = await fixture(1, false);
  const write = t.db.write.bind(t.db);
  let replaced = false;
  const successor = { ...assign(0), sequence: 3, eventId: 'new-event' };
  const revoke = { ...assign(0), operation: 'revoke' as const, sequence: 2, eventId: 'revoke' };
  vi.spyOn(t.db, 'write').mockImplementation(async (changes) => {
    await write(changes);
    if (
      !replaced &&
      changes.some((c) => c.after && 'status' in c.after && c.after.status === 'granted')
    ) {
      replaced = true;
      await submitEvent(t.ctx, revoke, 105);
      await reconcileOwnership(t.ctx, revoke, undefined, 105);
      await submitEvent(t.ctx, successor, 105);
      await reconcileOwnership(
        t.ctx,
        successor,
        {
          ...successor,
          state: 'Stable',
          observedAt: 105,
          logStartOffset: '0',
          logEndOffset: '5',
          committedNextOffset: '3',
        },
        105,
      );
    }
  });
  t.observer.mockResolvedValueOnce(t.sample(105));
  expect(await t.sweep()).toMatchObject({ superseded: 1, gaps: 0 });
  expect(replaced).toBe(true);
  expect((await t.snapshot())[1].value).toMatchObject({
    status: 'granted',
    epoch: 2,
    event: successor,
  });
  expect(await submitEvent(t.ctx, successor, 105)).toEqual({ status: 'granted', epoch: 2 });
});
