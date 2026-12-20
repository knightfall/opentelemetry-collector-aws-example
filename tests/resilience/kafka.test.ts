import { writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { setTimeout as wait } from 'node:timers/promises';
import type { IHeaders, Producer } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { deployment } from '../../automation/contracts.js';
import {
  dispatchRecord,
  groupKey,
  ownerKey,
  pendingOwnership,
  reconcileOwnership,
  submitEvent,
  type Assignment,
  type GroupRow,
} from '../../automation/dispositions.js';
import { validateOffsets, type KafkaSample } from '../../automation/kafka.js';
import { asYaml, parseGraph } from '../../collector/render/graph.js';
import { renderMskEgress } from '../../collector/render/kafka-consumer.js';
import {
  PartitionDelivery,
  type DeliveryHooks,
  type RawRecord,
} from '../../collector/render/partition-delivery.js';
import { MemoryStore } from '../automation/memory.js';
import { BrokerGroups, syntheticBrokers } from '../fixtures/groups.js';
import { LocalKafka } from '../fixtures/kafka.js';
import { api } from '../fixtures/kafka-faults.js';
import { eventually, freePort, LocalRun } from '../fixtures/local.js';
import { forward, readIds, RecordingPair, type SinkReceipt } from '../fixtures/recorders.js';
import { serve, settingsFor } from '../fixtures/services.js';
import { requestData } from '../fixtures/traffic.js';

const flags = { 'otelcol.route.a': '1', 'otelcol.route.b': '0' };
const excluded = { ...flags, 'otelcol.route.a': '0' };
const headers = (input: IHeaders) =>
  Object.entries(input).flatMap(([key, values]) =>
    [values].flat().map((value) => ({ key, value: Buffer.from(value ?? '') })),
  );
let next = 0;
const id = () => (++next).toString(16).padStart(32, '0');
const payload = (probe: string) => requestData(probe, 'logs', 'http-protobuf', Date.now());
const commits = (s: KafkaSample) => s.partitions.map((p) => p.committedNextOffset);
const bounds = (s: KafkaSample): GroupRow[] =>
  s.partitions.map((p) => {
    if (p.committedNextOffset === null) throw new Error('No recorded boundary');
    return {
      deploymentId: s.deploymentId,
      clusterArn: s.clusterArn,
      topic: s.topic,
      topicId: s.topicId,
      group: s.group,
      partition: p.partition,
      established: true,
      expectedNextOffset: p.committedNextOffset,
      routeGeneration: 1,
      observedAt: s.observedAt,
      logStartOffset: p.logStartOffset,
      logEndOffset: p.logEndOffset,
    };
  });

// The stock receiver has no hooks. In these tests the harness supplies the callbacks
// explicitly to the actual record guard and disposition controller, backed by MemoryStore.
async function ledger(sample: KafkaSample) {
  const db = new MemoryStore();
  const { deploymentId, clusterArn, topicId, topic, group } = sample;
  const key = (sk: string) => deployment(deploymentId, sk);
  const s = {
    id: deploymentId,
    account: '111122223333',
    region: 'ap-southeast-2',
    partition: 'aws',
    mode: 'msk' as const,
  };
  const initial = bounds(sample);
  await db.seed(key('ROUTES'), { phase: 'OPEN', routeGeneration: 1, allowed: ['main', 'a'] });
  for (const row of initial) await db.seed(groupKey(row), row);
  async function join(current: KafkaSample, worker: number) {
    const caller = {
      instanceId: 'i-' + String(worker).padStart(17, '0'),
      roleId: 'AROA1234567890ABCDEF',
    };
    const ctx = { db, s, caller, clusterArn };
    const start = {
      instanceId: caller.instanceId,
      unit: 'collector',
      state: 'RUNNING',
      bootId: 'boot-' + worker,
      startId: 'start-' + worker,
      routeGeneration: 1,
      invocationId: 'invocation',
      processStart: 'start-time',
      routes: ['a'],
    };
    await db.seed(key('SLOT#' + caller.instanceId + '#collector'), start);
    await db.seed(key('START#' + caller.instanceId + '#' + start.startId), start);
    const verified = validateOffsets(current, initial, current.observedAt);
    return (
      partition: number,
      deliver: DeliveryHooks['deliver'],
      interruption?: 'claim' | 'settle',
    ) => {
      const p = current.partitions[partition]!;
      if (!p.memberId || p.committedNextOffset === null) throw new Error('No assignment proof');
      const assignment: Assignment = {
        deploymentId,
        clusterArn,
        topic,
        topicId,
        group,
        partition,
        memberId: p.memberId,
        bootId: start.bootId,
        startId: start.startId,
        routeGeneration: 1,
        eventId: 'assign-' + worker + '-' + partition,
        sequence: 1,
        operation: 'assign',
      };
      const proof = {
        ...assignment,
        ...p,
        memberId: p.memberId,
        committedNextOffset: p.committedNextOffset,
        state: current.state,
        observedAt: current.observedAt,
      };
      const marks: string[] = [];
      const journal: Assignment[] = [];
      const guard = new PartitionDelivery({
        pause() {},
        resume() {},
        journal: (event) => journal.push(event),
        decode: (_signal, data) => readIds(data).map(() => 1),
        mark: (offset) => marks.push(offset),
        deliver,
        async submit(e) {
          if (e.operation === 'assign' || e.operation === 'revoke') {
            const receipt = await submitEvent(ctx, e, current.observedAt);
            return receipt.status === 'pending'
              ? reconcileOwnership(ctx, e, proof, current.observedAt)
              : receipt;
          }
          if (interruption === 'settle' && e.operation === 'settle')
            throw new Error('Ledger unavailable');
          const response = await dispatchRecord(ctx, e);
          if (interruption === 'claim' && e.operation === 'claim')
            throw new Error('Lost claim response');
          return response;
        },
      });
      const position = verified[partition]!.expectedNextOffset;
      const revoke = async () => {
        guard.callback({
          ...assignment,
          operation: 'revoke',
          sequence: 2,
          eventId: 'revoke-' + worker + '-' + partition,
        });
        return guard.reconcile(position);
      };
      guard.callback(assignment);
      return { assignment, guard, marks, journal, revoke, grant: () => guard.reconcile(position) };
    };
  }
  return { db, join };
}

const synthetic = (memberId: string): KafkaSample => ({
  deploymentId: 'example',
  clusterArn: 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/example/test',
  topic: 'example.logs',
  topicId: 'topic-1',
  group: 'example.a.logs',
  observedAt: 100,
  state: 'Stable',
  members: [memberId],
  partitions: [
    { partition: 0, memberId, committedNextOffset: '0', logStartOffset: '0', logEndOffset: '100' },
  ],
});
const record = (offset: number): RawRecord => ({
  topic: 'example.logs',
  topicId: 'topic-1',
  partition: 0,
  offset: String(offset),
  value: payload(id()),
  headers: headers(flags),
});

// Stock retry storms can produce over 100,000 requests for one probe on loopback.
// Keep successes and rejections separate. Compact only repeated attempts per second.
function attemptWindows(receipts: readonly SinkReceipt[]) {
  const windows = new Map<string, SinkReceipt & { requests: number; last: number }>();
  for (const receipt of receipts) {
    const { signal, id, time } = receipt;
    const key = [signal, id, Math.floor(time / 1000)].join('/');
    const entry = windows.get(key);
    if (!entry) windows.set(key, { ...receipt, requests: 1, last: time });
    else {
      entry.requests++;
      entry.time = Math.min(entry.time, time);
      entry.last = Math.max(entry.last, time);
    }
  }
  return [...windows.values()];
}

describe('disposition controller with synthetic assignments', () => {
  it('keeps the exact attempt count and millisecond boundaries for each probe in a compressed timeline', () => {
    const a: SinkReceipt = { signal: 'logs', id: id(), time: 1998, count: 1 };
    const b: SinkReceipt = { ...a, id: id() };
    expect(attemptWindows([a, b, { ...a, time: 1999 }, { ...a, time: 2000 }])).toEqual([
      { ...a, last: 1999, requests: 2 },
      { ...b, last: 1998, requests: 1 },
      { ...a, time: 2000, last: 2000, requests: 1 },
    ]);
  });
  it.each(['claim', 'settle'] as const)(
    'holds the exact offset across a lost %s and a new assignment',
    async (interruption) => {
      const first = synthetic('first');
      const { db, join } = await ledger(first);
      const deliver = vi.fn(async () => 'delivered' as const);
      const consumer = (await join(first, 1))(0, deliver, interruption);
      expect(await consumer.grant()).toBe('granted');
      const message = record(0);
      await expect(consumer.guard.process(message)).rejects.toThrow(/blocked/);
      await expect(consumer.revoke()).rejects.toThrow(/blocked/);
      const peer = (await join(synthetic('peer'), 2))(0, deliver);
      await expect(peer.grant()).rejects.toThrow(/blocked/);
      await expect(peer.guard.process(message)).rejects.toThrow(/blocked/);
      expect(await pendingOwnership(db, consumer.assignment)).toMatchObject({
        open: '0',
        next: '0',
        epoch: 1,
      });
      expect([...consumer.marks, ...peer.marks]).toEqual([]);
      expect(deliver).toHaveBeenCalledTimes(interruption === 'claim' ? 0 : 1);
    },
  );

  it('re-marks a settled record after pre-commit reassignment without sending twice', async () => {
    const first = synthetic('first');
    const { db, join } = await ledger(first);
    const deliver = vi.fn(async () => 'delivered' as const);
    const consumer = (await join(first, 1))(0, deliver);
    await consumer.grant();
    const message = record(0);
    await consumer.guard.process(message);
    expect(consumer.marks).toEqual(['0']);
    expect(await consumer.revoke()).toBe('paused');
    const next = (await join(synthetic('peer'), 2))(0, deliver);
    expect(await next.grant()).toBe('granted');
    await next.guard.process(message);
    expect(next.marks).toEqual(['0']);
    expect(deliver).toHaveBeenCalledOnce();
    expect(await pendingOwnership(db, next.assignment)).toMatchObject({ next: '1', epoch: 2 });
  });

  it('accounts for every ledger read and transaction in a concentrated 75-record cohort', async () => {
    const current = synthetic('member');
    const { db, join } = await ledger(current);
    const consumer = (await join(current, 1))(0, async () => 'delivered');
    await consumer.grant();
    const write = vi.spyOn(db, 'write');
    db.reads = [];
    for (let i = 0; i < 75; i++) expect(await consumer.guard.process(record(i))).toBe('marked');
    expect(consumer.marks).toHaveLength(75);
    const changes = write.mock.calls.flatMap(([changes]) => changes);
    expect(write).toHaveBeenCalledTimes(150);
    expect(changes).toHaveLength(375);
    expect(db.reads).toHaveLength(375);
    for (const { pk } of [...db.reads, ...changes.map((x) => x.before.key)])
      expect(pk.startsWith('DISPOSITION#')).toBe(true);
    const hot = ownerKey(consumer.assignment).pk;
    expect(db.reads.filter((r) => r.pk === hot)).toHaveLength(300);
    expect(changes.filter((r) => r.before.key.pk === hot)).toHaveLength(300);
  });
});

// Keep the rendered A/logs pipeline intact and omit the unrelated routes. The second
// crash probe alone widens the periodic commit interval to bound the kill window.
function consumerGraph(deploymentId: string, slowCommit: boolean) {
  const { settings } = settingsFor('msk', '10');
  const graph = parseGraph(renderMskEgress({ ...settings, deploymentId }, syntheticBrokers));
  const active = graph.service.pipelines['logs/a']!;
  for (const kind of ['receivers', 'processors', 'exporters'] as const) {
    graph[kind] = Object.fromEntries(active[kind].map((name) => [name, graph[kind][name]!]));
  }
  graph.service.pipelines = { 'logs/a': active };
  const receiver = graph.receivers['kafka/a_logs']!;
  expect(receiver).toMatchObject({
    partition_processing: { independent: true, max_in_flight: { records: 1 } },
    autocommit: { enable: true, interval: '1s' },
    message_marking: { after: true, on_error: false, on_permanent_error: false },
  });
  if (slowCommit) receiver.autocommit = { enable: true, interval: '10m' };
  return asYaml(graph);
}

describe('three local TLS brokers with an independent controller and observer', () => {
  let run: LocalRun, kafka: LocalKafka, producer: Producer, pair: RecordingPair;
  const timeline: { time: number; event: string; data: object }[] = [];
  function trace(event: string, data: object, time = Date.now()) {
    timeline.push({ time, event, data });
  }
  function observed(sample: KafkaSample) {
    trace('observation', {
      ...sample,
      listenerReplies: {
        fetch: kafka.faults.replies(api.fetch),
        offsets: kafka.faults.replies(api.offsets),
        commit: kafka.faults.replies(api.commit),
        join: kafka.faults.replies(api.join),
      },
    });
    return sample;
  }
  beforeAll(async () => {
    run = new LocalRun();
    kafka = await LocalKafka.start(run, true);
    producer = kafka.client('producer').producer({ allowAutoTopicCreation: false });
    await producer.connect();
    run.defer(() => producer.disconnect());
    pair = await RecordingPair.start(run);
    await pair.activate('10');
  }, 120000);
  afterAll(async () => {
    try {
      if (!pair) return;
      for (const window of attemptWindows(pair.a.attempts)) trace('attempts', window, window.time);
      for (const event of ['accepted', 'rejected'] as const)
        for (const receipt of pair.a[event]) trace(event, receipt, receipt.time);
      const report = JSON.stringify(
        timeline.sort((a, b) => a.time - b.time),
        null,
        2,
      );
      run.assertNoLeaks(report);
      writeFileSync(join(dirname(run.dir), 'kafka-resilience.json'), report + '\n', {
        mode: 0o600,
      });
    } finally {
      await run?.[Symbol.asyncDispose]();
    }
  }, 60000);

  async function cohort(deployment: string, count = 2) {
    await kafka.createTopics(count, deployment);
    const groups = new BrokerGroups(kafka, deployment);
    await groups.seed(['a']);
    const initial = observed(await groups.read('a', 'logs'));
    expect(initial.state).toBe('Empty');
    expect(commits(initial)).toEqual(Array(count).fill('0'));
    const { topic, group } = initial;
    const read = async () => observed(await groups.read('a', 'logs'));
    const until = async (condition: (s: KafkaSample) => boolean, ms?: number) =>
      observed(await groups.wait('a', 'logs', condition, ms));
    const append = async (
      partition: number,
      probe: string,
      headers: IHeaders = flags,
      value: Buffer = payload(probe),
    ) => {
      const [result] = await producer.send({
        topic,
        acks: -1,
        messages: [{ partition, value, headers }],
      });
      expect(result?.partition).toBe(partition);
      trace('append', {
        topic,
        partition,
        headers,
        id: probe,
        offset: result!.baseOffset,
        bytes: value.length,
      });
    };
    const worker = async (faultListener = true, slowCommit = false) => {
      // The fixture chooses the consumer principal when given the writer port.
      // The unused port never appears in this graph, which has no ClickHouse exporter.
      const actor = await serve(run, consumerGraph(deployment, slowCommit), {
        brokers: faultListener ? kafka.testPorts : kafka.ports,
        clickhouse: await freePort(),
      });
      return { ...actor, [Symbol.asyncDispose]: async () => actor.process.stop(true) };
    };
    return { groups, initial, group, topic, read, until, append, worker };
  }

  it('keeps a second partition on the same member moving throughout 90 seconds of repeated HTTP 503', async () => {
    const stream = await cohort('retry');
    await using worker = await stream.worker();
    const first = await stream.until((s) => s.state === 'Stable' && s.members.length === 1);
    const joins = kafka.faults.replies(api.join);
    const blocked = id(),
      behind = id(),
      skip = id();
    pair.a.byId.set(blocked, 'retry');
    const attempts = () => pair.a.attempts.filter((x) => x.id === blocked);
    const healthy: string[] = [];
    const noneDelivered = () =>
      !pair.a.accepted.some((x) => [blocked, behind, skip].includes(x.id));
    await stream.append(0, blocked);
    await stream.append(0, behind);
    await stream.append(1, skip, excluded);
    await eventually(() => attempts().length > 0, 15000, 'first retryable response');
    const start = attempts()[0]!.time;
    const readings: KafkaSample[] = [];
    do {
      const probe = id();
      healthy.push(probe);
      await stream.append(1, probe);
      const current = await stream.until(
        (s) => s.partitions[1]!.committedNextOffset === String(healthy.length + 1),
        12000,
      );
      readings.push(current);
      expect(current.members).toEqual(first.members);
      expect(current.partitions.every((p) => p.memberId === first.members[0])).toBe(true);
      expect(current.partitions[0]).toMatchObject({ committedNextOffset: '0', logEndOffset: '2' });
      expect(noneDelivered()).toBe(true);
      expect(pair.a.accepted.filter((x) => x.id === probe)).toHaveLength(1);
      expect(worker.process.alive()).toBe(true);
      await wait(5000);
    } while (attempts().at(-1)!.time - start < 90000 && Date.now() - start < 130000);
    expect(attempts().at(-1)!.time - start).toBeGreaterThanOrEqual(90000);
    expect(readings.length).toBeGreaterThan(5);
    expect(kafka.faults.replies(api.join)).toBe(joins);
    expect(pair.a.attempts.some((x) => x.id === skip || x.id === behind)).toBe(false);
    pair.a.byId.delete(blocked);
    const last = await stream.until((s) => s.partitions[0]!.committedNextOffset === '2', 40000);
    expect(last.members).toEqual(first.members);
    expect(kafka.faults.replies(api.join)).toBe(joins);
    expect(
      pair.a.accepted.filter((x) => [blocked, behind].includes(x.id)).map((x) => x.id),
    ).toEqual([blocked, behind]);
    expect(pair.a.accepted.filter((x) => healthy.includes(x.id)).map((x) => x.id)).toEqual(healthy);
  }, 210000);

  it('kills the pinned consumer before delivery and again after acceptance with no commit', async () => {
    const stream = await cohort('crash');
    const probe = id();
    const seen = () => pair.a.accepted.filter((x) => x.id === probe).length;
    let first: KafkaSample;
    kafka.faults.mode(api.fetch, 'hold');
    try {
      await using victim = await stream.worker();
      first = await stream.until((s) => s.state === 'Stable' && s.members.length === 1);
      const baseline = kafka.faults.replies(api.fetch);
      await stream.append(0, probe);
      await eventually(() => kafka.faults.replies(api.fetch) > baseline, 10000, 'withheld fetch');
      await victim.process.stop(true);
      expect(seen()).toBe(0);
      expect(commits(await stream.read())).toEqual(['0', '0']);
    } finally {
      kafka.faults.mode(api.fetch, 'pass');
    }
    {
      await using second = await stream.worker(true, true);
      await stream.until((s) => s.members.length === 1 && s.members[0] !== first.members[0], 80000);
      await eventually(() => seen() === 1, 15000, 'first accepted delivery');
      await eventually(
        async () =>
          /^otelcol_exporter_sent_log_records(?:_total)?\{[^}]+\} 1$/m.test(await second.metrics()),
        10000,
        'successful synchronous export',
      );
      await second.process.stop(true);
      expect(commits(await stream.read())).toEqual(['0', '0']);
    }
    await using survivor = await stream.worker();
    const last = await stream.until(
      (s) => s.members.length === 1 && s.partitions[0]!.committedNextOffset === '1',
      80000,
    );
    expect(commits(last)).toEqual(['1', '0']);
    expect(survivor.process.alive()).toBe(true);
    // The stock build has no durable disposition callback. Quantify the duplicate.
    expect(seen()).toBe(2);
  }, 230000);

  it('exposes a cold reset when a disposable established group loses its nonzero commit', async () => {
    const stream = await cohort('deleted');
    const probe = id();
    await stream.append(0, probe);
    let prior: KafkaSample;
    {
      await using before = await stream.worker();
      prior = await stream.until((s) => s.partitions[0]!.committedNextOffset === '1');
      await before.process.stop();
    }
    await stream.until((s) => s.state === 'Empty', 70000);
    const admin = kafka.client('initializer').admin();
    await admin.connect();
    try {
      await admin.deleteGroups([stream.group]);
    } finally {
      await admin.disconnect();
    }
    const lost = await stream.until((s) =>
      s.partitions.every((p) => p.committedNextOffset === null),
    );
    expect(() => validateOffsets(lost, bounds(prior), lost.observedAt)).toThrow();
    await expect(stream.groups.seed(['a'])).rejects.toThrow(/seeded/);
    // Disposable negative control. A deployed worker must never be admitted here.
    await using reset = await stream.worker();
    const after = await stream.until((s) => s.partitions[0]!.committedNextOffset === '1');
    expect(reset.process.alive()).toBe(true);
    expect(after.members).not.toEqual(prior.members);
    expect(pair.a.accepted.filter((x) => x.id === probe)).toHaveLength(2);
  }, 140000);

  it('detects the reset past a lost interval on reassignment to the already running receiver', async () => {
    const stream = await cohort('expired');
    await using survivor = await stream.worker();
    const first = await stream.until((s) => s.state === 'Stable' && s.members.length === 1);
    const member = first.members[0]!;
    await using victim = await stream.worker(false);
    const shared = await stream.until((s) => s.members.length === 2 && s.members.includes(member));
    const partition = shared.partitions.find((p) => p.memberId !== member)!.partition;
    const probe = id(),
      expired = id(),
      retained = id();
    await stream.append(partition, probe);
    const prior = await stream.until((s) => s.partitions[partition]!.committedNextOffset === '1');
    pair.a.byId.set(expired, 'retry');
    await stream.append(partition, expired);
    await eventually(
      () => pair.a.attempts.some((x) => x.id === expired),
      10000,
      'retry before expiry',
    );
    const admin = kafka.client('initializer').admin();
    await admin.connect();
    try {
      // KafkaJS looks up the partition leader from this client's metadata cache.
      const offsets = await admin.fetchTopicOffsets(stream.topic);
      expect(offsets.find((p) => p.partition === partition)?.high).toBe('2');
      await admin.deleteTopicRecords({
        topic: stream.topic,
        partitions: [{ partition, offset: '2' }],
      });
    } finally {
      await admin.disconnect();
    }
    await stream.append(partition, retained);
    const invalid = await stream.until((s) => s.partitions[partition]!.logStartOffset === '2');
    expect(invalid.partitions[partition]!.committedNextOffset).toBe('1');
    expect(() => validateOffsets(invalid, bounds(prior), invalid.observedAt)).toThrow(
      'OFFSET_OUT_OF_RANGE',
    );
    const before = kafka.faults.replies(api.commit);
    kafka.faults.mode(api.fetch, 'hold');
    try {
      await victim.process.stop(true);
      const assigned = await stream.until(
        (s) => s.members.length === 1 && s.partitions[partition]!.memberId === member,
        80000,
      );
      expect(assigned.partitions[partition]!.committedNextOffset).toBe('1');
      expect(pair.a.accepted.some((x) => x.id === expired || x.id === retained)).toBe(false);
      const fetch = kafka.faults.replies(api.fetch);
      await eventually(
        () => kafka.faults.replies(api.fetch) > fetch,
        20000,
        'survivor fetch after reassignment',
      );
    } finally {
      kafka.faults.mode(api.fetch, 'pass');
    }
    const reset = await stream.until(
      (s) => s.partitions[partition]!.committedNextOffset === '3',
      40000,
    );
    expect(kafka.faults.replies(api.commit)).toBeGreaterThan(before);
    expect(survivor.process.alive()).toBe(true);
    expect(reset.members).toEqual([member]);
    expect(
      pair.a.accepted.filter((x) => [probe, expired, retained].includes(x.id)).map((x) => x.id),
    ).toEqual([probe, retained]);
    expect(() => validateOffsets(reset, bounds(prior), reset.observedAt)).toThrow(
      'OFFSET_OUT_OF_RANGE',
    );
  }, 185000);

  it('blocks hostile wire pairs, invalid payloads and a permanent HTTP 400 across reassignment', async () => {
    const collision = { 'OTELCOL.route.a': '0' };
    const invalid: { headers: IHeaders; value?: Buffer }[] = [
      { headers: { ...collision, ...flags } },
      { headers: { ...flags, ...collision } },
      { headers: { ...flags, 'kafka.offset': '32', 'kafka.partition': '1' } },
      { headers: { 'otelcol.route.b': '0' } },
      { headers: { ...flags, 'otelcol.route.a': '' } },
      { headers: { ...flags, 'otelcol.route.a': '01' } },
      { headers: flags, value: Buffer.alloc(0) },
      { headers: flags, value: Buffer.from([0xff]) },
    ];
    const rejected = invalid.length,
      skip = rejected + 1,
      healthy = skip + 1;
    const stream = await cohort('guarded', healthy + 1);
    const control = await ledger(stream.initial);
    const probes = stream.initial.partitions.map(() => id());
    pair.a.byId.set(probes[rejected]!, 'reject');
    for (const [partition, probe] of probes.entries()) {
      const bad = invalid[partition];
      await stream.append(
        partition,
        probe,
        bad?.headers ?? (partition === skip ? excluded : flags),
        bad?.value,
      );
    }

    // The local Kafka client supplies real raw records. KafkaJS never marks or commits
    // automatically in this fixture. Every commit below requires an explicit gate mark.
    const collect = async (count: number) => {
      const reader = kafka
        .client('consumer')
        .consumer({ groupId: stream.group, allowAutoTopicCreation: false });
      const records = new Map<number, RawRecord>();
      await reader.connect();
      run.defer(() => reader.disconnect());
      await reader.subscribe({ topics: [stream.topic], fromBeginning: false });
      await reader.run({
        autoCommit: false,
        eachMessage: async ({ partition, topic, message, pause }) => {
          pause();
          records.set(partition, {
            partition,
            topic,
            topicId: stream.initial.topicId,
            offset: message.offset,
            headers: headers(message.headers ?? {}),
            value: message.value ?? Buffer.alloc(0),
          });
        },
      });
      const sample = await stream.until((s) => s.state === 'Stable' && s.members.length === 1);
      await eventually(() => records.size === count, 15000, 'raw wire records');
      return { records, reader, sample };
    };
    const send: DeliveryHooks['deliver'] = async (record) => {
      const response = await forward('a', 'logs', Buffer.from(record.value));
      if (response.status === 200) return 'delivered';
      if (response.status === 400) return 'permanent';
      return 'unknown';
    };
    const first = await collect(probes.length);
    const start = await control.join(first.sample, 1);
    const gates = probes.map((_, p) => start(p, send));
    for (const [partition, gate] of gates.entries()) {
      const raw = first.records.get(partition)!;
      expect(raw.headers).toEqual(
        headers(invalid[partition]?.headers ?? (partition === skip ? excluded : flags)),
      );
      expect(await gate.grant()).toBe('granted');
      if (partition <= rejected) {
        await expect(gate.guard.process(raw)).rejects.toThrow(/blocked/);
        expect(gate.marks).toEqual([]);
        trace('guard-blocked', {
          group: stream.group,
          partition,
          offset: raw.offset,
          id: probes[partition],
          worker: 1,
        });
      } else {
        expect(await gate.guard.process(raw)).toBe('marked');
        expect(gate.marks).toEqual(['0']);
        trace('guard-mark', {
          group: stream.group,
          partition,
          offset: raw.offset,
          id: probes[partition],
        });
        await first.reader.commitOffsets([{ topic: stream.topic, partition, offset: '1' }]);
      }
    }
    const expected = probes.map((_, p) => (p <= rejected ? '0' : '1'));
    expect(commits(await stream.read())).toEqual(expected);
    for (const [p, gate] of gates.entries()) {
      if (p === rejected) await expect(gate.revoke()).rejects.toThrow(/blocked/);
      else expect(await gate.revoke()).toBe('paused');
    }
    await first.reader.disconnect();
    const second = await collect(rejected + 1);
    expect(second.sample.members).not.toEqual(first.sample.members);
    const replace = await control.join(second.sample, 2);
    for (let partition = 0; partition <= rejected; partition++) {
      const gate = replace(partition, send);
      const raw = second.records.get(partition)!;
      expect(raw).toEqual(first.records.get(partition));
      if (partition === rejected) await expect(gate.grant()).rejects.toThrow(/blocked/);
      else expect(await gate.grant()).toBe('granted');
      await expect(gate.guard.process(raw)).rejects.toThrow(/blocked/);
      expect(gate.marks).toEqual([]);
      trace('guard-blocked', {
        group: stream.group,
        partition,
        offset: raw.offset,
        id: probes[partition],
        worker: 2,
      });
    }
    const held = gates[rejected]!.assignment;
    expect(await pendingOwnership(control.db, held)).toMatchObject({
      held: '0',
      next: '0',
      epoch: 1,
    });
    expect((await control.db.get({ pk: ownerKey(held).pk, sk: 0 })).value).toMatchObject({
      state: 'permanent',
    });
    expect(commits(await stream.read())).toEqual(expected);
    expect(pair.a.attempts.filter((x) => probes.includes(x.id)).map((x) => x.id)).toEqual([
      probes[rejected],
      probes[healthy],
    ]);
    expect(pair.a.rejected.filter((x) => x.id === probes[rejected])).toHaveLength(1);
    expect(pair.a.accepted.filter((x) => probes.includes(x.id)).map((x) => x.id)).toEqual([
      probes[healthy],
    ]);
    await second.reader.disconnect();
  }, 95000);
});
