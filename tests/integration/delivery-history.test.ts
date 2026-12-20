import { expect, it } from 'vitest';
import { renderEbs, replayGraph } from '../../collector/render/ebs.js';
import { queueId } from '../../collector/render/routes.js';
import { LocalRun, eventually } from '../fixtures/local.js';
import { ClickHouse } from '../fixtures/clickhouse.js';
import { RecordingPair } from '../fixtures/recorders.js';
import { serve, settingsFor } from '../fixtures/services.js';
import { Traffic } from '../fixtures/traffic.js';
import { deterministicId } from '../fixtures/ledger.js';
import { SealedQueues } from '../fixtures/wal.js';

const id = (sequence: number) => deterministicId('s' + sequence);
const all = [101, 102, 103, 104].map(id).sort();
const selected = [101, 102, 104].map(id).sort();
const list = (rows: { id: string }[]) => rows.map((row) => row.id).sort();
const main = async (db: ClickHouse) =>
  (await db.query('SELECT TraceId FROM otel.otel_logs')).split('\n').sort();

it('restores s101 and s102 from an inspected, original-layout WAL clone without sending s103 to A', async () => {
  await using run = new LocalRun();
  const db = await ClickHouse.start(run);
  await db.install();
  const pair = await RecordingPair.start(run);
  const saved = run.folder('wal-saved');
  const graph = (code: '11' | '01') => {
    const { settings, buffer } = settingsFor('ebs', code);
    return renderEbs(settings, buffer);
  };
  await pair.activate('11');
  pair.a.reply = 'retry';
  const old = await serve(run, graph('11'), { clickhouse: db.nativePort, wal: saved });
  const r41 = new Traffic(run, old);
  for (const n of [101, 102]) expect(await r41.send('logs', id(n), 'grpc')).toBe('accepted');
  await eventually(
    async () =>
      pair.a.attempts.length >= 2 && pair.b.accepted.length === 2 && (await main(db)).length === 2,
    10000,
    'parkable A backlog',
  );
  await old.process.stop(true);
  const seal = new SealedQueues(run, saved, old.process);
  const queue = queueId('a', 'logs');
  const source = seal.inspect(seal.clone(), queue);
  expect(source.pending + source.dispatched).toBeGreaterThan(0);
  await pair.activate('01');
  pair.a.reply = 'success';
  const mixed = await serve(run, graph('01'), {
    clickhouse: db.nativePort,
    wal: run.folder('wal-mixed'),
  });
  expect(await new Traffic(run, mixed).send('logs', id(103), 'http-json', { spoof: true })).toBe(
    'accepted',
  );
  await eventually(
    async () => pair.b.accepted.length === 3 && (await main(db)).length === 3,
    10000,
    'r0042 retained exclusion',
  );
  expect(pair.a.accepted).toHaveLength(0);
  await mixed.process.stop();
  await pair.activate('11');
  const replay = await serve(run, replayGraph(graph('11'), [queue]), { wal: seal.clone() });
  await eventually(() => pair.a.accepted.length >= 2, 10000, 'eligible r0041 replay');
  await replay.process.stop();
  const resumed = await serve(run, graph('11'), {
    clickhouse: db.nativePort,
    wal: run.folder('wal-resumed'),
  });
  expect(await new Traffic(run, resumed).send('logs', id(104), 'http-protobuf')).toBe('accepted');
  await eventually(
    async () =>
      pair.a.accepted.length >= 3 && pair.b.accepted.length === 4 && (await main(db)).length === 4,
    10000,
    'r0043 delivery',
  );
  await resumed.process.stop();
  expect(list(pair.a.accepted)).toEqual(selected);
  expect(list(pair.b.accepted)).toEqual(all);
  expect(await main(db)).toEqual(all);
  expect(seal.inspect(seal.clone(), queue)).toEqual(source);
}, 70000);

import { LocalKafka } from '../fixtures/kafka.js';
import { BrokerGroups, syntheticBrokers, total } from '../fixtures/groups.js';
import { renderMskIngress } from '../../collector/render/kafka-producer.js';
import { renderMskEgress } from '../../collector/render/kafka-consumer.js';
import { setTimeout as wait } from 'node:timers/promises';

it('keeps the original A position while off, resumes s101 and s102, and marks s103 without exporting', async () => {
  await using run = new LocalRun();
  const db = await ClickHouse.start(run);
  await db.install();
  const pair = await RecordingPair.start(run);
  const kafka = await LocalKafka.start(run);
  await kafka.createTopics(1);
  const groups = new BrokerGroups(kafka);
  await groups.seed();
  const settings = (code: '11' | '01') => settingsFor('msk', code).settings;
  const worker = (variant: '11' | '01') =>
    serve(run, renderMskEgress(settings(variant), syntheticBrokers), {
      clickhouse: db.nativePort,
      brokers: kafka.ports,
    });
  const ingress = (variant: '11' | '01') =>
    serve(run, renderMskIngress(settings(variant), syntheticBrokers), { brokers: kafka.ports });
  await pair.activate('11');
  pair.a.reply = 'retry';
  const first = await worker('11');
  await groups.settled(['main', 'a', 'b']);
  const old = await ingress('11');
  const prior = new Traffic(run, old);
  expect(await prior.send('logs', id(101), 'grpc')).toBe('accepted');
  await groups.settled(['main', 'b']);
  await eventually(() => pair.a.attempts.length >= 1, 7000, 'blocked r0041 delivery');
  await first.process.stop();
  await groups.settled(['main', 'a', 'b'], 'Empty');
  const withdrawn = await groups.read('a', 'logs');
  expect(total(withdrawn)).toBe(0n);
  await pair.activate('01');
  pair.a.reply = 'success';
  const disabled = await worker('01');
  const mixed = await ingress('01');
  expect(await prior.send('logs', id(102), 'http-protobuf')).toBe('accepted');
  expect(await new Traffic(run, mixed).send('logs', id(103), 'http-json', { spoof: true })).toBe(
    'accepted',
  );
  await groups.settled(['main', 'b']);
  await wait(10000);
  const after = await groups.read('a', 'logs');
  expect(after.observedAt - withdrawn.observedAt).toBeGreaterThanOrEqual(10);
  expect(after.members).toHaveLength(0);
  expect(after.state).toBe('Empty');
  expect(total(after)).toBe(0n);
  expect(total(after, 'logEndOffset')).toBe(3n);
  expect(pair.a.accepted).toHaveLength(0);
  await Promise.all([old.process.stop(), mixed.process.stop(), disabled.process.stop()]);
  await groups.settled(['main', 'b'], 'Empty');
  await pair.activate('11');
  await worker('11');
  await groups.settled(['main', 'a', 'b']);
  const resumed = await ingress('11');
  expect(await new Traffic(run, resumed).send('logs', id(104), 'grpc')).toBe('accepted');
  await groups.settled(['main', 'a', 'b']);
  expect(total(await groups.read('a', 'logs'))).toBe(4n);
  expect(list(pair.a.accepted)).toEqual(selected);
  expect(list(pair.b.accepted)).toEqual(all);
  expect(await main(db)).toEqual(all);
}, 150000);
