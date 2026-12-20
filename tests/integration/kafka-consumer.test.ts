import { expect, it } from 'vitest';
import { setTimeout as wait } from 'node:timers/promises';
import { renderMskIngress } from '../../collector/render/kafka-producer.js';
import { renderMskEgress } from '../../collector/render/kafka-consumer.js';
import { LocalRun, eventually } from '../fixtures/local.js';
import { RecordingPair } from '../fixtures/recorders.js';
import { Traffic } from '../fixtures/traffic.js';
import { BrokerGroups, syntheticBrokers, total } from '../fixtures/groups.js';
import { LocalKafka } from '../fixtures/kafka.js';
import { ClickHouse } from '../fixtures/clickhouse.js';
import { nativeObserver, serve, settingsFor } from '../fixtures/services.js';

it('starts with explicit partition boundaries, skips the disabled interval and commits only after delivery', async () => {
  await using run = new LocalRun();
  const kafka = await LocalKafka.start(run);
  await kafka.createTopics();
  const positions = new BrokerGroups(kafka);
  await positions.seed();
  await expect(positions.seed()).rejects.toThrow(/seeded/);
  const pair = await RecordingPair.start(run);
  await pair.activate('11');
  const db = await ClickHouse.start(run);
  await db.install();
  const tls = await nativeObserver(run, db.nativePort);
  const off = settingsFor('msk', '01').settings;
  const on = settingsFor('msk', '11').settings;
  const parked = await serve(run, renderMskIngress(off, syntheticBrokers), {
    brokers: kafka.ports,
  });
  const first = new Traffic(run, parked);
  const excluded = 'a'.repeat(32);
  expect(await first.send('logs', excluded, 'http-protobuf', { spoof: true })).toBe('accepted');
  await parked.process.stop();
  const pending = await positions.read('a', 'logs');
  expect(total(pending, 'logEndOffset')).toBe(1n);
  expect(total(pending)).toBe(0n);
  const worker = await serve(run, renderMskEgress(on, syntheticBrokers), {
    clickhouse: tls.port,
    brokers: kafka.ports,
  });
  await positions.settled(['main', 'a', 'b']).catch(() => {
    throw new Error('First commitment ' + worker.process.diagnostics());
  });
  expect(await db.query('SELECT count() FROM otel.otel_logs')).toBe('1');
  expect(tls.negotiated.length).toBeGreaterThan(0);
  expect(tls.negotiated.every(Boolean)).toBe(true);
  expect(pair.a.attempts).toHaveLength(0);
  expect(pair.b.accepted.map((event) => event.id)).toEqual([excluded]);
  const enabled = await serve(run, renderMskIngress(on, syntheticBrokers), {
    brokers: kafka.ports,
  });
  const next = new Traffic(run, enabled);
  const delayed = 'b'.repeat(32);
  pair.a.byId.set(delayed, 'delay');
  expect(await next.send('logs', delayed, 'grpc', { gzip: true })).toBe('accepted');
  await eventually(
    () => pair.a.attempts.some((e) => e.id === delayed),
    5000,
    'pending optional response',
  );
  await positions.wait('b', 'logs', (s) => total(s) === 2n);
  await positions.wait('main', 'logs', (s) => total(s) === 2n);
  await wait(1200);
  expect(total(await positions.read('a', 'logs'))).toBe(1n);
  expect(pair.a.accepted).toHaveLength(0);
  pair.a.release();
  await positions.wait('a', 'logs', (s) => total(s) === 2n);
  expect(pair.a.accepted.map((event) => event.id)).toEqual([delayed]);
  expect(await db.query('SELECT count() FROM otel.otel_logs')).toBe('2');
}, 120000);
