import { expect, it } from 'vitest';
import { ClickHouse } from '../fixtures/clickhouse.js';
import { LocalRun } from '../fixtures/local.js';

it('runs native TLS ClickHouse, checks the restricted writer and reopens the same disposable data', async () => {
  await using run = new LocalRun();
  const db = await ClickHouse.start(run);
  expect(await db.query('SELECT 1')).toBe('1');
  await db.install();
  await checkWriter(db);
  checkGrants(
    (await db.query('SHOW GRANTS FORMAT TabSeparatedRaw', 'verifier')).split('\n'),
    'otel',
    'otel_verifier',
    'verifier',
  );
  await expect(db.query('SELECT Body FROM otel.otel_logs', 'verifier')).rejects.toThrow();
  await expect(db.query('SELECT Body FROM otel.otel_logs', 'writer')).rejects.toThrow();
  await db.query('REVOKE SHOW COLUMNS ON otel.otel_logs FROM otel_writer');
  await expect(checkWriter(db)).rejects.toThrow();
  await db.query('GRANT SHOW COLUMNS ON otel.otel_logs TO otel_writer');
  await checkWriter(db);
  expect(await db.query("SELECT count() FROM system.tables WHERE database='otel'")).toBe('14');
  await expect(
    db.query('CREATE TABLE otel.forbidden (name String) ENGINE=Memory', 'writer'),
  ).rejects.toThrow();
  await db.restart();
  expect(await db.query("SELECT count() FROM system.tables WHERE database='otel'")).toBe('14');
}, 60000);

import { sendMarker } from '../../collector/schema/probe.js';
import { checkGrants, verifyDiscovery } from '../../collector/schema/guard.js';
import { markers, tables } from '../../collector/schema/ddl.js';
import { renderEbs } from '../../collector/render/ebs.js';
import { settingsFor, serve, nativeObserver } from '../fixtures/services.js';
import { eventually } from '../fixtures/local.js';

it('starts the locked Collector over verified native TLS and queries all seven marker views', async () => {
  await using run = new LocalRun();
  const db = await ClickHouse.start(run);
  await db.install();
  const tls = await nativeObserver(run, db.nativePort);
  const { settings, buffer } = settingsFor('ebs', '00');
  const service = await serve(run, renderEbs(settings, buffer), { clickhouse: tls.port });
  const id = 'd'.repeat(32);
  await sendMarker(id);
  await eventually(
    async () => {
      service.process.alive();
      const found = await db.query(
        markers
          .map((name) => `SELECT sum(ok) FROM otel.otel_marker_${name} WHERE probe='${id}'`)
          .join(' UNION ALL '),
        'verifier',
      );
      return found.split('\n').filter((v) => v === '1').length === 7;
    },
    12000,
    'seven confirmed markers',
  );
  expect(tls.negotiated.length).toBeGreaterThan(0);
  expect(tls.negotiated.every(Boolean)).toBe(true);
  expect(await service.metrics()).toContain('otelcol_exporter_queue_capacity');
}, 60000);

import { LocalKafka } from '../fixtures/kafka.js';
it('starts three isolated KRaft brokers, replicates synthetic data, restarts and reads the retained offsets', async () => {
  await using run = new LocalRun();
  const kafka = await LocalKafka.start(run);
  await kafka.createTopics(2);
  const writer = kafka
    .client('producer')
    .producer({ allowAutoTopicCreation: false, retry: { retries: 1 } });
  const observer = kafka.client('observer').admin();
  await writer.connect();
  run.defer(() => writer.disconnect());
  await observer.connect();
  run.defer(() => observer.disconnect());
  await writer.send({
    topic: 'example.logs',
    acks: -1,
    messages: [{ value: 'synthetic', partition: 0 }],
  });
  const offsets = await observer.fetchTopicOffsets('example.logs');
  expect(offsets.find((o) => o.partition === 0)?.high).toBe('1');
  await kafka.restartBroker(2);
  await kafka.waitForReplicas('example.logs', 3);
  expect(
    (await observer.fetchTopicOffsets('example.logs')).find((o) => o.partition === 0)?.high,
  ).toBe('1');
}, 90000);

import { RecordingPair, forward } from '../fixtures/recorders.js';
import { syntheticProbe } from '../../collector/schema/probe.js';
import { limits } from '../../collector/forwarder/relay.js';
import { startForwarder } from '../../collector/forwarder/server.js';

it('uses two authenticated TLS sinks with isolated fault proxies and fixed forwarder ports', async () => {
  await using run = new LocalRun();
  const pair = await RecordingPair.start(run);
  await pair.activate('11');
  await expect(startForwarder(pair.targets)).rejects.toThrow(/exclusive/);
  const messages = syntheticProbe('a'.repeat(32), Date.now());
  expect((await forward('a', 'traces', messages.traces)).status).toBe(200);
  expect((await forward('b', 'metrics', messages.metrics)).status).toBe(200);
  expect(pair.a.accepted).toHaveLength(1);
  expect(pair.b.accepted).toHaveLength(1);
  await pair.proxy.enabled('a', false);
  expect((await forward('a', 'logs', messages.logs)).status).toBe(503);
  expect((await forward('b', 'logs', messages.logs)).status).toBe(200);
  await pair.proxy.enabled('a', true);
  pair.a.reply = 'redirect';
  const redirect = await forward('a', 'logs', messages.logs);
  expect(redirect.status).toBe(302);
  expect(redirect.location).toBeNull();
  expect(pair.b.attempts).toHaveLength(2);
  pair.b.reply = 'timeout';
  const timedOut = await forward('b', 'logs', messages.logs);
  expect(timedOut.status).toBe(503);
  expect(timedOut.retryAfter).toBe('1');
  pair.a.reply = 'partial';
  const partial = await forward('a', 'metrics', messages.metrics);
  expect(partial.status).toBe(200);
  expect(partial.body.includes(pair.a.credential)).toBe(false);
  pair.a.reply = 'malformed';
  const unknown = await forward('a', 'logs', messages.logs);
  expect(unknown.status).toBe(200);
  expect(unknown.body.length).toBeGreaterThan(0);
  const metrics = await (await fetch('http://127.0.0.1:8889/metrics')).text();
  expect(metrics).toContain('otel_forwarder_partial_replies_total');
  expect(metrics).toContain('otel_forwarder_ambiguous_total');
  expect(metrics).not.toContain(pair.a.credential);
  expect(metrics).not.toContain(pair.b.credential);
  expect(pair.a.authFailures + pair.b.authFailures).toBe(0);
}, 30000);

it.each(['a', 'b'] as const)(
  'isolates the request pool for %s and rotates only its credentials',
  async (role) => {
    await using run = new LocalRun();
    const pair = await RecordingPair.start(run);
    await pair.activate('11');
    const other = role === 'a' ? 'b' : 'a';
    const { logs } = syntheticProbe('d'.repeat(32), Date.now());
    pair[role].reply = 'delay';
    const held = Promise.allSettled(
      Array.from({ length: limits.parallel }, () => forward(role, 'logs', logs)),
    );
    try {
      await eventually(
        () => pair[role].attempts.length === limits.parallel,
        5000,
        'pool saturation',
      );
      expect((await forward(role, 'logs', logs)).status).toBe(503);
      expect(pair[role].attempts).toHaveLength(limits.parallel);
      expect((await forward(other, 'logs', logs)).status).toBe(200);
      expect(pair[role].accepted).toHaveLength(0);
    } finally {
      pair[role].reply = 'success';
      pair[role].release();
    }
    expect((await held).every((r) => r.status === 'fulfilled' && r.value.status === 200)).toBe(
      true,
    );
    pair.rotate(run, role);
    expect((await forward(role, 'logs', logs)).status).toBe(401);
    expect((await forward(other, 'logs', logs)).status).toBe(200);
    await pair.activate('11');
    expect((await forward(role, 'logs', logs)).status).toBe(200);
    expect((await forward(other, 'logs', logs)).status).toBe(200);
    expect(pair[role].authFailures).toBe(1);
    expect(pair[other].authFailures).toBe(0);
    expect(pair[other].accepted).toHaveLength(3);
  },
  30000,
);

async function checkWriter(db: ClickHouse) {
  const discovered: Record<string, Record<string, string>> = {};
  for (const table of Object.keys(tables)) {
    const rows = await db.query('DESC TABLE otel.' + table + ' FORMAT TabSeparatedRaw', 'writer');
    discovered[table] = Object.fromEntries(
      rows.split('\n').map((line) => line.split('\t').slice(0, 2)),
    );
  }
  const grants = (await db.query('SHOW GRANTS FORMAT TabSeparatedRaw', 'writer')).split('\n');
  const asyncInsert = await db.query("SELECT toUInt8(getSetting('async_insert'))", 'writer');
  verifyDiscovery(
    { tables: discovered, grants, asyncInsert: asyncInsert !== '0' },
    'otel',
    'otel_writer',
  );
}

import { FaultProxy } from '../fixtures/proxy.js';
import { requireProtectedWriter } from '../../collector/schema/guard.js';
import { setTimeout as wait } from 'node:timers/promises';

it('detects discovery failure between external preflight and export, then recovers on a fresh process', async () => {
  await using run = new LocalRun();
  const db = await ClickHouse.start(run);
  await db.install();
  await checkWriter(db);
  const { settings, buffer } = settingsFor('ebs', '00');
  const yaml = renderEbs(settings, buffer);
  expect(() => requireProtectedWriter(settings, undefined, Date.now())).toThrow(/protection/);
  // Only synthetic probes reach this deliberately unregistered negative-control process.
  for (const name of ['otel_logs', 'otel_traces']) {
    await db.query('REVOKE SHOW COLUMNS, INSERT ON otel.' + name + ' FROM otel_writer');
  }
  await expect(db.query('DESC TABLE otel.otel_logs', 'writer')).rejects.toThrow();
  const faulty = await serve(run, yaml, { clickhouse: db.nativePort });
  const failed = async () =>
    Number(
      await db.query(
        "SELECT count() FROM system.query_log WHERE initial_user='otel_writer' AND interface=1 AND type IN ('ExceptionWhileProcessing','ExceptionBeforeStart') AND startsWith(upper(query),'DESC')",
      ),
    );
  await eventually(async () => (await failed()) >= 2, 5000, 'exporter schema access denial');
  for (const name of ['otel_logs', 'otel_traces']) {
    await db.query('GRANT SHOW COLUMNS, INSERT ON otel.' + name + ' TO otel_writer');
  }
  const bad = 'b'.repeat(32);
  await sendMarker(bad);
  const count = async (name: string, id: string) =>
    db.query(
      `SELECT count(),sum(ok) FROM otel.otel_marker_${name} WHERE probe='${id}'`,
      'verifier',
    );
  await eventually(
    async () =>
      (await count('logs', bad)).startsWith('1\t') &&
      (await count('traces', bad)).startsWith('1\t'),
    12000,
    'negative control',
  );
  expect(await count('logs', bad)).toBe('1\t0');
  expect(await count('traces', bad)).toBe('1\t0');
  await faulty.process.stop();
  await checkWriter(db);
  const proxy = await FaultProxy.start(run);
  const target = await proxy.bind('native', db.nativePort);
  const healthy = await serve(run, yaml, { clickhouse: target });
  const good = 'c'.repeat(32);
  await sendMarker(good);
  await eventually(
    async () => (await count('logs', good)) === '1\t1' && (await count('traces', good)) === '1\t1',
    12000,
    'recovered fields',
  );
  await proxy.enabled('native', false);
  const queued = 'e'.repeat(32);
  await sendMarker(queued);
  await wait(1500);
  expect(await count('logs', queued)).toBe('0\t0');
  await proxy.enabled('native', true);
  await eventually(
    async () =>
      (await count('logs', queued)) === '1\t1' && (await count('traces', queued)) === '1\t1',
    15000,
    'recovered queue',
  );
  expect(healthy.process.alive()).toBe(true);
}, 65000);

it('denies incompatible tables, cold outages, unknown roots and wrong native identities', async () => {
  await using run = new LocalRun();
  const db = await ClickHouse.start(run);
  await db.install();
  await db.query('RENAME TABLE otel.otel_logs TO otel.saved_logs');
  await expect(checkWriter(db)).rejects.toThrow();
  await db.query('CREATE TABLE otel.otel_logs (Body UInt64) ENGINE=Memory');
  await expect(checkWriter(db)).rejects.toThrow(/schema mismatch/);
  await db.query('DROP TABLE otel.otel_logs');
  await db.query('RENAME TABLE otel.saved_logs TO otel.otel_logs');
  await checkWriter(db);
  const { settings, buffer } = settingsFor('ebs', '00');
  const yaml = renderEbs(settings, buffer);
  const proxy = await FaultProxy.start(run);
  const target = await proxy.bind('native', db.nativePort);
  await proxy.enabled('native', false);
  const testCases = [{}, { trusted: false }, { tlsServerName: 'wrong.invalid' as const }];
  for (const [i, params] of testCases.entries()) {
    if (i === 1) await proxy.enabled('native', true);
    const untrusted = await serve(run, yaml, {
      clickhouse: target,
      wal: run.folder('wal-' + i),
      ...params,
    });
    await sendMarker(String(i + 1).repeat(32));
    await eventually(
      async () =>
        /otelcol_exporter_send_failed|otelcol_exporter_queue_size[^\n]* [1-9]/.test(
          await untrusted.metrics(),
        ),
      5000,
      'queued probe',
    );
    await wait(1300);
    await untrusted.process.stop(true);
    expect(await db.query('SELECT count() FROM otel.otel_logs')).toBe('0');
    expect(await db.query('SELECT count() FROM otel.otel_traces')).toBe('0');
  }
}, 60000);
