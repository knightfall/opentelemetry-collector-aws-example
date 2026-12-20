import { expect, it } from 'vitest';
import { renderEbs } from '../../collector/render/ebs.js';
import { encodeExports, probeData } from '../../collector/schema/probe.js';
import { calculateCapacity } from '../../lib/configuration/capacity.js';
import { ebsEvidence } from '../../examples/capacity.js';
import { LocalRun, eventually } from '../fixtures/local.js';
import { ClickHouse } from '../fixtures/clickhouse.js';
import { serve, settingsFor } from '../fixtures/services.js';
import { Traffic, requestData } from '../fixtures/traffic.js';

it('refuses a source contract requiring lossless arbitrary Int64, both timestamps or typed log bodies', () => {
  const { settings } = settingsFor('ebs', '11');
  for (const change of [
    { maxExactIntegerMagnitude: '9007199254740993' },
    { logBody: 'typed' },
    { logTimestamp: 'both' },
  ]) {
    const incompatible = { ...ebsEvidence, projection: { ...ebsEvidence.projection, ...change } };
    expect(() => calculateCapacity(settings, incompatible)).toThrow(/projection/);
  }
});

it('measures integer rounding, typed body conversion and timestamp selection', async () => {
  await using run = new LocalRun();
  const db = await ClickHouse.start(run);
  await db.install();
  const { settings, buffer } = settingsFor('ebs', '00');
  const service = await serve(run, renderEbs(settings, buffer), { clickhouse: db.nativePort });
  const sender = new Traffic(run, service);
  const now = Date.now();
  const numbers = [2n ** 53n, 2n ** 53n + 1n, -(2n ** 53n), -(2n ** 53n) - 1n];
  for (const [i, n] of numbers.entries()) {
    const id = String(i + 1).repeat(32);
    const data = probeData(id, now);
    const metrics = data.metrics.resourceMetrics[0]!.scopeMetrics[0]!.metrics;
    metrics.splice(2);
    for (const metric of metrics) {
      const dp = metric.gauge?.dataPoints[0] ?? metric.sum!.dataPoints[0]!;
      Reflect.deleteProperty(dp, 'asDouble');
      Object.assign(dp, { asInt: String(n) });
    }
    expect(
      await sender.send('metrics', id, 'http-protobuf', { override: encodeExports(data).metrics }),
    ).toBe('accepted');
  }
  for (const [i, body] of [{ intValue: '42' }, { boolValue: true }].entries()) {
    const id = String(i + 5).repeat(32);
    const original = requestData(id, 'logs', 'http-json', now);
    const data = JSON.parse(original.toString('utf8')) as {
      resourceLogs: { scopeLogs: { logRecords: Record<string, unknown>[] }[] }[];
    };
    const log = data.resourceLogs[0]!.scopeLogs[0]!.logRecords[0]!;
    log.body = body;
    log.observedTimeUnixNano = String(BigInt(now + 2000) * 1000000n);
    if (i === 1) delete log.timeUnixNano;
    expect(
      await sender.send('logs', id, 'http-json', { override: Buffer.from(JSON.stringify(data)) }),
    ).toBe('accepted');
  }
  await eventually(
    async () =>
      (await db.query('SELECT count() FROM otel.otel_logs')) === '2' &&
      (await db.query('SELECT count() FROM otel.otel_metrics_sum')) === '4' &&
      (await db.query('SELECT count() FROM otel.otel_metrics_gauge')) === '4',
    10000,
    'numeric and body projections',
  );
  for (const table of ['gauge', 'sum']) {
    const actual = (
      await db.query(
        'SELECT toInt64(Value) FROM otel.otel_metrics_' +
          table +
          " ORDER BY ResourceAttributes['example.probe.id']",
      )
    )
      .split('\n')
      .map(BigInt);
    expect(actual.map((v, i) => numbers[i]! - v)).toEqual([0n, 1n, 0n, -1n]);
  }
  const logs = await db.query(
    'SELECT Body, toUnixTimestamp64Milli(Timestamp) FROM otel.otel_logs ORDER BY TraceId',
  );
  expect(logs.split('\n')).toEqual(['42\t' + now, 'true\t' + (now + 2000)]);
}, 30000);

it('counts retries of a non-atomic five-table export independently after one denied insert', async () => {
  await using run = new LocalRun();
  const db = await ClickHouse.start(run);
  await db.install();
  const { settings, buffer } = settingsFor('ebs', '00');
  const service = await serve(run, renderEbs(settings, buffer), { clickhouse: db.nativePort });
  const sender = new Traffic(run, service);
  const id = 'e'.repeat(32);
  await db.query('REVOKE INSERT ON otel.otel_metrics_summary FROM otel_writer');
  expect(await sender.send('metrics', id, 'http-protobuf')).toBe('accepted');
  await eventually(
    async () => (await db.query('SELECT count() FROM otel.otel_metrics_gauge')) !== '0',
    10000,
    'partial metric write',
  );
  expect(await db.query('SELECT count() FROM otel.otel_metrics_summary')).toBe('0');
  await db.query('GRANT INSERT ON otel.otel_metrics_summary TO otel_writer');
  await eventually(
    async () => (await db.query('SELECT count() FROM otel.otel_metrics_summary')) === '1',
    12000,
    'restored metric export',
  );
  const families = ['gauge', 'sum', 'histogram', 'exponential_histogram', 'summary'];
  const rows = await Promise.all(
    families.map((f) => db.query('SELECT count() FROM otel.otel_metrics_' + f)),
  );
  expect(rows.map(Number).filter((n) => n > 1)).toHaveLength(4);
}, 40000);
