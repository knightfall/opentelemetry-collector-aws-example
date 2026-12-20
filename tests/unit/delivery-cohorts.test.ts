import { expect, it } from 'vitest';
import { metricFamilies } from '../../collector/schema/ddl.js';
import { encodeExports, probeData } from '../../collector/schema/probe.js';
import type { ClickHouse } from '../fixtures/clickhouse.js';
import { compare, receipts } from '../fixtures/ledger.js';
import {
  readIds,
  readSinkReceipts,
  type RecordingPair,
  type SinkReceipt,
} from '../fixtures/recorders.js';

const ids = ['a'.repeat(32), 'b'.repeat(32)];
const at = 5000;
function batch() {
  const data = probeData(ids[0]!, at);
  const other = probeData(ids[1]!, at);
  data.metrics.resourceMetrics.push(...other.metrics.resourceMetrics);
  return data;
}

async function audit(accepted: SinkReceipt[], role: 'a' | 'b' = 'a') {
  const entries = ids.map(
    (id) =>
      ({
        id,
        time: at,
        revision: 'r0041',
        attempt: 1,
        signal: 'metrics',
        mode: 'ebs',
        variant: role === 'a' ? '10' : '01',
        transport: 'grpc',
        result: 'accepted',
      }) as const,
  );
  const stored = ids
    .flatMap((id) => metricFamilies.map((family) => [family, id, 5, 1].join('\t')))
    .join('\n');
  const db = { query: async () => stored } as unknown as ClickHouse;
  const pair = {
    a: { accepted: role === 'a' ? accepted : [] },
    b: { accepted: role === 'b' ? accepted : [] },
  } as unknown as RecordingPair;
  return compare(entries, await receipts(db, pair, entries));
}
it('keeps metric families with their actual resource ID even when a request has four and six points', async () => {
  const data = batch();
  const [first, second] = data.metrics.resourceMetrics.map((item) => item.scopeMetrics[0]!.metrics);
  first!.pop();
  second!.push(second![4]!);
  const payload = encodeExports(data).metrics;
  expect(readIds(payload)).toEqual(ids);
  const accepted = readSinkReceipts('metrics', payload, at);
  expect(accepted.map(({ count }) => count)).toEqual([4, 6]);
  expect(await audit(accepted)).toMatchObject([
    { missing: 1, duplicates: 1, unexpected: 0, observed: { a: 2, b: 0, main: 10 } },
  ]);
});
it('rejects a duplicated family in place of another at the same total on either optional receiver', async () => {
  const data = batch();
  const first = data.metrics.resourceMetrics[0]!.scopeMetrics[0]!.metrics;
  first[1] = first[0]!;
  const accepted = readSinkReceipts('metrics', encodeExports(data).metrics, at);
  for (const role of ['a', 'b'] as const)
    expect(await audit(accepted, role)).toMatchObject([
      { missing: 1, duplicates: 1, unexpected: 0 },
    ]);
});
it('counts repeated points and joins separate scope and resource groups without inventing measurements', async () => {
  const data = batch();
  const resource = data.metrics.resourceMetrics[0]!;
  const scope = resource.scopeMetrics[0]!;
  resource.scopeMetrics.push({ ...scope, metrics: scope.metrics.splice(2) });
  const accepted = readSinkReceipts('metrics', encodeExports(data).metrics, at);
  expect(accepted[0]).toEqual({
    signal: 'metrics',
    id: ids[0],
    count: 5,
    time: at,
    families: metricFamilies,
  });
  expect(await audit(accepted)).toMatchObject([{ missing: 0, duplicates: 0, unexpected: 0 }]);
  const points = scope.metrics[0]!.gauge!.dataPoints;
  points.push(points[0]!);
  expect(await audit(readSinkReceipts('metrics', encodeExports(data).metrics, at))).toMatchObject([
    { missing: 0, duplicates: 1 },
  ]);
  await expect(audit([{ id: ids[0]!, time: at, count: 5, signal: 'metrics' }])).rejects.toThrow();
});
it('rejects ambiguous IDs, empty groups and contradictory family tags', () => {
  for (const bad of ['identity', 'empty', 'name', 'two-kinds']) {
    const data = batch();
    const entry = data.metrics.resourceMetrics[0]!;
    const metrics = entry.scopeMetrics[0]!.metrics;
    if (bad === 'identity') entry.resource.attributes.push(entry.resource.attributes[0]!);
    if (bad === 'empty') metrics.length = 0;
    if (bad === 'name') metrics[0]!.name = 'example.probe.sum';
    if (bad === 'two-kinds') Object.assign(metrics[0]!, { sum: metrics[1]!.sum });
    expect(() => readSinkReceipts('metrics', encodeExports(data).metrics, at)).toThrow();
  }
});
it('preserves actual log and span multiplicities without changing their receipt shape', () => {
  const data = probeData(ids[0]!, at);
  const other = probeData(ids[1]!, at);
  const logs = other.logs.resourceLogs[0]!.scopeLogs[0]!.logRecords;
  logs.push(logs[0]!);
  data.logs.resourceLogs.push(...other.logs.resourceLogs);
  const payload = encodeExports(data);
  expect(readSinkReceipts('logs', payload.logs, at)).toEqual(
    ids.map((id, i) => ({ id, count: i + 1, time: at, signal: 'logs' })),
  );
  expect(readSinkReceipts('traces', payload.traces, at)).toEqual([
    { id: ids[0], time: at, count: 1, signal: 'traces' },
  ]);
});
it.each(['logs', 'traces'] as const)(
  'counts one %s resource with two records as one receipt and a duplicate',
  async (signal) => {
    const id = ids[0]!;
    const data = probeData(id, at);
    const logs = data.logs.resourceLogs[0]!.scopeLogs[0]!.logRecords;
    const spans = data.traces.resourceSpans[0]!.scopeSpans[0]!.spans;
    logs.push(logs[0]!);
    spans.push(spans[0]!);
    const accepted = readSinkReceipts(signal, encodeExports(data)[signal], at);
    const entries = [
      {
        id,
        time: at,
        revision: 'r0041',
        attempt: 1,
        signal,
        mode: 'ebs',
        variant: '11',
        transport: 'grpc',
        result: 'accepted',
      } as const,
    ];
    const stored = [signal, id, signal === 'logs' ? '5000000000' : '4000000000', 1].join('\t');
    const db = { query: async () => stored } as unknown as ClickHouse;
    const pair = { a: { accepted }, b: { accepted } } as unknown as RecordingPair;
    const rows = compare(entries, await receipts(db, pair, entries));
    expect(rows).toMatchObject([
      { observed: { main: 1, a: 1, b: 1 }, missing: 0, duplicates: 2, unexpected: 0 },
    ]);
  },
);
it('cannot certify a count-only metrics receipt or a balanced family substitution', async () => {
  const valid = ids.map((id) => ({
    id,
    time: at,
    signal: 'metrics' as const,
    count: 5,
    families: metricFamilies,
  }));
  const wrong = [...metricFamilies];
  wrong[1] = wrong[0]!;
  expect(await audit([{ ...valid[0]!, families: wrong }, valid[1]!])).toMatchObject([
    { missing: 1, duplicates: 1 },
  ]);
  await expect(
    audit(ids.map((id) => ({ id, time: at, signal: 'metrics', count: 5 }))),
  ).rejects.toThrow();
});
