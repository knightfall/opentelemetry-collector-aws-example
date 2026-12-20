import { createHash } from 'node:crypto';
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { markers, metricFamilies, type Marker } from '../../collector/schema/ddl.js';
import type { Signal, Role } from '../../lib/configuration/schema.js';
import type { Variant } from '../../lib/releases/manifest.js';
import type { ClickHouse } from './clickhouse.js';
import type { LocalRun } from './local.js';
import type { RecordingPair } from './recorders.js';
import { requestData, type Transport, type Result, type Traffic } from './traffic.js';

type Mode = 'ebs' | 'msk';
type Request = {
  mode: Mode;
  variant: Variant;
  revision: string;
  transport: Transport;
  signal: Signal;
  attempt: number;
};
type Entry = Request & { time: number; id: string; result: Result };
type Receipt = {
  role: Role;
  signal: Signal;
  unit: string;
  id: string;
  records?: number;
  families?: readonly (typeof metricFamilies)[number][];
};

export const deterministicId = (key: string) =>
  createHash('sha256').update(key).digest('hex').slice(0, 32);
export class DeliveryLedger {
  private readonly path: string;
  constructor(run: LocalRun) {
    this.path = run.file('sender.ndjson', '');
  }
  private append(entry: object) {
    appendFileSync(this.path, JSON.stringify(entry) + '\n', { flush: true });
  }
  async send(sender: Traffic, input: Request) {
    const id = deterministicId(JSON.stringify(input));
    const time = Date.now();
    const { signal, transport, attempt } = input;
    const payload = requestData(id, signal, transport, time);
    this.append({ kind: 'intent', ...input, id, time });
    const result = await sender.send(signal, id, transport, {
      spoof: true,
      override: payload,
      gzip: attempt > 1,
      fresh: attempt === 1,
    });
    this.append({ kind: 'response', id, result });
    return result;
  }
  records() {
    const entries = new Map<string, Entry>();
    const answered = new Set<string>();
    for (const line of readFileSync(this.path, 'utf8').trim().split('\n')) {
      const event = JSON.parse(line) as Entry & { kind: 'intent' | 'response' };
      if (event.kind === 'intent') {
        if (entries.has(event.id)) throw new Error('Duplicate synthetic request');
        entries.set(event.id, { ...event, result: 'unknown' });
      } else {
        const prior = entries.get(event.id);
        if (!prior || answered.has(event.id)) throw new Error('Unmatched sender result');
        answered.add(event.id);
        prior.result = event.result;
      }
    }
    return [...entries.values()];
  }
  report(mode: Mode, actual: Receipt[]) {
    const rows = compare(this.records(), actual);
    const root = process.env.OTEL_TEST_DIR ?? '.local/integration';
    writeFileSync(join(root, 'delivery-' + mode + '.json'), JSON.stringify(rows, null, 2) + '\n', {
      mode: 0o600,
    });
    return rows;
  }
}

function counts(record: Entry) {
  return {
    mode: record.mode,
    variant: record.variant,
    signal: record.signal,
    transport: record.transport,
    revision: record.revision,
    accepted: 0,
    unknown: 0,
    refused: 0,
    partial: 0,
    missing: 0,
    duplicates: 0,
    unexpected: 0,
    observed: { main: 0, a: 0, b: 0 },
  };
}

export function compare(entries: Entry[], actual: Receipt[]) {
  const cells = new Map<string, ReturnType<typeof counts>>();
  const byId = new Map<string, ReturnType<typeof counts>>();
  const expected = new Set<string>();
  const key = (r: Receipt) => [r.id, r.signal, r.role, r.unit].join(':');
  for (const entry of entries) {
    const { mode, variant, signal, transport, id, result } = entry;
    const cell = [mode, variant, signal, transport].join('.');
    const row = cells.get(cell) ?? counts(entry);
    row[result]++;
    cells.set(cell, row);
    if (byId.has(id)) throw new Error('Duplicate admission key');
    byId.set(id, row);
    if (result !== 'accepted') continue;
    for (const unit of signal === 'metrics' ? metricFamilies : [signal]) {
      expected.add(key({ id, signal, unit, role: 'main' }));
      if (variant[0] === '1') expected.add(key({ id, signal, unit, role: 'a' }));
      if (variant[1] === '1') expected.add(key({ id, signal, unit, role: 'b' }));
    }
  }
  const received = new Set<string>();
  for (const receipt of actual) {
    const row = byId.get(receipt.id);
    if (!row) throw new Error('Unattributed destination receipt');
    // Preserve the observed resource count for each optional receiver.
    row.observed[receipt.role]++;
    for (const unit of receipt.families ?? [receipt.unit]) {
      const tag = key({ ...receipt, unit });
      const count = receipt.records ?? 1;
      if (!expected.has(tag)) row.unexpected += count;
      else row.duplicates += received.has(tag) ? count : count - 1;
      received.add(tag);
    }
  }
  for (const tag of expected) if (!received.has(tag)) byId.get(tag.split(':')[0]!)!.missing++;
  return [...cells.values()];
}

const values: Record<Marker, string> = {
  traces:
    "TraceId=id AND SpanName='startup-probe' AND Duration=1000000000 AND ScopeAttributes['example.scope.marker']=concat('span-',id)",
  logs: "TraceId=id AND EventName=concat('log-',id) AND Body='startup-probe' AND SeverityNumber=9",
  gauge: "MetricName='example.probe.gauge' AND Value=11",
  sum: "MetricName='example.probe.sum' AND Value=13 AND AggregationTemporality=2 AND IsMonotonic",
  histogram:
    "MetricName='example.probe.histogram' AND Count=1 AND Sum=17 AND BucketCounts=[0,1] AND ExplicitBounds=[10] AND AggregationTemporality=2",
  exponential_histogram:
    "MetricName='example.probe.exponential_histogram' AND Count=1 AND Sum=19 AND PositiveOffset=4 AND PositiveBucketCounts=[1] AND AggregationTemporality=2",
  summary:
    "MetricName='example.probe.summary' AND Count=1 AND Sum=23 AND `ValueAtQuantiles.Value`=[23] AND `ValueAtQuantiles.Quantile`=[0.5]",
};

export async function receipts(
  db: ClickHouse,
  pair: RecordingPair,
  entries: Entry[],
): Promise<Receipt[]> {
  const times = new Map(entries.map((e) => [e.id, e.time]));
  const query = markers
    .map((kind) => {
      const metric = kind !== 'traces' && kind !== 'logs';
      const table = metric ? 'otel_metrics_' + kind : 'otel_' + kind;
      const stamp = metric ? 'toUnixTimestamp(TimeUnix)' : 'toUnixTimestamp64Nano(Timestamp)';
      return `SELECT '${kind}',ResourceAttributes['example.probe.id'] AS id,toString(${stamp}),
      toUInt8(ScopeName='otel.startup' AND ServiceName='otel-startup-probe' AND ${values[kind]}) FROM otel.${table}`;
    })
    .join(' UNION ALL ');
  const found = await db.query(query);
  const actual: Receipt[] = [];
  for (const line of found ? found.split('\n') : []) {
    const [kind, id, time, exact] = line.split('\t');
    if (!kind || !id || !times.has(id) || exact !== '1')
      throw new Error('Stored fields differ for ' + kind);
    const signal = kind === 'logs' || kind === 'traces' ? kind : 'metrics';
    const at = times.get(id)!;
    const expected =
      signal === 'metrics'
        ? String(Math.floor(at / 1000))
        : String(BigInt(at - (signal === 'traces' ? 1000 : 0)) * 1000000n);
    if (expected !== time) throw new Error('Stored timestamp differs for ' + kind);
    actual.push({ id, signal, unit: kind, role: 'main' });
  }
  for (const role of ['a', 'b'] as const)
    for (const receipt of pair[role].accepted) {
      const { signal, id, count, families } = receipt;
      if (!Number.isSafeInteger(count) || count <= 0)
        throw new Error('Invalid optional destination count');
      if (signal === 'metrics') {
        if (
          !Array.isArray(families) ||
          families.length !== count ||
          !families.every((f) => metricFamilies.includes(f))
        )
          throw new Error('Unverified optional metric families');
        actual.push({ id, signal, unit: signal, role, families });
      } else {
        if (families !== undefined) throw new Error('Unexpected metric families');
        actual.push({ id, signal, unit: signal, role, records: count });
      }
    }
  return actual;
}
