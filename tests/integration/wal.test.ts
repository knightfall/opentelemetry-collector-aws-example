import { statfsSync } from 'node:fs';
import { expect, it } from 'vitest';
import { renderEbs, replayGraph } from '../../collector/render/ebs.js';
import { asYaml, parseGraph } from '../../collector/render/graph.js';
import { exporterIds, queueId, roles } from '../../collector/render/routes.js';
import { ClickHouse } from '../fixtures/clickhouse.js';
import { deterministicId } from '../fixtures/ledger.js';
import { LocalRun, eventually } from '../fixtures/local.js';
import { RecordingPair } from '../fixtures/recorders.js';
import { serve, settingsFor } from '../fixtures/services.js';
import { paddedLog, Traffic } from '../fixtures/traffic.js';
import { SealedQueues } from '../fixtures/wal.js';

const fullGraph = () => {
  const { settings, buffer } = settingsFor('ebs', '11');
  return renderEbs(settings, buffer);
};
const main = async (db: ClickHouse) =>
  (await db.query('SELECT TraceId FROM otel.otel_logs')).split('\n').filter(Boolean).sort();
const ids = (rows: { id: string }[]) => rows.map((r) => r.id).sort();
const queue = queueId('a', 'logs');
const queues = roles.map((r) => queueId(r, 'logs'));
const MiB = 1024 * 1024;

// Count receipts even when the remote acknowledged internally and lost the reply.
// The sender ID ledger is kept out of the replay decision.
it('reopens only fresh copies after an ACK, during a batch, mid-send and after a lost reply', async () => {
  await using run = new LocalRun();
  const db = await ClickHouse.start(run);
  await db.install();
  const pair = await RecordingPair.start(run);
  await pair.activate('11');
  const graph = fullGraph();
  for (const stage of ['ack', 'batch', 'dispatch', 'lost'] as const) {
    const id = deterministicId('wal-' + stage);
    const wal = run.folder('wal-' + stage);
    pair.a.reply = stage === 'lost' ? 'drop-after-write' : 'delay';
    const instance = await serve(run, graph, { wal, clickhouse: db.nativePort });
    const traffic = new Traffic(run, instance);
    const start = performance.now();
    expect(await traffic.send('logs', id, 'http-protobuf')).toBe('accepted');
    if (stage === 'lost' || stage === 'dispatch') {
      await eventually(() => ids(pair.a.attempts).includes(id), 6000, 'observed send', 20);
    } else if (stage === 'batch') {
      await new Promise((resolve) => setTimeout(resolve, 150));
    }
    await instance.process.stop(true);
    const before = ids(pair.a.accepted).filter((s) => s === id).length;
    if (stage === 'batch' || stage === 'ack') {
      expect(performance.now() - start).toBeLessThan(1000);
      expect(ids(pair.a.attempts)).not.toContain(id);
    }
    if (stage === 'lost') expect(before).toBeGreaterThan(0);
    else expect(before).toBe(0);
    const seal = new SealedQueues(run, wal, instance.process);
    const inspection = seal.clone();
    const reports = queues.map((q) => seal.inspect(inspection, q));
    const a = reports.find((row) => row.id === queue)!;
    expect(a.items).toBe(1);
    if (stage !== 'ack') expect(a.dispatched).toBe(1);
    const reopened = reports.filter((r) => r.items > 0).map((r) => r.id);
    pair.a.reply = 'success';
    const copy = seal.clone();
    const replay = await serve(run, replayGraph(graph, reopened), {
      wal: copy,
      clickhouse: db.nativePort,
    });
    await eventually(
      async () =>
        ids(pair.a.accepted).filter((s) => s === id).length > before &&
        ids(pair.b.accepted).includes(id) &&
        (await main(db)).includes(id),
      12000,
      'all three eligible receipts',
    );
    await replay.process.stop();
    const end = new SealedQueues(run, copy, replay.process);
    const snapshot = end.clone();
    for (const q of reopened)
      expect(end.inspect(snapshot, q)).toMatchObject({ pending: 0, dispatched: 0, items: 0 });
    expect(seal.inspect(seal.clone(), queue)).toEqual(a);
    const counts = [
      (await main(db)).filter((s) => s === id).length,
      ids(pair.a.accepted).filter((s) => s === id).length,
      ids(pair.b.accepted).filter((s) => s === id).length,
    ];
    expect(counts[1]).toBe(1 + before);
    expect(counts.every((n) => n >= 1)).toBe(true);
    console.info('WAL crash receipt counts (main, A, B)', stage, counts);
  }
}, 100000);

it('isolates logical saturation from disk usage and counts duplicate healthy branches on sender retry', async () => {
  await using run = new LocalRun();
  const db = await ClickHouse.start(run);
  await db.install();
  const pair = await RecordingPair.start(run);
  await pair.activate('11');
  pair.a.reply = 'retry';
  const graph = parseGraph(fullGraph());
  const a = graph.exporters[exporterIds.a]!;
  // Constrain only the synthetic A queue. Keep the original fsync, byte sizer and dispatch policy.
  a.sending_queue = { ...(a.sending_queue as Record<string, unknown>), queue_size: 4 * MiB };
  const wal = run.folder('wal-logical');
  const instance = await serve(run, asYaml(graph), { wal, clickhouse: db.nativePort });
  const sender = new Traffic(run, instance);
  const send = (id: string) =>
    sender.send('logs', id, 'http-protobuf', {
      override: paddedLog(id, MiB),
      observeHttpStatus: (status) => statuses.push(status),
    });
  const statuses: number[] = [];
  const eligible: string[] = [];
  let retry: string | undefined;
  for (let i = 0; i < 20; i++) {
    const id = deterministicId('wal-logical-' + i);
    const outcome = await send(id);
    eligible.push(id);
    if (outcome !== 'accepted') {
      retry = id;
      break;
    }
  }
  expect(retry).toBeDefined();
  expect(eligible.length).toBeGreaterThan(1);
  expect(statuses.slice(0, -1)).toEqual(eligible.slice(0, -1).map(() => 200));
  expect(statuses.at(-1)).toBe(503);
  const { bavail, bsize } = statfsSync(wal);
  expect(bavail * bsize).toBeGreaterThan(128 * MiB);
  const seen = eligible.toSorted();
  await eventually(
    async () => ids(pair.b.accepted).includes(retry!) && (await main(db)).includes(retry!),
    12000,
    'healthy partial fan-out',
  );
  expect(ids(pair.b.accepted)).toEqual(seen);
  expect(await main(db)).toEqual(seen);
  expect(ids(pair.a.accepted)).toEqual([]);
  const metrics = (await instance.metrics())
    .split('\n')
    .filter((line) => line.includes('exporter="otlp_http/a"'));
  const values = (prefix: string) =>
    metrics.filter((line) => line.startsWith(prefix)).map((line) => Number(line.split(' ').at(-1)));
  expect(values('otelcol_exporter_queue_capacity')).toContain(4 * MiB);
  expect(Math.max(...values('otelcol_exporter_queue_size'))).toBeGreaterThanOrEqual(3 * MiB);
  expect(Math.max(...values('otelcol_exporter_enqueue_failed_log_records'))).toBeGreaterThanOrEqual(
    1,
  );
  pair.a.reply = 'success';
  await eventually(
    () => pair.a.accepted.length === eligible.length - 1,
    25000,
    'logical capacity restored',
  );
  expect(ids(pair.a.accepted)).toEqual(eligible.slice(0, -1).sort());
  expect(await send(retry!)).toBe('accepted');
  await eventually(
    async () =>
      pair.a.accepted.length === seen.length &&
      pair.b.accepted.length > seen.length &&
      (await main(db)).length > seen.length,
    12000,
    'sender retry receipts',
  );
  await instance.process.stop();
  const withRetry = [...seen, retry!].sort();
  expect(ids(pair.a.accepted)).toEqual(seen);
  expect(ids(pair.b.accepted)).toEqual(withRetry);
  expect(await main(db)).toEqual(withRetry);
  console.info(
    'WAL logical queue MiB, HTTP status, retry duplicates (main, A, B)',
    4,
    statuses.at(-2),
    [1, 0, 1],
  );
}, 80000);
