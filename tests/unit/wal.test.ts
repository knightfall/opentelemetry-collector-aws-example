import { readFileSync } from 'node:fs';
import { expect, it } from 'vitest';
import { parse } from 'yaml';
import { resolveConfig } from '../../lib/configuration/resolve.js';
import { ebsEvidence } from '../../examples/capacity.js';
import { calculateCapacity } from '../../lib/configuration/capacity.js';
import { COLLECTOR_LOCK } from '../../lib/releases/collector-lock.js';
import { sha256 } from '../../lib/releases/manifest.js';
import { renderEbs, replayGraph } from '../../collector/render/ebs.js';
import { JournalGate, requireRuntimeGuards } from '../../collector/render/guards.js';
import type { JournalEvent } from '../../scripts/ubuntu/contract.js';

const s = resolveConfig(readFileSync(new URL('../../examples/ebs.yaml', import.meta.url), 'utf8'));
const { buffer } = calculateCapacity(s, ebsEvidence);
it('shares nine stable queues on one fsynced mount, batches only after persistence and checks the maximum footprint', () => {
  const graph = parse(renderEbs(s, buffer));
  expect(graph.extensions['file_storage/wal']).toEqual({
    directory: '${env:OTEL_WAL_DIRECTORY}',
    fsync: true,
    create_directory: false,
    recreate: false,
  });
  expect(Object.keys(graph.service.pipelines)).toHaveLength(6);
  for (const id of ['clickhouse/main', 'otlp_http/a', 'otlp_http/b']) {
    expect(graph.exporters[id]).toMatchObject({
      sending_queue: {
        queue_size: 36238786560,
        storage: 'file_storage/wal',
        wait_for_result: false,
        block_on_overflow: false,
        batch: { min_size: 524288, max_size: 4194304 },
      },
    });
  }
  expect(graph.processors).not.toHaveProperty('batch');
  if (buffer.durability === 'ebs') {
    expect(() => renderEbs(s, { ...buffer, queueBytesPerSignal: 2 ** 37 })).toThrow(/cap/);
    expect(() => renderEbs(s, { ...buffer, queueBytesPerSignal: 16.875 * 2 ** 30 })).toThrow(/cap/);
  }
});
it('replays only the authorized historical A log queue without a client, markers or ClickHouse', () => {
  const original = renderEbs(s, buffer);
  const yaml = replayGraph(original, ['exporter_otlp_http_a_logs']);
  const replay = parse(yaml);
  expect(replay.receivers.otlp.protocols.http.endpoint).toBe('127.0.0.1:14320');
  expect(Object.keys(replay.service.pipelines)).toEqual(['logs']);
  expect(Object.keys(replay.exporters)).toEqual(['otlp_http/a']);
  expect(yaml).not.toMatch(/OTEL_PRIVATE_IP|CLICKHOUSE|TLS_CERT|probe/);
  expect(() => replayGraph(original, [])).toThrow();
  expect(() => replayGraph(original, ['exporter_otlp_http_d_logs'])).toThrow();
  expect(() =>
    replayGraph(original.replace('fsync: true', 'fsync: false'), ['exporter_clickhouse_main_logs']),
  ).toThrow();
});

const sample: JournalEvent = {
  deploymentId: 'example',
  instanceId: 'i-0123456789abcdef0',
  bootId: '11111111-1111-4111-8111-111111111111',
  startId: 'start-42',
  revision: 'r0042',
  volumeId: 'vol-0123456789abcdef0',
  sourceVolumeId: 'vol-0123456789abcdef0',
  route: 'main',
  signal: 'logs',
  queueGeneration: 2,
  eventId: 'event-1',
  itemIds: ['s101', 's102'],
  boundary: 'INTENT',
};
it('requires independent serialized receipts before acknowledgement, dispatch and destructive completion', async () => {
  let sequence = 0;
  const gate = new JournalGate(sample, async (event) => ({
    recorded: true,
    eventId: event.eventId,
    sequence: ++sequence,
    sha256: sha256(Buffer.from(JSON.stringify(event))),
  }));
  expect(() => gate.requireAcknowledged(sample.itemIds)).toThrow();
  await gate.record(sample);
  await gate.record({ ...sample, eventId: 'event-2', boundary: 'ADMITTED' });
  gate.requireAcknowledged(sample.itemIds);
  const attempt = { ...sample, attemptId: 'attempt-1', itemIds: ['s101'] };
  await gate.record({ ...attempt, eventId: 'event-3', boundary: 'ATTEMPT' });
  expect(() => gate.requireComplete(sample.itemIds)).toThrow();
  await gate.record({ ...attempt, eventId: 'event-4', boundary: 'DELIVERED' });
  gate.requireComplete(['s101']);
  expect(() => gate.requireComplete(['s102'])).toThrow();
  await expect(
    gate.record({ ...attempt, eventId: 'event-5', boundary: 'ATTEMPT' }),
  ).rejects.toThrow();
});
it('fails closed on a conflicting journal receipt, unqualified stock build or unresolved dispatch', async () => {
  const gate = new JournalGate(sample, async (event) => ({
    eventId: event.eventId,
    recorded: true,
    sequence: 1,
    sha256: 'a'.repeat(64),
  }));
  await expect(gate.record(sample)).rejects.toThrow();
  expect(() => gate.requireComplete(['s101'])).toThrow();
  for (const role of ['ebs-ingress', 'wal-replay', 'msk-ingress', 'msk-egress'] as const) {
    expect(() => requireRuntimeGuards(role, COLLECTOR_LOCK.binarySha256)).toThrow();
  }
});

it('bounds outage memory and requires journal history before an evicted item can be sent', async () => {
  let sequence = 0;
  let confirm = false;
  const gate = new JournalGate(sample, async (event) => ({
    recorded: true,
    eventId: event.eventId,
    sequence: ++sequence,
    sha256: sha256(Buffer.from(JSON.stringify(event))),
    ...(confirm
      ? {
          prior: {
            sourceVolumeId: sample.sourceVolumeId,
            queueGeneration: sample.queueGeneration,
            states: ['ADMITTED' as const],
          },
        }
      : {}),
  }));
  for (let i = 0; i < 600; i++) {
    const ids = Array.from({ length: 96 }, (_, j) => 'log-' + i + '-' + j);
    await gate.record({ ...sample, itemIds: ids, eventId: 'intent-' + i });
    await gate.record({ ...sample, itemIds: ids, eventId: 'admitted-' + i, boundary: 'ADMITTED' });
    gate.requireAcknowledged(ids);
  }
  expect(gate.occupancy).toEqual({ active: 0, recent: 1024, receipts: 1024 });
  const attempt = {
    ...sample,
    eventId: 'after',
    attemptId: 'retry-1',
    itemIds: ['log-0-0'],
    boundary: 'ATTEMPT' as const,
  };
  confirm = true;
  await gate.record(attempt);
  expect(gate.occupancy.active).toBe(1);
  confirm = false;
  await expect(
    gate.record({ ...attempt, eventId: 'absent', itemIds: ['log-0-1'] }),
  ).rejects.toThrow(/inconsistent/);
});
it('never evicts an unsettled attempt to make room for another intent', async () => {
  let count = 0;
  const gate = new JournalGate(sample, async (event) => ({
    recorded: true,
    eventId: event.eventId,
    sequence: ++count,
    sha256: sha256(Buffer.from(JSON.stringify(event))),
  }));
  for (let n = 0; n < 64; n++)
    await gate.record({
      ...sample,
      eventId: 'intent-' + n,
      itemIds: Array.from({ length: 64 }, (_, i) => n + '-' + i),
    });
  expect(gate.occupancy.active).toEqual(4096);
  await expect(gate.record({ ...sample, eventId: 'one-more' })).rejects.toThrow();
  expect(count).toBe(64);
});
