import { readFileSync } from 'node:fs';
import { expect, it } from 'vitest';
import { resolveConfig } from '../../lib/configuration/resolve.js';
import {
  ingressPipelines,
  ingressReceivers,
  verifyIngress,
} from '../../collector/render/receiver.js';
import { clickHouseExporter, verifyWriterGraph } from '../../collector/render/clickhouse.js';
import { schemaSql, markerViewsSql, tables } from '../../collector/schema/ddl.js';
import {
  verifyDiscovery,
  requireProtectedWriter,
  verifyInsert,
} from '../../collector/schema/guard.js';
import { syntheticProbe } from '../../collector/schema/probe.js';
import { markerQuery, verifyMarkers } from '../../automation/verifyMarkers.js';

const settings = resolveConfig(
  readFileSync(new URL('../../examples/ebs.yaml', import.meta.url), 'utf8'),
);
it('keeps the three probe pipelines on the same main exporter, separate from ordinary clients', () => {
  const receivers = ingressReceivers(true);
  const pipelines = ingressPipelines(['clickhouse/main', 'otlp_http/b'], true);
  expect(Object.keys(pipelines)).toHaveLength(6);
  verifyIngress(receivers, pipelines, ['clickhouse/main', 'otlp_http/b'], true);
  pipelines['logs/probe']!.exporters.push('otlp_http/a');
  expect(() =>
    verifyIngress(receivers, pipelines, ['clickhouse/main', 'otlp_http/b'], true),
  ).toThrow();
  expect(ingressReceivers(false)).not.toHaveProperty('otlp/probe');
});
it('requires explicit native TLS with system roots and synchronous inserts', () => {
  const writer = clickHouseExporter(settings, 36238786560);
  expect(writer.connection_params.secure).toBe('true');
  expect(writer.sending_queue.enabled).toBe(true);
  expect(clickHouseExporter(settings).sending_queue.enabled).toBe(false);
  verifyWriterGraph(settings, writer, 36238786560);
  for (const patch of [
    { async_insert: true },
    { create_schema: true },
    { connection_params: {} },
    { tls: { ...writer.tls, ca_file: 'custom' } },
  ]) {
    expect(() => verifyWriterGraph(settings, { ...writer, ...patch }, 36238786560)).toThrow();
  }
});

it('validates pinned schema, discovery privileges and every prepared insert before forwarding', () => {
  const metadata = {
    tables: structuredClone(tables),
    asyncInsert: false,
    grants: Object.keys(tables).map(
      (name) => 'GRANT SHOW COLUMNS, INSERT ON otel.' + name + ' TO otel_writer',
    ),
  };
  verifyDiscovery(metadata, 'otel', 'otel_writer');
  expect(schemaSql()).toContain('ScopeAttributes');
  expect(markerViewsSql()).toContain('EventName');
  expect(Object.keys(tables)).toHaveLength(7);
  expect(() =>
    verifyDiscovery(
      { ...metadata, grants: [...metadata.grants, 'GRANT ALL ON *.* TO otel_writer'] },
      'otel',
      'otel_writer',
    ),
  ).toThrow();
  expect(() =>
    verifyDiscovery({ ...metadata, asyncInsert: true }, 'otel', 'otel_writer'),
  ).toThrow();
  const cols = Object.keys(tables.otel_traces);
  verifyInsert('otel', 'otel', 'otel_traces', cols);
  expect(() =>
    verifyInsert(
      'otel',
      'otel',
      'otel_traces',
      cols.filter((n) => n !== 'ScopeAttributes'),
    ),
  ).toThrow();
  Reflect.deleteProperty(metadata.tables.otel_logs, 'EventName');
  expect(() => verifyDiscovery(metadata, 'otel', 'otel_writer')).toThrow();
  expect(() => requireProtectedWriter(settings, undefined, Date.now())).toThrow();
});

const request = {
  schemaVersion: 1,
  deploymentId: 'example',
  instanceId: 'i-0123456789abcdef0',
  bootId: '0'.repeat(32),
  startId: 'start-0042',
  invocationId: '1'.repeat(32),
  processStart: '12345',
  revision: 'r0042',
  schema: 'ch-v1',
  probeId: 'a'.repeat(32),
};
it('requires seven exact projected markers and never accepts query input or stale evidence', async () => {
  const fixture = syntheticProbe(request.probeId, Date.now());
  expect(Object.keys(fixture)).toHaveLength(3);
  const rows = [
    'traces',
    'logs',
    'gauge',
    'sum',
    'histogram',
    'exponential_histogram',
    'summary',
  ].map((signal) => ({ signal, ok: 1, probe: request.probeId }));
  expect(markerQuery('otel')).not.toContain(request.probeId);
  expect(await verifyMarkers(request, 'example', async () => rows)).toMatchObject({
    verdict: 'PASS',
    probeId: request.probeId,
  });
  for (const partial of [[], rows.slice(1)])
    expect(await verifyMarkers(request, 'example', async () => partial)).toMatchObject({
      verdict: 'BLOCKED',
      reason: 'INCOMPLETE',
    });
  for (const wrong of [
    [rows[0], rows[0]],
    rows.map((r) => ({ ...r, probe: 'b'.repeat(32) })),
    [...rows, rows[0]],
    rows.map((r) => ({ ...r, ok: 0 })),
  ]) {
    expect(await verifyMarkers(request, 'example', async () => wrong)).toMatchObject({
      verdict: 'BLOCKED',
      reason: 'MISMATCH',
    });
  }
  await expect(
    verifyMarkers({ ...request, sql: 'select 1' }, 'example', async () => rows),
  ).rejects.toThrow();
  const blocked = await verifyMarkers(request, 'example', async () => {
    throw new Error('fake sensitive upstream text');
  });
  expect(JSON.stringify(blocked)).not.toContain('sensitive');
  expect(blocked.verdict).toBe('BLOCKED');
});
