import { expect, it, vi } from 'vitest';
import { renderMskEgress } from '../../collector/render/kafka-consumer.js';
import {
  PartitionDelivery,
  type DeliveryHooks,
} from '../../collector/render/partition-delivery.js';
import { parseGraph } from '../../collector/render/graph.js';
import { renderCollector } from '../../collector/render/index.js';
import { enabledRoles, exporterIds } from '../../collector/render/routes.js';
import { syntheticProbe } from '../../collector/schema/probe.js';
import { signals } from '../../lib/configuration/schema.js';
import { variants } from '../../lib/releases/manifest.js';
import { settingsFor } from '../fixtures/services.js';
import { DispositionGuard } from '../../scripts/ubuntu/delivery.js';

const brokers = ['b-1.example.invalid:9098'];
for (const variant of variants)
  it('uses stable groups and synchronous, filtered pipelines for ' + variant, () => {
    const { settings, buffer } = settingsFor('msk', variant);
    const yaml = renderMskEgress(settings, brokers);
    expect(renderCollector(settings, { role: 'egress', buffer, brokers })).toBe(yaml);
    const graph = parseGraph(yaml);
    const roles = enabledRoles(settings);
    expect(Object.keys(graph.receivers)).toHaveLength(roles.length * 3);
    expect(Object.keys(graph.exporters)).toHaveLength(roles.length);
    expect(graph.processors.memory_limiter).toMatchObject({
      limit_mib: 16384,
      spike_limit_mib: 4096,
    });
    for (const signal of signals)
      for (const role of roles) {
        const receiver = 'kafka/' + role + '_' + signal;
        expect(graph.receivers[receiver]).toMatchObject({
          brokers,
          group_id: 'example.' + role + '.' + signal,
          [signal]: { topics: ['example.' + signal], encoding: 'otlp_proto' },
          initial_offset: 'earliest',
          autocommit: { enable: true, interval: '1s' },
          message_marking: { after: true, on_error: false, on_permanent_error: false },
          partition_processing: {
            independent: true,
            max_prefetch: { batches: 1 },
            max_in_flight: { records: 1 },
          },
          header_extraction: { extract_headers: false },
          max_fetch_size: 8388608,
          error_backoff: { enabled: true, max_elapsed_time: '0s' },
        });
        expect(graph.service.pipelines[signal + '/' + role]).toEqual({
          receivers: [receiver],
          exporters: [exporterIds[role]],
          processors: [
            'memory_limiter',
            ...(role === 'main' ? [] : ['transform/validate_' + role, 'filter/route_' + role]),
          ],
        });
        expect(graph.exporters[exporterIds[role]]).toMatchObject({
          sending_queue: { enabled: false },
          retry_on_failure: { enabled: false },
        });
      }
    if (variant === '01') {
      expect(Object.keys(graph.service.pipelines)).toHaveLength(6);
      expect(yaml).not.toMatch(/14318|example\.a\.|route_a|route\.a/);
    }
  });

const event = {
  deploymentId: 'example',
  topic: 'example.logs',
  topicId: 'uuid',
  group: 'example.a.logs',
  clusterArn: 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/otel-example/1234',
  partition: 0,
  memberId: 'member',
  startId: 'start',
  bootId: 'boot',
  eventId: 'assigned',
  operation: 'assign' as const,
  routeGeneration: 2,
  sequence: 1,
};
const record = {
  topic: 'example.logs',
  topicId: 'uuid',
  partition: 0,
  offset: '21',
  value: syntheticProbe('d'.repeat(32), Date.now()).logs,
  headers: [
    { key: 'otelcol.route.a', value: Buffer.from('1') },
    { key: 'otelcol.route.b', value: Buffer.from('0') },
  ],
};
function fixture(options: Partial<DeliveryHooks> = {}) {
  const hooks: DeliveryHooks = {
    pause: vi.fn(),
    journal: vi.fn(),
    resume: vi.fn(),
    mark: vi.fn(),
    decode: vi.fn(() => [1]),
    deliver: vi.fn(async () => 'delivered' as const),
    submit: vi.fn(
      async (e) =>
        ({
          epoch: 1,
          status: e.operation === 'claim' ? 'send' : e.operation === 'settle' ? 'mark' : 'granted',
        }) as const,
    ),
    ...options,
  };
  const guard = new PartitionDelivery(hooks);
  guard.callback(event);
  return { guard, hooks };
}
it('uses one monotonic attempt sequence per granted epoch across retries and marked offsets', async () => {
  const calls: string[] = [];
  let epoch = 1;
  const client = new DispositionGuard({ ...event, routes: ['a'] }, async (input) => {
    const e = input as { operation: string; attemptId: string; result?: string };
    if (e.operation === 'claim') calls.push(e.attemptId);
    return {
      epoch,
      status:
        e.operation === 'assign'
          ? 'granted'
          : e.operation === 'claim'
            ? 'send'
            : e.result === 'retryable'
              ? 'retry'
              : 'mark',
    };
  });
  let retry = true;
  const { guard } = fixture({
    submit: (input) => client.submit(input),
    deliver: async () => (retry ? 'retryable' : 'delivered'),
  });
  await guard.reconcile('21');
  expect(await guard.process(record)).toBe('retry');
  retry = false;
  expect(await guard.process(record)).toBe('marked');
  expect(await guard.process({ ...record, offset: '22' })).toBe('marked');
  epoch++;
  guard.callback({ ...event, eventId: 'reassigned', sequence: 2 });
  await guard.reconcile('23');
  expect(await guard.process({ ...record, offset: '23' })).toBe('marked');
  expect(calls.map((id) => id.split('-').slice(0, 3).join('-'))).toEqual([
    'claim-1-1',
    'claim-1-2',
    'claim-1-3',
    'claim-2-1',
  ]);
});
it('keeps rebalance callbacks synchronous, pauses before submitting, claims before delivery and settles before marking', async () => {
  const { guard, hooks } = fixture();
  expect(hooks.pause).toHaveBeenCalledTimes(1);
  expect(hooks.journal).toHaveBeenCalledWith(event);
  expect(hooks.submit).not.toHaveBeenCalled();
  await guard.reconcile('21');
  expect(hooks.resume).toHaveBeenCalledOnce();
  expect(await guard.process(record)).toBe('marked');
  expect(hooks.submit).toHaveBeenNthCalledWith(
    2,
    expect.objectContaining({ offset: '21', epoch: 1, operation: 'claim' }),
  );
  expect(hooks.submit).toHaveBeenNthCalledWith(
    3,
    expect.objectContaining({ offset: '21', result: 'delivered' }),
  );
  expect(hooks.mark).toHaveBeenCalledWith('21');
  await expect(guard.process({ ...record, offset: '23' })).rejects.toThrow();
});
it('settles confirmed exclusions without exporting, reuses recorded successes, and refuses malformed raw input', async () => {
  const disabled = fixture();
  await disabled.guard.reconcile('21');
  expect(
    await disabled.guard.process({
      ...record,
      headers: record.headers.map((h) => ({ ...h, value: Buffer.from('0') })),
    }),
  ).toBe('marked');
  expect(disabled.hooks.deliver).not.toHaveBeenCalled();
  expect(disabled.hooks.submit).toHaveBeenLastCalledWith(
    expect.objectContaining({ result: 'excluded' }),
  );
  const already = fixture({
    submit: async (e) => ({ epoch: 1, status: e.operation === 'assign' ? 'granted' : 'mark' }),
  });
  await already.guard.reconcile('21');
  expect(await already.guard.process(record)).toBe('marked');
  expect(already.hooks.deliver).not.toHaveBeenCalled();
  for (const raw of [
    { ...record, headers: [] },
    { ...record, value: Buffer.alloc(0) },
    { ...record, topic: 'example.traces' },
    {
      ...record,
      headers: [...record.headers, { key: 'OTELCOL.route.a', value: Buffer.from('1') }],
    },
  ]) {
    const { guard, hooks } = fixture();
    await guard.reconcile('21');
    await expect(guard.process(raw)).rejects.toThrow();
    expect(hooks.deliver).not.toHaveBeenCalled();
    expect(hooks.mark).not.toHaveBeenCalled();
  }
  const empty = fixture({ decode: () => [1, 0] });
  await empty.guard.reconcile('21');
  await expect(empty.guard.process(record)).rejects.toThrow();
});
it('does not mark, settle or reassign after a racing revocation or lost claim', async () => {
  const delayed = Promise.withResolvers<'delivered'>();
  const { guard, hooks } = fixture({ deliver: () => delayed.promise });
  await guard.reconcile('21');
  const pending = guard.process(record);
  await Promise.resolve();
  guard.callback({ ...event, operation: 'revoke', eventId: 'revoke', sequence: 2 });
  delayed.resolve('delivered');
  await expect(pending).rejects.toThrow();
  expect(hooks.mark).not.toHaveBeenCalled();
  const lost = fixture({
    submit: async (e) => {
      if (e.operation === 'claim') throw new Error('unavailable');
      return { status: 'granted', epoch: 1 };
    },
  });
  await lost.guard.reconcile('21');
  await expect(lost.guard.process(record)).rejects.toThrow();
  await expect(lost.guard.process(record)).rejects.toThrow();
  expect(lost.hooks.deliver).not.toHaveBeenCalled();
});
