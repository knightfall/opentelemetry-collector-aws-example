import { isDeepStrictEqual } from 'node:util';
import { signals, type Settings } from '../../lib/configuration/schema.js';
import { validateSettings } from '../../lib/configuration/resolve.js';
import type { BufferPlan } from '../../lib/types.js';
import { asYaml, parseGraph } from './graph.js';
import {
  healthCheck,
  ingressReceivers,
  ingressPipelines,
  memoryLimiter,
  telemetry,
  verifyIngress,
  type Pipelines,
} from './receiver.js';
import { exporterIds, exportersFor, queueId, roles } from './routes.js';
import { delivery, verifyWriterGraph } from './clickhouse.js';

const storage = () => ({
  directory: '${env:OTEL_WAL_DIRECTORY}',
  create_directory: false,
  fsync: true,
  recreate: false,
});
const extensions = () => ({ health_check: healthCheck(), 'file_storage/wal': storage() });
export function renderEbs(input: Settings, buffer: BufferPlan): string {
  const s = validateSettings(input);
  if (s.durability !== 'ebs' || buffer.durability !== 'ebs') throw new Error('Expected EBS');
  const queue = buffer.queueBytesPerSignal;
  if (
    !Number.isSafeInteger(queue) ||
    !Number.isSafeInteger(buffer.walGiB) ||
    buffer.walGiB <= 0 ||
    s.wal.maxGiB !== buffer.maxWalGiB ||
    buffer.walGiB > buffer.maxWalGiB ||
    (queue * s.routes.length * signals.length * s.wal.physicalMultiplier) / 2 ** 30 +
      s.wal.reserveGiB >
      buffer.maxWalGiB
  ) {
    throw new Error('Unsafe WAL queue cap');
  }
  const exporters = exportersFor(s, queue);
  const yaml = asYaml({
    extensions: extensions(),
    receivers: ingressReceivers(true),
    processors: { memory_limiter: memoryLimiter() },
    exporters,
    service: {
      extensions: Object.keys(extensions()),
      telemetry: telemetry(),
      pipelines: ingressPipelines(Object.keys(exporters), true),
    },
  });
  const checked = parseGraph(yaml);
  verifyIngress(checked.receivers, checked.service.pipelines, Object.keys(exporters), true);
  verifyWriterGraph(s, checked.exporters['clickhouse/main'], queue);
  return yaml;
}

/** The caller verifies the original manifest, approved same-AZ clone and current permit before use. */
export function replayGraph(originalYaml: string, authorizedQueueIds: readonly string[]) {
  const graph = parseGraph(originalYaml);
  if (
    !isDeepStrictEqual(graph.extensions, extensions()) ||
    !isDeepStrictEqual(graph.processors, { memory_limiter: memoryLimiter() }) ||
    !isDeepStrictEqual(graph.service.telemetry, telemetry()) ||
    !isDeepStrictEqual(graph.service.extensions, Object.keys(extensions()))
  )
    throw new Error('Incompatible queue layout');
  const ids = Object.keys(graph.exporters);
  const original = roles.filter((r) => ids.includes(exporterIds[r]));
  if (!original.includes('main') || original.length !== ids.length)
    throw new Error('Unknown queue identity');
  verifyIngress(
    graph.receivers,
    graph.service.pipelines,
    original.map((r) => exporterIds[r]),
    true,
  );
  const allowed = new Set(authorizedQueueIds);
  if (!allowed.size || allowed.size !== authorizedQueueIds.length)
    throw new Error('Invalid replay set');
  const pipelines: Pipelines = {};
  const exporters: typeof graph.exporters = {};
  for (const signal of signals) {
    const selected: string[] = [];
    for (const role of original) {
      if (!allowed.delete(queueId(role, signal))) continue;
      const id = exporterIds[role];
      const exporter = graph.exporters[id]!;
      const queue = exporter.sending_queue as { queue_size?: number } | undefined;
      const trusted = delivery(queue?.queue_size);
      if (
        !queue?.queue_size ||
        !isDeepStrictEqual(queue, trusted.sending_queue) ||
        !isDeepStrictEqual(exporter.retry_on_failure, trusted.retry_on_failure)
      )
        throw new Error('Invalid WAL queue');
      exporters[id] = exporter;
      selected.push(id);
    }
    if (selected.length)
      pipelines[signal] = {
        receivers: ['otlp'],
        processors: ['memory_limiter'],
        exporters: selected,
      };
  }
  if (allowed.size || !Object.keys(pipelines).length)
    throw new Error('Queue absent from historical graph');
  return asYaml({
    ...graph,
    exporters,
    receivers: {
      otlp: {
        protocols: {
          http: {
            endpoint: '127.0.0.1:14320',
            include_metadata: false,
            max_request_body_size: 4194304,
            compression_algorithms: ['', 'gzip'],
          },
        },
      },
    },
    service: { ...graph.service, pipelines },
  });
}
