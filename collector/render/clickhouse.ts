import { isDeepStrictEqual } from 'node:util';
import type { Settings } from '../../lib/configuration/schema.js';
import { validateSettings } from '../../lib/configuration/resolve.js';
import { metricFamilies } from '../schema/ddl.js';

export function delivery(queueBytes?: number) {
  if (queueBytes === undefined)
    return {
      timeout: '10s',
      sending_queue: { enabled: false },
      retry_on_failure: { enabled: false },
    };
  if (!Number.isSafeInteger(queueBytes) || queueBytes < 4194304)
    throw new Error('Invalid persistent queue cap');
  return {
    timeout: '10s',
    retry_on_failure: {
      enabled: true,
      initial_interval: '1s',
      max_interval: '30s',
      max_elapsed_time: '0s',
    },
    sending_queue: {
      enabled: true,
      storage: 'file_storage/wal',
      sizer: 'bytes',
      queue_size: queueBytes,
      num_consumers: 4,
      wait_for_result: false,
      block_on_overflow: false,
      batch: { sizer: 'bytes', min_size: 524288, max_size: 4194304, flush_timeout: '1s' },
    },
  };
}
export function clickHouseExporter(input: Settings, queueBytes?: number) {
  const settings = validateSettings(input);
  if (settings.durability === 'msk' && queueBytes !== undefined)
    throw new Error('MSK egress must remain synchronous');
  const { endpoint, database, schemaVersion } = settings.exporters.clickhouse;
  if (schemaVersion !== 'ch-v1') throw new Error('Unqualified ClickHouse schema');
  return {
    endpoint,
    connection_params: { secure: 'true' },
    tls: {
      server_name_override: new URL(endpoint).hostname,
      min_version: '1.2',
      insecure: false,
      insecure_skip_verify: false,
    },
    username: '${env:CLICKHOUSE_USERNAME}',
    password: '${env:CLICKHOUSE_PASSWORD}',
    database,
    create_schema: false,
    async_insert: false,
    logs_table_name: 'otel_logs',
    traces_table_name: 'otel_traces',
    metrics_tables: Object.fromEntries(
      metricFamilies.map((family) => [family, { name: 'otel_metrics_' + family }]),
    ),
    ...delivery(queueBytes),
  };
}

export function verifyWriterGraph(settings: Settings, graph: unknown, queueBytes?: number) {
  if (!isDeepStrictEqual(graph, clickHouseExporter(settings, queueBytes)))
    throw new Error('Unapproved writer graph');
}
