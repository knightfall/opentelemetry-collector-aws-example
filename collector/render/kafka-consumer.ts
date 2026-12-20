import { signals, type Settings } from '../../lib/configuration/schema.js';
import { asYaml } from './graph.js';
import { kafkaConnection } from './kafka-producer.js';
import { enabledRoles, exporterIds, exportersFor, groupId } from './routes.js';
import {
  healthCheck,
  memoryLimiter,
  telemetry,
  type ComponentMap,
  type Pipelines,
} from './receiver.js';

function routeCheck(route: 'a' | 'b') {
  const values = 'otelcol.client.metadata["otelcol.route.' + route + '"]';
  const condition =
    values +
    ' == nil or Len(' +
    values +
    ') != 1 or (' +
    values +
    '[0] != "0" and ' +
    values +
    '[0] != "1")';
  // Deliberately raise a propagated transform error on malformed metadata. The raw record
  // guard is still mandatory because case folding may have hidden conflicting headers.
  const statement =
    'set(resource.cache["invalid_route"], ParseJSON("invalid_route_' +
    route +
    '")) where ' +
    condition;
  const transform = [{ context: 'resource', statements: [statement] }];
  const filter = [{ context: 'resource', conditions: [values + '[0] == "0"'] }];
  return {
    ['transform/validate_' + route]: {
      error_mode: 'propagate',
      trace_statements: transform,
      metric_statements: transform,
      log_statements: transform,
    },
    ['filter/route_' + route]: {
      error_mode: 'propagate',
      trace_conditions: filter,
      metric_conditions: filter,
      log_conditions: filter,
    },
  };
}

export function renderMskEgress(settings: Settings, brokers: readonly string[]): string {
  const connection = kafkaConnection(settings, brokers);
  const receivers: ComponentMap = {};
  const processors: ComponentMap = { memory_limiter: memoryLimiter(true) };
  const pipelines: Pipelines = {};
  const routes = enabledRoles(settings);
  for (const route of routes) if (route !== 'main') Object.assign(processors, routeCheck(route));
  for (const signal of signals) {
    for (const route of routes) {
      const id = 'kafka/' + route + '_' + signal;
      receivers[id] = {
        ...connection,
        group_id: groupId(settings.deploymentId, route, signal),
        [signal]: { topics: [settings.deploymentId + '.' + signal], encoding: 'otlp_proto' },
        initial_offset: 'earliest',
        autocommit: { enable: true, interval: '1s' },
        message_marking: { after: true, on_error: false, on_permanent_error: false },
        partition_processing: {
          independent: true,
          max_prefetch: { batches: 1 },
          max_in_flight: { records: 1 },
        },
        error_backoff: {
          enabled: true,
          initial_interval: '1s',
          max_interval: '5s',
          max_elapsed_time: '0s',
        },
        header_extraction: { extract_headers: false },
        max_fetch_size: 8388608,
      };
      pipelines[signal + '/' + route] = {
        receivers: [id],
        processors: [
          'memory_limiter',
          ...(route === 'main' ? [] : ['transform/validate_' + route, 'filter/route_' + route]),
        ],
        exporters: [exporterIds[route]],
      };
    }
  }
  return asYaml({
    extensions: { health_check: healthCheck() },
    receivers,
    processors,
    exporters: exportersFor(settings),
    service: { extensions: ['health_check'], telemetry: telemetry(), pipelines },
  });
}
