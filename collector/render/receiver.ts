import { isDeepStrictEqual } from 'node:util';
import { signals } from '../../lib/configuration/schema.js';
import { workerMemoryMiB } from '../../lib/constructs/broker-policy.js';

export type Pipeline = { receivers: string[]; processors: string[]; exporters: string[] };
export type Pipelines = Record<string, Pipeline>;
export type ComponentMap = Record<string, unknown>;

export function ingressReceivers(probes: boolean): ComponentMap {
  const tls = {
    cert_file: '${env:OTEL_TLS_CERT_FILE}',
    key_file: '${env:OTEL_TLS_KEY_FILE}',
    min_version: '1.2',
  };
  return {
    otlp: {
      protocols: {
        grpc: {
          endpoint: '${env:OTEL_PRIVATE_IP}:4317',
          tls,
          include_metadata: false,
          max_recv_msg_size_mib: 4,
          keepalive: {
            server_parameters: { max_connection_age: '120s', max_connection_age_grace: '20s' },
          },
        },
        http: {
          endpoint: '${env:OTEL_PRIVATE_IP}:4318',
          tls: { ...tls },
          include_metadata: false,
          max_request_body_size: 4194304,
          compression_algorithms: ['', 'gzip'],
        },
      },
    },
    ...(probes && {
      'otlp/probe': {
        protocols: {
          grpc: { endpoint: '127.0.0.1:14317', include_metadata: false, max_recv_msg_size_mib: 4 },
        },
      },
    }),
  };
}

export function ingressPipelines(exporters: string[], probes: boolean): Pipelines {
  const result: Pipelines = {};
  for (const signal of signals) {
    result[signal] = {
      receivers: ['otlp'],
      processors: ['memory_limiter'],
      exporters: [...exporters],
    };
    if (probes)
      result[signal + '/probe'] = {
        receivers: ['otlp/probe'],
        processors: ['memory_limiter'],
        exporters: ['clickhouse/main'],
      };
  }
  return result;
}
export function verifyIngress(
  receivers: unknown,
  pipelines: unknown,
  exporters: string[],
  probes: boolean,
) {
  if (
    !isDeepStrictEqual(receivers, ingressReceivers(probes)) ||
    !isDeepStrictEqual(pipelines, ingressPipelines(exporters, probes))
  )
    throw new Error('Unexpected receiver or probe routing');
}
export function memoryLimiter(worker = false) {
  return {
    check_interval: '1s',
    limit_mib: worker ? workerMemoryMiB.hard : 2048,
    spike_limit_mib: worker ? workerMemoryMiB.spike : 512,
  };
}
export const healthCheck = () => ({ endpoint: '127.0.0.1:13133', path: '/healthz' });
export const telemetry = () => ({
  logs: { level: 'info', encoding: 'json' },
  metrics: {
    level: 'normal',
    readers: [{ pull: { exporter: { prometheus: { host: '127.0.0.1', port: 8888 } } } }],
  },
});
