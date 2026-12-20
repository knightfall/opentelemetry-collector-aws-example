// Test-only address and authentication substitutions. Never imported by a staging or activation path.
import { parseGraph, asYaml } from './graph.js';
import { validate } from '../../lib/configuration/schema.js';
import { z } from 'zod';

const port = z.int().positive().max(65535);
const local = z.strictObject({
  clickhouse: port.optional(),
  brokers: z.array(port).optional(),
  caFile: z.string().optional(),
  tlsServerName: z.enum(['localhost', 'wrong.invalid']).optional(),
  grpc: port,
  http: port,
  health: port,
  metrics: port,
});
export type LocalEndpoints = z.infer<typeof local>;
export function renderLoopback(yaml: string, input: LocalEndpoints): string {
  const options = validate(local, input, 'loopback');
  const graph = parseGraph(yaml);
  const writer = graph.exporters['clickhouse/main'];
  if (writer) {
    if (!options.clickhouse) throw new Error('Local writer target required');
    writer.endpoint = 'tcp://127.0.0.1:' + options.clickhouse;
    writer.tls = {
      ...(writer.tls as object),
      server_name_override: options.tlsServerName ?? 'localhost',
      ...(options.caFile && { ca_file: options.caFile }),
    };
  }
  for (const [name, component] of Object.entries({ ...graph.receivers, ...graph.exporters })) {
    if (!name.startsWith('kafka/')) continue;
    if (!options.brokers?.length || !options.caFile)
      throw new Error('Isolated test brokers required');
    component.brokers = options.brokers.map((n) => '127.0.0.1:' + n);
    component.tls = {
      insecure: false,
      insecure_skip_verify: false,
      ca_file: options.caFile,
      server_name_override: 'localhost',
    };
    component.auth = {
      sasl: {
        mechanism: 'PLAIN',
        username: '${env:LOCAL_KAFKA_USER}',
        password: '${env:LOCAL_KAFKA_PASSWORD}',
      },
    };
  }
  const receiver = graph.receivers.otlp;
  if (receiver) {
    const protocols = receiver.protocols as {
      grpc?: Record<string, unknown>;
      http: Record<string, unknown>;
    };
    if (protocols.grpc) {
      protocols.grpc.endpoint = '127.0.0.1:' + options.grpc;
      protocols.http.endpoint = '127.0.0.1:' + options.http;
    }
  }
  graph.extensions.health_check!.endpoint = '127.0.0.1:' + options.health;
  graph.service.telemetry.metrics = {
    level: 'normal',
    readers: [{ pull: { exporter: { prometheus: { host: '127.0.0.1', port: options.metrics } } } }],
  };
  return asYaml(graph);
}
