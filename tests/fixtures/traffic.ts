import { Client, credentials, Metadata } from '@grpc/grpc-js';
import { Agent, request } from 'node:https';
import { readFileSync } from 'node:fs';
import { gzipSync } from 'node:zlib';
import { encodeExports, probeData } from '../../collector/schema/probe.js';
import type { Signal } from '../../lib/configuration/schema.js';
import { LocalRun, localhost } from './local.js';

export const transports = ['grpc', 'http-protobuf', 'http-json'] as const;
export type Transport = (typeof transports)[number];
type SendOptions = {
  gzip?: boolean;
  timeout?: number;
  override?: Buffer;
  type?: string;
  spoof?: boolean;
  fresh?: boolean;
  observeHttpStatus?: (status: number) => void;
};
export type Result = 'accepted' | 'refused' | 'partial' | 'unknown';
const services = {
  traces: 'trace.v1.TraceService',
  metrics: 'metrics.v1.MetricsService',
  logs: 'logs.v1.LogsService',
};

export function requestData(id: string, signal: Signal, transport: Transport, time: number) {
  const data = probeData(id, time);
  if (transport !== 'http-json') return encodeExports(data)[signal];
  // The OTLP JSON mapping uses hexadecimal trace and span IDs and decimal-string timestamps.
  return Buffer.from(
    JSON.stringify(data[signal], (key, value: unknown) => {
      if (
        (key === 'traceId' || key === 'spanId') &&
        value &&
        typeof value === 'object' &&
        'data' in value
      ) {
        return Buffer.from(value.data as number[]).toString('hex');
      }
      return value;
    }),
  );
}
export function paddedLog(id: string, size: number) {
  const data = probeData(id, Date.now());
  const body = data.logs.resourceLogs[0]!.scopeLogs[0]!.logRecords[0]!.body;
  let length = size - 256;
  for (let i = 0; i < 4; i++) {
    body.stringValue = 'x'.repeat(length);
    const payload = encodeExports(data).logs;
    if (payload.length === size) return payload;
    length += size - payload.length;
  }
  throw new Error('Invalid fixture size');
}
function outcome(response: Buffer, format: Transport): Result {
  if (format !== 'http-json')
    return response.length === 0 || response.equals(Buffer.from([10, 0])) ? 'accepted' : 'partial';
  try {
    const value: unknown = JSON.parse(response.toString('utf8'));
    if (!value || typeof value !== 'object') return 'unknown';
    return JSON.stringify(value) === '{}' || JSON.stringify(value) === '{"partialSuccess":{}}'
      ? 'accepted'
      : 'partial';
  } catch {
    return 'unknown';
  }
}

export class Traffic {
  private readonly agent = new Agent({ keepAlive: true, maxSockets: 24 });
  private readonly clients = new Map<boolean, Client>();
  private readonly ca: Buffer;
  constructor(
    run: LocalRun,
    private readonly endpoints: { grpc: number; http: number },
  ) {
    this.ca = readFileSync(run.ca);
    run.defer(async () => {
      this.agent.destroy();
      for (const client of this.clients.values()) client.close();
    });
  }
  private client(gzip: boolean) {
    return new Client(localhost + ':' + this.endpoints.grpc, credentials.createSsl(this.ca), {
      'grpc.ssl_target_name_override': 'localhost',
      'grpc.default_authority': 'localhost',
      'grpc.enable_http_proxy': 0,
      'grpc.enable_retries': 0,
      'grpc.default_compression_algorithm': gzip ? 2 : 0,
      'grpc.max_receive_message_length': 8192,
    });
  }
  send(signal: Signal, id: string, transport: Transport, opts: SendOptions = {}): Promise<Result> {
    const payload = opts.override ?? requestData(id, signal, transport, Date.now());
    const timeout = opts.timeout ?? 8000;
    const spoof = opts.spoof
      ? { 'otelcol.route.a': '1', 'otelcol.route.b': '0', 'x-service-key': 'spoofed' }
      : undefined;
    if (transport === 'grpc') {
      const compressed = opts.gzip === true;
      const client =
        (opts.fresh ? undefined : this.clients.get(compressed)) ?? this.client(compressed);
      if (!opts.fresh) this.clients.set(compressed, client);
      const meta = new Metadata();
      if (spoof) for (const [key, value] of Object.entries(spoof)) meta.set(key, value);
      return new Promise((resolve) => {
        client.makeUnaryRequest<Buffer, Buffer>(
          '/opentelemetry.proto.collector.' + services[signal] + '/Export',
          (input) => input,
          (input) => input,
          payload,
          meta,
          { deadline: Date.now() + timeout },
          (error, body) => {
            if (opts.fresh) client.close();
            if (error) resolve([3, 8, 16].includes(error.code) ? 'refused' : 'unknown');
            else resolve(body ? outcome(body, transport) : 'unknown');
          },
        );
      });
    }
    const data = opts.gzip ? gzipSync(payload) : payload;
    return new Promise((resolve) => {
      const req = request(
        {
          hostname: localhost,
          port: this.endpoints.http,
          path: '/v1/' + signal,
          method: 'POST',
          servername: 'localhost',
          rejectUnauthorized: true,
          ca: this.ca,
          minVersion: 'TLSv1.2',
          agent: opts.fresh ? false : this.agent,
          signal: AbortSignal.timeout(timeout),
          headers: {
            'content-type':
              opts.type ??
              (transport === 'http-protobuf' ? 'application/x-protobuf' : 'application/json'),
            'content-length': data.length,
            ...(opts.gzip && { 'content-encoding': 'gzip' }),
            ...spoof,
          },
        },
        (response) => {
          const chunks: Buffer[] = [];
          let bytes = 0;
          response.on('data', (chunk: Buffer) => {
            bytes += chunk.length;
            if (bytes > 8192) response.destroy();
            else chunks.push(chunk);
          });
          response.on('error', () => resolve('unknown'));
          response.once('end', () => {
            if (response.statusCode !== undefined) opts.observeHttpStatus?.(response.statusCode);
            if (response.statusCode !== 200)
              return resolve((response.statusCode ?? 500) < 500 ? 'refused' : 'unknown');
            resolve(outcome(Buffer.concat(chunks), transport));
          });
        },
      );
      req.once('error', () => resolve('unknown'));
      req.end(data);
    });
  }
}
