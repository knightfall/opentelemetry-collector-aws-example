import { strictJson } from '../lib/releases/manifest.js';
import { Client, credentials } from '@grpc/grpc-js';
import { resolve4 } from 'node:dns/promises';
import { BlockList } from 'node:net';
import { request, Agent } from 'node:https';
import { setTimeout as wait } from 'node:timers/promises';
import { probeData, encodeExports } from '../collector/schema/probe.js';
import { signals, type Signal } from '../lib/configuration/schema.js';
import { fingerprint, privateAddress, sha256, type Plan } from './sandbox-plan.js';

export function approvedAddresses(p: Plan, alias: string[], nlb: string[]) {
  const allowed = new BlockList();
  for (const range of p.cidrs) {
    const [start, mask] = range.split('/');
    if (!start || !privateAddress(start)) throw new Error('Private range required');
    allowed.addSubnet(start, Number(mask), 'ipv4');
  }
  const expected = [...new Set(nlb)].sort();
  const resolved = [...new Set(alias)].sort();
  if (
    expected.length !== 3 ||
    expected.join(',') !== resolved.join(',') ||
    resolved.some((ip) => !privateAddress(ip) || !allowed.check(ip, 'ipv4'))
  )
    throw new Error('Incomplete or foreign NLB address set');
  return resolved;
}

type Wire = 'grpc' | 'protobuf' | 'json';
const services = { traces: 'TraceService', metrics: 'MetricsService', logs: 'LogsService' };
export function complete(reply: Buffer, json = false) {
  if (json) {
    const parsed = strictJson(reply, 4096);
    return JSON.stringify(parsed) === '{}' || JSON.stringify(parsed) === '{"partialSuccess":{}}';
  }
  return reply.length === 0 || reply.equals(Buffer.from([10, 0]));
}
function unary(client: Client, signal: Signal, body: Buffer, deadline: number) {
  return new Promise<void>((resolve, reject) => {
    const service = signal === 'traces' ? 'trace' : signal;
    client.makeUnaryRequest<Buffer, Buffer>(
      '/opentelemetry.proto.collector.' + service + '.v1.' + services[signal] + '/Export',
      (value) => value,
      (value) => value,
      body,
      { deadline },
      (error, response) => {
        if (error || !response || !complete(response)) reject(new Error('Incomplete gRPC receipt'));
        else resolve();
      },
    );
  });
}
function http(
  ip: string,
  fqdn: string,
  ca: Buffer,
  wire: Wire,
  signal: Signal,
  body: Buffer,
  deadline: number,
  agent: Agent | false = false,
) {
  const format = wire === 'json' ? 'application/json' : 'application/x-protobuf';
  return new Promise<void>((resolve, reject) => {
    const req = request(
      {
        host: ip,
        port: 4318,
        servername: fqdn,
        ca,
        method: 'POST',
        rejectUnauthorized: true,
        agent,
        minVersion: 'TLSv1.2',
        path: '/v1/' + signal,
        signal: AbortSignal.timeout(Math.max(1, deadline - Date.now())),
        headers: { host: fqdn + ':4318', 'content-type': format, 'content-length': body.length },
      },
      (res) => {
        const chunks: Buffer[] = [];
        let bytes = 0;
        res.on('data', (chunk: Buffer) => {
          bytes += chunk.length;
          if (bytes > 4096) res.destroy(new Error('Oversized response'));
          else chunks.push(chunk);
        });
        res.on('error', reject);
        res.on('end', () => {
          try {
            if (
              res.statusCode !== 200 ||
              res.headers['content-type']?.split(';')[0] !== format ||
              !complete(Buffer.concat(chunks), wire === 'json')
            )
              throw new Error();
            resolve();
          } catch {
            reject(new Error('Incomplete HTTP receipt'));
          }
        });
      },
    );
    req.on('error', reject);
    req.end(body);
  });
}

export function probeBody(id: string, now: number, wire: Wire, signal: Signal) {
  const data = probeData(id, now);
  if (wire !== 'json') return encodeExports(data)[signal];
  return Buffer.from(
    JSON.stringify(data[signal], (key, value: unknown) => {
      // OTLP JSON encodes trace and span IDs as hex.
      if (key === 'traceId' || key === 'spanId')
        return Buffer.from((value as { data: number[] }).data).toString('hex');
      return value;
    }),
  );
}

/** One deterministic marker per zone, wire format and signal. Never forward caller data. */
export async function probeOtlp(p: Plan, nlbDns: string, ca: Buffer) {
  if (sha256(ca) !== p.caSha256) throw new Error('Invalid NLB CA');
  const ips = approvedAddresses(p, await resolve4(p.fqdn), await resolve4(nlbDns));
  const ids: string[] = [];
  let sent = 0;
  for (const [zone, ip] of ips.entries()) {
    const client = new Client(ip + ':4317', credentials.createSsl(ca), {
      'grpc.ssl_target_name_override': p.fqdn,
      'grpc.default_authority': p.fqdn,
      'grpc.enable_http_proxy': 0,
      'grpc.enable_retries': 0,
      'grpc.max_receive_message_length': 4096,
    });
    try {
      for (const format of ['grpc', 'protobuf', 'json'] as const)
        for (const signal of signals) {
          const id = fingerprint({ run: p.runId, zone, format, signal }).slice(0, 32);
          const data = probeBody(id, Date.now(), format, signal);
          if (data.length > p.quotas.maxBytesPerSecond)
            throw new Error('Marker over approved rate');
          const deadline = Math.min(Date.now() + 5000, Date.parse(p.stopper.at));
          if (deadline <= Date.now()) throw new Error('Traffic window closed');
          if (format === 'grpc') await unary(client, signal, data, deadline);
          else await http(ip, p.fqdn, ca, format, signal, data, deadline);
          sent += data.length;
          ids.push(id);
          await wait(
            Math.ceil(
              1000 *
                Math.max(
                  1 / p.quotas.maxRequestsPerSecond,
                  data.length / p.quotas.maxBytesPerSecond,
                ),
            ),
          );
        }
    } finally {
      client.close();
    }
  }
  return { cohort: fingerprint(ids), requests: ids.length, bytes: sent };
}

/** Keep each transport pinned to a certificate name and independently approved private address. */
export function loadClient(
  ip: string,
  fqdn: string,
  ca: Buffer,
  wire: 'grpc' | 'protobuf',
  connections: number,
) {
  if (!privateAddress(ip) || !Number.isSafeInteger(connections) || connections < 1)
    throw new Error('Expected private address');
  const agent =
    wire === 'protobuf'
      ? new Agent({ keepAlive: true, maxSockets: connections, maxTotalSockets: connections })
      : false;
  const grpc =
    wire === 'grpc'
      ? new Client(ip + ':4317', credentials.createSsl(ca), {
          'grpc.ssl_target_name_override': fqdn,
          'grpc.default_authority': fqdn,
          'grpc.enable_http_proxy': 0,
          'grpc.enable_retries': 0,
          'grpc.max_receive_message_length': 4096,
        })
      : undefined;
  return {
    send(signal: Signal, body: Buffer, deadline: number) {
      if (Date.now() >= deadline) throw new Error('Load deadline');
      return grpc
        ? unary(grpc, signal, body, deadline)
        : http(ip, fqdn, ca, wire, signal, body, deadline, agent);
    },
    close() {
      grpc?.close();
      if (agent) agent.destroy();
    },
  };
}
