import { createServer } from 'node:https';
import { once } from 'node:events';
import { randomBytes } from 'node:crypto';
import { gunzipSync, gzipSync } from 'node:zlib';
import { readFileSync } from 'node:fs';
import protobuf from 'protobufjs';
import { loadTargets, startForwarder } from '../../collector/forwarder/server.js';
import { metricFamilies } from '../../collector/schema/ddl.js';
import type { Target } from '../../collector/forwarder/url.js';
import { signals, type Signal } from '../../lib/configuration/schema.js';
import type { Variant } from '../../lib/releases/manifest.js';
import { LocalRun, localhost } from './local.js';
import { FaultProxy } from './proxy.js';

type Optional = 'a' | 'b';
type MetricFamily = (typeof metricFamilies)[number];
export type SinkReceipt = {
  signal: Signal;
  id: string;
  count: number;
  time: number;
  families?: readonly MetricFamily[];
};
export type Reply =
  | 'success'
  | 'timeout'
  | 'reject'
  | 'retry'
  | 'redirect'
  | 'partial'
  | 'malformed'
  | 'drop-after-write'
  | 'delay';
const wire = protobuf.parse(
  `syntax = "proto3";
message Value { string stringValue=1; }
message Attr { string key=1; Value value=2; }
message Resource { repeated Attr attributes=1; }
message Scope { repeated bytes records=2; }
message Entry { Resource resource=1; repeated Scope scopes=2; }
message Request { repeated Entry entries=1; }
message Points { repeated bytes points=1; }
message Metric {
 string name=1;
 repeated Points gauge=5; repeated Points sum=7; repeated Points histogram=9;
 repeated Points exponentialHistogram=10; repeated Points summary=11;
}
`,
).root;
const envelope = wire.lookupType('Request');
const metric = wire.lookupType('Metric');

function resources(data: Uint8Array) {
  const msg = envelope.toObject(envelope.decode(data)) as {
    entries?: {
      resource?: { attributes?: { key: string; value?: { stringValue?: string } }[] };
      scopes?: { records?: Uint8Array[] }[];
    }[];
  };
  if (!msg.entries?.length) throw new Error('Missing synthetic resource');
  return msg.entries.map((entry) => {
    const keys = entry.resource?.attributes?.filter((a) => a.key === 'example.probe.id');
    const id = keys?.[0]?.value?.stringValue;
    if (keys?.length !== 1 || !id || !/^[a-f0-9]{32}$/.test(id))
      throw new Error('Unrecognized synthetic payload');
    return { id, scopes: entry.scopes };
  });
}

export function readIds(data: Uint8Array) {
  return resources(data).map((entry) => entry.id);
}

// Decode each metric's wire type and each data point independently. A
// duplicate cannot replace a different family or supply another ID's point.
function pointFamilies(record: Uint8Array): MetricFamily[] {
  const decoded = metric.toObject(metric.decode(record)) as {
    name?: string;
    [key: string]: unknown;
  };
  const groups = metricFamilies.flatMap((family) => {
    const field = family === 'exponential_histogram' ? 'exponentialHistogram' : family;
    const values = decoded[field] as { points?: Uint8Array[] }[] | undefined;
    return (values ?? []).map((value) => ({ family, count: value.points?.length }));
  });
  const group = groups[0];
  if (groups.length !== 1 || !group?.count || decoded.name !== 'example.probe.' + group.family)
    throw new Error('Invalid synthetic metric');
  return Array<MetricFamily>(group.count).fill(group.family);
}

export function readSinkReceipts(signal: Signal, data: Uint8Array, time: number): SinkReceipt[] {
  return resources(data).map(({ id, scopes }) => {
    const records = scopes?.flatMap((scope) => scope.records ?? []);
    if (!records?.length) throw new Error('Empty synthetic resource');
    if (signal !== 'metrics') return { signal, id, count: records.length, time };
    const families = records.flatMap(pointFamilies);
    return { signal, id, count: families.length, time, families };
  });
}
export class Recorder {
  credential = randomBytes(18).toString('hex');
  readonly accepted: SinkReceipt[] = [];
  readonly attempts: SinkReceipt[] = [];
  readonly rejected: SinkReceipt[] = [];
  readonly byId = new Map<string, Reply>();
  authFailures = 0;
  reply: Reply = 'success';
  redirectPort = 0;
  private readonly held: (() => void)[] = [];
  constructor(readonly role: Optional) {}
  release() {
    for (const send of this.held.splice(0)) send();
  }
  async listen(run: LocalRun) {
    const server = createServer(
      { cert: readFileSync(run.cert), key: readFileSync(run.key), minVersion: 'TLSv1.2' },
      (req, res) => {
        const data: Buffer[] = [];
        req.on('data', (chunk: Buffer) => data.push(chunk));
        req.on('error', () => res.destroy());
        req.once('end', () => {
          const signal = signals.find(
            (signal) =>
              req.url ===
              (this.role === 'a'
                ? '/t%2Fnant/v1/' + signal + '?key=' + this.credential + '&second=1'
                : '/tenant/v1/' + signal),
          );
          const authenticated =
            this.role === 'a'
              ? !req.headers['x-service-key'] &&
                req.headers.authorization ===
                  'Basic ' + Buffer.from('service:' + this.credential).toString('base64')
              : req.headers.authorization === 'Bearer ' + this.credential &&
                req.headers['x-service-key'] === this.credential;
          if (
            !signal ||
            !authenticated ||
            req.method !== 'POST' ||
            req.headers['content-type'] !== 'application/x-protobuf'
          ) {
            this.authFailures++;
            res.writeHead(401).end();
            return;
          }
          let entries: SinkReceipt[];
          try {
            const body = Buffer.concat(data);
            const payload =
              req.headers['content-encoding'] === 'gzip'
                ? gunzipSync(body, { maxOutputLength: 4194304 })
                : body;
            entries = readSinkReceipts(signal, payload, Date.now());
          } catch {
            res.writeHead(400).end();
            return;
          }
          this.attempts.push(...entries);
          const action = this.byId.get(entries[0]!.id) ?? this.reply;
          const proto = { 'content-type': 'application/x-protobuf' };
          const success = () => {
            this.accepted.push(...entries);
            res.writeHead(200, proto).end();
          };
          switch (action) {
            case 'success':
              success();
              break;
            case 'delay':
              this.held.push(success);
              break;
            case 'drop-after-write':
              this.accepted.push(...entries);
              res.destroy();
              break;
            case 'timeout':
            case 'retry':
            case 'reject':
              if (action === 'reject') this.rejected.push(...entries);
              res
                .writeHead(action === 'timeout' ? 408 : action === 'retry' ? 503 : 400, {
                  'retry-after': '1',
                })
                .end(this.credential);
              break;
            case 'redirect':
              res
                .writeHead(302, { location: `https://localhost:${this.redirectPort}/unexpected` })
                .end(this.credential);
              break;
            case 'partial': {
              const msg = protobuf.Writer.create()
                .uint32(10)
                .fork()
                .uint32(8)
                .int64(1)
                .uint32(18)
                .string(this.credential)
                .ldelim()
                .finish();
              res.writeHead(200, { ...proto, 'content-encoding': 'gzip' }).end(gzipSync(msg));
              break;
            }
            case 'malformed':
              res.writeHead(200, proto).end(Buffer.from([10, 128]));
              break;
          }
        });
      },
    );
    server.listen(0, localhost);
    await once(server, 'listening');
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('Invalid sink');
    run.defer(async () => {
      server.close();
      server.closeAllConnections();
      await once(server, 'close');
    });
    return addr.port;
  }
}

export class RecordingPair {
  readonly a = new Recorder('a');
  readonly b = new Recorder('b');
  private service: Awaited<ReturnType<typeof startForwarder>> | undefined;
  readonly targets: Partial<Record<Optional, Target>> = {};
  private constructor(readonly proxy: FaultProxy) {}
  static async start(run: LocalRun) {
    const pair = new RecordingPair(await FaultProxy.start(run));
    run.watch(pair.a.credential);
    run.watch('service:' + pair.a.credential);
    run.watch(pair.b.credential);
    const a = await pair.proxy.bind('a', await pair.a.listen(run));
    const b = await pair.proxy.bind('b', await pair.b.listen(run));
    pair.a.redirectPort = b;
    pair.b.redirectPort = a;
    pair.setBindings(run, a, b);
    run.defer(async () => pair.service?.close());
    return pair;
  }
  rotate(run: LocalRun, role: Optional) {
    const replacement = randomBytes(18).toString('hex');
    this[role].credential = replacement;
    run.watch(replacement);
    if (role === 'a') run.watch('service:' + replacement);
    this.setBindings(run, this.targets.a!.port, this.targets.b!.port);
  }
  private setBindings(run: LocalRun, a: number, b: number) {
    const policy = { caPem: readFileSync(run.ca, 'utf8'), allowedHost: 'collector.test.invalid' };
    const targets = loadTargets({
      schemaVersion: 1,
      a: {
        ...policy,
        port: a,
        destinationId: 'a-tenant-1',
        url: `https://service:${this.a.credential}@collector.test.invalid:${a}/t%2Fnant/?key=${this.a.credential}&second=1`,
      },
      b: {
        ...policy,
        port: b,
        destinationId: 'b-tenant-1',
        endpoint: `https://collector.test.invalid:${b}/tenant`,
        headersJson: JSON.stringify({
          Authorization: 'Bearer ' + this.b.credential,
          'X-Service-Key': this.b.credential,
        }),
      },
    });
    // Confine both approved synthetic targets to local DNS without editing system DNS or trust.
    this.targets.a = { ...targets.a!, host: 'localhost' };
    this.targets.b = { ...targets.b!, host: 'localhost' };
  }
  async activate(code: Variant) {
    await this.service?.close();
    this.service =
      code === '00'
        ? undefined
        : await startForwarder({
            ...(code[0] === '1' && { a: this.targets.a! }),
            ...(code[1] === '1' && { b: this.targets.b! }),
          });
  }
}

export async function forward(role: Optional, signal: Signal, body: Buffer) {
  const port = role === 'a' ? 14318 : 14319;
  const res = await fetch('http://127.0.0.1:' + port + '/v1/' + signal, {
    method: 'POST',
    redirect: 'manual',
    headers: {
      'content-type': 'application/x-protobuf',
      // Each direct probe owns its connection. A replacement Collector also
      // starts with fresh sockets after the drained forwarder restarts.
      connection: 'close',
      authorization: 'untrusted',
      'x-service-key': 'untrusted',
    },
    body: Uint8Array.from(body),
    signal: AbortSignal.timeout(10000),
  });
  return {
    status: res.status,
    location: res.headers.get('location'),
    retryAfter: res.headers.get('retry-after'),
    body: Buffer.from(await res.arrayBuffer()),
  };
}
