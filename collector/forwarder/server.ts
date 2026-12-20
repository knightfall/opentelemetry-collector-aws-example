import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { signals, type Signal } from '../../lib/configuration/schema.js';
import { limits, failure, relay, type RelayResponse, type Transport } from './relay.js';
import { ForwarderMetrics } from './metrics.js';
import { httpsTransport } from './transport.js';
import { parseBase, type Target } from './url.js';
import { headersTarget } from './headers.js';
import { hostname, identifier, validate } from '../../lib/configuration/schema.js';
import { z } from 'zod';

const policy = {
  allowedHost: hostname,
  port: z.int().positive().max(65535),
  destinationId: identifier,
  caPem: z.string().min(1).max(65536).optional(),
};
const routeFile = z.strictObject({
  schemaVersion: z.literal(1),
  a: z.strictObject({ ...policy, url: z.string().min(1) }).optional(),
  b: z
    .strictObject({ ...policy, endpoint: z.string().min(1), headersJson: z.string().min(1) })
    .optional(),
});
export type RouteFile = z.infer<typeof routeFile>;
export function loadTargets(input: unknown): Partial<Record<'a' | 'b', Target>> {
  const { a, b } = validate(routeFile, input, 'route file');
  if ((!a && !b) || (a && b && a.destinationId === b.destinationId))
    throw new Error('Invalid forwarder destinations');
  return {
    ...(a && { a: parseBase(a.url, a, 'a') }),
    ...(b && { b: headersTarget(b.endpoint, b, b.headersJson) }),
  };
}

const loopback = '127.0.0.1';
const ports = { a: 14318, b: 14319 };
const serverLimits = {
  maxHeaderSize: 8192,
  requestTimeout: 9000,
  headersTimeout: 3000,
  keepAliveTimeout: 3000,
  connectionsCheckingInterval: 1000,
};
function pathSignal(request: IncomingMessage, port: number): Signal | undefined {
  if (
    request.method !== 'POST' ||
    request.headers.host !== loopback + ':' + port ||
    request.headersDistinct.host?.length !== 1 ||
    request.headersDistinct['content-type']?.length !== 1 ||
    request.headers['content-type']?.toLowerCase() !== 'application/x-protobuf' ||
    (request.headersDistinct['content-encoding']?.length ?? 0) > 1 ||
    request.socket.remoteAddress !== loopback ||
    request.headers.expect ||
    request.headers.upgrade ||
    request.headers['proxy-authorization'] ||
    request.headers.trailer
  )
    return;
  return signals.find((name) => request.url === '/v1/' + name);
}

function reply(response: ServerResponse, result: RelayResponse) {
  if (response.destroyed || response.headersSent) return;
  response.writeHead(result.status, {
    ...result.headers,
    'content-length': String(result.body.length),
  });
  response.end(result.body);
}

async function handle(request: IncomingMessage, signal: Signal, target: Target, send: Transport) {
  const encoding = request.headers['content-encoding'] ?? 'identity';
  if (encoding !== 'gzip' && encoding !== 'identity') return failure(415, 'invalid');
  if (Number(request.headers['content-length']) > limits.requestWire)
    return failure(413, 'invalid');
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const data of request.iterator({ destroyOnReturn: false })) {
    const chunk = Buffer.from(data);
    size += chunk.length;
    if (size > limits.requestWire) return failure(413, 'invalid');
    chunks.push(chunk);
  }
  if (!request.complete || Object.keys(request.trailers).length) return failure(400, 'invalid');
  return relay(target, signal, Buffer.concat(chunks), encoding, send);
}

function routeServer(role: 'a' | 'b', target: Target, metrics: ForwarderMetrics, send: Transport) {
  let active = 0;
  const server = createServer(serverLimits, (request, response) => {
    const signal = pathSignal(request, ports[role]);
    if (!signal) {
      request.resume();
      return reply(response, failure(400, 'invalid'));
    }
    const finish = metrics.start(role, signal);
    if (active >= limits.parallel) {
      const result = failure(503, 'busy');
      finish(result);
      request.resume();
      return reply(response, result);
    }
    active++;
    void handle(request, signal, target, send)
      .catch(() => failure(503, 'network'))
      .then((result) => {
        active--;
        finish(result);
        request.resume();
        reply(response, result);
      });
  });
  server.on('connect', (_req, socket) => socket.destroy());
  server.on('upgrade', (_req, socket) => socket.destroy());
  return server;
}
async function listen(server: Server, port: number) {
  server.maxConnections = limits.parallel * 2;
  server.maxHeadersCount = 64;
  server.setTimeout(10000, (socket) => socket.destroy());
  await new Promise<void>((resolve, reject) => {
    const error = () => reject(new Error('Forwarder listener unavailable'));
    server.once('error', error);
    server.listen({ port, host: loopback, exclusive: true }, () => {
      server.off('error', error);
      const address = server.address();
      if (
        !address ||
        typeof address === 'string' ||
        address.port !== port ||
        address.address !== loopback
      )
        error();
      else resolve();
    });
  });
}

/** Construct a new listener and connection pool for each selected binding. No shared queue or retries. */
export async function startForwarder(targets: Partial<Record<'a' | 'b', Target>>) {
  if (!targets.a && !targets.b) throw new Error('No selected routes');
  const metrics = new ForwarderMetrics();
  const servers: Server[] = [];
  const agents: ReturnType<typeof httpsTransport>[] = [];
  async function close() {
    for (const agent of agents) agent.close();
    await Promise.all(
      servers.map(
        (server) =>
          new Promise<void>((resolve) => {
            if (!server.listening) return resolve();
            server.close(() => resolve());
            server.closeAllConnections();
          }),
      ),
    );
  }
  try {
    for (const role of ['a', 'b'] as const) {
      const target = targets[role];
      if (!target) continue;
      const agent = httpsTransport(target);
      agents.push(agent);
      const server = routeServer(role, target, metrics, agent.send);
      servers.push(server);
      await listen(server, ports[role]);
    }
    const monitor = createServer(serverLimits, (req, res) => {
      if (req.method !== 'GET' || req.url !== '/metrics' || req.socket.remoteAddress !== loopback) {
        res.writeHead(404).end();
        return;
      }
      res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' });
      res.end(metrics.render());
    });
    servers.push(monitor);
    await listen(monitor, 8889);
    return { close, metrics };
  } catch {
    await close();
    throw new Error('Unable to establish exclusive forwarder listeners');
  }
}
