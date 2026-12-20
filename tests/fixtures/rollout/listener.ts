import { once } from 'node:events';
import { connect, createServer, type Socket } from 'node:net';
import { activeConnections } from '../../../scripts/ubuntu/monitor.js';
import { eventually, localhost, type LocalRun } from '../local.js';

type Port = 'grpc' | 'http';
type Backend = Record<Port, number>;
type Session = {
  backend: number;
  port: Port;
  started: number;
  closed?: number;
  tls?: boolean;
  half?: boolean;
};

// Opaque TCP forwarding preserves the client's TLS session to its original Collector.
// A route change affects only new sockets. Keep a separate history of retired sockets.
export class TrafficRouter {
  grpc = 0;
  http = 0;
  readonly history: Session[] = [];
  readonly dropNext = new Set<Port>();
  private readonly live = new Map<Session, () => void>();
  private hold = false;
  private constructor(public target: Backend) {}
  static async listen(run: LocalRun, initial: Backend) {
    const router = new TrafficRouter(initial);
    for (const port of ['grpc', 'http'] as const) {
      const server = createServer({ allowHalfOpen: true }, (client) => router.accept(port, client));
      server.listen(0, localhost);
      await once(server, 'listening');
      const address = server.address();
      if (!address || typeof address === 'string') throw new Error('No client listener');
      router[port] = address.port;
      run.defer(async () => {
        for (const close of router.live.values()) close();
        server.close();
        await once(server, 'close');
      });
    }
    return router;
  }
  private accept(port: Port, client: Socket) {
    const backend = this.target[port],
      hold = this.hold && port === 'http';
    if (hold) this.hold = false;
    const record: Session = { backend, port, started: Date.now() };
    this.history.push(record);
    const upstream = connect({ host: localhost, port: backend });
    const close = () => {
      record.closed ??= Date.now();
      this.live.delete(record);
      client.destroy();
      upstream.destroy();
    };
    this.live.set(record, close);
    for (const stream of [client, upstream]) {
      stream.once('error', close);
      stream.once('close', close);
    }
    client.once('end', () => {
      if (hold) record.half = true;
      else upstream.end();
    });
    const drop = this.dropNext.delete(port);
    client.once('data', (first: Buffer) => {
      record.tls = first[0] === 0x16 && first[1] === 3;
      if (drop || !record.tls) return close();
      upstream.write(first);
      client.pipe(upstream, { end: false });
      upstream.pipe(client);
    });
  }
  async halfClose() {
    this.hold = true;
    const client = connect({ host: localhost, port: this.http });
    client.on('error', () => client.destroy());
    await once(client, 'connect');
    client.end();
    await eventually(() => this.halfClosed() === 1, 3000, 'half-closed connection');
  }
  halfClosed() {
    return [...this.live.keys()].filter((s) => s.half).length;
  }
  count(host: Backend) {
    const states = [...this.live.keys()]
      .filter((s) => s.backend === host[s.port])
      .map(
        (s) =>
          (s.half ? 'CLOSE-WAIT' : 'ESTAB') +
          ' 0 0 ' +
          localhost +
          ':' +
          (s.port === 'grpc' ? 4317 : 4318),
      );
    return activeConnections(states.join('\n'));
  }
  cutoff(host: Backend, only?: Port) {
    for (const [socket, close] of this.live)
      if (socket.backend === host[socket.port] && (!only || only === socket.port)) close();
  }
}
