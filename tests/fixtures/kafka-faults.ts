import { createServer, connect, type TLSSocket } from 'node:tls';
import { readFileSync } from 'node:fs';
import { once } from 'node:events';
import { LocalRun, localhost } from './local.js';

export const api = {
  produce: 0,
  fetch: 1,
  commit: 8,
  offsets: 9,
  join: 11,
  heartbeat: 12,
} as const;
type Fault = 'pass' | 'hold' | 'disconnect';

// This listener has its own advertised broker endpoints. Controller and observer connections
// never pass through it. Match response correlation IDs without recording frame contents.
export class BrokerFaults {
  private readonly modes = new Map<number, Fault>();
  private readonly counts = new Map<number, number>();
  private readonly held = new Map<number, Set<() => void>>();
  replies(key: number) {
    return this.counts.get(key) ?? 0;
  }
  mode(key: number, action: Fault) {
    this.modes.set(key, action);
    if (action === 'pass') for (const send of this.held.get(key) ?? []) send();
  }
  async bind(run: LocalRun, port: number) {
    const sockets = new Set<TLSSocket>();
    const server = createServer(
      { key: readFileSync(run.key), cert: readFileSync(run.cert), minVersion: 'TLSv1.2' },
      (client) => {
        const broker = connect({
          host: localhost,
          port,
          ca: readFileSync(run.ca),
          servername: 'localhost',
          minVersion: 'TLSv1.2',
          rejectUnauthorized: true,
        });
        const outstanding = new Map<number, number>();
        const close = () => {
          client.destroy();
          broker.destroy();
        };
        for (const socket of [client, broker]) {
          sockets.add(socket);
          socket.once('error', close);
          socket.once('close', () => {
            sockets.delete(socket);
            close();
          });
        }
        frames(client, (data) => {
          if (data.length < 12 || outstanding.size >= 256) return close();
          outstanding.set(data.readInt32BE(8), data.readInt16BE(4));
          broker.write(data);
        });
        frames(broker, (data) => {
          if (data.length < 8) return close();
          const id = data.readInt32BE(4);
          const key = outstanding.get(id);
          if (key === undefined) return close();
          outstanding.delete(id);
          this.counts.set(key, this.replies(key) + 1);
          switch (this.modes.get(key)) {
            case 'disconnect':
              close();
              break;
            case 'hold': {
              const pending = this.held.get(key) ?? new Set<() => void>();
              if (data.length > 65536 || pending.size >= 128) return close();
              this.held.set(key, pending);
              const release = () => {
                pending.delete(release);
                client.off('close', abandon);
                if (!client.destroyed) client.write(data);
              };
              const abandon = () => pending.delete(release);
              pending.add(release);
              client.once('close', abandon);
              break;
            }
            case 'pass':
            case undefined:
              client.write(data);
              break;
          }
        });
      },
    );
    server.listen(0, localhost);
    await once(server, 'listening');
    const address = server.address();
    if (!address || typeof address === 'string') throw new Error('No broker proxy');
    run.defer(async () => {
      for (const socket of sockets) socket.destroy();
      server.close();
      await once(server, 'close');
    });
    return address.port;
  }
}

function frames(socket: TLSSocket, receive: (data: Buffer) => void) {
  const prefix = Buffer.alloc(4);
  let body: Buffer | undefined;
  let used = 0;
  socket.on('data', (chunk: Buffer) => {
    let cursor = 0;
    while (cursor < chunk.length) {
      const target = body ?? prefix;
      const n = chunk.copy(target, used, cursor, cursor + target.length - used);
      used += n;
      cursor += n;
      if (used !== target.length) break;
      if (body) {
        receive(body);
        body = undefined;
        used = 0;
      } else {
        const size = prefix.readInt32BE();
        if (size < 4 || size > 32 * 1024 * 1024) {
          socket.destroy();
          return;
        }
        body = Buffer.alloc(size + 4);
        prefix.copy(body);
      }
    }
  });
}
