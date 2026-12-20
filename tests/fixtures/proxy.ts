import { join } from 'node:path';
import { components, eventually, freePort, LocalRun, localhost } from './local.js';

export class FaultProxy {
  private constructor(readonly port: number) {}
  static async start(run: LocalRun) {
    const proxy = new FaultProxy(await freePort());
    const service = run.launch('Fault proxy', join(components, 'toxiproxy-server'), [
      '-host',
      localhost,
      '-port',
      String(proxy.port),
    ]);
    await eventually(
      async () => {
        service.alive();
        try {
          return (await fetch(proxy.url('/version'))).ok;
        } catch {
          return false;
        }
      },
      5000,
      'Toxiproxy',
    );
    return proxy;
  }
  private url(path: string) {
    return `http://${localhost}:${this.port}${path}`;
  }
  private async command(path: string, body?: unknown) {
    const result = await fetch(
      this.url('/proxies' + path),
      body === undefined
        ? { method: 'DELETE' }
        : {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify(body),
          },
    );
    await result.body?.cancel();
    if (!result.ok) throw new Error('Fault control failed ' + result.status);
  }
  async bind(name: string, upstream: number) {
    const local = await freePort();
    await this.command('', {
      name,
      listen: localhost + ':' + local,
      upstream: localhost + ':' + upstream,
      enabled: true,
    });
    return local;
  }
  async enabled(name: string, enabled: boolean) {
    await this.command('/' + name, { enabled });
  }
  async delay(name: string, latency: number) {
    await this.command('/' + name + '/toxics', {
      name: 'delayed',
      stream: 'downstream',
      type: 'latency',
      toxicity: 1,
      attributes: { latency, jitter: 0 },
    });
  }
  async reset(name: string) {
    await this.command('/' + name + '/toxics/delayed');
  }
}
