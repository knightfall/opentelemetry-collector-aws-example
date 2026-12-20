import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { createServer, createConnection } from 'node:net';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { setTimeout as wait } from 'node:timers/promises';
import { checkDigest, COLLECTOR_LOCK } from '../../lib/releases/collector-lock.js';

export const localhost = '127.0.0.1';
export const components = resolve('.local/components');
export const collector = resolve(process.env.OTELCOL_BINARY ?? '.local/bin/otelcol-contrib');
let checked = false;
export function validatedBinary() {
  if (!checked) checkDigest(readFileSync(collector), COLLECTOR_LOCK.binarySha256);
  checked = true;
  return collector;
}
export async function freePort() {
  const server = createServer();
  server.listen(0, localhost);
  await once(server, 'listening');
  const addr = server.address();
  server.close();
  await once(server, 'close');
  if (!addr || typeof addr === 'string') throw new Error('Loopback allocation failed');
  return addr.port;
}
export async function portAvailable(port: number) {
  return new Promise<boolean>((resolve) => {
    const socket = createConnection({ host: localhost, port, timeout: 500 });
    socket.once('connect', () => {
      socket.destroy();
      resolve(true);
    });
    socket.once('timeout', () => {
      socket.destroy();
      resolve(false);
    });
    socket.once('error', () => resolve(false));
  });
}
export async function eventually(
  condition: () => Promise<boolean> | boolean,
  deadlineMs = 20000,
  action = 'local service readiness',
  intervalMs = 100,
) {
  const until = Date.now() + deadlineMs;
  do {
    if (await condition()) return;
    await wait(intervalMs);
  } while (Date.now() < until);
  throw new Error('Timed out waiting for ' + action);
}

export class ManagedProcess {
  private readonly child: ChildProcess;
  private readonly exited: Promise<unknown>;
  private readonly failures = new Set<string>();
  constructor(
    readonly name: string,
    exe: string,
    args: string[],
    cwd: string,
    env: NodeJS.ProcessEnv = {},
    scan?: (input: string) => void,
  ) {
    this.child = spawn(exe, args, {
      cwd,
      stdio: ['ignore', 'pipe', 'pipe'],
      env: {
        PATH: '/usr/bin:/bin',
        HOME: cwd,
        TMPDIR: cwd,
        LANG: 'C.UTF-8',
        AWS_EC2_METADATA_DISABLED: 'true',
        GOMAXPROCS: '2',
        ...env,
      },
    });
    this.exited = once(this.child, 'close');
    this.child.on('error', () => this.failures.add('SPAWN'));
    for (const stream of [this.child.stdout, this.child.stderr]) {
      let tail = '';
      stream?.on('data', (chunk: Buffer) => {
        // Scan across chunk boundaries, keep only a bounded overlap in memory.
        const input = tail + chunk.toString('utf8');
        scan?.(input);
        tail = input.slice(-255);
        for (const line of chunk.toString().split('\n')) {
          const known = line.match(
            /(?:Code: [0-9]+|[A-Za-z0-9]+(?:Exception|Error)\b|[A-Z][A-Z_]{4,}\b|certificate signed by unknown authority|bad certificate|connection refused|no such host|failed to start|not enough privileges)/,
          );
          if (known && this.failures.size < 20) this.failures.add(known[0]);
        }
      });
    }
  }
  terminated() {
    return this.child.exitCode !== null || this.child.signalCode !== null;
  }
  diagnostics() {
    return [...this.failures].join(', ');
  }
  alive() {
    if (this.child.exitCode !== null || this.child.signalCode !== null || !this.child.pid) {
      throw new Error(
        `${this.name} exited (${this.child.exitCode ?? this.child.signalCode}). ${[...this.failures].join(', ')}`,
      );
    }
    return true;
  }
  async stop(crash = false) {
    if (this.child.exitCode === null && this.child.signalCode === null)
      this.child.kill(crash ? 'SIGKILL' : 'SIGTERM');
    const timer = setTimeout(() => this.child.kill('SIGKILL'), 7000);
    try {
      await this.exited;
    } finally {
      clearTimeout(timer);
    }
  }
}

export class LocalRun {
  readonly dir: string;
  readonly ca: string;
  readonly cert: string;
  readonly key: string;
  readonly password = randomBytes(18).toString('hex');
  private readonly markers = new Set<string>();
  private leaked = false;
  watch(value: string) {
    this.markers.add(value);
    this.markers.add(encodeURIComponent(value));
    this.markers.add(Buffer.from(value).toString('base64'));
  }
  private scan(text: string) {
    for (const value of this.markers) if (text.includes(value)) this.leaked = true;
  }
  assertNoLeaks(...texts: string[]) {
    for (const text of texts) this.scan(text);
    if (this.leaked) throw new Error('Synthetic credential found outside protected inputs');
  }
  private readonly kafkaKeys = new Map<string, string>();
  kafkaPassword(role: string) {
    if (!this.kafkaKeys.has(role)) this.kafkaKeys.set(role, randomBytes(24).toString('hex'));
    this.watch(this.kafkaKeys.get(role)!);
    return this.kafkaKeys.get(role)!;
  }
  readonly disposable = new Set<string>();
  private readonly cleanup: (() => Promise<unknown>)[] = [];
  constructor(peer: 'localhost' | 'wrong.invalid' = 'localhost') {
    this.watch(this.password);
    const root = resolve(process.env.OTEL_TEST_DIR ?? '.local/integration');
    mkdirSync(root, { recursive: true, mode: 0o700 });
    this.dir = mkdtempSync(join(root, 'run-'));
    this.ca = join(this.dir, 'ca.crt');
    this.cert = join(this.dir, 'server.crt');
    this.key = join(this.dir, 'server.key');
    const openssl = (...args: string[]) =>
      execFileSync('openssl', args, { cwd: this.dir, stdio: 'ignore' });
    openssl(
      'req',
      '-new',
      '-x509',
      '-newkey',
      'rsa:2048',
      '-nodes',
      '-days',
      '1',
      '-subj',
      '/CN=Local test CA',
      '-keyout',
      'ca.key',
      '-out',
      this.ca,
    );
    openssl(
      'req',
      '-new',
      '-newkey',
      'rsa:2048',
      '-nodes',
      '-subj',
      '/CN=localhost',
      '-keyout',
      this.key,
      '-out',
      'server.csr',
    );
    this.file(
      'extensions',
      'subjectAltName=' +
        (peer === 'localhost'
          ? 'DNS:localhost,DNS:collector.test.invalid,IP:127.0.0.1'
          : 'DNS:wrong.invalid') +
        '\nextendedKeyUsage=serverAuth\n',
    );
    openssl(
      'x509',
      '-req',
      '-in',
      'server.csr',
      '-CA',
      this.ca,
      '-CAkey',
      'ca.key',
      '-CAcreateserial',
      '-days',
      '1',
      '-extfile',
      'extensions',
      '-out',
      this.cert,
    );
  }
  file(name: string, body: string | Uint8Array) {
    const path = join(this.dir, name);
    writeFileSync(path, body, { mode: 0o600 });
    return path;
  }
  folder(name: string) {
    if (name.startsWith('wal') && process.env.OTEL_WAL_MOUNT) {
      const mounted = mkdtempSync(join(process.env.OTEL_WAL_MOUNT, 'synthetic-'));
      this.defer(async () => {
        rmSync(mounted, { recursive: true, force: true });
      });
      this.disposable.add(mounted);
      return mounted;
    }
    const path = join(this.dir, name);
    mkdirSync(path, { recursive: true, mode: 0o700 });
    this.disposable.add(path);
    return path;
  }
  defer(cleanup: () => Promise<unknown>) {
    this.cleanup.push(cleanup);
  }
  launch(name: string, exe: string, args: string[], env: NodeJS.ProcessEnv = {}) {
    this.assertNoLeaks(...args);
    const child = new ManagedProcess(name, exe, args, this.dir, env, (text) => this.scan(text));
    this.defer(() => child.stop());
    return child;
  }
  async [Symbol.asyncDispose]() {
    let failed = false;
    for (const dispose of this.cleanup.reverse()) {
      try {
        await dispose();
      } catch {
        failed = true;
      }
    }
    if (failed) throw new Error('Fixture teardown incomplete');
    rmSync(this.dir, { recursive: true, force: true });
    this.assertNoLeaks();
  }
}
