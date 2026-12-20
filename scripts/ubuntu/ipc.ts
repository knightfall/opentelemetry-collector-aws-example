import { randomUUID } from 'node:crypto';
import { chmodSync, chownSync, lstatSync, existsSync, readFileSync, readlinkSync } from 'node:fs';
import { createConnection, createServer, type Socket } from 'node:net';
import { once } from 'node:events';
import { z } from 'zod';
import { strictJson } from '../../lib/releases/manifest.js';
import { requireProof } from './authority.js';
import { native, node, processStart, runRoot, show, type Peer } from './system.js';

const maxFrame = 16 * 1024;
const message = z.strictObject({
  version: z.literal(1),
  requestId: z.string().regex(/^[a-zA-Z0-9-]{1,96}$/),
  verb: z.enum(['GET', 'ARM', 'SEAL', 'INSPECT', 'HELLO', 'EVENT', 'ACK', 'NACK']),
  body: z.unknown().optional(),
});
export type Frame = z.infer<typeof message>;
export function encodeFrame(data: unknown) {
  const frame = Buffer.from(JSON.stringify(data), 'utf8');
  requireProof(frame.length > 0 && frame.length <= maxFrame, 'MESSAGE_SIZE');
  const header = Buffer.alloc(4);
  header.writeUInt32BE(frame.length);
  return Buffer.concat([header, frame]);
}
export class FrameDecoder {
  private pending: Buffer = Buffer.alloc(0);
  get incomplete() {
    return this.pending.length > 0;
  }
  feed(chunk: Uint8Array): Frame[] {
    this.pending = Buffer.concat([this.pending, chunk]);
    const messages: Frame[] = [];
    while (this.pending.length >= 4) {
      const size = this.pending.readUInt32BE();
      requireProof(size > 0 && size <= maxFrame, 'MESSAGE_SIZE');
      if (this.pending.length < size + 4) break;
      const body = this.pending.subarray(4, size + 4);
      messages.push(message.parse(strictJson(body, maxFrame)));
      this.pending = this.pending.subarray(4 + size);
    }
    return messages;
  }
  finish() {
    requireProof(!this.pending.length, 'INCOMPLETE_FRAME');
  }
}

type ProcessPeer = Peer & {
  exe: string;
  parent: number;
  invocationId: string;
  processStart: string;
  unit: string;
};
export function verifyPeer(actual: ProcessPeer, expected: ProcessPeer) {
  requireProof(
    actual.pid > 1 &&
      actual.processStart &&
      actual.invocationId &&
      (Object.keys(expected) as (keyof ProcessPeer)[]).every((k) => actual[k] === expected[k]),
    'FOREIGN_PEER',
  );
}
export function verifyRootSocket(
  directoryOwner: number,
  directoryMode: number,
  owner: number,
  group: number,
  mode: number,
  peerUid: number,
) {
  requireProof(
    directoryOwner === 0 &&
      !(directoryMode & 0o022) &&
      owner === 0 &&
      group === 981 &&
      mode === 0o660 &&
      peerUid === 0,
    'UNTRUSTED_SERVER',
  );
}
function socketPeer(socket: Socket) {
  const fd = (socket as Socket & { _handle?: { fd: number } })._handle?.fd;
  requireProof(fd !== undefined && fd >= 0, 'PEER_DESCRIPTOR');
  return native().peer(fd);
}
export function observePeer(peer: Peer): ProcessPeer {
  const pid = peer.pid;
  const start = processStart(pid);
  const base = '/proc/' + pid + '/';
  const parent = Number(/^PPid:\s+(\d+)$/m.exec(readFileSync(base + 'status', 'utf8'))?.[1]);
  const unit =
    /^0::\/(?:[^\n/]+\/)*([^\n/]+\.service)$/m.exec(readFileSync(base + 'cgroup', 'utf8'))?.[1] ??
    '';
  const invocationId =
    readFileSync(base + 'environ', 'utf8')
      .split('\0')
      .find((key) => key.startsWith('INVOCATION_ID='))
      ?.slice('INVOCATION_ID='.length) ?? '';
  const exe = readlinkSync(base + 'exe');
  requireProof(start === processStart(pid) && invocationId && unit, 'STALE_PEER');
  return { ...peer, exe, parent, unit, processStart: start, invocationId };
}
export function checkStopPeer(peer: Peer) {
  const actual = observePeer(peer);
  const argv = readFileSync('/proc/' + peer.pid + '/cmdline', 'utf8').split('\0');
  requireProof(
    peer.uid === 0 &&
      peer.gid === 0 &&
      actual.exe === node &&
      argv[0] === node &&
      argv[1] === '/opt/otel/host/runtime.cjs' &&
      argv[2] === 'stop' &&
      argv.length === 4 &&
      actual.unit === 'snap.amazon-ssm-agent.amazon-ssm-agent.service',
    'UNAUTHORIZED_STOP',
  );
}
export function checkServicePeer(
  peer: Peer,
  expected: { revision: string; invocationId: string },
  client: 'collector' | 'credentials' | 'control',
) {
  const unit = 'otelcol.service';
  const service = show(unit, 'InvocationID', 'MainPID');
  const main = Number(service.MainPID);
  requireProof(service.InvocationID === expected.invocationId, 'WRONG_INVOCATION');
  const observed = observePeer(peer);
  const root = client === 'control';
  const child = client === 'credentials';
  const exe = '/opt/otel/releases/' + expected.revision + '/otelcol-contrib';
  verifyPeer(observed, {
    ...observed,
    unit,
    uid: root ? 0 : 981,
    gid: root ? 0 : 981,
    invocationId: expected.invocationId,
    exe: root || child ? node : exe,
    ...(child ? { parent: main } : root ? {} : { pid: main }),
  });
  if (child)
    requireProof(main > 1 && readlinkSync('/proc/' + main + '/exe') === exe, 'PARENT_EXEC');
  if (root || child) {
    const argv = readFileSync('/proc/' + peer.pid + '/cmdline', 'utf8').split('\0');
    requireProof(
      argv[0] === node &&
        argv[1] === '/opt/otel/host/runtime.cjs' &&
        (root
          ? argv[2] === 'consume-start' && argv[3] === 'collector'
          : argv[2] === 'credentials' && argv.length === 4),
      'CLIENT_EXEC',
    );
  }
  return observed;
}

export type SocketName = 'credentials' | 'sender' | 'disposition' | 'journal';
const pathFor = (name: SocketName) => runRoot + '/' + name + '.sock';
export async function request(name: SocketName, verb: Frame['verb'], body?: unknown) {
  const directory = lstatSync(runRoot);
  const path = pathFor(name);
  const binding = lstatSync(path);
  requireProof(directory.isDirectory() && binding.isSocket(), 'SOCKET_TYPE');
  const socket = createConnection(path);
  const deadline = setTimeout(() => socket.destroy(new Error('LOCAL_TIMEOUT')), 5000);
  try {
    await once(socket, 'connect');
    verifyRootSocket(
      directory.uid,
      directory.mode & 0o7777,
      binding.uid,
      binding.gid,
      binding.mode & 0o7777,
      socketPeer(socket).uid,
    );
    const requestId = randomUUID();
    socket.write(encodeFrame({ version: 1, requestId, verb, body }));
    const decoder = new FrameDecoder();
    for await (const chunk of socket) {
      const frames = decoder.feed(chunk);
      if (!frames.length) continue;
      const reply = frames[0];
      requireProof(
        reply && frames.length === 1 && reply.verb === 'ACK' && reply.requestId === requestId,
        'WRONG_RECEIPT',
      );
      decoder.finish();
      return reply.body;
    }
    throw new Error('NO_RECEIPT');
  } finally {
    clearTimeout(deadline);
    socket.destroy();
  }
}

export type Session = {
  receive: (frame: Frame, peer: Peer) => Promise<unknown>;
  // Only a validated data frame can be multiplexed. Control frames are barriers.
  key?: (frame: Frame) => string | undefined;
  closed?: () => void;
};

type Job = {
  frame: Frame;
  key: string;
  deadline: number;
  timer?: NodeJS.Timeout;
  answered: boolean;
};
const activeLimit = 128;
const pendingLimit = 256;
const receiptMs = 5000;

// One authenticated connection. Preserve request order per partition or WAL
// stream, while allowing an unrelated stream to make progress independently.
export class SessionDispatch {
  private readonly ids = new Set<string>();
  private readonly active = new Map<string, Promise<void>>();
  private readonly waiting: Job[] = [];
  private closing = false;
  private authenticated = false;
  constructor(
    private readonly session: Session,
    private readonly peer: Peer,
    private readonly reply: (frame: Frame) => void,
    private readonly disconnect: () => void,
  ) {}

  private abort() {
    if (this.closing) return;
    this.closing = true;
    for (const job of this.waiting) clearTimeout(job.timer);
    this.waiting.length = 0;
    this.disconnect();
  }
  private answer(job: Job, ok: boolean, body?: unknown) {
    if (job.answered || this.closing) return;
    job.answered = true;
    clearTimeout(job.timer);
    try {
      this.reply(
        ok
          ? { version: 1, requestId: job.frame.requestId, verb: 'ACK', body }
          : {
              version: 1,
              requestId: job.frame.requestId,
              verb: 'NACK',
              body: { reason: 'UNCONFIRMED' },
            },
      );
    } catch {
      this.abort();
    }
  }

  private launch(job: Job) {
    const task = Promise.resolve()
      .then(async () => {
        if (this.closing || job.answered) return;
        if (performance.now() >= job.deadline) return this.answer(job, false);
        const result = await this.session.receive(job.frame, this.peer);
        this.answer(job, performance.now() < job.deadline, result);
      })
      .catch(() => this.answer(job, false))
      .finally(() => {
        // Keep the key occupied even when the client deadline expired before
        // the underlying request settled. Never overlap an ambiguous attempt.
        this.ids.delete(job.frame.requestId);
        this.active.delete(job.key);
        if (this.closing) return;
        const index = this.waiting.findIndex((next) => !this.active.has(next.key));
        if (index >= 0) this.launch(this.waiting.splice(index, 1)[0]!);
      });
    this.active.set(job.key, task);
  }

  async submit(frame: Frame, receivedAt = performance.now()) {
    const { requestId, verb } = frame;
    requireProof(
      !this.closing && !this.ids.has(requestId) && verb !== 'ACK' && verb !== 'NACK',
      'INVALID_REQUEST',
    );
    const deadline = receivedAt + receiptMs;
    const key = verb === 'EVENT' && this.authenticated ? this.session.key?.(frame) : undefined;
    if (key === undefined) {
      const timer = setTimeout(() => this.abort(), Math.max(0, deadline - performance.now()));
      try {
        await this.idle();
        requireProof(!this.closing && performance.now() < deadline, 'EXPIRED_REQUEST');
        const body = await this.session.receive(frame, this.peer);
        requireProof(!this.closing && performance.now() < deadline, 'EXPIRED_RECEIPT');
        this.reply({ version: 1, requestId, verb: 'ACK', body });
        if (verb === 'HELLO') this.authenticated = true;
      } finally {
        clearTimeout(timer);
      }
      return;
    }
    requireProof(key.length > 0 && key.length <= 512, 'INVALID_STREAM');
    const job: Job = { frame, key, deadline, answered: false };
    const ready = this.active.size < activeLimit && !this.active.has(key);
    const remaining = deadline - performance.now();
    if (remaining <= 0 || (!ready && this.waiting.length >= pendingLimit)) {
      this.answer(job, false);
      return;
    }
    this.ids.add(requestId);
    job.timer = setTimeout(() => {
      this.answer(job, false);
      const index = this.waiting.indexOf(job);
      if (index >= 0) {
        this.waiting.splice(index, 1);
        this.ids.delete(requestId);
      }
    }, remaining);
    if (ready) this.launch(job);
    else this.waiting.push(job);
  }
  async idle() {
    while (this.active.size) await Promise.all(this.active.values());
  }
  async close() {
    this.abort();
    await this.idle();
    this.session.closed?.();
  }
}

export async function serve(name: SocketName, open: () => Session) {
  const path = pathFor(name);
  requireProof(!existsSync(path), 'UNRESOLVED_SOCKET');
  async function connection(socket: Socket) {
    const peer = socketPeer(socket);
    const session = open();
    const decoder = new FrameDecoder();
    const close = () => socket.destroy();
    let writeTimer: NodeJS.Timeout | undefined;
    let drain: Promise<void> | undefined;
    const dispatch = new SessionDispatch(
      session,
      peer,
      (response) => {
        requireProof(
          !socket.destroyed && socket.writable && socket.writableLength < 8 * 1024 * 1024,
          'EXPIRED_RECEIPT',
        );
        if (!socket.write(encodeFrame(response)) && !drain) {
          writeTimer = setTimeout(close, receiptMs);
          drain = new Promise<void>((resolve) => {
            const done = () => {
              socket.off('drain', done);
              socket.off('close', done);
              clearTimeout(writeTimer);
              drain = undefined;
              resolve();
            };
            socket.once('drain', done);
            socket.once('close', done);
          });
        }
      },
      close,
    );
    let started: number | undefined = performance.now();
    let timer: NodeJS.Timeout | undefined = setTimeout(close, receiptMs);
    try {
      for await (const chunk of socket) {
        const now = performance.now();
        const frames = decoder.feed(chunk);
        const first = started ?? now;
        if (frames.length) {
          clearTimeout(timer);
          timer = undefined;
          started = undefined;
        }
        if (decoder.incomplete) {
          started ??= now;
          timer ??= setTimeout(close, receiptMs);
        }
        for (const [index, frame] of frames.entries()) {
          if (drain) await drain;
          requireProof(!socket.destroyed, 'EXPIRED_REQUEST');
          await dispatch.submit(frame, index === 0 ? first : now);
        }
      }
      decoder.finish();
    } finally {
      clearTimeout(timer);
      clearTimeout(writeTimer);
      await dispatch.close();
    }
  }
  const server = createServer((socket) => {
    void connection(socket).catch(() => socket.destroy());
  });
  server.maxConnections = 128;
  server.listen(path);
  await once(server, 'listening');
  chownSync(path, 0, 981);
  chmodSync(path, 0o660);
  native().ready();
  return server;
}

export const credentials = z.strictObject({
  Version: z.literal(1),
  AccessKeyId: z.string().min(1).max(256),
  SecretAccessKey: z.string().min(1).max(512),
  SessionToken: z.string().min(1).max(12000),
  Expiration: z.iso.datetime(),
});
type Credentials = z.infer<typeof credentials>;
export class CredentialBroker {
  private cached?: Credentials;
  constructor(private readonly assumeAssignedRole: () => Promise<unknown>) {}
  async get(now: number): Promise<Credentials> {
    if (!this.cached || Date.parse(this.cached.Expiration) / 1000 <= now + 300) {
      const fresh = credentials.parse(await this.assumeAssignedRole());
      requireProof(Date.parse(fresh.Expiration) / 1000 > now + 300, 'EXPIRING_CREDENTIALS');
      this.cached = fresh;
    }
    return this.cached;
  }
}
