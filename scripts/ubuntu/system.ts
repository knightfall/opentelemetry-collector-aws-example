import { spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import {
  closeSync,
  constants,
  existsSync,
  fchmodSync,
  fchownSync,
  fsyncSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  realpathSync,
  renameSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { createRequire } from 'node:module';
import { dirname } from 'node:path';
import { strictJson } from '../../lib/releases/manifest.js';
import { requireProof } from './authority.js';

export const stateRoot = '/var/lib/otel-control';
export const runRoot = '/run/otel-control';
export const control = '/usr/local/sbin/otel-control';
export const node = '/opt/otel/node/bin/node';
export const nativeFile = '/opt/otel/host/native.node';
export const walPath = '/var/lib/otelcol/wal';
export const mountUnit = 'var-lib-otelcol-wal.mount';
export const unitNames = { collector: 'otelcol.service', forwarder: 'otel-forwarder.service' };
export type Peer = { pid: number; uid: number; gid: number };
type Native = { lock(fd: number): void; ready(): void; peer(fd: number): Peer };
export function native(): Native {
  return createRequire('/opt/otel/host/runtime.cjs')(nativeFile) as Native;
}
export const now = () => Math.floor(Date.now() / 1000);
export const hash = (data: string | Uint8Array) => createHash('sha256').update(data).digest('hex');
export function bootId(): string {
  return readFileSync('/proc/sys/kernel/random/boot_id', 'utf8').trim();
}

export function checkedDirectory(path: string, mode = 0o700, gid = 0) {
  if (!existsSync(path)) {
    requireProof(realpathSync(dirname(path)) === dirname(path), 'UNSAFE_PARENT');
    mkdirSync(path, { mode });
    const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_DIRECTORY);
    try {
      fchownSync(fd, 0, gid);
      fchmodSync(fd, mode);
    } finally {
      closeSync(fd);
    }
  }
  const st = lstatSync(path);
  requireProof(
    realpathSync(path) === path &&
      st.isDirectory() &&
      st.uid === 0 &&
      st.gid === gid &&
      (st.mode & 0o7777) === mode,
    'UNSAFE_DIRECTORY',
  );
}

// Only use in directories where unprivileged users cannot replace the target.
export function atomic(path: string, data: Uint8Array | string, mode = 0o600, gid = 0) {
  const parent = dirname(path);
  const st = lstatSync(parent);
  requireProof(
    realpathSync(parent) === parent && st.uid === 0 && !(st.mode & 0o022),
    'UNSAFE_PARENT',
  );
  if (existsSync(path)) {
    const current = lstatSync(path);
    requireProof(current.isFile() && current.uid === 0 && current.nlink === 1, 'UNSAFE_FILE');
  }
  const temp = path + '.' + randomUUID();
  const fd = openSync(
    temp,
    constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY | constants.O_NOFOLLOW,
    0o600,
  );
  try {
    try {
      writeFileSync(fd, data);
      fchownSync(fd, 0, gid);
      fchmodSync(fd, mode);
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    renameSync(temp, path);
  } catch (error) {
    // Do not retain partial credentials, checkpoints or empty files after a
    // full disk. Only this call's exclusively created temporary file is ours.
    unlinkSync(temp);
    throw error;
  }
  const dir = openSync(parent, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try {
    fsyncSync(dir);
  } finally {
    closeSync(dir);
  }
}

export function trustedFile(path: string, max = 1 << 20): Buffer {
  const st = lstatSync(path);
  requireProof(
    st.isFile() &&
      realpathSync(path) === path &&
      st.uid === 0 &&
      !(st.mode & 0o022) &&
      st.nlink === 1 &&
      st.size <= max,
    'UNSAFE_FILE',
  );
  return readFileSync(path);
}
export function readState<T>(path: string): T | undefined {
  if (!existsSync(path)) return undefined;
  return strictJson(trustedFile(path)) as T;
}
export function writeState(path: string, record: unknown): void {
  atomic(path, JSON.stringify(record));
}

export async function exclusive<T>(fn: () => Promise<T>): Promise<T> {
  const fd = openSync(
    stateRoot + '/actions/lock',
    constants.O_NOFOLLOW | constants.O_RDWR | constants.O_CREAT,
    0o600,
  );
  try {
    native().lock(fd);
    return await fn();
  } finally {
    closeSync(fd);
  }
}

export type Runner = (
  exe: string,
  args: string[],
  opts?: {
    timeout?: number;
    input?: string;
    codes?: readonly number[];
    uid?: number;
    gid?: number;
    env?: Record<string, string>;
  },
) => string;

// No shell. Do not echo arguments, child output, environment or SDK exception details.
export const run: Runner = (exe, args, opts = {}) => {
  requireProof(exe.startsWith('/'), 'ABSOLUTE_EXECUTABLE');
  const result = spawnSync(exe, args, {
    encoding: 'utf8',
    input: opts.input,
    timeout: opts.timeout ?? 10000,
    maxBuffer: 4 << 20,
    uid: opts.uid,
    gid: opts.gid,
    env: { PATH: '/usr/sbin:/usr/bin:/sbin:/bin', LANG: 'C', ...opts.env },
  });
  requireProof(
    !result.error && result.status !== null && (opts.codes ?? [0]).includes(result.status),
    'COMMAND_FAILED',
  );
  return result.stdout.trim();
};

export function systemctl(...args: string[]) {
  return run('/usr/bin/systemctl', args, { timeout: 105000 });
}
export function show(unit: string, ...keys: string[]) {
  const output = systemctl('show', unit, '--property=' + keys.join(','));
  return properties(output, keys);
}
// systemctl emits one line per command. Never discard a preflight when
// reading the next command in a repeated ExecStartPre property.
export function properties(output: string, keys: string[]) {
  const values: Record<string, string> = {};
  for (const row of output.split('\n')) {
    const i = row.indexOf('=');
    const key = row.slice(0, i);
    if (i < 1 || !keys.includes(key)) continue;
    const old = values[key];
    requireProof(old === undefined || key === 'ExecStartPre', 'DUPLICATE_UNIT_VALUE');
    values[key] = (old === undefined ? '' : old + '\n') + row.slice(i + 1);
  }
  return values;
}

export function processStart(pid: number): string {
  requireProof(Number.isSafeInteger(pid) && pid > 1, 'PROCESS');
  const stat = readFileSync('/proc/' + pid + '/stat', 'utf8');
  const start = stat.slice(stat.lastIndexOf(')') + 2).split(' ')[19];
  requireProof(start && /^\d+$/.test(start), 'PROCESS');
  return start;
}
