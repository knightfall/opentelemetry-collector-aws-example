import { readFileSync, readlinkSync } from 'node:fs';
import { isDeepStrictEqual } from 'node:util';
import { releaseDirectory } from './artifacts.js';
import { requireProof } from './authority.js';
import type { HostCloud } from './cloud.js';
import type { Destination, HostRole, Unit, UnitInspection } from './contract.js';
import { checkFiles, filesPath, record, type Candidate } from './records.js';
import {
  bootId,
  node,
  processStart,
  run,
  show,
  systemctl,
  trustedFile,
  unitNames,
} from './system.js';
import { dataUnits, roleServices } from './units.js';

const local = '127.0.0.1';
const ports = {
  collector: [4317, 4318, 8888, 13133, 14317, 14320],
  forwarder: [14318, 14319, 8889],
};
type Listener = { address: string; port: number; pids: number[] };
export function parseListeners(output: string): Listener[] {
  if (!output.trim()) return [];
  return output
    .trim()
    .split('\n')
    .map((row) => {
      const [state, , , endpoint] = row.trim().split(/\s+/);
      const match = endpoint && /^(.+):(\d+)$/.exec(endpoint);
      requireProof(state === 'LISTEN' && match && match[1] && match[2], 'LISTENER_SAMPLE');
      const pids = [...row.matchAll(/\bpid=(\d+)/g)].map((m) => Number(m[1]));
      return { address: match[1], port: Number(match[2]), pids };
    });
}
export function sampleListeners(unit: Unit) {
  return parseListeners(run('/usr/bin/ss', ['-Hlnpt'])).filter((row) =>
    ports[unit].includes(row.port),
  );
}
export function checkListeners(
  actual: Listener[],
  pid: number,
  unit: Unit,
  role: HostRole,
  routes: readonly Destination[],
  ip: string,
) {
  const expected = new Map<number, string>();
  if (unit === 'forwarder') {
    if (routes.includes('a')) expected.set(14318, local);
    if (routes.includes('b')) expected.set(14319, local);
    requireProof(expected.size > 0, 'UNEXPECTED_FORWARDER');
    expected.set(8889, local);
  } else {
    if (role.endsWith('ingress')) {
      expected.set(4317, ip);
      expected.set(4318, ip);
    }
    if (role === 'ebs-ingress') expected.set(14317, local);
    if (role === 'wal-replay') expected.set(14320, local);
    expected.set(8888, local);
    expected.set(13133, local);
  }
  for (const row of actual) {
    requireProof(
      row.pids.length === 1 &&
        row.pids[0] === pid &&
        expected.get(row.port) === row.address &&
        expected.delete(row.port),
      'FOREIGN_LISTENER',
    );
  }
  requireProof(!expected.size, 'MISSING_LISTENER');
}
export async function localGet(port: 8888 | 8889 | 13133) {
  const path = port === 13133 ? '/healthz' : '/metrics';
  const response = await fetch('http://' + local + ':' + port + path, {
    signal: AbortSignal.timeout(1500),
    redirect: 'error',
    headers: { connection: 'close' },
  });
  requireProof(response.status === 200 && response.body, 'LOCAL_HTTP');
  const chunks: Uint8Array[] = [];
  let size = 0;
  for await (const bytes of response.body) {
    size += bytes.length;
    requireProof(size <= 4 << 20, 'RESPONSE_SIZE');
    chunks.push(bytes);
  }
  return Buffer.concat(chunks).toString('utf8');
}
export function verifyLoaded(item: Candidate, role: HostRole) {
  const name = unitNames[item.unit];
  const root = '/etc/systemd/system/';
  const files = dataUnits(role, item.revision, item.unit);
  for (const [path, content] of Object.entries(files))
    requireProof(trustedFile(root + path).toString('utf8') === content, 'UNIT_CHANGED');
  const unit = show(
    name,
    'LoadState',
    'FragmentPath',
    'DropInPaths',
    'NeedDaemonReload',
    'BindsTo',
    'After',
    'User',
    'Group',
    'Requisite',
    'Restart',
    'SendSIGKILL',
    'Slice',
    'EnvironmentFiles',
    'ExecStart',
    'ExecStartPre',
  );
  const uid = item.unit === 'collector' ? 'otelcol' : 'otel-forwarder';
  const folder = releaseDirectory(item.revision);
  const exec = unit.ExecStart ?? '';
  const pre = unit.ExecStartPre ?? '';
  const drops = Object.keys(files)
    .filter((file) => file !== name)
    .map((file) => root + file)
    .sort();
  requireProof(
    unit.LoadState === 'loaded' &&
      unit.FragmentPath === root + name &&
      unit.NeedDaemonReload === 'no' &&
      unit.User === uid &&
      unit.Group === uid &&
      unit.Restart === 'no' &&
      unit.SendSIGKILL === 'no' &&
      unit.Requisite?.split(' ').includes('otel-prepare.service') &&
      unit.Slice === (item.unit === 'collector' ? 'otelcol.slice' : 'otelforwarder.slice') &&
      isDeepStrictEqual((unit.DropInPaths ?? '').split(' ').filter(Boolean).sort(), drops) &&
      pre.includes('/usr/local/sbin/otel-control consume-start ' + item.unit),
    'UNIT_POLICY',
  );
  if (item.unit === 'collector') {
    const config = filesPath(item, false);
    const bin = folder + '/otelcol-contrib';
    const bindings = roleServices[role];
    requireProof(
      unit.EnvironmentFiles?.includes(config + '/collector.env') &&
        exec.includes(bin + ' --config=' + config + '/collector.yaml') &&
        pre.includes(bin + ' validate --config=' + config + '/collector.yaml') &&
        (!item.mount || pre.includes(folder + '/otel-check-wal')) &&
        bindings.every(
          (service) =>
            unit.After?.split(' ').includes(service) && unit.BindsTo?.split(' ').includes(service),
        ),
      'COLLECTOR_POLICY',
    );
  } else
    requireProof(
      exec.includes(
        node + ' ' + folder + '/forwarder.mjs ' + filesPath(item, false) + '/routes.json',
      ),
      'FORWARDER_POLICY',
    );
}
export function queued(unit: Unit) {
  return systemctl('list-jobs', '--plain', '--no-pager', '--no-legend', '--full')
    .split('\n')
    .some((line) => line.trim().split(/\s+/)[1] === unitNames[unit]);
}

function processIdentity(pid: number, item: Candidate) {
  const base = '/proc/' + pid + '/';
  const start = processStart(pid);
  const uid = item.unit === 'collector' ? 981 : 982;
  const status = readFileSync(base + 'status', 'utf8');
  const root = releaseDirectory(item.revision);
  const executable = item.unit === 'collector' ? root + '/otelcol-contrib' : node;
  const expected =
    item.unit === 'collector'
      ? [executable, '--config=' + filesPath(item, false) + '/collector.yaml']
      : [node, root + '/forwarder.mjs', filesPath(item, false) + '/routes.json'];
  const argv = readFileSync(base + 'cmdline', 'utf8').split('\0');
  requireProof(
    readlinkSync(base + 'exe') === executable &&
      isDeepStrictEqual(argv, [...expected, '']) &&
      Number(/^Uid:\s+(\d+)/m.exec(status)?.[1]) === uid &&
      Number(/^Gid:\s+(\d+)/m.exec(status)?.[1]) === uid &&
      readFileSync(base + 'cgroup', 'utf8')
        .trim()
        .endsWith('/' + unitNames[item.unit]) &&
      readFileSync(base + 'environ', 'utf8')
        .split('\0')
        .includes('INVOCATION_ID=' + item.invocationId) &&
      processStart(pid) === start,
    'PROCESS_IDENTITY',
  );
  return start;
}

export async function inspectUnit(cloud: HostCloud, unit: Unit): Promise<UnitInspection> {
  const result: UnitInspection = { state: 'UNKNOWN' };
  try {
    const localState = record(unit);
    const { installed, staged, preparedRevision, lastStopped, absentRevision } = localState;
    if (preparedRevision) result.preparedRevision = preparedRevision;
    if (lastStopped) {
      result.lastStoppedRevision = lastStopped.revision;
      result.cleanExit = lastStopped.cleanExit;
    }
    if (installed) result.installedRevision = installed.revision;
    if (absentRevision) result.installedRevision = absentRevision;
    if (staged?.bootId === bootId()) {
      result.stagedRevision = staged.revision;
      result.graphDigest = staged.graphDigest;
      result.routes = staged.routes;
      if (!staged.consumed) result.challenge = staged.challenge;
    }
    const active = await cloud.slot(unit);
    result.slot = active
      ? {
          instanceId: active.instanceId,
          unit: active.unit,
          startId: active.startId,
          state: active.state,
        }
      : null;
    const info = show(
      unitNames[unit],
      'MainPID',
      'ControlPID',
      'ActiveState',
      'SubState',
      'InvocationID',
      'LoadState',
    );
    const listeners = sampleListeners(unit);
    result.listeners = [...new Set(listeners.map((l) => l.port))].sort((a, b) => a - b);
    result.queuedJob = queued(unit);
    const pid = Number(info.MainPID);
    if (pid > 1) result.pid = pid;
    if (info.InvocationID) result.invocationId = info.InvocationID;
    if (
      !result.queuedJob &&
      !listeners.length &&
      info.ActiveState === 'inactive' &&
      ((info.LoadState === 'not-found' && !result.pid && !info.ControlPID) ||
        ((info.LoadState === 'loaded' || info.LoadState === 'not-found') &&
          info.ControlPID === '0' &&
          pid === 0))
    ) {
      result.state = absentRevision && !active ? 'ABSENT' : 'STOPPED';
      return result;
    }
    requireProof(
      installed &&
        installed.bootId === bootId() &&
        installed.invocationId &&
        installed.consumed &&
        installed.startId &&
        pid > 1 &&
        info.ActiveState === 'active' &&
        info.SubState === 'running' &&
        info.InvocationID === installed.invocationId,
      'STALE_SERVICE',
    );
    verifyLoaded(installed, cloud.cfg.role);
    checkFiles(installed, false);
    const start = processIdentity(pid, installed);
    result.startId = installed.startId;
    result.state = 'RUNNING';
    result.runningRevision = installed.revision;
    result.processStart = start;
    result.ready = false;
    if (!staged) {
      result.graphDigest = installed.graphDigest;
      result.routes = installed.routes;
    }
    result.runningGraphDigest = installed.graphDigest;
    result.runningRoutes = installed.routes;
    checkListeners(listeners, pid, unit, cloud.cfg.role, installed.routes, cloud.host.privateIp);
    await localGet(unit === 'collector' ? 13133 : 8889);
    requireProof(processStart(pid) === start, 'SERVICE_CHANGED');
    result.ready = true;
  } catch {
    /* Partial observations are evidence. Never infer absence or health. */
  }
  return result;
}

export function requireForwarder(collector: Candidate, service: UnitInspection, role: HostRole) {
  const ports = collector.routes
    .filter((r) => r !== 'main')
    .map((r) => (r === 'a' ? 14318 : 14319));
  if (!ports.length || role === 'msk-ingress') {
    requireProof(
      (service.state === 'ABSENT' || service.state === 'STOPPED') &&
        service.slot === null &&
        !service.queuedJob &&
        !service.pid &&
        service.listeners?.length === 0,
      'UNEXPECTED_FORWARDER',
    );
    return;
  }
  requireProof(
    service.state === 'RUNNING' &&
      service.ready &&
      service.runningRevision === collector.revision &&
      service.slot?.state === 'RUNNING' &&
      service.slot.startId === service.startId &&
      isDeepStrictEqual(
        service.listeners,
        [8889, ...ports].sort((a, b) => a - b),
      ),
    'FORWARDER_NOT_READY',
  );
}
