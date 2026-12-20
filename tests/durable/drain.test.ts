import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { afterAll, afterEach, beforeAll, it, expect, vi } from 'vitest';
import type { HostInspection, StartPermit, UnitInspection } from '../../scripts/ubuntu/contract.js';
import * as admission from '../../automation/admission.js';
import * as aws from '../../automation/aws.js';
import * as commands from '../../automation/ssm.js';
import * as health from '../../automation/drain.js';
import { drain } from '../../automation/drainCollector.js';
import { Blocked, deployment, hash } from '../../automation/contracts.js';
import { initialHook } from '../../automation/hooks.js';
import { drainedEvidence } from '../../automation/recovery-history.js';
import { reserveUnit } from '../../automation/registry.js';
import { settleDisk } from '../../automation/shutdown.js';
import { queueId } from '../../collector/render/routes.js';
import { signals } from '../../lib/configuration/schema.js';
import { harness } from './harness.js';

beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
afterEach(() => vi.restoreAllMocks());
const instanceId = 'i-0123456789abcdef0',
  volumeId = 'vol-1234567890abcdef0',
  bootId = '12345678-0123-4567-89ab-cdef01234567';
const mount = {
  bootId,
  volumeId,
  volumeGeneration: 1,
  serial: volumeId.replace('-', ''),
  filesystemUuid: bootId,
  device: '/dev/nvme1n1',
  majorMinor: '259:1',
  mountId: 18,
  writable: true,
  uid: 981,
  gid: 981,
  mode: 0o700,
};
const p: StartPermit = {
  startId: 'first',
  state: 'RUNNING',
  unit: 'collector',
  revision: 'r0001',
  graphDigest: 'graph',
  routes: ['main'],
  bootId,
  instanceId,
  volumeId,
  filesystemUuid: bootId,
  queueGeneration: 1,
  operationId: 'startup',
  expiresAt: 123,
  routeGeneration: 1,
  invocationId: 'abc',
  processStart: '789',
  hostGeneration: 1,
  challenge: 'used',
};
const offline: UnitInspection = { state: 'STOPPED', queuedJob: false, slot: null, listeners: [] };

it('pins the last A interval through a clean stop and restart without A', async () => {
  const old: StartPermit = { ...p, routes: ['main', 'a'], state: 'STOPPED' };
  const digest = hash('closed');
  const source = { volumeId, owner: instanceId, uuid: bootId, queueGeneration: 1 };
  const t = await harness(
    'drainCollector',
    { kind: 'drain', instanceId, role: 'ingress', targetRevision: 'r0002', parked: [] },
    async (w) => {
      await settleDisk(
        w,
        old,
        { bootId, mount, sampledAt: w.at, collector: offline, forwarder: offline },
        { gateDigest: hash('gate'), parked: [], times: [] },
        false,
      );
      return w.success('DRAINED');
    },
  );
  await t.seed('WAL#' + volumeId, {
    ...source,
    startId: old.startId,
    revision: old.revision,
    disposition: 'OPEN',
    parked: [],
    mount,
  });
  await t.seed('START#' + instanceId + '#first', old);
  await t.seed('ROUTES', {
    allowed: ['main'],
    ingress: ['main'],
    routeGeneration: 2,
    phase: 'OPEN',
  });
  vi.spyOn(aws, 'invokeControl').mockImplementation(async (_s, _name, request) => ({
    ...request,
    writerFenced: true,
    from: '1',
    through: '10',
    complete: true,
    gaps: 0,
    unknown: 0,
    permanent: 0,
    digest,
    queues: old.routes.flatMap((route) =>
      signals.map((signal) => ({
        route,
        signal,
        admitted: '1',
        delivered: '1',
        pending: '0',
        itemDigest: hash(queueId(route, signal) + '\0'),
      })),
    ),
  }));
  expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED' });
  const next: StartPermit = {
    ...p,
    startId: 'second',
    walRuntime: {
      releaseDigest: hash('release'),
      binaryDigest: hash('collector'),
      readerDigest: hash('reader'),
    },
    state: 'STARTING',
    operationId: 'update',
    routeGeneration: 2,
    revision: 'r0002',
    volumeGeneration: 2,
    challenge: hash('next'),
    graphDigest: hash('r0002'),
    expiresAt: t.now() + 80,
  };
  await t.db.write(await reserveUnit(t.db, 'example', next, t.now()));
  const opened = (await t.db.get<WalRecord>(deployment('example', 'WAL#' + volumeId))).value!;
  const disk = { ...opened, ...source, startId: next.startId };
  const rows = await drainedEvidence(t.db, 'example', disk, ['main']);
  expect(rows).toHaveLength(3);
  expect(rows.every((row) => row.route === 'a' && row.pending === '0')).toBe(true);
  expect(opened).not.toHaveProperty('journalDigest');
  await expect(
    drainedEvidence(t.db, 'example', { ...disk, queueGeneration: 2 }, ['main']),
  ).rejects.toThrow('JOURNAL_IDENTITY');
  await expect(drainedEvidence(t.db, 'example', disk, ['main', 'a'])).rejects.toThrow(
    'DRAINED_ROUTE_CONFLICT',
  );
  await t.seed('START#' + instanceId + '#first', { ...old, state: 'RUNNING' });
  await expect(drainedEvidence(t.db, 'example', disk, ['main'])).rejects.toThrow(
    'DRAINED_ROUTE_CONFLICT',
  );
}, 30000);

async function setup(
  fault?:
    | 'journal'
    | 'exit'
    | 'process'
    | 'connection'
    | 'park'
    | 'uncovered'
    | 'completed'
    | 'regressed',
) {
  const disables = !!fault && ['park', 'uncovered', 'completed', 'regressed'].includes(fault);
  const routes: ('main' | 'a')[] = disables ? ['main', 'a'] : ['main'];
  const t = await harness(
    'drainCollector',
    { kind: 'drain', instanceId, role: 'ingress', hookAttempt: 'test-operation', parked: [] },
    drain,
  );
  await t.seed('INVENTORY', { ...t.s, policy: { drainTimeoutSeconds: 900 } });
  await t.seed('WAL#' + volumeId, {
    volumeId,
    owner: instanceId,
    uuid: bootId,
    startId: 'first',
    queueGeneration: 1,
    disposition: 'OPEN',
    mount,
    parked: [],
    revision: p.revision,
  });
  await t.seed('SLOT#' + instanceId + '#collector', {
    instanceId,
    unit: 'collector',
    startId: p.startId,
    state: 'RUNNING',
  });
  await t.seed('START#' + instanceId + '#first', { ...p, routes });
  if (disables)
    await t.seed('PENDING', {
      revision: 'r0002',
      disabled: ['a'],
      approved: ['main'],
      grantsState: 'OPEN',
      grantGeneration: 3,
    });
  await t.seed(
    'HOOK#' + instanceId + '#terminate',
    initialHook(
      { deploymentId: 'example', instanceId, role: 'ingress', transition: 'terminate' },
      'test-operation',
      t.now(),
    ),
  );
  vi.spyOn(admission, 'group').mockResolvedValue({
    Instances: [{ InstanceId: instanceId, LifecycleState: 'Terminating:Wait' }],
  } as Awaited<ReturnType<typeof admission.group>>);
  vi.spyOn(health, 'targets').mockResolvedValue(true);
  const signals = ['metrics', 'traces', 'logs'] as const;
  vi.spyOn(aws, 'invokeControl').mockImplementation(async (_s, name, request) => {
    if (name === 'hook') {
      if ('kind' in request && request.kind === 'complete') t.effects.push('complete');
      if ('kind' in request && request.kind === 'heartbeat') {
        const key = deployment('example', 'HOOK#' + instanceId + '#terminate');
        const h = (await t.db.get<import('../../automation/hooks.js').Hook>(key)).value!;
        await t.db.seed(key, {
          ...h,
          lastHeartbeat: t.now(),
          maxGap: Math.max(h.maxGap, t.now() - h.lastHeartbeat),
        });
      }
      return { accepted: true };
    }
    if (name !== 'readJournal') throw new Error('Unexpected control');
    if ('kind' in request && request.kind === 'park-coverage') {
      t.effects.push('coverage');
      return {
        ...request,
        writerFenced: false,
        complete: true,
        gaps: 0,
        unknown: 0,
        permanent: 0,
        uncovered: fault === 'uncovered' ? 1 : 0,
        through: fault === 'regressed' ? '7' : '5',
        digest: 'b'.repeat(64),
        observedAt: t.now(),
        queues: routes.flatMap((route) =>
          signals.map((signal) => ({
            route,
            signal,
            persistedItems: route === 'a' ? '1' : '0',
            dispatchedCalls: route === 'a' ? 1 : 0,
            itemDigest: 'a'.repeat(64),
          })),
        ),
      };
    }
    t.effects.push('journal');
    return {
      ...request,
      writerFenced: true,
      from: '1',
      through: '6',
      complete: true,
      gaps: 0,
      unknown: fault === 'journal' ? 1 : 0,
      permanent: 0,
      digest: 'b'.repeat(64),
      queues: routes.flatMap((route) =>
        signals.map((signal) => ({
          route,
          signal,
          admitted: '1',
          delivered: route === 'a' && fault !== 'completed' ? '0' : '1',
          pending: route === 'a' && fault !== 'completed' ? '1' : '0',
          itemDigest: 'a'.repeat(64),
        })),
      ),
    };
  });
  vi.spyOn(commands, 'command').mockImplementation((w, id, _r, label, args) =>
    w.read('fake-' + label, async () => {
      t.effects.push(args.verb);
      return { schemaVersion: 1, instanceId: id, actionId: label, status: 'OK', hostGeneration: 1 };
    }),
  );
  vi.spyOn(commands, 'inspect').mockImplementation((w, _id, _role, label) =>
    w.read('fake-' + label, async () => {
      t.advance(fault === 'connection' ? 85 : 11);
      t.effects.push('inspect');
      const stopped = t.effects.includes('stop');
      const observation: HostInspection = {
        bootId,
        sampledAt: t.now(),
        mount: t.effects.includes('unmount-wal') ? null : mount,
        forwarder: offline,
        collector: stopped
          ? { ...offline, cleanExit: fault !== 'exit', lastStoppedRevision: 'r0001' }
          : {
              state: 'RUNNING',
              runningRevision: 'r0001',
              invocationId: fault === 'process' ? 'new' : 'abc',
              processStart: '789',
              startId: 'first',
              runningGraphDigest: 'graph',
              runningRoutes: routes,
            },
        drain: {
          accepted: 100,
          refused: 0,
          activeConnections: fault === 'connection' ? 1 : 0,
          uptime: t.now(),
          queues: routes.flatMap((destination) =>
            signals.map((signal) => ({
              destination,
              signal,
              pendingBytes: 0,
              capacityBytes: 1000,
              inFlight: destination === 'a' ? 1 : 0,
              failures: destination === 'a' ? t.now() : 0,
            })),
          ),
        },
      };
      return observation;
    }),
  );
  return t;
}
it('only acknowledges a termination after the stop, sealed interval, unmount and final inspection', async () => {
  const t = await setup();
  expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'DRAINED' });
  expect(t.effects).toEqual([
    'inspect',
    'inspect',
    'inspect',
    'stop',
    'inspect',
    'journal',
    'unmount-wal',
    'inspect',
    'complete',
  ]);
  expect((await t.db.get(deployment('example', 'WAL#' + volumeId))).value).toMatchObject({
    disposition: 'CLEAN_EMPTY',
    protectedBy: 'test-operation',
    unmountedAt: t.now(),
  });
  expect(
    (await t.db.get(deployment('example', 'HOOK_DECISION#test-operation'))).value,
  ).toMatchObject({ decision: 'CONTINUE' });
}, 30000);
it.each(['journal', 'process', 'exit', 'connection'] as const)(
  'retains the source and withholds CONTINUE on %s failure',
  async (fault) => {
    const t = await setup(fault);
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    const decision = (
      await t.db.get<{ decision: string }>(deployment('example', 'HOOK_DECISION#test-operation'))
    ).value;
    expect(decision?.decision).not.toEqual('CONTINUE');
    expect(t.effects).not.toContain('unmount-wal');
    expect((await t.db.get(deployment('example', 'WAL#' + volumeId))).value).toMatchObject({
      disposition: 'OPEN',
    });
    if (fault === 'connection' || fault === 'process') expect(t.effects).not.toContain('stop');
  },
  30000,
);
import { Run } from '../../automation/runtime.js';
import { growthKey, verifyDelegation } from '../../automation/growth-queue.js';
import { remove } from '../../automation/store.js';
import type { WalRecord } from '../../automation/growth.js';

async function pendingGrowth(seconds: number) {
  const t = await setup();
  const deadline = t.now() + seconds;
  const grow = 'grow-test',
    queue = growthKey(t.s.id, volumeId);
  const key = deployment(t.s.id, 'WAL#' + volumeId);
  await t.db.seed(queue, {
    instanceId,
    volumeId,
    mappingGeneration: 8,
    startId: p.startId,
    growthOperationId: grow,
    reservedAt: t.now(),
  });
  await t.seed('OP#' + grow, {
    phase: 'RUNNING',
    deadline,
    request: { kind: 'grow', volumeId, instanceId, mappingGeneration: 8 },
  });
  await t.db.seed(key, {
    ...(await t.db.get<object>(key)).value,
    mappingGeneration: 8,
    growth: { phase: 'USABLE', target: 515, operationId: grow, mappingGeneration: 8 },
  });
  return { t, grow, queue, key, deadline };
}

it.each([
  [95, 'NO_EXTENSION_WINDOW'],
  [0, 'BLOCKED_GROWTH'],
] as const)(
  'refuses to delegate with %i seconds left on the growth operation',
  async (seconds, reasonCode) => {
    const { t } = await pendingGrowth(seconds);
    const child = vi
      .spyOn(Run.prototype, 'child')
      .mockRejectedValue(new Error('Unexpected delegate'));
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode });
    expect(child).not.toHaveBeenCalled();
    expect(t.effects).not.toContain('stop');
  },
);

it('rejects an expired growth owner still marked RUNNING when the child starts', async () => {
  const { t, grow, key } = await pendingGrowth(600);
  vi.spyOn(Run.prototype, 'child').mockImplementation(async function (this: Run, id, name, args) {
    if (args.kind !== 'extend') throw new Error('Expected extension');
    const owner = deployment(t.s.id, 'OP#' + grow);
    await t.db.seed(owner, { ...(await t.db.get<object>(owner)).value, deadline: t.now() });
    const parentService = this.h.before!;
    try {
      const child = new Run(this.h, this.s, this.db, {
        ...this.row,
        workflow: name,
        workId: id,
        input: args,
        parent: this.ref,
        parentLeases: this.leases,
        deadline: args.through,
      });
      await verifyDelegation(child, args, (await t.db.get<WalRecord>(key)).value!);
      throw new Error('Expired growth authorization accepted');
    } finally {
      this.h.before = parentService;
    }
  });
  expect(await t.invoke()).toMatchObject({
    status: 'BLOCKED',
    reasonCode: 'UNAUTHORIZED_EXTENSION',
  });
  expect(t.effects).not.toContain('stop');
});

it('pauses drain and delegates only the exact urgent extension before collecting a fresh shutdown window', async () => {
  const { t, grow, queue, deadline } = await pendingGrowth(600);
  vi.spyOn(Run.prototype, 'child').mockImplementation(function (
    this: Run,
    id,
    name,
    args,
    seconds,
  ) {
    const through = this.at + seconds;
    return this.read('fake-growth-child', async () => {
      expect(name).toBe('expandWalVolume');
      expect(args).toMatchObject({
        kind: 'extend',
        instanceId,
        volumeId,
        target: 515,
        through: deadline,
        growthOperationId: grow,
        startId: p.startId,
        hostGeneration: 1,
      });
      expect(through).toBe(deadline);
      expect((await t.db.get(deployment(t.s.id, 'LOCK#WAL#' + volumeId))).value).toBeUndefined();
      expect((await t.db.get(deployment(t.s.id, 'LOCK#HOST#' + instanceId))).value).toMatchObject({
        owner: t.ref.operationId,
      });
      t.effects.push('extension');
      await t.db.write([remove(await t.db.get(queue))]);
      return {
        operationId: t.ref.operationId,
        workId: id,
        phase: 'XFS_EXTENDED',
        status: 'SUCCEEDED',
        observedRevision: p.revision,
      };
    });
  });
  const outcome = await t.invoke();
  expect(outcome, JSON.stringify([outcome, t.effects])).toMatchObject({
    status: 'SUCCEEDED',
    phase: 'DRAINED',
  });
  expect(t.effects.filter((e) => e === 'extension')).toHaveLength(1);
  expect(t.effects.slice(0, 6)).toEqual([
    'inspect',
    'extension',
    'inspect',
    'inspect',
    'inspect',
    'stop',
  ]);
}, 30000);
it('does not authorize growth for a superseded mapping or continue a drain on unresolved conflict', async () => {
  const t = await setup();
  await t.seed('GROWING#' + volumeId, {
    instanceId,
    volumeId,
    mappingGeneration: 8,
    startId: 'other',
    growthOperationId: 'growth',
    reservedAt: t.now(),
  });
  await t.seed('OP#growth', { phase: 'RUNNING', deadline: t.now() + 600 });
  const child = vi.spyOn(Run.prototype, 'child');
  expect(await t.invoke()).toMatchObject({
    status: 'BLOCKED',
    reasonCode: 'GROWTH_SOURCE_CHANGED',
  });
  expect(child).not.toHaveBeenCalled();
  expect(t.effects).not.toContain('stop');
}, 30000);

it('honors the configured local deadline and never grants a fresh gate on retry', async () => {
  const t = await setup();
  await t.seed('INVENTORY', { ...t.s, policy: { drainTimeoutSeconds: 20 } });
  const started = t.now();
  const status = await t.invoke();
  expect(status).toMatchObject({ status: 'BLOCKED', reasonCode: 'DRAIN_TIMEOUT' });
  expect(t.effects).not.toContain('stop');
  const key = { pk: 'OP#example#test-operation', sk: 'DRAIN_WINDOW#root' };
  expect((await t.db.get(key)).value).toMatchObject({ deadline: started + 20 });
  const second = await setup();
  await second.db.seed(key, {
    startId: p.startId,
    instanceId,
    openedAt: second.now() - 900,
    deadline: second.now(),
  });
  expect(await second.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'DRAIN_TIMEOUT' });
  expect(second.effects).not.toContain('inspect');
}, 30000);

it.each(['park', 'uncovered', 'completed', 'regressed'] as const)(
  'requires independent coverage and fenced final proof for dispatched-only A work (%s)',
  async (fault) => {
    const t = await setup(fault);
    const result = await t.invoke();
    const record = (await t.db.get(deployment('example', 'WAL#' + volumeId))).value;
    expect(t.effects.slice(0, 4)).toEqual(['inspect', 'inspect', 'inspect', 'coverage']);
    if (fault === 'uncovered' || fault === 'regressed') {
      expect(result).toMatchObject({ status: 'BLOCKED' });
      if (fault === 'uncovered') expect(t.effects).not.toContain('stop');
      expect(t.effects).not.toContain('unmount-wal');
      expect(record).toMatchObject({ disposition: 'OPEN' });
    } else {
      expect(result).toMatchObject({ status: 'SUCCEEDED' });
      expect(record).toMatchObject(
        fault === 'park'
          ? { disposition: 'PARKED', parked: ['a'] }
          : { disposition: 'CLEAN_EMPTY', parked: [] },
      );
      expect(t.effects.indexOf('journal')).toBeGreaterThan(t.effects.indexOf('stop'));
    }
  },
  30000,
);

it.each(['before', 'accepted', 'contradiction'] as const)(
  'preserves the original decision after a lost completion reply (%s)',
  async (point) => {
    const t = await setup();
    const invoke = vi.mocked(aws.invokeControl).getMockImplementation()!;
    const key = deployment(t.s.id, 'HOOK#' + instanceId + '#terminate');
    let issued = 0;
    vi.mocked(aws.invokeControl).mockImplementation(async (s, name, request) => {
      if (name === 'hook' && 'kind' in request && request.kind === 'complete') {
        issued++;
        if (point !== 'before') {
          const h = await t.db.get(key);
          await t.db.seed(key, {
            ...(h.value as object),
            completingAt: t.now(),
            completedAt: t.now(),
            decision: point === 'accepted' ? 'CONTINUE' : 'ABANDON',
            phase: point === 'accepted' ? 'ACKNOWLEDGED' : 'ABANDONED',
          });
        }
        throw new Blocked('HOOK_UNKNOWN');
      }
      return invoke(s, name, request);
    });
    expect(await t.invoke()).toMatchObject(
      point === 'accepted'
        ? { status: 'SUCCEEDED' }
        : { status: 'BLOCKED', reasonCode: 'HOOK_UNKNOWN' },
    );
    expect(issued).toBe(1);
    expect(
      (await t.db.get(deployment(t.s.id, 'HOOK_DECISION#test-operation'))).value,
    ).toMatchObject({ decision: 'CONTINUE', gate: 'DRAINED' });
  },
  30000,
);

it.each(['expired', 'writer', 'already-stopping', 'deadline'] as const)(
  'resamples a stale final window only before a stop and with the same writer (%s)',
  async (fault) => {
    const t = await setup();
    if (fault === 'deadline')
      await t.seed('INVENTORY', { ...t.s, policy: { drainTimeoutSeconds: 50 } });
    vi.mocked(health.targets).mockImplementation(async () => {
      if (t.effects.filter((e) => e === 'inspect').length === 3) {
        t.advance(16);
        if (fault === 'writer')
          await t.seed('START#' + instanceId + '#first', { ...p, invocationId: 'other' });
        if (fault === 'already-stopping')
          await t.seed('STOP#' + instanceId + '#first', { gateDigest: 'other' });
      }
      return true;
    });
    const outcome = await t.invoke();
    if (fault === 'expired') {
      expect(outcome).toMatchObject({ status: 'SUCCEEDED', phase: 'DRAINED' });
      expect(t.effects.slice(0, 7)).toEqual([...Array<string>(6).fill('inspect'), 'stop']);
      expect(t.effects.filter((e) => e === 'stop')).toHaveLength(1);
      expect((await t.db.get(deployment(t.s.id, 'LOCK#WAL#' + volumeId))).value).toEqual({
        generation: 2,
      });
    } else {
      expect(outcome).toMatchObject({ status: 'BLOCKED' });
      expect(t.effects).not.toContain('stop');
    }
  },
  30000,
);

it.each(['settles', 'starts', 'gap', 'unexplained', 'regression', 'active'] as const)(
  'requires independent journal and sender agreement after a parked call moves (%s)',
  async (fault) => {
    const t = await setup('park');
    const invoke = vi.mocked(aws.invokeControl).getMockImplementation()!;
    const observe = vi.mocked(commands.inspect).getMockImplementation()!;
    vi.mocked(commands.inspect).mockImplementation(async (...args) => {
      const x = await observe(...args);
      const moved = await args[0].read('test-racing-call', async () =>
        t.effects.includes('coverage'),
      );
      const q = x.drain!.queues.find((q) => q.destination === 'a' && q.signal === 'logs')!;
      if (fault === 'starts' && !moved) {
        q.inFlight = 0;
        q.pendingBytes = 100;
      }
      if (fault !== 'starts' && fault !== 'unexplained' && moved) q.inFlight = 0;
      return x;
    });
    vi.mocked(aws.invokeControl).mockImplementation(async (s, name, request) => {
      const response = await invoke(s, name, request);
      if (name !== 'readJournal') return response;
      const result = response as {
        queues: {
          route: string;
          signal: string;
          persistedItems: string;
          dispatchedCalls: number;
          delivered: string;
          pending: string;
        }[];
        through: string;
      };
      const item = result.queues.find(
        (q) => q.route === (fault === 'active' ? 'main' : 'a') && q.signal === 'logs',
      )!;
      if ('kind' in request && request.kind === 'park-coverage') {
        if (fault === 'gap') result.queues.pop();
        if (fault === 'regression' && t.effects.filter((e) => e === 'coverage').length > 1)
          result.through = '4';
        if (fault !== 'starts') {
          item.persistedItems = fault === 'active' ? '1' : '0';
          item.dispatchedCalls = fault === 'active' ? 1 : 0;
        }
      } else if (fault === 'settles') {
        item.delivered = '1';
        item.pending = '0';
      }
      return response;
    });
    const outcome = await t.invoke();
    if (fault === 'settles' || fault === 'starts') {
      expect(outcome).toMatchObject({ status: 'SUCCEEDED', phase: 'DRAINED' });
      expect(t.effects.slice(0, 9)).toEqual([
        'inspect',
        'inspect',
        'inspect',
        'coverage',
        'inspect',
        'inspect',
        'inspect',
        'coverage',
        'stop',
      ]);
      expect(t.effects.filter((e) => e === 'stop')).toHaveLength(1);
    } else {
      expect(outcome).toMatchObject({ status: 'BLOCKED' });
      expect(t.effects).not.toContain('stop');
    }
  },
  30000,
);
