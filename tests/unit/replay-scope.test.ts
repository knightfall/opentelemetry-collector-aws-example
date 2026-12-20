import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { queueId } from '../../collector/render/routes.js';
import type { HostCloud } from '../../scripts/ubuntu/cloud.js';
import type { Frame, Session } from '../../scripts/ubuntu/ipc.js';
import { recoveryCredentialDigest, type Recovery } from '../../scripts/ubuntu/contract.js';
import { replayOrigin, requireQueueGeneration } from '../../scripts/ubuntu/replay-scope.js';
import { JournalClient } from '../../scripts/ubuntu/delivery.js';
import { SenderJournal, armSchema } from '../../scripts/ubuntu/sender.js';
import { dispatchService, senderService } from '../../scripts/ubuntu/sockets.js';
import { hash } from '../../scripts/ubuntu/system.js';

const fake = vi.hoisted(() => ({
  journalBytes: 0,
  post: vi.fn(),
  record: vi.fn(),
  serve: vi.fn(),
  outbox: vi.fn(),
}));
// Run the real sender transitions, including its append after ARM, with
// disposable in-memory I/O. No host journal or real root ownership is needed.
vi.mock('node:fs', async (original) => ({
  ...(await original<typeof import('node:fs')>()),
  existsSync: () => false,
  openSync: (path: string) => {
    if (!path.endsWith('.jsonl')) throw new Error('UNEXPECTED_FILE');
    return 77;
  },
  fstatSync: () => ({
    isFile: () => true,
    uid: 0,
    nlink: 1,
    mode: 0o600,
    size: fake.journalBytes,
  }),
  writeFileSync: (_: number, bytes: Buffer) => {
    fake.journalBytes += bytes.length;
  },
  fsyncSync: () => {},
  closeSync: () => {},
}));
vi.mock('../../scripts/ubuntu/ipc.js', () => ({
  serve: fake.serve,
  checkServicePeer: (p: unknown) => p,
  observePeer: (p: unknown) => p,
}));
vi.mock('../../scripts/ubuntu/records.js', () => ({ record: fake.record }));
vi.mock('../../scripts/ubuntu/system.js', async (original) => ({
  ...(await original<typeof import('../../scripts/ubuntu/system.js')>()),
  readState: () => undefined,
  writeState: fake.outbox,
  atomic: (path: string, bytes: Buffer) => {
    if (path.endsWith('.jsonl')) fake.journalBytes = bytes.length;
  },
  now: () => 100,
  bootId: () => writer.bootId,
}));
vi.mock('../../scripts/ubuntu/delivery.js', async (original) => ({
  ...(await original<typeof import('../../scripts/ubuntu/delivery.js')>()),
  signedPost: () => fake.post,
}));
const selected = [queueId('a', 'logs'), queueId('b', 'metrics')];
const writer = {
  deploymentId: 'example',
  instanceId: 'i-00112233445566778',
  bootId: '12345678-0123-4567-89ab-cdef01234567',
  startId: 'replay-start',
  revision: 'r0041',
  volumeId: 'vol-00112233445566778',
  sourceVolumeId: 'vol-10112233445566778',
  queueGeneration: 5,
};
const routes = ['a', 'b'] as const;
const invocationId = 'd'.repeat(32);
const arm = {
  startId: writer.startId,
  invocationId,
  bootId: writer.bootId,
  revision: writer.revision,
  role: 'wal-replay' as const,
  routes,
  baselineRef: hash('inspected'),
};
const generation = { ...arm, deploymentId: writer.deploymentId };
const attempt = {
  ...writer,
  route: 'a',
  signal: 'logs',
  itemIds: ['record-1'],
  eventId: 'event-1',
  attemptId: 'attempt-1',
  boundary: 'ATTEMPT',
};
const credentials = {
  destinations: { a: 'sink-a', b: 'sink-b' },
  credentialRefs: { a: 'reference-a', b: 'reference-b' },
  credentialVersions: { a: 1, b: 'version-b' },
};
const permit = {
  ...writer,
  unit: 'collector',
  state: 'STARTING',
  operationId: 'recover',
  graphDigest: hash('graph'),
  challenge: hash('challenge'),
  expiresAt: 200,
  baselineRef: arm.baselineRef,
  routes,
  routeGeneration: 2,
  recoveryGeneration: 3,
  credentialDigest: recoveryCredentialDigest(credentials),
  filesystemUuid: '12345678-0123-4567-89ab-cdef01234568',
  volumeGeneration: 7,
  hostGeneration: 4,
};
const origin = {
  operationId: permit.operationId,
  routeGeneration: permit.routeGeneration,
  recoveryGeneration: permit.recoveryGeneration,
  sourceVolumeId: writer.sourceVolumeId,
  inspectionDigest: permit.baselineRef,
  sourceWriter: {
    instanceId: 'i-50112233445566778',
    startId: 'original-start',
    binaryDigest: hash('binary'),
    readerDigest: hash('reader'),
  },
  snapshotId: 'snap-00112233445566778',
  inspectionVolumeId: 'vol-20112233445566778',
  readerDigest: hash('reader'),
  deliveryProofDigest: hash('delivered'),
  reconciledDigest: hash('reconciled'),
};
const installed = {
  ...permit,
  replayOrigin: origin,
  manifestDigest: hash('manifest'),
  replayQueues: selected,
  consumed: true,
  invocationId,
  mount: {
    volumeId: writer.volumeId,
    writable: true,
    bootId: writer.bootId,
    filesystemUuid: permit.filesystemUuid,
    volumeGeneration: permit.volumeGeneration,
  },
};
const recovery = {
  ...permit,
  ...origin,
  queues: selected,
  authorized: true,
  phase: 'OPEN',
  replayConfig: { sha256: permit.graphDigest },
  replayVolumeId: writer.volumeId,
  copyGeneration: permit.volumeGeneration,
  manifestDigest: installed.manifestDigest,
  ...credentials,
};
async function session(
  channel: 'journal' | 'sender' | 'disposition',
  r: object = recovery,
  current: object = permit,
  role: 'wal-replay' | 'ebs-ingress' | 'msk-egress' | 'msk-ingress' = 'wal-replay',
) {
  const cloud = {
    cfg: { role, deploymentId: writer.deploymentId },
    host: {
      instanceId: writer.instanceId,
      policy: { journal: {}, disposition: {} },
      region: 'ap-southeast-2',
    },
    slot: async () => permit,
    permit: async () => current,
    required: async (key: string) => {
      expect(key).toBe('RECOVERY#' + writer.instanceId);
      return r;
    },
  } as unknown as HostCloud;
  if (channel !== 'sender') await dispatchService(cloud, channel);
  else await senderService(cloud);
  const make = fake.serve.mock.lastCall![1] as () => Session;
  const client = make();
  return (verb: Frame['verb'], body: unknown) =>
    client.receive({ verb, body, requestId: 'one', version: 1 }, { pid: 222, uid: 981, gid: 981 });
}
beforeEach(() => {
  vi.stubEnv('INVOCATION_ID', 'a'.repeat(32));
  vi.resetAllMocks();
  fake.journalBytes = 0;
  fake.record.mockReturnValue({ installed });
  fake.post.mockImplementation(async (data: typeof attempt) => ({
    eventId: data.eventId,
    recorded: true,
    sequence: 1,
    sha256: hash(JSON.stringify(data)),
    prior: {
      sourceVolumeId: writer.sourceVolumeId,
      queueGeneration: writer.queueGeneration,
      states: ['ADMITTED'],
    },
  }));
});
afterEach(() => vi.unstubAllEnvs());
it('binds a replay journal to each approved route and signal before writing an outbox or contacting the authority', async () => {
  const receive = await session('journal');
  await receive('HELLO', { startId: writer.startId });
  for (const change of [
    { signal: 'metrics' },
    { route: 'b' },
    { route: 'main' },
    { signal: 'traces' },
    { replayQueues: selected },
  ]) {
    await expect(receive('EVENT', { ...attempt, ...change })).rejects.toThrow();
  }
  expect(fake.post).not.toHaveBeenCalled();
  expect(fake.outbox.mock.calls.some(([file]) => String(file).includes('outbox-'))).toBe(false);
  await expect(receive('EVENT', attempt)).resolves.toMatchObject({ recorded: true });
  expect(fake.post).toHaveBeenCalledTimes(1);
  expect(fake.post).toHaveBeenCalledWith(attempt);
});
it('requires the installed selection, matching recovery and permit on both privileged sockets', async () => {
  for (const channel of ['sender', 'journal'] as const) {
    for (const change of [
      { queues: undefined },
      { queues: [...selected, queueId('b', 'logs')] },
      { phase: 'HELD' },
      { destinations: { a: 'sink-a', b: 'another' } },
      { inspectionVolumeId: 'not-a-volume' },
      { inspectionVolumeId: 'vol-50112233445566778' },
      { snapshotId: 'snap-50112233445566778' },
      { readerDigest: hash('different reader') },
      { sourceWriter: { ...origin.sourceWriter, startId: 'unrelated-start' } },
      { deliveryProofDigest: undefined },
      { reconciledDigest: hash('unrelated copy') },
      { expiresAt: 100 },
      { expiresAt: '200' },
      { authorized: false },
      { inspectionDigest: hash('wrong') },
      { sourceVolumeId: writer.volumeId },
      { startId: 'wrong' },
      { replayVolumeId: 'vol-30112233445566778' },
      { manifestDigest: hash('wrong') },
      { operationId: 'other' },
      { replayConfig: { sha256: hash('other') } },
    ]) {
      fake.record.mockReturnValue({ installed: { ...installed, consumed: channel === 'journal' } });
      const receive = await session(channel, { ...recovery, ...change });
      await expect(
        channel === 'sender' ? receive('ARM', arm) : receive('HELLO', { startId: writer.startId }),
      ).rejects.toThrow();
    }
  }
  expect(fake.post).not.toHaveBeenCalled();
});
it.each(['sender', 'journal'] as const)(
  'rejects a different retained volume on the %s socket even if the queues and permit still match',
  async (channel) => {
    fake.record.mockReturnValue({ installed: { ...installed, consumed: channel === 'journal' } });
    const receive = await session(channel, {
      ...recovery,
      sourceVolumeId: 'vol-40112233445566778',
    });
    await expect(
      channel === 'sender' ? receive('ARM', arm) : receive('HELLO', { startId: writer.startId }),
    ).rejects.toThrow();
    expect(fake.post).not.toHaveBeenCalled();
  },
);
it('preserves the verified replay origin across a record round trip with and without delivered batches', async () => {
  for (const proof of [true, false]) {
    const r = JSON.parse(JSON.stringify(recovery)) as Recovery;
    if (!proof) {
      delete r.deliveryProofDigest;
      delete r.reconciledDigest;
      delete r.sourceWriter.readerDigest;
    }
    const origin = replayOrigin(r);
    fake.record.mockReturnValue({
      installed: { ...installed, replayOrigin: JSON.parse(JSON.stringify(origin)) },
    });
    const journal = await session('journal', r);
    await expect(journal('HELLO', { startId: writer.startId })).resolves.toMatchObject({
      accepted: true,
    });
    r.sourceWriter.startId = 'different';
    expect(origin.sourceWriter.startId).toBe('original-start');
    await expect(
      (await session('journal', r))('HELLO', { startId: writer.startId }),
    ).rejects.toThrow('REPLAY_SESSION');
  }
});
it('requires a positive, exact generation at installation and at connection time', () => {
  expect(() => requireQueueGeneration(5, 5)).not.toThrow();
  for (const invalid of [undefined, -1, 0, 0.5, NaN, Number.MAX_SAFE_INTEGER + 1]) {
    expect(() => requireQueueGeneration(invalid, invalid)).toThrow('QUEUE_GENERATION');
  }
  expect(() => requireQueueGeneration(4, 5)).toThrow('QUEUE_GENERATION');
});
it('keeps both registrations valid when only the lease is renewed', async () => {
  const current = { ...recovery };
  fake.record.mockReturnValue({ installed: { ...installed, consumed: false } });
  const sender = await session('sender', current);
  await expect(sender('ARM', arm)).resolves.toBe(writer.startId);
  fake.record.mockReturnValue({ installed });
  current.expiresAt += 30;
  await expect(
    sender('HELLO', { kind: 'HELLO', startId: writer.startId, sequence: 1 }),
  ).resolves.toEqual({ sequence: 1 });
  const journal = await session('journal', current);
  await expect(journal('HELLO', { startId: writer.startId })).resolves.toMatchObject({
    accepted: true,
  });
});
it('checks the retained source again between sender ARM and HELLO', async () => {
  const current = { ...recovery };
  fake.record.mockReturnValue({ installed: { ...installed, consumed: false } });
  const receive = await session('sender', current);
  await expect(receive('ARM', arm)).resolves.toBe(writer.startId);
  fake.record.mockReturnValue({ installed });
  current.sourceVolumeId = 'vol-40112233445566778';
  await expect(
    receive('HELLO', { kind: 'HELLO', startId: writer.startId, sequence: 1 }),
  ).rejects.toThrow('REPLAY_SESSION');
});
it.each([
  'queue generation',
  'inspection digest',
  'recovery generation',
  'absent recovery generation',
] as const)('blocks %s changes on both sockets after ARM', async (field) => {
  const current = { ...permit };
  const r = { ...recovery };
  const saved = JSON.parse(JSON.stringify(installed)) as typeof installed;
  fake.record.mockReturnValue({ installed: { ...saved, consumed: false } });
  const sender = await session('sender', r, current);
  await expect(sender('ARM', arm)).resolves.toBe(writer.startId);
  fake.record.mockReturnValue({ installed: saved });
  if (field === 'queue generation') current.queueGeneration++;
  else if (field === 'recovery generation') current.recoveryGeneration = ++r.recoveryGeneration;
  else if (field === 'absent recovery generation') {
    Reflect.deleteProperty(current, 'recoveryGeneration');
    Reflect.deleteProperty(r, 'recoveryGeneration');
  } else current.baselineRef = r.inspectionDigest = hash('substituted inspection');
  const journal = await session('journal', r, current);
  const reason =
    field === 'queue generation'
      ? 'QUEUE_GENERATION'
      : field === 'inspection digest'
        ? 'STALE_SESSION'
        : 'REPLAY_SESSION';
  await expect
    .soft(sender('HELLO', { kind: 'HELLO', startId: writer.startId, sequence: 1 }))
    .rejects.toThrow(reason);
  await expect.soft(journal('HELLO', { startId: writer.startId })).rejects.toThrow(reason);
  expect(fake.post).not.toHaveBeenCalled();
});
it('only admits the installed queue generation on the EBS ingress journal', async () => {
  const current = { ...permit };
  const { replayQueues: _selection, replayOrigin: _origin, ...ingress } = installed;
  fake.record.mockReturnValue({ installed: ingress });
  const journal = await session('journal', {}, current, 'ebs-ingress');
  await expect(journal('HELLO', { startId: writer.startId })).resolves.toMatchObject({
    accepted: true,
  });
  for (const queueGeneration of [0, -1, current.queueGeneration + 1, 1.5]) {
    const changed = await session('journal', {}, { ...current, queueGeneration }, 'ebs-ingress');
    await expect(changed('HELLO', { startId: writer.startId })).rejects.toThrow();
  }
});
it.each(['ebs-ingress', 'msk-egress'] as const)(
  'binds %s callbacks to the installed destinations and route generation',
  async (role) => {
    const channel = role === 'ebs-ingress' ? 'journal' : 'disposition';
    const original = { ...permit, routes: ['main', 'b'] };
    fake.record.mockReturnValue({
      installed: { ...installed, ...original, replayQueues: undefined, replayOrigin: undefined },
    });
    const hello = { startId: writer.startId };
    await expect(
      (await session(channel, {}, original, role))('HELLO', hello),
    ).resolves.toMatchObject({ accepted: true });
    for (const drift of [
      { routes: ['main', 'a', 'b'] },
      { routes: ['main'] },
      { routeGeneration: original.routeGeneration + 1 },
    ]) {
      const changed = await session(channel, {}, { ...original, ...drift }, role);
      await expect.soft(changed('HELLO', hello)).rejects.toThrow('STALE_SESSION');
    }
    expect(fake.post).not.toHaveBeenCalled();
  },
);
it.each(['msk-ingress', 'msk-egress'] as const)(
  'rechecks %s sender routes, generation and baseline after ARM',
  async (role) => {
    for (const drift of [
      {},
      { routes: ['main'] },
      { routeGeneration: permit.routeGeneration + 1 },
      { baselineRef: hash('other') },
    ]) {
      const current = { ...permit, routes: ['main', 'b'] };
      const item = { ...installed, ...current, replayQueues: undefined, replayOrigin: undefined };
      fake.record.mockReturnValue({ installed: { ...item, consumed: false } });
      const sender = await session('sender', {}, current, role);
      await expect(sender('ARM', { ...arm, role, routes: current.routes })).resolves.toBe(
        writer.startId,
      );
      fake.record.mockReturnValue({ installed: item });
      Object.assign(current, drift);
      const hello = sender('HELLO', { kind: 'HELLO', startId: writer.startId, sequence: 1 });
      if (Object.keys(drift).length) await expect.soft(hello).rejects.toThrow('STALE_SESSION');
      else await expect(hello).resolves.toEqual({ sequence: 1 });
    }
  },
);
it('never lets a socket caller supply a selection, including on the ARM handshake', async () => {
  expect(armSchema.safeParse({ ...arm, replayQueues: selected }).success).toBe(false);
  fake.record.mockReturnValue({ installed: { ...installed, consumed: false } });
  const receive = await session('sender');
  await expect(receive('ARM', arm)).resolves.toBe(writer.startId);
  fake.record.mockReturnValue({
    installed: { ...installed, replayQueues: [...selected, queueId('a', 'metrics')] },
  });
  await expect(
    receive('HELLO', { kind: 'HELLO', startId: writer.startId, sequence: 1 }),
  ).rejects.toThrow('REPLAY');
  const journal = await session('journal');
  await expect(
    journal('HELLO', { startId: writer.startId, replayQueues: selected }),
  ).rejects.toThrow();
});
it('rejects missing, extraneous, repeated and malformed selections before any replay', () => {
  for (const replayQueues of [
    undefined,
    [],
    [selected[0]!],
    [...selected, selected[0]!],
    [...selected, queueId('main', 'logs')],
    [...selected, selected[0]! + '-extra'],
    ['a/logs', 'b/metrics'],
  ]) {
    const scope = { routes, ...(replayQueues && { replayQueues }) };
    expect(() => new SenderJournal({ ...generation, ...scope }, () => {})).toThrow();
    expect(() => new JournalClient({ ...writer, ...scope }, fake.post, () => {})).toThrow();
  }
});
it('rejects an unselected route and signal before starting any child attempt', () => {
  for (const [route, signal, allowed] of [
    ['a', 'logs', true],
    ['b', 'metrics', true],
    ['a', 'metrics', false],
    ['b', 'logs', false],
    ['a', 'traces', false],
  ] as const) {
    const replayQueues = [...selected];
    const observer = new SenderJournal({ ...generation, replayQueues }, () => {});
    replayQueues.push(queueId('b', 'logs'));
    observer.accept({ kind: 'HELLO', startId: writer.startId, sequence: 1 }, 100);
    const begin = () =>
      observer.accept(
        {
          kind: 'BEGIN',
          route,
          signal,
          dispatchId: 'first',
          identity: 'item',
          startId: writer.startId,
          sequence: 2,
        },
        100,
      );
    if (allowed) expect(begin()).toBe(2);
    else expect(begin).toThrow('SENDER_GAP');
    expect(observer.evidence(100)).toMatchObject({ admitted: allowed ? 1 : 0, gap: !allowed });
  }
});
it('does not permit live writers or ordinary MSK observers to claim replay authority', () => {
  expect(
    () =>
      new JournalClient(
        { ...writer, sourceVolumeId: writer.volumeId, routes, replayQueues: selected },
        fake.post,
        () => {},
      ),
  ).toThrow();
  expect(
    () =>
      new SenderJournal({ ...generation, role: 'msk-egress', replayQueues: selected }, () => {}),
  ).toThrow();
});
