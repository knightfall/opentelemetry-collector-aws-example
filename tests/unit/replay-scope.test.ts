import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { queueId } from '../../collector/render/routes.js';
import type { HostCloud } from '../../scripts/ubuntu/cloud.js';
import type { Frame, Session } from '../../scripts/ubuntu/ipc.js';
import { recoveryCredentialDigest } from '../../scripts/ubuntu/contract.js';
import { JournalClient } from '../../scripts/ubuntu/delivery.js';
import { SenderJournal, armSchema } from '../../scripts/ubuntu/sender.js';
import { dispatchService, senderService } from '../../scripts/ubuntu/sockets.js';
import { hash } from '../../scripts/ubuntu/system.js';

const fake = vi.hoisted(() => ({
  post: vi.fn(),
  record: vi.fn(),
  serve: vi.fn(),
  outbox: vi.fn(),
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
  atomic: () => {},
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
const installed = {
  ...permit,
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
  queues: selected,
  authorized: true,
  phase: 'OPEN',
  inspectionDigest: arm.baselineRef,
  replayConfig: { sha256: permit.graphDigest },
  replayVolumeId: writer.volumeId,
  copyGeneration: permit.volumeGeneration,
  inspectionVolumeId: 'vol-20112233445566778',
  manifestDigest: installed.manifestDigest,
  readerDigest: hash('reader'),
  ...credentials,
  snapshotId: 'snap-00112233445566778',
};
async function session(channel: 'journal' | 'sender', r: object = recovery) {
  const cloud = {
    cfg: { role: 'wal-replay', deploymentId: writer.deploymentId },
    host: { instanceId: writer.instanceId, policy: { journal: {} }, region: 'ap-southeast-2' },
    slot: async () => permit,
    permit: async () => permit,
    required: async (key: string) => {
      expect(key).toBe('RECOVERY#' + writer.instanceId);
      return r;
    },
  } as unknown as HostCloud;
  if (channel === 'journal') await dispatchService(cloud, channel);
  else await senderService(cloud);
  const make = fake.serve.mock.lastCall![1] as () => Session;
  const client = make();
  return (verb: Frame['verb'], body: unknown) =>
    client.receive({ verb, body, requestId: 'one', version: 1 }, { pid: 222, uid: 981, gid: 981 });
}
beforeEach(() => {
  vi.stubEnv('INVOCATION_ID', 'a'.repeat(32));
  vi.resetAllMocks();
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
