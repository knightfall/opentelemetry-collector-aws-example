import { beforeEach, expect, it, vi } from 'vitest';
import { execute } from '../../scripts/ubuntu/actions.js';
import type { HostCloud } from '../../scripts/ubuntu/cloud.js';
import type { HostAction, MountReceipt, Recovery } from '../../scripts/ubuntu/contract.js';
import {
  archiveReader,
  inspectReader,
  launchReader,
  readerArguments,
  verifiedInventory,
} from '../../scripts/ubuntu/reader.js';
import { record, recordMount, unresolvedReader, update } from '../../scripts/ubuntu/records.js';
import { verifyReconciliation } from '../../scripts/ubuntu/clone-reconciliation.js';
import { installUnit } from '../../scripts/ubuntu/starts.js';
import {
  reconciliationDigest,
  reconciliationInput,
} from '../../scripts/ubuntu/wal-reconciliation.js';
import { stage } from '../../scripts/ubuntu/stage.js';
import { hash } from '../../scripts/ubuntu/system.js';

const local = vi.hoisted(() => ({
  files: new Map<string, string>(),
  run: vi.fn(),
  show: vi.fn(),
  absent: vi.fn(),
  unmount: vi.fn(),
  fetch: vi.fn(),
  boot: '12345678-0123-4567-89ab-cdef01234567',
  digest: 'a'.repeat(64),
}));
vi.mock('../../scripts/ubuntu/system.js', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../scripts/ubuntu/system.js')>()),
  run: local.run,
  show: local.show,
  bootId: () => local.boot,
  now: () => 100,
  exclusive: (fn: () => Promise<unknown>) => fn(),
  atomic: (name: string, data: string) => local.files.set(name, data),
  writeState: (name: string, obj: unknown) => local.files.set(name, JSON.stringify(obj)),
  readState: (name: string) =>
    local.files.has(name) ? JSON.parse(local.files.get(name)!) : undefined,
  trustedFile: (name: string, max: number) => {
    const bytes = Buffer.from(local.files.get(name)!);
    if (bytes.length > max) throw new Error('UNSAFE_FILE');
    return bytes;
  },
}));
vi.mock('../../scripts/ubuntu/storage.js', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../scripts/ubuntu/storage.js')>()),
  unmountVerified: local.unmount,
  geometry: () => ({ deviceBytes: 1000000, freeBytes: 500000, blockSize: 4096, blocks: 240 }),
  observeMount: (volumeId: string) => mount(volumeId),
  mountVerified: async (plan: {
    volumeId: string;
    actionId: string;
    confirm: () => Promise<void>;
  }) => {
    await plan.confirm();
    return { ...mount(plan.volumeId), actionId: plan.actionId };
  },
}));
vi.mock('../../scripts/ubuntu/archive.js', () => ({
  fileDigest: (exe: string) => (exe === reader ? 'b'.repeat(64) : local.digest),
}));
vi.mock('../../scripts/ubuntu/artifacts.js', () => ({
  installedManifest: () => ({
    revision: 'r0041',
    offlineReader: { sha256: 'b'.repeat(64) },
    artifacts: { forwarder: { sha256: local.digest } },
    routes: [{ role: 'main' }],
  }),
  releaseDirectory: () => '/opt/otel/releases/r0041',
  fetchRelease: local.fetch,
}));
vi.mock('../../scripts/ubuntu/process.js', () => ({
  inspectUnit: async () => ({
    state: 'STOPPED',
    preparedRevision: 'r0041',
    queuedJob: false,
    listeners: [],
  }),
}));
vi.mock('../../scripts/ubuntu/monitor.js', () => ({ applyAgent: vi.fn() }));
vi.mock('../../scripts/ubuntu/boot.js', () => ({ absentServices: local.absent }));

const reader = '/opt/otel/releases/r0041/wal-reader-linux-amd64';
const helper = '/opt/otel/host/otel-reconcile-wal';
const source = 'vol-00112233445566778';
const inspected = 'vol-10112233445566778';
const replay = 'vol-20112233445566778';
const uuid = '89abcdef-0123-4567-89ab-cdef01234567';
const queues = ['logs', 'metrics', 'traces'].map((signal) => 'exporter_clickhouse_main_' + signal);
const id = queues[0]!;
const evidence = {
  ordinals: [1, 10],
  items: 4,
  batchDigest: hash('delivered'),
  remainingDigest: hash('remaining'),
};
const physical = {
  id,
  first: 11,
  next: 12,
  pending: 1,
  dispatched: 2,
  items: 7,
  digest: hash('preimage'),
  excluded: evidence,
};
const rows = queues.map((queue, index) => ({
  id: queue,
  first: 11,
  next: index === 0 ? 12 : 11,
  pending: index === 0 ? 1 : 0,
  dispatched: index === 2 ? 0 : 2,
  items: index === 0 ? 7 : index === 1 ? 4 : 0,
  decodable: true,
  digest: index === 0 ? physical.digest : hash(queue),
  itemDigest: hash(queue),
  ...(index < 2 && { excluded: evidence }),
}));
const inspection: Recovery = {
  operationId: 'recovery',
  instanceId: 'i-10112233445566778',
  workId: 'root',
  attempt: 1,
  hostGeneration: 1,
  sourceGeneration: 2,
  recoveryGeneration: 3,
  routeGeneration: 4,
  copyGeneration: 5,
  bootId: local.boot,
  az: 'ap-southeast-2b',
  revision: 'r0041',
  manifestDigest: hash('manifest'),
  readerDigest: 'b'.repeat(64),
  sourceWriter: {
    instanceId: 'i-00112233445566778',
    startId: 'writer',
    binaryDigest: hash('binary'),
    readerDigest: 'b'.repeat(64),
  },
  sourceVolumeId: source,
  snapshotId: 'snap-9876543210abcdef0',
  filesystemUuid: uuid,
  inspectionVolumeId: inspected,
  phase: 'INSPECTING',
  authorized: true,
  expiresAt: 9000,
  terminalOrdinals: { [id]: [1, 2, 10], [queues[1]!]: [1, 10] },
  deliveryProofDigest: hash('approved'),
};
const plan: Recovery = {
  ...inspection,
  replayVolumeId: replay,
  copyGeneration: 6,
  replayMountGeneration: 6,
  inspectionDigest: hash(JSON.stringify(rows)),
  phase: 'PREPARE_MOUNT',
  queues: [id],
  reconcile: [physical],
};
function mount(volumeId: string): MountReceipt {
  return {
    bootId: local.boot,
    volumeId,
    volumeGeneration: volumeId === inspected ? 5 : 6,
    actionId: volumeId === inspected ? 'inspect-copy' : 'mount-copy',
    serial: volumeId.replace('-', ''),
    filesystemUuid: uuid,
    device: '/dev/nvme1n1',
    majorMinor: '259:1',
    mountId: volumeId === inspected ? 8 : 9,
    writable: volumeId === replay,
    uid: 981,
    gid: 981,
    mode: 0o700,
  };
}
const success = {
  LoadState: 'loaded',
  InvocationID: 'e'.repeat(32),
  ActiveState: 'active',
  SubState: 'exited',
  Result: 'success',
  ExecMainCode: '1',
  ExecMainStatus: '0',
  MainPID: '0',
  ControlPID: '0',
};
beforeEach(() => {
  vi.resetAllMocks();
  local.files.clear();
  local.digest = 'a'.repeat(64);
  local.files.set(
    '/etc/otel-control/contents.json',
    JSON.stringify({ 'otel-reconcile-wal': local.digest }),
  );
  local.show.mockReturnValue(success);
});
function archive(inventory: unknown = rows) {
  const copy = mount(inspected);
  recordMount(copy);
  launchReader(inspection, copy);
  const job = unresolvedReader()!;
  local.files.set(job.output, JSON.stringify(inventory));
  archiveReader(inspected);
  recordMount(null);
  local.run.mockClear();
}
function host(r = plan, unmount = false) {
  const action: HostAction = {
    verb: unmount ? 'unmount-wal' : 'replay-wal',
    deploymentId: 'demo',
    operationId: r.operationId,
    actionId: unmount ? 'unmount-copy' : 'mount-copy',
    hostGeneration: r.hostGeneration,
    expectedRevision: r.revision,
    volumeId: replay,
    volumeGeneration: 6,
    filesystemUuid: uuid,
  };
  const cloud = {
    cfg: { role: 'wal-replay', deploymentId: 'demo' },
    host: { instanceId: r.instanceId, availabilityZone: r.az },
    attachment: vi.fn(),
    action: vi.fn(async () => ({
      ...action,
      instanceId: r.instanceId,
      sourceGeneration: r.sourceGeneration,
      attempt: r.attempt,
      workId: r.workId,
      replayPhase: 'PREPARE_MOUNT',
      expiresAt: r.expiresAt,
    })),
    volumeLease: async () => ({
      owner: r.operationId,
      generation: r.sourceGeneration,
      claimId: 'source-claim',
      expiresAt: 9000,
    }),
    required: async (key: string) => {
      if (key.startsWith('RECOVERY#')) return r;
      const base = { az: r.az, uuid };
      if (key === 'WAL#' + source)
        return {
          ...base,
          volumeId: source,
          owner: 'i-00112233445566778',
          startId: inspection.sourceWriter.startId,
          releaseDigest: inspection.manifestDigest,
          readerDigest: inspection.readerDigest,
          binaryDigest: inspection.sourceWriter.binaryDigest,
          protectedBy: r.operationId,
          disposition: 'RETAINED',
        };
      if (key === 'WAL#' + replay)
        return {
          ...base,
          volumeId: replay,
          sourceVolumeId: source,
          snapshotId: r.snapshotId,
          owner: r.instanceId,
          purpose: 'REPLAY',
          disposition: unmount ? 'REPLAY_STOPPED' : 'REPLAY_ATTACHED',
        };
      throw new Error('UNEXPECTED_READ');
    },
  };
  return { cloud, invoke: () => execute(cloud as unknown as HostCloud, action) };
}
function argument(prefix: string): string {
  const args = local.run.mock.calls[0]![1] as string[];
  return args.find((arg) => arg.startsWith(prefix))!.slice(prefix.length);
}
it('passes only known queues and bounded, canonical numeric ordinals to the historical reader', () => {
  const args = (requested: Recovery['terminalOrdinals']) =>
    readerArguments(reader, hash('token'), queues, requested);
  expect(args(inspection.terminalOrdinals).slice(-3)).toEqual([
    id + '@1,2,10',
    queues[1] + '@1,10',
    queues[2],
  ]);
  expect(args(undefined).slice(-3)).toEqual(queues);
  for (const requested of [
    { absent: [1] },
    { [id]: [] },
    { [id]: [2, 1] },
    { [id]: [2, 2] },
    { [id]: [-1] },
    { [id]: [1.5] },
    { [id]: [Number.MAX_SAFE_INTEGER + 1] },
    { [id]: Array.from({ length: 64 }, (_, i) => i), [queues[2]!]: [0] },
  ])
    expect(() => args(requested)).toThrow();
});
it('binds the ordered inventory digest to only observed requested dispatches', () => {
  const inspect = (data: unknown) =>
    verifiedInventory(Buffer.from(JSON.stringify(data)), queues, inspection.terminalOrdinals);
  expect(inspect(rows)).toEqual({ queues: rows, inventoryDigest: plan.inspectionDigest });
  expect(
    inspect(rows.map(({ excluded: _e, ...rest }) => rest)).queues[0]?.excluded,
  ).toBeUndefined();
  for (const change of [
    { ordinals: [1, 3] },
    { ordinals: [1, 1] },
    { ordinals: [10, 1] },
    { items: 8 },
    { items: 1 },
    { extra: true },
  ])
    expect(() =>
      inspect([{ ...rows[0], excluded: { ...evidence, ...change } }, ...rows.slice(1)]),
    ).toThrow();
});
it('launches once from the verified second clone, proves exact output and preserves the first receipt', async () => {
  archive();
  const archived = unresolvedReader();
  const { cloud, invoke } = host();
  const result = await invoke();
  const digest = reconciliationDigest(plan);
  expect(result.reader).toEqual({
    status: 'STARTED',
    sourceVolumeId: source,
    snapshotId: plan.snapshotId,
    volumeId: replay,
    readerDigest: plan.readerDigest,
    reconciliationDigest: digest,
  });
  expect(cloud.attachment).toHaveBeenLastCalledWith(replay, 'REPLAY', plan.snapshotId, undefined);
  expect(local.absent).toHaveBeenCalledTimes(3);
  expect(local.run).toHaveBeenCalledWith(
    '/usr/bin/systemd-run',
    expect.arrayContaining([
      '--no-block',
      '--property=User=otelcol',
      '--property=PrivateNetwork=yes',
      '--property=NoNewPrivileges=yes',
      '--property=ProtectSystem=strict',
      '--property=ReadWritePaths=/var/lib/otelcol/wal',
      '--property=TimeoutStartSec=infinity',
      '--property=Restart=no',
      '--property=CapabilityBoundingSet=',
    ]),
  );
  expect((local.run.mock.calls[0]![1] as string[]).slice(-2)).toEqual(['--', helper]);
  expect(local.files.get(argument('--property=StandardInput=file:'))).toBe(
    reconciliationInput(plan),
  );
  expect(await invoke()).toEqual(result);
  expect(local.run).toHaveBeenCalledTimes(1);
  expect(unresolvedReader()).toEqual(archived);
  local.show.mockReturnValue({ ...success, ActiveState: 'activating' });
  expect(inspectReader()).toEqual(result.reader);
  const output = argument('--property=StandardOutput=file:');
  local.files.set(output, 'RECONCILED\n');
  local.show.mockReturnValue(success);
  const terminal = { ...result.reader, status: 'EXITED' };
  expect(inspectReader()).toEqual(terminal);
  await host({ ...plan, phase: 'STOPPED', reconciledDigest: digest }, true).invoke();
  expect(local.unmount).toHaveBeenCalledTimes(1);
  local.show.mockImplementation(() => {
    throw new Error('NO_LONGER_LOADED');
  });
  expect(inspectReader()).toEqual(terminal);
  expect(unresolvedReader()).toEqual(archived);
});
it('rejects missing or substituted preimages, other disks and stale projections before invoking the helper', async () => {
  const bad: Partial<Recovery>[] = [
    { inspectionDigest: hash('stale') },
    { snapshotId: 'snap-11111233445566778' },
    { operationId: 'different-operation' },
    { deliveryProofDigest: hash('different') },
    { terminalOrdinals: { [id]: [1, 10] } },
    { readerDigest: hash('other') },
    { sourceVolumeId: replay },
    { inspectionVolumeId: replay },
    { replayVolumeId: inspected },
    { authorized: false },
    { copyGeneration: 7 },
    { queues: [queues[1]!] },
    { queues: [id, queues[1]!] },
    { reconcile: [] },
    { reconcile: [physical, physical] },
    { reconciledDigest: hash('stale') },
    { reconcile: [{ ...physical, excluded: { ...evidence, remainingDigest: hash('changed') } }] },
    ...(['first', 'next', 'pending', 'dispatched', 'items', 'digest', 'id'] as const).map(
      (field) => ({
        reconcile: [
          {
            ...physical,
            [field]: field === 'digest' ? hash('wrong') : field === 'id' ? queues[1]! : 99,
          },
        ],
      }),
    ),
  ];
  const { reconcile: _omitted, ...withoutPlan } = plan;
  await expect(host().invoke()).rejects.toThrow();
  for (const projection of [withoutPlan, ...bad.map((change) => ({ ...plan, ...change }))]) {
    local.files.clear();
    local.files.set(
      '/etc/otel-control/contents.json',
      JSON.stringify({ 'otel-reconcile-wal': local.digest }),
    );
    archive();
    await expect(host(projection).invoke()).rejects.toThrow();
    expect(local.run).not.toHaveBeenCalled();
  }
});
it('refuses an unpinned helper, a late writer or loss of attachment authority', async () => {
  for (const failure of ['digest', 'writer', 'authority']) {
    local.files.clear();
    local.files.set(
      '/etc/otel-control/contents.json',
      JSON.stringify({ 'otel-reconcile-wal': 'a'.repeat(64) }),
    );
    local.digest = failure === 'digest' ? hash('changed') : 'a'.repeat(64);
    archive();
    const { cloud, invoke } = host();
    if (failure === 'writer')
      local.absent
        .mockResolvedValueOnce(undefined)
        .mockResolvedValueOnce(undefined)
        .mockRejectedValueOnce(new Error('WRITER'));
    if (failure === 'authority')
      cloud.attachment
        .mockResolvedValueOnce(undefined)
        .mockResolvedValueOnce(undefined)
        .mockRejectedValueOnce(new Error('REVOKED'));
    await expect(invoke()).rejects.toThrow();
    expect(local.run).not.toHaveBeenCalled();
  }
});
it('holds the second copy on ambiguous exit, failed output or an unmatched controller receipt', async () => {
  archive();
  const result = await host().invoke();
  const stopped: Recovery = {
    ...plan,
    phase: 'STOPPED',
    reconciledDigest: result.reader!.reconciliationDigest!,
  };
  const output = argument('--property=StandardOutput=file:');
  for (const status of [
    { ActiveState: 'failed' },
    { ExecMainStatus: '1' },
    { MainPID: '20' },
    { ControlPID: '20' },
    { InvocationID: '' },
    { LoadState: 'not-found' },
  ]) {
    local.show.mockReturnValue({ ...success, ...status });
    local.files.set(output, 'RECONCILED\n');
    expect(inspectReader()?.status).toBe('FAILED');
  }
  local.show.mockReturnValue(success);
  for (const data of ['', 'RECONCILED', 'RECONCILED\n\n', 'RECONCILED\nextra']) {
    local.files.set(output, data);
    expect(inspectReader()?.status).toBe('FAILED');
  }
  await expect(host(stopped, true).invoke()).rejects.toThrow();
  expect(local.unmount).not.toHaveBeenCalled();
  local.files.set(output, 'RECONCILED\n');
  const cloud = host().cloud as unknown as HostCloud;
  for (const recovery of [plan, { ...plan, reconciledDigest: hash('other') }]) {
    await expect(
      stage(cloud, plan.revision, async () => {}, undefined, {
        ...recovery,
        phase: 'REPLAY_MOUNTED',
      }),
    ).rejects.toThrow('RECONCILIATION');
  }
  expect(local.fetch).not.toHaveBeenCalled();
});
it('never reissues a second clone mutation after a lost launch reply', async () => {
  archive();
  const { invoke } = host();
  local.run.mockImplementation(() => {
    throw new Error('LOST_REPLY');
  });
  await expect(invoke()).rejects.toThrow('LOST_REPLY');
  await expect(invoke()).rejects.toThrow('INCOMPLETE_OR_CONFLICTING_ACTION');
  expect(local.run).toHaveBeenCalledTimes(1);
  expect(inspectReader()?.status).toBe('FAILED');
});

it('keeps the first receipt when the selected delivery was already removed on disk', async () => {
  const inventory = rows.map(({ excluded, ...row }) =>
    row.id === id
      ? { ...row, dispatched: 0, items: 3, itemDigest: evidence.remainingDigest }
      : { ...row, ...(excluded && { excluded }) },
  );
  archive(inventory);
  const archived = inspectReader();
  const { reconcile: _ignored, ...ordinary } = plan;
  const recovery = { ...ordinary, inspectionDigest: hash(JSON.stringify(inventory)) };
  const result = await host(recovery).invoke();
  expect(result.reader).toBeUndefined();
  expect(inspectReader()).toEqual(archived);
  expect(local.run).not.toHaveBeenCalled();
  await host({ ...recovery, phase: 'STOPPED' }, true).invoke();
  expect(local.unmount).toHaveBeenCalledTimes(1);
});
it('does not accept a terminal ordinal outside the inspected dispatch history', () => {
  const bytes = Buffer.from(JSON.stringify(rows));
  expect(() =>
    verifiedInventory(bytes, queues, { ...inspection.terminalOrdinals, [id]: [1, 10, 11] }),
  ).toThrow();
  expect(() => verifiedInventory(bytes, queues)).toThrow();
});
it('checks both the old mount action and the live job even after the controller records success', async () => {
  archive();
  const result = await host().invoke();
  const recovery: Recovery = {
    ...plan,
    attempt: 2,
    hostGeneration: 2,
    phase: 'REPLAY_READY',
    reconciledDigest: result.reader!.reconciliationDigest!,
  };
  const copy = mount(replay);
  local.files.set(argument('--property=StandardOutput=file:'), 'RECONCILED\n');
  expect(() => verifyReconciliation(recovery, copy)).not.toThrow();
  for (const change of [
    { writable: false },
    { actionId: 'unrelated' },
    { mountId: 20 },
    { volumeId: inspected },
    { volumeGeneration: 7 },
    { bootId: 'next-boot' },
  ]) {
    expect(() => verifyReconciliation(recovery, { ...copy, ...change })).toThrow('RECONCILIATION');
    recordMount({ ...copy, ...change });
    expect(inspectReader()?.status).toBe('FAILED');
    recordMount(copy);
  }
  local.show.mockReturnValue({ ...success, ActiveState: 'activating' });
  const { cloud } = host(recovery);
  const startId = 'forwarder-start';
  const policy = { ...cloud.cfg };
  const startCloud = {
    ...cloud,
    host: { ...cloud.host, policy },
    slot: async () => ({ startId }),
    permit: async () => ({}),
    hostLease: async () => ({}),
    required: async (key: string) =>
      key.startsWith('HOST_POLICY#') ? policy : key === 'ROUTES' ? {} : cloud.required(key),
  } as unknown as HostCloud;
  update('forwarder', {
    staged: {
      revision: plan.revision,
      unit: 'forwarder',
      bootId: local.boot,
      challenge: hash('challenge'),
      manifestDigest: plan.manifestDigest,
      files: {},
      graphDigest: hash('graph'),
      schemaDigest: hash('schema'),
      routes: ['a'],
      mount: copy,
    },
  });
  const staged = record('forwarder');
  const confirm = vi.fn(async () => {});
  for (const invalid of [0, -1, 1.5]) {
    recovery.recoveryGeneration = invalid;
    await expect(
      installUnit(startCloud, 'forwarder', startId, plan.revision, 9000, confirm),
    ).rejects.toThrow('REPLAY_SESSION');
    expect(record('forwarder')).toEqual(staged);
  }
  expect(confirm).not.toHaveBeenCalled();
  recovery.recoveryGeneration = plan.recoveryGeneration;
  await expect(
    installUnit(startCloud, 'forwarder', startId, plan.revision, 9000, async () => {}),
  ).rejects.toThrow('RECONCILIATION_NOT_STOPPED');
  expect(local.run).toHaveBeenCalledTimes(1);
});
it('rejects an incomplete delivery approval or a mutation plan on the inspection phase', async () => {
  const { deliveryProofDigest: _approval, ...unapproved } = inspection;
  expect(() => launchReader(unapproved, mount(inspected))).toThrow('READER');
  expect(local.run).not.toHaveBeenCalled();
  await expect(
    stage(host().cloud as unknown as HostCloud, plan.revision, async () => {}, undefined, {
      ...plan,
      phase: 'INSPECTING',
    }),
  ).rejects.toThrow('RECONCILIATION');
  expect(local.fetch).not.toHaveBeenCalled();
});
