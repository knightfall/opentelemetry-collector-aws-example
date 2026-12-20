import { expect, it } from 'vitest';
import { hash } from '../../automation/contracts.js';
import { parseResult } from '../../automation/host-result.js';
import type { Interval } from '../../automation/readJournal.js';
import {
  bindDestinations,
  verifyInventory,
  verifyReplayExit,
  verifyRecoveryMount,
  verifyCopyGeometry,
  replayDrained,
} from '../../automation/recovery-evidence.js';
import { performanceFor, lockExpiry, verifyCopy } from '../../automation/recovery-storage.js';
import { queueId } from '../../collector/render/routes.js';
import { verifiedInventory } from '../../scripts/ubuntu/reader.js';
import type {
  ReaderEvidence,
  Recovery,
  SenderEvidence,
  StartPermit,
} from '../../scripts/ubuntu/contract.js';
import { signals } from '../../lib/configuration/schema.js';
import type { ReleaseBindings } from '../../lib/releases/manifest.js';

const source = 'vol-00112233445566778';
const inspection = 'vol-10112233445566778';
const clone = 'vol-20112233445566778';
const uuid = '89abcdef-0123-4567-89ab-cdef01234567';
const bootId = '12345678-0123-4567-89ab-cdef01234567';
const snapshot = 'snap-9876543210abcdef0';
const projection: Recovery = {
  operationId: 'recovery',
  workId: 'root',
  attempt: 1,
  instanceId: 'i-10112233445566778',
  hostGeneration: 1,
  sourceGeneration: 2,
  az: 'ap-southeast-2b',
  revision: 'r0041',
  manifestDigest: hash('manifest'),
  readerDigest: hash('reader'),
  sourceWriter: {
    instanceId: 'i-99999999999999999',
    startId: 'writer',
    binaryDigest: hash('binary'),
  },
  sourceVolumeId: source,
  snapshotId: snapshot,
  filesystemUuid: uuid,
  recoveryGeneration: 3,
  routeGeneration: 4,
  phase: 'INSPECTING',
  authorized: true,
  expiresAt: 9999,
  bootId,
  inspectionVolumeId: inspection,
};
const routes = ['main', 'a', 'b'] as const;
function cohort(id: string, count: number, substitute = false) {
  // One dispatched and one pending request. Neither raw record attributes nor
  // receipt order may redefine the original persisted identities.
  const ids = Array.from({ length: count }, (_, i) => {
    const ordinal = i < 4 ? 1 : 2;
    const index = i < 4 ? i : i - 4;
    const wrapper = hash(
      'synthetic-wrapper-' + ordinal + (substitute && ordinal === 2 ? '-substitution' : ''),
    );
    return ordinal + '.' + wrapper + '.' + index;
  });
  return hash([id, ...ids, ''].join('\0'));
}
const baseline: Interval['queues'] = routes.flatMap((route) =>
  signals.map((signal) => {
    const pending = signal === 'logs' && route !== 'main' ? '7' : '0';
    return {
      route,
      signal,
      admitted: '10',
      delivered: pending === '0' ? '10' : '3',
      pending,
      itemDigest: cohort(queueId(route, signal), Number(pending)),
    };
  }),
);
const rows = baseline
  .map((q) => {
    const pending = q.pending === '0' ? 0 : 1;
    return {
      id: queueId(q.route, q.signal),
      first: 2,
      next: 2 + pending,
      pending,
      dispatched: pending,
      items: Number(q.pending),
      decodable: true,
      digest: hash('physical-' + q.itemDigest),
      itemDigest: cohort(queueId(q.route, q.signal), Number(q.pending)),
    };
  })
  .sort((a, b) => (a.id < b.id ? -1 : 1));
const reader: ReaderEvidence = {
  status: 'EXITED',
  snapshotId: snapshot,
  sourceVolumeId: source,
  volumeId: inspection,
  readerDigest: projection.readerDigest,
  inventoryDigest: hash(JSON.stringify(rows)),
  queues: rows,
};
function inventory(r = reader, q = baseline) {
  return verifyInventory(projection, r, routes, q, ['a']);
}
it('separates delivered dispatches from live identities in a mixed queue before replay', () => {
  const id = queueId('a', 'logs');
  const batch = { ordinal: 1, items: 4, wrapperSha256: hash('synthetic-wrapper-1') };
  const remainingDigest = hash(
    [id, ...[0, 1, 2].map((n) => '2.' + hash('synthetic-wrapper-2') + '.' + n), ''].join('\0'),
  );
  const next = baseline.map((q) =>
    queueId(q.route, q.signal) === id
      ? {
          ...q,
          pending: '3',
          delivered: '7',
          itemDigest: remainingDigest,
          deliveredBatches: [batch],
        }
      : q,
  );
  const split = {
    ordinals: [1],
    items: 4,
    batchDigest: hash(id + '\0' + '1.' + batch.wrapperSha256 + '.4\0'),
    remainingDigest,
  };
  const observe = (patch: object = {}) => {
    const queues = rows.map((row) =>
      row.id === id ? { ...row, excluded: { ...split, ...patch } } : row,
    );
    return { ...reader, queues, inventoryDigest: hash(JSON.stringify(queues)) };
  };
  const checked = inventory(observe(), next);
  expect(checked.entries.find((q) => q.id === id)).toMatchObject({
    items: 3,
    itemDigest: remainingDigest,
    physicalItems: 7,
    physicalItemDigest: cohort(id, 7),
    disposition: 'PENDING',
    excluded: split,
  });
  expect(checked.queues).toEqual([id]);
  expect(() => inventory(reader, next)).toThrow();
  expect(() => inventory(observe(), baseline)).toThrow();
  for (const patch of [
    { items: 3 },
    { ordinals: [2] },
    { ordinals: [1, 1] },
    { batchDigest: hash('wrong') },
    { remainingDigest: hash('wrong') },
  ])
    expect(() => inventory(observe(patch), next)).toThrow();
});
const sender: SenderEvidence = {
  startId: 'replay-writer',
  generation: '1'.repeat(32),
  sequence: 7,
  handshake: true,
  sealed: true,
  gap: false,
  admitted: 2,
  refused: 0,
  acknowledged: 2,
  rejected: 0,
  unknown: 0,
  outstanding: 0,
  oldestUnsettledSeconds: 0,
};
const permit: StartPermit = {
  state: 'RUNNING',
  unit: 'collector',
  instanceId: projection.instanceId,
  bootId,
  startId: sender.startId,
  invocationId: sender.generation,
  processStart: '1234',
  revision: projection.revision,
  graphDigest: hash('graph'),
  challenge: hash('challenge'),
  operationId: 'recovery',
  expiresAt: 500,
  hostGeneration: 1,
  routeGeneration: 4,
  routes: ['a'],
  volumeId: clone,
  filesystemUuid: uuid,
};

it('selects only nonempty approved historical queues and accounts for all other work', () => {
  const selection = inventory();
  expect(selection.queues).toEqual([queueId('a', 'logs')]);
  expect(selection.entries.find((v) => v.id === queueId('b', 'logs'))).toMatchObject({
    disposition: 'PARKED',
    items: 7,
  });
  expect(selection.entries.filter((v) => v.disposition === 'CLEARED')).toHaveLength(7);
  expect(selection.entries.find((v) => v.id === queueId('a', 'logs'))).toMatchObject({
    disposition: 'PENDING',
    items: 7,
    dispatched: 1,
  });
});

it('accepts a structurally idle file only with independent proof it was never written', () => {
  const id = queueId('a', 'metrics');
  const empty = {
    id,
    first: 0,
    next: 0,
    pending: 0,
    dispatched: 0,
    items: 0,
    decodable: false,
    digest: hash(''),
    itemDigest: hash(id + '\0'),
    uninitialized: true as const,
  };
  const raw = rows.map((row) => (row.id === id ? empty : row));
  const read = (values: unknown[]) =>
    verifiedInventory(
      Buffer.from(JSON.stringify(values)),
      rows.map((row) => row.id),
    );
  const expected = { ...reader, ...read(raw) };
  const host = {
    deploymentId: 'example',
    operationId: projection.operationId,
    instanceId: projection.instanceId,
    actionId: 'inspect-copy',
    hostGeneration: projection.hostGeneration,
    verb: 'inspect' as const,
  };
  const inspected = (evidence: unknown) =>
    parseResult(
      host,
      JSON.stringify({
        schemaVersion: 1,
        status: 'OK',
        actionId: host.actionId,
        instanceId: host.instanceId,
        hostGeneration: host.hostGeneration,
        inspection: {
          bootId,
          sampledAt: 123,
          collector: { state: 'STOPPED' },
          forwarder: { state: 'ABSENT' },
          reader: evidence,
        },
      }),
    ).inspection!.reader!;
  const report = inspected(expected);
  expect(report).toEqual(expected);
  expect(() => inspected({ ...expected, queues: [{ ...empty, uninitialized: false }] })).toThrow(
    'HOST_RESULT',
  );
  const proof = baseline.map((q) =>
    queueId(q.route, q.signal) === id
      ? { ...q, admitted: '0', delivered: '0', neverWritten: true as const }
      : q,
  );
  expect(inventory(report, proof).queues).toEqual([queueId('a', 'logs')]);
  expect(() => inventory(report, baseline)).toThrow('UNRECONCILED_QUEUE');
  expect(() =>
    inventory(
      report,
      proof.map(({ neverWritten: _unused, ...q }) => q),
    ),
  ).toThrow('UNRECONCILED_QUEUE');
  for (const fault of [
    { first: 1, next: 1 },
    { digest: hash('row') },
    { items: 1 },
    { decodable: true },
    { uninitialized: false },
  ]) {
    expect(() => read(raw.map((row) => (row.id === id ? { ...row, ...fault } : row)))).toThrow();
  }
});

it('binds all three dormant queues to the last clean interval and never selects them', () => {
  const current = baseline.filter((q) => q.route !== 'b');
  const cleared = baseline
    .filter((q) => q.route === 'b')
    .map((q) => ({
      ...q,
      pending: '0',
      delivered: q.admitted,
      itemDigest: cohort(queueId(q.route, q.signal), 0),
    }));
  const disk = rows.map((row) =>
    row.id === queueId('b', 'logs')
      ? {
          ...row,
          next: row.first,
          pending: 0,
          dispatched: 0,
          items: 0,
          itemDigest: cohort(row.id, 0),
        }
      : row,
  );
  const scan = { ...reader, queues: disk, inventoryDigest: hash(JSON.stringify(disk)) };
  const select = (history: Interval['queues'], data = scan) =>
    verifyInventory(projection, data, ['main', 'a'], current, ['a'], history);
  const selection = select(cleared);
  expect(selection.entries).toHaveLength(9);
  expect(selection.queues).toEqual([queueId('a', 'logs')]);
  expect(
    selection.entries.filter((q) => q.route === 'b').every((q) => q.disposition === 'CLEARED'),
  ).toBe(true);
  expect(() => select([])).toThrow();
  expect(() => select(cleared.slice(1))).toThrow();
  expect(() =>
    select(cleared, { ...scan, queues: rows, inventoryDigest: hash(JSON.stringify(rows)) }),
  ).toThrow();
  expect(() => select(baseline.filter((q) => q.route === 'b'))).toThrow();
  expect(() => verifyInventory(projection, scan, ['main', 'a'], current, ['b'], cleared)).toThrow();
});

it('blocks missing, unverified, damaged or inconsistent offline inventory and journal gaps', () => {
  for (const mutation of [
    { status: 'STARTED' as const },
    { volumeId: source },
    { snapshotId: 'other' },
    { readerDigest: hash('other') },
    { inventoryDigest: hash('other') },
    { queues: rows.slice(1) },
    { queues: [rows[0]!, ...rows.slice(0, -1)] },
  ])
    expect(() => inventory({ ...reader, ...mutation })).toThrow();
  for (const patch of [
    { next: 8 },
    { decodable: false },
    { dispatched: 4 },
    { items: 1 },
    { id: 'unknown' },
  ]) {
    const queues = rows.map((row, i) => (i === 0 ? { ...row, ...patch } : row));
    expect(() =>
      inventory({ ...reader, queues, inventoryDigest: hash(JSON.stringify(queues)) }),
    ).toThrow();
  }
  expect(() => inventory(reader, baseline.slice(1))).toThrow();
  expect(() =>
    inventory(
      reader,
      baseline.map((q) => ({ ...q, pending: '0' })),
    ),
  ).toThrow();
  expect(() =>
    inventory(
      reader,
      baseline.map((q) => ({ ...q, pending: '999999999999999999999' })),
    ),
  ).toThrow();
});

it('requires exact journal identities and sealed sender outcomes, never infers success from emptiness', () => {
  const completed = {
    ...baseline.find((q) => q.route === 'a' && q.signal === 'logs')!,
    admitted: '7',
    delivered: '7',
    pending: '0',
  };
  const finish = (q = [completed], s = sender) => verifyReplayExit(inventory(), q, permit, s);
  expect(finish().filter((v) => v.disposition === 'CLEARED')).toHaveLength(8);
  for (const changes of [
    { unknown: 1 },
    { gap: true },
    { acknowledged: 0 },
    { generation: 'old' },
    { sealed: false },
    { outstanding: 1 },
    { admitted: 0, acknowledged: 0 },
    { rejected: 1 },
  ])
    expect(() => finish([completed], { ...sender, ...changes })).toThrow();
  for (const q of [
    [],
    [completed, completed],
    [{ ...completed, itemDigest: hash('other') }],
    [{ ...completed, pending: '1' }],
    [{ ...completed, delivered: '8' }],
  ])
    expect(() => finish(q)).toThrow();
});

it('does not seal a writer with queued or in-flight data, absent counters or a changed generation', () => {
  const q = {
    destination: 'a' as const,
    signal: 'logs' as const,
    pendingBytes: 0,
    capacityBytes: 50000,
    inFlight: 0,
    failures: 0,
  };
  const x = {
    bootId,
    sampledAt: 900,
    collector: {
      state: 'RUNNING' as const,
      startId: permit.startId,
      invocationId: sender.generation,
      processStart: '1234',
      runningRevision: permit.revision,
      runningGraphDigest: permit.graphDigest,
      runningRoutes: permit.routes,
    },
    forwarder: { state: 'RUNNING' as const },
    drain: {
      activeConnections: 0,
      uptime: 60,
      accepted: 0,
      refused: 0,
      queues: [q],
      sender: { ...sender, sealed: false },
    },
  };
  const evaluate = (v = x) => replayDrained(permit, v, inventory().queues, 901);
  expect(evaluate()).toBe(true);
  expect(evaluate({ ...x, drain: { ...x.drain, queues: [{ ...q, pendingBytes: 1 }] } })).toBe(
    false,
  );
  expect(evaluate({ ...x, drain: { ...x.drain, queues: [{ ...q, inFlight: 1 }] } })).toBe(false);
  expect(() => evaluate({ ...x, drain: { ...x.drain, queues: [] } })).toThrow();
  expect(() =>
    evaluate({ ...x, drain: { ...x.drain, sender: { ...sender, sealed: false, gap: true } } }),
  ).toThrow();
});

it('accepts rotated versions only for the same endpoint and tenant, without copying disabled selectors', () => {
  const a: ReleaseBindings = {
    routes: [
      { role: 'a', destinationId: 'tenant-one', allowedHost: 'a.example.invalid', port: 443 },
    ],
    credentialRefs: { listener: 'listener', main: 'main', a: '/tenant-one' },
    credentialVersions: { listener: 'old', main: 'old', a: 7 },
  };
  const next = { ...a, credentialVersions: { ...a.credentialVersions, a: 8 } };
  const binding = bindDestinations(a, next, ['a']);
  expect(binding.credentialVersions).toEqual({ a: 8 });
  expect(binding.credentialRefs).toEqual({ a: '/tenant-one' });
  expect(binding.destinations).toEqual({ a: 'tenant-one' });
  expect(binding.credentialDigest).toHaveLength(64);
  for (const patch of [
    { destinationId: 'tenant-two' },
    { port: 80 },
    { allowedHost: 'changed.invalid' },
  ]) {
    expect(() =>
      bindDestinations(a, { ...next, routes: [{ ...a.routes[0]!, ...patch }] }, ['a']),
    ).toThrow();
  }
  expect(() => bindDestinations(a, next, ['b'])).toThrow();
  expect(() =>
    bindDestinations(a, { ...next, credentialVersions: { ...next.credentialVersions, a: 0 } }, [
      'a',
    ]),
  ).toThrow();
});

it('checks exact replay clone, generation, boot, UUID, permissions and journaled mount identity', () => {
  const recovery = { ...projection, replayVolumeId: clone, phase: 'PREPARE_MOUNT' as const };
  const m = {
    volumeId: clone,
    volumeGeneration: 2,
    bootId,
    filesystemUuid: uuid,
    device: '/dev/nvme1n1',
    serial: clone.replace('-', ''),
    majorMinor: '259:1',
    mountId: 77,
    uid: 981,
    gid: 981,
    mode: 0o700,
    writable: true,
    actionId: 'mount-only',
  };
  const check = (actual = m) => verifyRecoveryMount(recovery, 'REPLAY', m, actual, 2, 'mount-only');
  expect(() => check()).not.toThrow();
  for (const change of [
    { volumeId: source },
    { volumeId: inspection },
    { volumeGeneration: 1 },
    { bootId: uuid },
    { filesystemUuid: bootId },
    { mountId: 78 },
    { serial: inspection },
    { device: '/dev/nvme0n1' },
    { actionId: 'different' },
    { uid: 0 },
    { writable: false },
  ])
    expect(() => check({ ...m, ...change })).toThrow();
});

it('checks interrupted XFS geometry on the copy and preserves the old size until proven extended', () => {
  const bytes = 2 ** 30;
  const growth = {
    phase: 'USABLE' as const,
    size: 343,
    target: 515,
    startedAt: 10,
    changedAt: 15,
    mappingGeneration: 2,
    originalBytes: 342 * bytes,
    operationId: 'earlier-grow',
  };
  const mount = { deviceBytes: 515 * bytes, filesystemBytes: 343 * bytes };
  const extended = { ...growth, phase: 'EXTENDED' as const, geometryBytes: 515 * bytes };
  expect(() => verifyCopyGeometry(mount, 515, growth)).not.toThrow();
  expect(() => verifyCopyGeometry(mount, 515, extended)).toThrow();
  expect(() =>
    verifyCopyGeometry({ ...mount, filesystemBytes: 515 * bytes }, 515, extended),
  ).not.toThrow();
  for (const filesystemBytes of [undefined, 0, 200 * bytes, 401 * bytes, 516 * bytes])
    expect(() =>
      verifyCopyGeometry(
        {
          deviceBytes: mount.deviceBytes,
          ...(filesystemBytes === undefined ? {} : { filesystemBytes }),
        },
        515,
        growth,
      ),
    ).toThrow();
});

it('preserves provisioned size, IOPS and throughput without exceeding the cap', () => {
  const plan = {
    durability: 'ebs' as const,
    walGiB: 343,
    maxWalGiB: 700,
    iops: 6000,
    throughputMiBps: 250,
    queueBytesPerSignal: 1024,
  };
  const disk = { Size: 515, Iops: 9000, Throughput: 125 };
  expect(performanceFor(plan, disk)).toEqual({ size: 515, iops: 9000, throughput: 250 });
  expect(() => performanceFor(plan, { ...disk, Size: 701 })).toThrow();
  expect(() => performanceFor(plan, { ...disk, Iops: 0 })).toThrow();
  const lower = { ...plan, maxWalGiB: 400 };
  expect(performanceFor(lower, disk, 'preserve')).toEqual({
    size: 515,
    iops: 9000,
    throughput: 125,
  });
  expect(() => performanceFor(lower, disk, 'allocate')).toThrow('WAL_CAP');
  for (const patch of [{ Size: 65537 }, { Size: 515.5 }, { Iops: 0 }, { Throughput: -1 }])
    expect(() => performanceFor(lower, { ...disk, ...patch }, 'preserve')).toThrow();
  for (const maxWalGiB of [0, 342, 65537])
    expect(() => performanceFor({ ...lower, maxWalGiB }, disk, 'preserve')).toThrow();
});

it('accepts only a verified effective compliance lock without cooling off or weakened retention', () => {
  const lock = {
    SnapshotId: snapshot,
    OwnerId: '111122223333',
    LockState: 'compliance' as const,
    LockExpiresOn: new Date(5001 * 1000),
  };
  const check = (x: Parameters<typeof lockExpiry>[0]) =>
    lockExpiry(x, '111122223333', snapshot, 5000);
  expect(check(lock)).toBe(5001);
  for (const bad of [
    { OwnerId: 'other' },
    { SnapshotId: 'other' },
    { LockState: 'governance' as const },
    { LockState: 'compliance-cooloff' as const },
    { LockExpiresOn: new Date(4900 * 1000) },
  ])
    expect(() => check({ ...lock, ...bad })).toThrow();
});

it('refuses a same-UUID copy with a different purpose, source, key, performance, zone or lineage', () => {
  const spec = {
    operationId: 'recovery',
    deploymentId: 'example',
    az: projection.az,
    key: 'kms',
    purpose: 'INSPECT' as const,
    sourceVolumeId: source,
    snapshotId: snapshot,
    performance: { size: 515, iops: 6000, throughput: 250 },
  };
  const tags = {
    DeploymentId: 'example',
    StorageRole: 'clone',
    Purpose: 'INSPECT',
    OperationId: 'recovery',
    SourceVolumeId: source,
    Fleet: 'replay',
  };
  const disk = {
    VolumeId: inspection,
    VolumeType: 'gp3' as const,
    Size: 515,
    Iops: 6000,
    Throughput: 250,
    KmsKeyId: 'kms',
    Encrypted: true,
    AvailabilityZone: projection.az,
    SnapshotId: snapshot,
    MultiAttachEnabled: false,
    Tags: Object.entries(tags).map(([Key, Value]) => ({ Key, Value })),
  };
  expect(() => verifyCopy(spec, disk)).not.toThrow();
  for (const bad of [
    { VolumeId: source },
    { AvailabilityZone: 'ap-southeast-2a' },
    { SnapshotId: 'other' },
    { Throughput: 125 },
    { MultiAttachEnabled: true },
    { KmsKeyId: 'other' },
    { Encrypted: false },
    { Tags: disk.Tags.map((t) => (t.Key === 'Purpose' ? { ...t, Value: 'REPLAY' } : t)) },
  ])
    expect(() => verifyCopy(spec, { ...disk, ...bad })).toThrow();
});

it('blocks equal-count item substitutions before selecting any queue, including parked routes', () => {
  for (const route of ['a', 'b'] as const) {
    const id = queueId(route, 'logs');
    const queues = rows.map((q) =>
      q.id === id
        ? { ...q, digest: hash('replacement'), itemDigest: cohort(id, q.items, true) }
        : q,
    );
    expect(() =>
      inventory({ ...reader, queues, inventoryDigest: hash(JSON.stringify(queues)) }),
    ).toThrow('UNRECONCILED_QUEUE');
  }
});
it('rejects a journal identity change at the same pending and dispatched counts', () => {
  const changed = baseline.map((q) =>
    q.route === 'a' && q.signal === 'logs' ? { ...q, itemDigest: hash('another') } : q,
  );
  expect(() => inventory(reader, changed)).toThrow('UNRECONCILED_QUEUE');
});
