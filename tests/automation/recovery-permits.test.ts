import { expect, it } from 'vitest';
import { canonical, deployment, hash, operation, releaseKey } from '../../automation/contracts.js';
import { recoveryApprovalKey } from '../../automation/recovery-approval.js';
import { reserveUnit } from '../../automation/registry.js';
import { queueId } from '../../collector/render/routes.js';
import { EXAMPLE_LOCK } from '../../lib/releases/collector-lock.js';
import { recoveryCredentialDigest, type StartPermit } from '../../scripts/ubuntu/contract.js';
import { MemoryStore } from './memory.js';

const instanceId = 'i-11111111111111111',
  volumeId = 'vol-11111111111111111',
  sourceVolumeId = 'vol-22222222222222222',
  inspectionVolumeId = 'vol-33333333333333333',
  snapshotId = 'snap-11111111111111111';
const deploymentId = 'example',
  operationId = 'reviewed',
  approvalId = 'approved',
  revision = 'r0003',
  bootId = 'boot',
  az = 'ap-southeast-2a';
const graphDigest = 'a'.repeat(64),
  inspectionDigest = 'b'.repeat(64),
  manifestDigest = 'd'.repeat(64),
  authorizationDigest = 'e'.repeat(64);
const binding = {
  destinations: { a: 'tenant' },
  credentialRefs: { a: 'parameter' },
  credentialVersions: { a: 8 },
};
const credentialDigest = recoveryCredentialDigest(binding);
const permit: StartPermit = {
  instanceId,
  operationId,
  startId: 'once',
  unit: 'collector',
  state: 'STARTING',
  revision,
  routes: ['a'],
  routeGeneration: 4,
  hostGeneration: 2,
  recoveryGeneration: 3,
  expiresAt: 210,
  graphDigest,
  challenge: 'c'.repeat(64),
  bootId,
  volumeId,
  filesystemUuid: 'uuid',
  volumeGeneration: 7,
  queueGeneration: 6,
  credentialDigest,
  baselineRef: inspectionDigest,
};
const generation = {
  revision,
  az,
  uuid: 'uuid',
  protectedBy: operationId,
  queueGeneration: 6,
  snapshotId,
};
const mount = { volumeId, bootId, filesystemUuid: 'uuid', volumeGeneration: 7, writable: true };
const route = { phase: 'OPEN', allowed: ['a', 'main'], routeGeneration: 4 };
const queues = [queueId('a', 'logs')];
const selection = { queues, roles: ['a'], inspectionDigest, entries: [] };
const inventory = {
  id: deploymentId,
  mode: 'ebs',
  replay: { templateId: 'lt-11111111111111111', version: 8, generation: 3 },
  fleets: { ingress: { templateGeneration: 3 } },
};
const release = {
  deploymentId,
  durability: 'ebs',
  candidate: { revision: 'r0004', sha256: authorizationDigest },
  approvalExpiresAt: 450,
  eligible: ['a', 'main'],
  ...binding,
};
const readerDigest = 'f'.repeat(64);
const sourceWriter = {
  instanceId: 'i-99999999999999999',
  startId: 'writer',
  binaryDigest: EXAMPLE_LOCK.binarySha256,
};
const baseProjection = {
  sourceWriter,
  templateId: inventory.replay.templateId,
  templateVersion: 8,
  generation: 3,
  readerDigest,
  ...binding,
  credentialDigest,
  instanceId,
  operationId,
  approvalId,
  revision,
  az,
  hostGeneration: 2,
  replayConfig: {
    key: 'recovery/example/reviewed/' + volumeId + '/collector.yaml',
    versionId: 'v1',
    sha256: graphDigest,
  },
  sourceVolumeId,
  replayVolumeId: volumeId,
  inspectionVolumeId,
  inspectionDigest,
  queues,
  bootId,
  authorizationRevision: 'r0004',
  authorizationDigest,
  manifestDigest,
  snapshotId,
  filesystemUuid: 'uuid',
  copyGeneration: 7,
  routeGeneration: 4,
  recoveryGeneration: 3,
  phase: 'REPLAY_READY',
  authorized: true,
  expiresAt: 300,
};
const review = {
  deploymentId,
  startId: 'writer',
  readerDigest,
  operationId,
  approvalId,
  volumeId: sourceVolumeId,
  revision,
  manifestDigest,
  authorizationDigest,
  authorizationRevision: 'r0004',
  routeGeneration: 4,
  routes: ['a'],
  expiresAt: 300,
};
const source = {
  ...generation,
  owner: sourceWriter.instanceId,
  binaryDigest: sourceWriter.binaryDigest,
  volumeId: sourceVolumeId,
  disposition: 'RETAINED',
  startId: 'writer',
  recoveryStatus: 'RECOVERING',
  lockExpiresAt: 500,
  releaseDigest: manifestDigest,
};
const inspection = {
  ...generation,
  owner: instanceId,
  volumeId: inspectionVolumeId,
  sourceVolumeId,
  disposition: 'HELD',
  purpose: 'INSPECT',
  unmountedAt: 90,
  journalDigest: inspectionDigest,
};
const replay = {
  ...generation,
  owner: instanceId,
  volumeId,
  sourceVolumeId,
  purpose: 'REPLAY',
  disposition: 'REPLAY_ATTACHED',
  mountPhase: 'READY',
  mount,
  parked: [],
};
const key = (n: string) => deployment(deploymentId, n);
const inspectionKey = operation({ deploymentId, operationId }, 'INSPECTION');
const authorizer = releaseKey(deploymentId, 'r0004');
const approvalKey = recoveryApprovalKey(deploymentId, approvalId);
const audit = { inspectionVolumeId, snapshotId, sourceVolumeId, selection };
const baseline = {
  writerDigest: hash(
    canonical({ candidate: { revision, sha256: manifestDigest }, graphDigest, walRuntime: null }),
  ),
};
const projection = {
  ...baseProjection,
  inspectionBinding: hash(canonical(audit)),
  evidenceBinding: hash(canonical({ approval: review, baseline })),
};
async function fixture() {
  const db = new MemoryStore();
  await db.seed(key('ROUTES'), route);
  await db.seed(key('RECOVERY#' + instanceId), projection);
  await db.seed(key('WAL#' + sourceVolumeId), source);
  await db.seed(key('WAL#' + inspectionVolumeId), inspection);
  await db.seed(key('WAL#' + volumeId), replay);
  await db.seed(inspectionKey, audit);
  await db.seed(approvalKey, review);
  await db.seed(key('INVENTORY'), inventory);
  await db.seed(authorizer, release);
  await db.seed(releaseKey(deploymentId, revision), {
    ...release,
    candidate: { revision, sha256: manifestDigest },
  });
  await db.seed(key('START#' + source.owner + '#writer'), {
    graphDigest,
    instanceId: source.owner,
    startId: 'writer',
    state: 'STOPPED',
    unit: 'collector',
    volumeId: sourceVolumeId,
    filesystemUuid: source.uuid,
    queueGeneration: source.queueGeneration,
    revision,
  });
  await db.seed(operation({ deploymentId, operationId }, 'BASELINE'), baseline);
  return db;
}
it.each([
  [inspectionKey, { ...audit, selection: { ...selection, entries: [{ disposition: 'CLEARED' }] } }],
  [approvalKey, { ...review, preserveOnly: true }],
  [
    operation({ deploymentId, operationId }, 'BASELINE'),
    { ...baseline, baseline: { digest: 'other' } },
  ],
] as const)(
  'requires the same reviewed input at reservation and confirmation %#',
  async (ref, value) => {
    const db = await fixture();
    const changes = await reserveUnit(db, deploymentId, permit, 100);
    await db.seed(ref, value);
    await expect(db.write(changes)).rejects.toThrow('CONFLICT');
    await expect(reserveUnit(db, deploymentId, permit, 100)).rejects.toThrow();
    const opened = await fixture();
    await opened.write(await reserveUnit(opened, deploymentId, permit, 100));
    await opened.seed(ref, value);
    await expect(reserveUnit(opened, deploymentId, permit, 101)).rejects.toThrow();
  },
);
it('cancels a prepared replay reservation if the original writer changes before commit', async () => {
  const db = await fixture();
  const changes = await reserveUnit(db, deploymentId, permit, 100);
  const original = key('START#' + source.owner + '#writer');
  await db.seed(original, { ...(await db.get<object>(original)).value, state: 'STARTING' });
  await expect(db.write(changes)).rejects.toThrow('CONFLICT');
  expect((await db.get(key('WAL#' + volumeId))).value).toEqual(replay);
  await expect(reserveUnit(db, deploymentId, permit, 101)).rejects.toThrow('WRITER_MISMATCH');
});
it('reserves the only writer and rejects stale reconciliation of a STARTING replay after a route fence', async () => {
  const db = await fixture();
  await db.write(await reserveUnit(db, deploymentId, permit, 100));
  expect((await db.get(key('WAL#' + volumeId))).value).toMatchObject({
    disposition: 'OPEN',
    startId: 'once',
  });
  await expect(reserveUnit(db, deploymentId, permit, 101)).resolves.toEqual([]);
  await db.seed(key('ROUTES'), { ...route, phase: 'CLOSING' });
  await expect(reserveUnit(db, deploymentId, permit, 102)).rejects.toThrow();
});
it.each([
  [
    'changed inventory',
    key('INVENTORY'),
    { ...inventory, replay: { ...inventory.replay, version: 9 } },
  ],
  ['expired authorization', authorizer, { ...release, approvalExpiresAt: 200 }],
  ['changed destination', authorizer, { ...release, destinations: { a: 'other' } }],
  ['quarantine', key('WAL#' + sourceVolumeId), { ...source, recoveryStatus: 'QUARANTINED' }],
  ['unretained source', key('WAL#' + sourceVolumeId), { ...source, lockExpiresAt: 209 }],
  ['stale mount', key('WAL#' + volumeId), { ...replay, mount: { ...mount, volumeGeneration: 1 } }],
  ['unvalidated graph', key('WAL#' + volumeId), { ...replay, mountPhase: 'MOUNTED' }],
  ['foreign source', key('WAL#' + volumeId), { ...replay, sourceVolumeId: volumeId }],
  ['mounted inspection', key('WAL#' + inspectionVolumeId), { ...inspection, mount }],
  [
    'another queue',
    inspectionKey,
    {
      inspectionVolumeId,
      snapshotId,
      sourceVolumeId,
      selection: { ...selection, queues: ['other'] },
    },
  ],
  [
    'rotated secret',
    key('RECOVERY#' + instanceId),
    { ...projection, credentialVersions: { a: 9 } },
  ],
  ['old host', key('RECOVERY#' + instanceId), { ...projection, hostGeneration: 1 }],
  ['replaced snapshot', key('RECOVERY#' + instanceId), { ...projection, snapshotId: 'another' }],
  ['withdrawn reviewer', approvalKey, { ...review, routes: ['main'] }],
  ['route closure', key('ROUTES'), { ...route, phase: 'CLOSING' }],
] as const)(
  'rejects %s before committing the replay permit and fences a concurrent change',
  async (_case, key, value) => {
    const db = await fixture();
    const changes = await reserveUnit(db, deploymentId, permit, 100);
    await db.seed(key, value);
    await expect(db.write(changes)).rejects.toThrow('CONFLICT');
    await expect(reserveUnit(db, deploymentId, permit, 100)).rejects.toThrow();
  },
);
it.each([
  { graphDigest: 'e'.repeat(64) },
  { baselineRef: 'wrong' },
  { routes: ['main' as const] },
  { recoveryGeneration: 1 },
  { volumeGeneration: 1 },
  { credentialDigest: 'wrong' },
])('does not authorize a changed permit %#', async (patch) => {
  await expect(
    reserveUnit(await fixture(), deploymentId, { ...permit, ...patch }, 100),
  ).rejects.toThrow();
});
