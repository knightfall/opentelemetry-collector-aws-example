import type { Copy, Purpose } from './recovery-state.js';
export type { Copy } from './recovery-state.js';
import { isDeepStrictEqual } from 'node:util';
import type { MountReceipt, ReaderEvidence } from '../scripts/ubuntu/contract.js';
import { describeVolume, exactAttachment, inspectInstance } from './compute.js';
import { requireEvidence } from './contracts.js';
import { sealedHost, verifyRecoveryMount } from './recovery-evidence.js';
import { closedSlots } from './recovery-source.js';
import { allocate, copyPlan, moveCopy, protection, verifyCopy } from './recovery-storage.js';
import { reconciliationDigest } from '../scripts/ubuntu/wal-reconciliation.js';
import {
  acquireWorker,
  authority,
  generations,
  project,
  type Session,
  type Worker,
} from './recovery-worker.js';
import { unmount, walKey } from './shutdown.js';
import { command, inspect } from './ssm.js';
import { check, put, required } from './store.js';

export function copyId(r: Worker, purpose: Purpose) {
  const id = purpose === 'INSPECT' ? r.inspectionVolumeId : r.replayVolumeId;
  requireEvidence(
    id &&
      id !== r.sourceVolumeId &&
      r.inspectionVolumeId &&
      r.inspectionVolumeId !== r.replayVolumeId &&
      (purpose !== 'REPLAY' || r.inspectionDigest),
    'UNBOUND_COPY',
  );
  return id;
}
export async function verifyDisk(
  { w, s }: Session,
  r: Worker,
  purpose: Purpose,
  attached: boolean,
) {
  const id = copyId(r, purpose);
  const [disk, v] = await Promise.all([
    required<Copy>(w.db, walKey(w.s.id, id)),
    describeVolume(w.s, id),
  ]);
  const d = disk.value;
  requireEvidence(
    verifyCopy(copyPlan(w, s, purpose), v) === id &&
      d.purpose === purpose &&
      d.sourceVolumeId === s.volumeId &&
      d.owner === r.instanceId &&
      d.volumeId === id &&
      d.snapshotId === s.snapshotId &&
      d.az === s.az &&
      d.uuid === s.uuid &&
      d.revision === s.revision &&
      d.protectedBy === w.ref.operationId &&
      d.token &&
      d.queueGeneration === s.queueGeneration,
    'COPY_CLAIM_LOST',
  );
  if (attached) {
    const node = await inspectInstance(w.s, r.instanceId, 'replay');
    requireEvidence(exactAttachment(v, node, s.keyArn), 'COPY_DETACHED');
  } else
    requireEvidence(v.State === 'available' && v.Attachments?.length === 0, 'COPY_NOT_RELEASED');
  return disk;
}
async function inspectionHeld(session: Session, r: Worker) {
  const prior = await verifyDisk(session, r, 'INSPECT', false);
  requireEvidence(
    prior.value.disposition === 'HELD' &&
      prior.value.unmountedAt &&
      !prior.value.mount &&
      prior.value.journalDigest === r.inspectionDigest &&
      r.inspectionDigest,
    'INSPECTION_NOT_HELD',
  );
  return check(prior);
}

export async function workerGuards(session: Session, r: Worker, now: number, volume?: string) {
  const { row, guards } = await authority(session, r, now, volume);
  return [...guards, check(row, now + 60), ...(await closedSlots(session.w, r.instanceId))];
}

export async function attachFresh(session: Session, r: Worker, purpose: Purpose) {
  const { w, s } = session,
    inspectOnly = purpose === 'INSPECT';
  requireEvidence(
    inspectOnly
      ? r.phase === 'PREPARING' && !r.inspectionVolumeId
      : r.phase === 'INSPECTED' && r.inspectionDigest && !r.replayVolumeId,
    'COPY_PHASE',
  );
  const spec = copyPlan(w, s, purpose);
  const allocation = await allocate(w, s, spec, async (now) => [
    ...(await workerGuards(session, r, now)),
    ...(!inspectOnly ? [await inspectionHeld(session, r)] : []),
  ]);
  const id = allocation.volumeId;
  requireEvidence(id !== r.inspectionVolumeId && id !== s.volumeId, 'REUSED_COPY');
  await w.unlockAll();
  await acquireWorker(session, r.instanceId, purpose.toLowerCase(), id);
  const next = {
    ...generations(w, r.instanceId, s, id),
    ...(!inspectOnly && r.reconcile
      ? { replayMountGeneration: w.lease('WAL#' + id).generation }
      : {}),
    ...(inspectOnly ? { inspectionVolumeId: id } : { replayVolumeId: id }),
  };
  const assigned = await project(session, r, next, 'reserve-copy', undefined, async () => {
    const row = await w.db.get<Copy>(walKey(w.s.id, id));
    requireEvidence(!row.value, 'COPY_REGISTERED');
    const copy: Copy = {
      ...allocation,
      disposition: 'ALLOCATED',
      owner: r.instanceId,
      az: s.az,
      uuid: s.uuid,
      purpose,
      snapshotId: s.snapshotId,
      sourceVolumeId: s.volumeId,
      protectedBy: w.ref.operationId,
      attachedAt: 0,
      mappingGeneration: 1,
      queueGeneration: s.queueGeneration,
      revision: s.revision,
      parked: [],
    };
    return [...(await closedSlots(w, r.instanceId)), put(row, copy)];
  });
  const attached = await moveCopy(w, s, spec, r.instanceId, id, true, async (now) => {
    const row = await verifyDisk(session, assigned, purpose, false);
    requireEvidence(row.value.disposition === 'ALLOCATED', 'COPY_NOT_NEW');
    return [
      ...(await workerGuards(session, assigned, now)),
      check(row),
      ...(!inspectOnly ? [await inspectionHeld(session, assigned)] : []),
    ];
  });
  const phase = inspectOnly ? 'INSPECTING' : 'PREPARE_MOUNT';
  return project(
    session,
    assigned,
    { phase, mountPhase: 'MOUNTING' },
    'bind-copy',
    id,
    async () => {
      const row = await verifyDisk(session, assigned, purpose, true);
      requireEvidence(row.value.disposition === 'ALLOCATED', 'COPY_NOT_NEW');
      return [
        ...(await closedSlots(w, r.instanceId)),
        put(row, {
          ...row.value,
          disposition: purpose + '_ATTACHED',
          mountPhase: 'MOUNTING',
          attachedAt: attached.at,
        }),
      ];
    },
  );
}

export function readerIdentity(
  r: Worker,
  reader?: ReaderEvidence,
  purpose: Purpose = 'INSPECT',
): asserts reader is ReaderEvidence {
  const replay = purpose === 'REPLAY';
  requireEvidence(
    reader &&
      reader.status !== 'FAILED' &&
      reader.volumeId === copyId(r, purpose) &&
      (replay
        ? r.reconcile &&
          !r.reconciledDigest &&
          reader.reconciliationDigest === reconciliationDigest(r) &&
          !reader.queues
        : reader.reconciliationDigest === undefined) &&
      reader.snapshotId === r.snapshotId &&
      reader.sourceVolumeId === r.sourceVolumeId &&
      reader.readerDigest === r.readerDigest,
    'INSPECTION_FAILED',
  );
}
export async function stageHistorical(session: Session, r: Worker, label: string) {
  const receipt = await command(
    session.w,
    r.instanceId,
    'replay',
    label,
    {
      verb: 'stage',
      revision: r.revision,
      expectedRevision: r.revision,
      sourceGeneration: r.sourceGeneration,
    },
    r.expiresAt,
  );
  requireEvidence(
    receipt.observedRevision === r.revision && receipt.stagedRevision === r.revision,
    'STAGE_NOT_PROVEN',
  );
}

export async function mountOnce(session: Session, r: Worker, purpose: Purpose) {
  const { w, s } = session,
    id = copyId(r, purpose),
    inspectOnly = purpose === 'INSPECT';
  const label = inspectOnly ? 'inspect-offline' : 'mount-replay';
  const generation = w.lease('WAL#' + id).generation;
  if (inspectOnly) await stageHistorical(session, r, 'stage-reader');
  await w.change('verify-mount-intent', async (now) => {
    const row = await verifyDisk(session, r, purpose, true);
    requireEvidence(
      r.mountPhase === 'MOUNTING' &&
        r.copyGeneration === generation &&
        (!r.reconcile || r.replayMountGeneration === generation) &&
        row.value.disposition === purpose + '_ATTACHED' &&
        !row.value.mount &&
        !row.value.unmountedAt,
      'MOUNT_NOT_ALLOWED',
    );
    return [
      ...(await protection(w, s, now)),
      ...(await workerGuards(session, r, now, id)),
      check(row),
      ...(!inspectOnly ? [await inspectionHeld(session, r)] : []),
    ];
  });
  const receipt = await command(
    w,
    r.instanceId,
    'replay',
    label,
    {
      expectedRevision: r.revision,
      volumeId: id,
      volumeGeneration: generation,
      filesystemUuid: r.filesystemUuid,
      sourceGeneration: r.sourceGeneration,
      ...(inspectOnly
        ? { verb: 'inspect-wal-copy', snapshotId: r.snapshotId, sourceVolumeId: s.volumeId }
        : { verb: 'replay-wal', replayPhase: 'PREPARE_MOUNT' }),
    },
    r.expiresAt,
  );
  requireEvidence(
    receipt.actionId === w.id(label) && receipt.observedRevision === s.revision,
    'MOUNT_RECEIPT',
  );
  if (inspectOnly || r.reconcile) readerIdentity(r, receipt.reader, purpose);
  const x = await inspect(w, r.instanceId, 'replay', label + '-proof', r.expiresAt);
  sealedHost(x, r.bootId!, w.at);
  const mount = verifyRecoveryMount(
    r,
    purpose,
    receipt.mount,
    x.mount,
    generation,
    receipt.actionId,
  );
  requireEvidence(mount.deviceBytes === s.performance.size * 2 ** 30, 'WRONG_GEOMETRY');
  if (inspectOnly || r.reconcile) readerIdentity(r, x.reader, purpose);
  const result = await project(
    session,
    r,
    { phase: inspectOnly ? 'INSPECTING' : 'REPLAY_MOUNTED', mountPhase: 'MOUNTED' },
    'confirm-copy-mount',
    id,
    async () => {
      const row = await verifyDisk(session, r, purpose, true);
      requireEvidence(row.value.mountPhase === 'MOUNTING' && !row.value.mount, 'MOUNT_CONFLICT');
      return [
        ...(await closedSlots(w, r.instanceId)),
        put(row, { ...row.value, mount, mountPhase: 'MOUNTED' }),
      ];
    },
  );
  return { worker: result, mount, sample: x };
}

export async function releaseCopy(
  session: Session,
  r: Worker,
  purpose: Purpose,
  patch: Partial<Worker>,
) {
  const { w, s } = session,
    id = copyId(r, purpose);
  const eligible = purpose === 'INSPECT' ? 'INSPECT_ATTACHED' : 'REPLAY_STOPPED';
  await unmount(w, r.instanceId, 'replay', id, s.revision, s.uuid, r.bootId!, r.sourceGeneration);
  await moveCopy(w, s, copyPlan(w, s, purpose), r.instanceId, id, false, async (now) => {
    const row = await verifyDisk(session, r, purpose, true);
    requireEvidence(
      row.value.disposition === eligible && row.value.unmountedAt && !row.value.mount,
      'UNMOUNT_NOT_PROVEN',
    );
    return [...(await workerGuards(session, r, now, id)), check(row)];
  });
  return project(session, r, patch, 'hold-detached-copy', undefined, async () => {
    const row = await verifyDisk(session, r, purpose, false);
    requireEvidence(
      row.value.disposition === eligible && row.value.unmountedAt && !row.value.mount,
      'COPY_NOT_SETTLED',
    );
    return [
      ...(await closedSlots(w, r.instanceId)),
      put(row, {
        ...row.value,
        disposition: 'HELD',
        ...(purpose === 'INSPECT' ? { journalDigest: patch.inspectionDigest } : {}),
      }),
    ];
  });
}

export async function refreshOwnership(
  session: Session,
  r: Worker,
  purpose: Purpose,
  mount: MountReceipt,
  label: string,
) {
  const { w, s } = session,
    id = copyId(r, purpose);
  await acquireWorker(session, r.instanceId, label, id);
  return project(session, r, generations(w, r.instanceId, s, id), 'adopt-copy', id, async () => {
    const row = await verifyDisk(session, r, purpose, true);
    const preparing = purpose === 'REPLAY' && r.phase === 'REPLAY_MOUNTED';
    requireEvidence(
      isDeepStrictEqual(row.value.mount, mount) &&
        !row.value.unmountedAt &&
        (purpose === 'INSPECT'
          ? row.value.disposition === 'INSPECT_ATTACHED'
          : preparing
            ? r.reconcile &&
              !r.reconciledDigest &&
              !r.startId &&
              !row.value.startId &&
              row.value.disposition === 'REPLAY_ATTACHED'
            : r.phase === 'OPEN' &&
              row.value.disposition === 'OPEN' &&
              row.value.startId === r.startId),
      'MOUNT_CHANGED',
    );
    return [
      check(row),
      ...(purpose === 'INSPECT' || preparing ? await closedSlots(w, r.instanceId) : []),
      ...(purpose === 'REPLAY' ? [await inspectionHeld(session, r)] : []),
    ];
  });
}
