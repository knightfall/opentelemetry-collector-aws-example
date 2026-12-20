import { isDeepStrictEqual } from 'node:util';
import { fileDigest } from './archive.js';
import { requireProof } from './authority.js';
import type { MountReceipt, ReaderEvidence, Recovery } from './contract.js';
import { serviceArguments, serviceExited } from './reader-service.js';
import {
  localReconciliation,
  reconciliationPath,
  unresolvedReader,
  verifiedMount,
  type ReconciliationRecord,
} from './records.js';
import {
  atomic,
  bootId,
  hash,
  now,
  readState,
  run,
  stateRoot,
  trustedFile,
  writeState,
} from './system.js';
import { reconciliationDigest, reconciliationInput } from './wal-reconciliation.js';

const executable = '/opt/otel/host/otel-reconcile-wal';
const marker = Buffer.from('RECONCILED\n');

// A selected queue with confirmed dispatches must never reach the writer
// unchanged. Disabled and terminal-only queues must never enter this plan.
function checkInspection(r: Recovery) {
  const archived = unresolvedReader();
  if (
    !r.terminalOrdinals &&
    !archived?.terminalOrdinals &&
    !archived?.queues?.some((q) => q.excluded) &&
    r.reconcile === undefined &&
    r.reconciledDigest === undefined
  )
    return;
  requireProof(
    archived?.status === 'EXITED' &&
      archived.bootId === bootId() &&
      archived.bootId === r.bootId &&
      archived.operationId === r.operationId &&
      archived.instanceId === r.instanceId &&
      archived.volumeId === r.inspectionVolumeId &&
      archived.snapshotId === r.snapshotId &&
      archived.sourceVolumeId === r.sourceVolumeId &&
      archived.readerDigest === r.readerDigest &&
      archived.manifestDigest === r.manifestDigest &&
      archived.deliveryProofDigest === r.deliveryProofDigest &&
      isDeepStrictEqual(archived.terminalOrdinals, r.terminalOrdinals) &&
      archived.queues &&
      archived.inventoryDigest === r.inspectionDigest &&
      hash(JSON.stringify(archived.queues)) === archived.inventoryDigest &&
      r.queues?.length &&
      new Set(r.queues).size === r.queues.length &&
      r.queues.every((id) =>
        archived.queues!.some(
          (row) => row.id === id && row.decodable && row.items > (row.excluded?.items ?? 0),
        ),
      ),
    'RECONCILIATION_INSPECTION',
  );
  const selected = archived.queues
    .filter((row) => row.excluded && r.queues!.includes(row.id))
    .map(({ id, first, next, pending, dispatched, items, digest, excluded }) => ({
      id,
      first,
      next,
      pending,
      dispatched,
      items,
      digest,
      excluded,
    }));
  requireProof(
    isDeepStrictEqual(r.reconcile, selected.length ? selected : undefined),
    'RECONCILIATION_PREIMAGE',
  );
}

function paths(record: ReconciliationRecord) {
  const token = hash(
    JSON.stringify([
      record.reconciliationDigest,
      record.bootId,
      record.volumeId,
      record.volumeGeneration,
      record.filesystemUuid,
      record.mountId,
      record.actionId,
      record.selected,
    ]),
  );
  return {
    job: 'otel-reconcile-' + token + '.service',
    input: stateRoot + '/actions/reconcile-input-' + token + '.json',
    output: stateRoot + '/actions/reconcile-output-' + token,
  };
}

function identity(record: ReconciliationRecord) {
  const { volumeId, sourceVolumeId, snapshotId, readerDigest, reconciliationDigest } = record;
  return { volumeId, sourceVolumeId, snapshotId, readerDigest, reconciliationDigest };
}

function requireMount(record: ReconciliationRecord, mount: MountReceipt) {
  requireProof(
    mount.writable &&
      mount.bootId === bootId() &&
      mount.bootId === record.bootId &&
      mount.actionId &&
      mount.actionId === record.actionId &&
      mount.mountId === record.mountId &&
      mount.filesystemUuid === record.filesystemUuid &&
      mount.volumeId === record.volumeId &&
      mount.volumeGeneration === record.volumeGeneration,
    'RECONCILIATION_MOUNT',
  );
}

export async function prepareReconciliation(
  r: Recovery,
  mount: MountReceipt,
  confirm: () => Promise<void>,
): Promise<ReaderEvidence | undefined> {
  requireProof(
    !localReconciliation() && r.reconciledDigest === undefined,
    'RECONCILIATION_CONFLICT',
  );
  checkInspection(r);
  if (!r.reconcile) return;
  const input = reconciliationInput(r);
  const digest = reconciliationDigest(r);
  const contents = readState<Record<string, string>>('/etc/otel-control/contents.json');
  requireProof(
    Buffer.byteLength(input) <= 16384 &&
      mount.actionId &&
      r.queues &&
      contents?.['otel-reconcile-wal'] === fileDigest(executable, true),
    'RECONCILIATION_HELPER',
  );
  const record: ReconciliationRecord = {
    status: 'STARTED',
    sourceVolumeId: r.sourceVolumeId,
    snapshotId: r.snapshotId,
    readerDigest: r.readerDigest,
    volumeId: mount.volumeId,
    bootId: mount.bootId,
    volumeGeneration: mount.volumeGeneration,
    filesystemUuid: mount.filesystemUuid,
    mountId: mount.mountId,
    actionId: mount.actionId,
    reconciliationDigest: digest,
    selected: r.queues,
  };
  const files = paths(record);
  atomic(files.input, input);
  atomic(files.output, '');
  // Repeat the full command, attachment, isolation and projection checks after hashing.
  await confirm();
  requireProof(
    r.authorized &&
      r.expiresAt > now() &&
      r.phase === 'PREPARE_MOUNT' &&
      r.copyGeneration === mount.volumeGeneration &&
      r.replayMountGeneration === mount.volumeGeneration &&
      r.replayVolumeId === mount.volumeId &&
      r.filesystemUuid === mount.filesystemUuid &&
      r.bootId === mount.bootId,
    'RECONCILIATION_SCOPE',
  );
  requireMount(record, verifiedMount());
  // An ambiguous launch or partial multi-file change holds this clone. Never retry.
  writeState(reconciliationPath, record);
  run('/usr/bin/systemd-run', serviceArguments(executable, files.job, files.output, files.input));
  return { ...identity(record), status: 'STARTED' };
}

export function inspectReconciliation(record: ReconciliationRecord): ReaderEvidence {
  const receipt = identity(record);
  try {
    requireProof(record.bootId === bootId(), 'RECONCILIATION_BOOT');
    if (record.status === 'EXITED') return { ...receipt, status: 'EXITED' };
    requireProof(record.status === 'STARTED', 'RECONCILIATION_FAILED');
    requireMount(record, verifiedMount());
    const { job, output } = paths(record);
    if (!serviceExited(job)) return { ...receipt, status: 'STARTED' };
    requireProof(trustedFile(output, marker.length).equals(marker), 'RECONCILIATION_MARKER');
    return { ...receipt, status: 'EXITED' };
  } catch {
    return { ...receipt, status: 'FAILED' };
  }
}

export function verifyReconciliation(r: Recovery, mount: MountReceipt | undefined) {
  const record = localReconciliation();
  checkInspection(r);
  if (!r.reconcile) {
    requireProof(!record && r.reconciledDigest === undefined, 'RECONCILIATION_CONFLICT');
    return;
  }
  requireProof(
    record?.status === 'STARTED' &&
      mount &&
      r.reconciledDigest === reconciliationDigest(r) &&
      record.reconciliationDigest === r.reconciledDigest &&
      record.sourceVolumeId === r.sourceVolumeId &&
      record.snapshotId === r.snapshotId &&
      record.readerDigest === r.readerDigest &&
      record.volumeId === r.replayVolumeId &&
      record.volumeGeneration === r.replayMountGeneration &&
      record.filesystemUuid === r.filesystemUuid &&
      record.bootId === r.bootId &&
      isDeepStrictEqual(record.selected, r.queues),
    'RECONCILIATION_RECEIPT',
  );
  requireMount(record, mount);
  requireProof(inspectReconciliation(record).status === 'EXITED', 'RECONCILIATION_NOT_STOPPED');
  return record;
}

// Observation remains read-only. Only a fenced unmount archives terminal proof.
export function archiveReconciliation(r: Recovery, mount: MountReceipt) {
  const record = verifyReconciliation(r, mount);
  if (record) {
    requireProof(r.phase === 'STOPPED', 'RECONCILIATION_STOP');
    writeState(reconciliationPath, { ...record, status: 'EXITED' });
  }
}
