import { z } from 'zod';
import { queueId } from '../../collector/render/routes.js';
import { signals } from '../../lib/configuration/schema.js';
import { strictJson } from '../../lib/releases/manifest.js';
import { fileDigest } from './archive.js';
import { installedManifest, releaseDirectory } from './artifacts.js';
import { requireProof } from './authority.js';
import {
  deliveryExclusion,
  type MountReceipt,
  type ReaderEvidence,
  type Recovery,
} from './contract.js';
import { inspectReconciliation } from './clone-reconciliation.js';
import { serviceArguments, serviceExited } from './reader-service.js';
import {
  localReconciliation,
  readerPath,
  unresolvedReader,
  verifiedMount,
  type ReaderRecord,
} from './records.js';
import { atomic, bootId, hash, run, stateRoot, trustedFile, writeState } from './system.js';

const ordinal = z.int().nonnegative();
const queueName = z
  .string()
  .regex(/^exporter_(clickhouse_main|otlp_http_[ab])_(logs|metrics|traces)$/);
const reports = z
  .array(
    z.strictObject({
      id: queueName,
      first: ordinal,
      next: ordinal,
      pending: ordinal,
      dispatched: ordinal,
      items: ordinal,
      decodable: z.boolean(),
      digest: z.string().regex(/^[a-f0-9]{64}$/),
      itemDigest: z.string().regex(/^[a-f0-9]{64}$/),
      uninitialized: z.literal(true).optional(),
      excluded: deliveryExclusion.optional(),
    }),
  )
  .min(1)
  .max(9);

function requests(expectedQueues: readonly string[], ordinals: Recovery['terminalOrdinals']) {
  const requested = z
    .record(queueName, deliveryExclusion.shape.ordinals)
    .parse(ordinals === undefined ? {} : ordinals);
  requireProof(
    Object.keys(requested).every((id) => expectedQueues.includes(id)) &&
      Object.values(requested).reduce((total, ids) => total + ids.length, 0) <= 64,
    'READER_ORDINALS',
  );
  return requested;
}

export function verifiedInventory(
  bytes: Uint8Array,
  expectedQueues: readonly string[],
  ordinals?: Recovery['terminalOrdinals'],
) {
  const requested = requests(expectedQueues, ordinals);
  const rows = reports.parse(strictJson(bytes, 16384));
  requireProof(
    new Set(expectedQueues).size === expectedQueues.length &&
      rows.length === expectedQueues.length &&
      rows.every(
        (row, i) =>
          row.id === expectedQueues[i] &&
          (row.uninitialized
            ? !row.decodable &&
              row.first === 0 &&
              row.items === 0 &&
              row.digest === hash('') &&
              row.itemDigest === hash(row.id + '\0')
            : row.decodable) &&
          row.next - row.first === row.pending &&
          row.items >= row.pending + row.dispatched &&
          (row.items === 0) === (row.pending + row.dispatched === 0) &&
          row.dispatched <= row.first &&
          (requested[row.id] ?? []).every((n) => n < row.first) &&
          (!row.excluded ||
            (row.excluded.ordinals.every((n) => requested[row.id]?.includes(n)) &&
              row.excluded.ordinals.length <= row.dispatched &&
              row.excluded.items >= row.excluded.ordinals.length &&
              row.items - row.excluded.items >=
                row.pending + row.dispatched - row.excluded.ordinals.length)),
      ),
    'INCOMPLETE_INVENTORY',
  );
  return { queues: rows, inventoryDigest: hash(JSON.stringify(rows)) };
}

export function launchReader(recovery: Recovery, mount: MountReceipt): ReaderEvidence {
  requireProof(
    !unresolvedReader() &&
      !localReconciliation() &&
      recovery.reconcile === undefined &&
      recovery.reconciledDigest === undefined &&
      (recovery.terminalOrdinals === undefined ||
        /^[a-f0-9]{64}$/.test(recovery.deliveryProofDigest ?? '')) &&
      recovery.inspectionVolumeId === mount.volumeId &&
      recovery.filesystemUuid === mount.filesystemUuid &&
      mount.bootId === bootId() &&
      !verifiedMount(mount).writable,
    'READER_CONFLICT',
  );
  const manifest = installedManifest(recovery.revision, recovery.manifestDigest, 'wal-replay');
  const executable = releaseDirectory(manifest.revision) + '/wal-reader-linux-amd64';
  requireProof(
    manifest.offlineReader?.sha256 === recovery.readerDigest &&
      fileDigest(executable, true) === recovery.readerDigest,
    'OFFLINE_READER',
  );
  const expectedQueues = [
    ...manifest.routes.map((route) => route.role),
    ...(recovery.drainedRoutes ?? []),
  ]
    .flatMap((route) => signals.map((signal) => queueId(route, signal)))
    .sort();
  const token = hash(
    JSON.stringify([recovery.operationId, recovery.attempt, mount.actionId, bootId()]),
  );
  const { job, output } = readerPaths(token);
  const args = readerArguments(executable, token, expectedQueues, recovery.terminalOrdinals);
  atomic(output, '');
  const receipt: ReaderEvidence = {
    status: 'STARTED',
    snapshotId: recovery.snapshotId,
    sourceVolumeId: recovery.sourceVolumeId,
    volumeId: mount.volumeId,
    readerDigest: recovery.readerDigest,
  };
  const { operationId, instanceId, manifestDigest, terminalOrdinals, deliveryProofDigest } =
    recovery;
  const journal: ReaderRecord = {
    ...receipt,
    bootId: bootId(),
    job,
    output,
    expectedQueues,
    operationId,
    instanceId,
    manifestDigest,
    ...(terminalOrdinals && { terminalOrdinals }),
    ...(deliveryProofDigest && { deliveryProofDigest }),
  };
  writeState(readerPath, journal);
  run('/usr/bin/systemd-run', args);
  return receipt;
}

function readerPaths(token: string) {
  requireProof(/^[a-f0-9]{64}$/.test(token), 'INVALID_READER_JOB');
  return {
    job: 'otel-inspect-' + token + '.service',
    output: stateRoot + '/actions/inventory-' + token + '.json',
  };
}
export function readerArguments(
  executable: string,
  token: string,
  expectedQueues: readonly string[],
  ordinals?: Recovery['terminalOrdinals'],
) {
  const { job, output } = readerPaths(token);
  requireProof(
    /^\/opt\/otel\/releases\/r[0-9]{4,32}\/wal-reader-linux-amd64$/.test(executable) &&
      expectedQueues.length > 0 &&
      expectedQueues.length <= 9 &&
      expectedQueues.every((q) => queueName.safeParse(q).success) &&
      new Set(expectedQueues).size === expectedQueues.length,
    'READER_ARGUMENTS',
  );
  const requested = requests(expectedQueues, ordinals);
  return [
    ...serviceArguments(executable, job, output),
    ...expectedQueues.map((id) => (requested[id] ? id + '@' + requested[id].join(',') : id)),
  ];
}

export function inspectReader(): ReaderEvidence | undefined {
  const reconciliation = localReconciliation();
  if (reconciliation) return inspectReconciliation(reconciliation);
  const r = unresolvedReader();
  if (!r) return;
  const identity = {
    sourceVolumeId: r.sourceVolumeId,
    snapshotId: r.snapshotId,
    volumeId: r.volumeId,
    readerDigest: r.readerDigest,
  };
  try {
    if (r.status === 'EXITED' && r.inventoryDigest && r.queues)
      return {
        ...identity,
        status: 'EXITED',
        inventoryDigest: r.inventoryDigest,
        queues: r.queues,
      };
    requireProof(
      r.bootId === bootId() && /^otel-inspect-[a-f0-9]{64}\.service$/.test(r.job),
      'READER_BOOT',
    );
    if (!serviceExited(r.job)) return { ...identity, status: 'STARTED' };
    return {
      ...identity,
      status: 'EXITED',
      ...verifiedInventory(trustedFile(r.output, 16384), r.expectedQueues, r.terminalOrdinals),
    };
  } catch {
    return { ...identity, status: 'FAILED' };
  }
}

// Only the fenced unmount action can archive terminal facts. Inspection itself never writes.
export function archiveReader(volumeId: string) {
  const job = unresolvedReader();
  const receipt = inspectReader();
  requireProof(
    job && receipt?.status === 'EXITED' && receipt.volumeId === volumeId,
    'READER_NOT_STOPPED',
  );
  writeState(readerPath, { ...job, ...receipt });
}
