import type { VolumeModification } from '@aws-sdk/client-ec2';
import type { HostResult, MountReceipt, Wal, Destination } from '../scripts/ubuntu/contract.js';
import { hash, canonical, requireEvidence } from './contracts.js';

export const GiB = 1024 ** 3;
export type WalRecord = Wal & {
  mappingGeneration: number;
  queueGeneration: number;
  revision: string;
  createdAt: number;
  attachedAt: number;
  mount?: MountReceipt;
  parked: Destination[];
  modificationTimes?: number[];
  growth?: GrowthIntent;
  protectedBy?: string;
  unmountedAt?: number;
  lockExpiresAt?: number;
  gateDigest?: string;
  journalDigest?: string;
  // Last clean interval for each optional exporter's files on this disk.
  drainedRoutes?: Partial<
    Record<'a' | 'b', { startId: string; operationId: string; digest: string }>
  >;
  releaseDigest?: string;
  binaryDigest?: string;
  readerDigest?: string;
  lastDispositionAt?: number;
};
export type GrowthIntent = {
  operationId: string;
  size: number;
  target: number;
  startedAt: number;
  mappingGeneration: number;
  phase: 'REQUESTED' | 'USABLE' | 'EXTENDED' | 'COMPLETED';
  originalBytes: number;
  geometryBytes?: number;
  changedAt?: number;
  measuredAt?: number;
};
export function growthTarget({
  size,
  ceiling,
  used,
  bytesPerSecond,
  reserve,
}: {
  size: number;
  ceiling: number;
  used: number;
  bytesPerSecond: number;
  reserve: number;
}) {
  requireEvidence(
    Number.isSafeInteger(size) &&
      size > 0 &&
      Number.isSafeInteger(ceiling) &&
      ceiling <= 65536 &&
      Number.isFinite(used) &&
      used >= 0 &&
      used <= size * GiB &&
      Number.isFinite(bytesPerSecond) &&
      bytesPerSecond >= 0 &&
      Number.isFinite(reserve) &&
      reserve >= 0,
    'INVALID_CAPACITY',
  );
  const minimum = Math.ceil(size * 1.5);
  requireEvidence(minimum <= ceiling, 'WAL_CAP');
  const forecast = Math.ceil((used + 86400 * bytesPerSecond + reserve) / GiB);
  const target = Math.min(ceiling, Math.max(minimum, forecast));
  const next = Math.ceil(target * 1.5);
  return { target, forecast, clipped: forecast > ceiling, next, capped: next > ceiling };
}

export function checkBudget(p: {
  now: number;
  history: number[];
  size: number;
  target: number;
  totalGiB: number;
  storageQuotaGiB: number;
  modifyingGiB: number;
  modificationQuotaGiB: number;
}) {
  requireEvidence(
    p.history.every((t) => Number.isSafeInteger(t) && t <= p.now) &&
      p.history.filter((time) => time > p.now - 86400).length < 4,
    'MODIFICATION_BUDGET',
  );
  requireEvidence(
    p.target > p.size &&
      p.totalGiB >= p.size &&
      p.modifyingGiB >= 0 &&
      p.totalGiB + p.target - p.size <= p.storageQuotaGiB &&
      p.modifyingGiB + p.target <= p.modificationQuotaGiB,
    'REGIONAL_QUOTA',
  );
}
export function changeState(
  m: VolumeModification | undefined,
  id: string,
  size: number,
  target: number,
  since: number,
) {
  if (!m || !m.StartTime || m.StartTime.getTime() < 1000 * (since - 5)) return 'waiting';
  requireEvidence(
    m.VolumeId === id && m.OriginalSize === size && m.TargetSize === target,
    'MODIFICATION_CONFLICT',
  );
  requireEvidence(m.ModificationState !== 'failed', 'MODIFICATION_FAILED');
  return m.ModificationState === 'completed'
    ? 'completed'
    : m.ModificationState === 'optimizing'
      ? 'usable'
      : 'waiting';
}
export function verifyGeometry(target: number, before: number, result: HostResult['geometry']) {
  requireEvidence(
    result &&
      Number.isSafeInteger(result.blockSize) &&
      result.blockSize > 0 &&
      Number.isSafeInteger(result.blocks) &&
      result.blocks > 0 &&
      result.deviceBytes === target * GiB &&
      result.freeBytes > 0,
    'XFS_SIZE',
  );
  const after = result.blocks * result.blockSize;
  requireEvidence(
    after > before &&
      after <= result.deviceBytes &&
      after >= result.deviceBytes * 0.95 &&
      result.freeBytes <= after,
    'XFS_SIZE',
  );
  return after;
}
export function diskBinding(wal: WalRecord) {
  const mount = wal.mount;
  requireEvidence(
    wal.uuid &&
      mount?.filesystemUuid === wal.uuid &&
      mount.volumeId === wal.volumeId &&
      mount.writable &&
      mount.serial.replace('-', '') === wal.volumeId.replace('-', '') &&
      /^\/dev\/nvme\d+n\d+$/.test(mount.device),
    'DISK_IDENTITY',
  );
  const dimensions = {
    InstanceId: wal.owner,
    VolumeId: wal.volumeId,
    device: mount.device.slice('/dev/'.length),
    fstype: 'xfs',
    path: '/var/lib/otelcol/wal',
  };
  return {
    dimensions,
    identity: hash(
      canonical([wal.uuid, wal.mappingGeneration, mount.bootId, mount.mountId, dimensions]),
    ),
  };
}
