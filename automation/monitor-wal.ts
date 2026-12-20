import type { Slot, StartPermit } from '../scripts/ubuntu/contract.js';
import { DescribeLockedSnapshotsCommand, DescribeSnapshotsCommand } from '@aws-sdk/client-ec2';
import { group } from './admission.js';
import { bounded, env, type Scope } from './aws.js';
import { compute, describeVolume, tag } from './compute.js';
import {
  Blocked,
  canonical,
  deployment,
  hash,
  operationKey,
  requireEvidence,
  volumeId,
  type OperationRow,
  type WorkRow,
} from './contracts.js';
import { accept, type Dispatch } from './dispatch.js';
import type { Pressure } from './evaluatePressure.js';
import { modification, verifiedCapacity } from './expandWalVolume.js';
import { changeState, diskBinding, type WalRecord } from './growth.js';
import { hookKey, type Hook } from './hooks.js';
import { diskPressure } from './metrics.js';
import { alarmServices, bindAlarms, retireAlarms, type AlarmApi } from './monitor-alarms.js';
import { visit } from './monitor-guard.js';
import { recoveryInventory, type RecoveryPage } from './monitor-recovery.js';
import { validateExtensionRetry } from './monitor-extension.js';
import type { WorkServices } from './monitor-work.js';
import { check, put, required, type Present, type Store } from './store.js';
import { verifiedWriterExit } from './writer-exit.js';

type Disk = Present<WalRecord>;
export type WalApi = {
  alarms: AlarmApi;
  recoveryPage?: RecoveryPage;
  capacity: (w: WalRecord) => ReturnType<typeof verifiedCapacity>;
  pressure: (w: WalRecord) => Promise<Pressure>;
  departed: (w: WalRecord) => Promise<boolean>;
  detached: (w: WalRecord) => Promise<boolean>;
  verifyLock: (w: WalRecord) => Promise<number>;
  monitorChange: (w: WalRecord) => Promise<void>;
  now: () => number;
  ceiling: number;
};
export type AlarmSignal = { volumeId: string; generation: number };
const location = (s: Scope, volume: string) => deployment(s.id, 'WAL#' + volume);
const pressureRecord = (s: Scope, volume: string) => deployment(s.id, 'PRESSURE#' + volume);
type PressureClaim = {
  operationId: string;
  size: number;
  generation: number;
  sampleAt: number;
  reservedAt: number;
};
export function preserveId(s: Scope, w: WalRecord) {
  return (
    'preserve-' +
    hash(canonical([s.id, w.owner, w.volumeId, w.startId, w.mappingGeneration, w.protectedBy]))
  );
}

async function detached(s: Scope, db: Store, api: WalApi, row: Disk) {
  const w = row.value;
  const { value: h } = await required<Hook>(
    db,
    hookKey({ deploymentId: s.id, instanceId: w.owner, transition: 'terminate', role: 'ingress' }),
  );
  requireEvidence(
    h.deploymentId === s.id &&
      h.instanceId === w.owner &&
      h.transition === 'terminate' &&
      h.role === 'ingress' &&
      h.phase === 'ACKNOWLEDGED' &&
      h.decision === 'CONTINUE' &&
      h.verified &&
      h.attemptId === w.protectedBy &&
      h.completedAt &&
      w.unmountedAt &&
      w.unmountedAt <= h.completedAt &&
      !w.mount &&
      w.startId &&
      w.journalDigest &&
      w.gateDigest &&
      (await api.departed(w)) &&
      (await db.get(row.key)).stamp === row.stamp,
    'UNVERIFIED_DETACH',
  );
}
async function preserve(s: Scope, d: Dispatch, api: WalApi, row: Disk) {
  const w = row.value;
  requireEvidence(
    w.disposition === 'PARKED' &&
      w.parked.length &&
      !w.snapshotId &&
      !w.sourceVolumeId &&
      !w.purpose,
    'PRESERVE_INELIGIBLE',
  );
  const identity = { deploymentId: s.id, operationId: preserveId(s, w) };
  const prior = await d.db.get<OperationRow>(operationKey(identity));
  if (prior.value) {
    requireEvidence(prior.value.phase === 'RUNNING', 'PRESERVATION_UNCONFIRMED');
    return;
  }
  await accept(
    d,
    identity,
    'recoverWalVolume',
    { kind: 'preserve', volumeId: w.volumeId, instanceId: w.owner },
    api.now(),
    () => detached(s, d.db, api, row),
  );
}

function active(w: WalRecord) {
  requireEvidence(
    w.disposition === 'OPEN' &&
      w.mappingGeneration > 0 &&
      !w.sourceVolumeId &&
      !w.protectedBy &&
      !w.purpose &&
      w.startId &&
      w.mount &&
      !w.unmountedAt,
    'NOT_ACTIVE',
  );
  return diskBinding(w);
}

// Alarm delivery and the sweep may race. Claim once per size and mapping. A new round at
// the same size requires both an explicit no-op and a newer pressure sample.
async function claim(
  s: Scope,
  d: Dispatch,
  row: Disk,
  size: number,
  sampleAt: number,
  now: number,
  writer: Present<Slot>,
  permit: Present<StartPermit>,
) {
  const w = row.value;
  const slot = await d.db.get<PressureClaim>(pressureRecord(s, w.volumeId));
  const previous = slot.value;
  let after: string | undefined;
  let resumed: string | undefined;
  if (previous) {
    const op = await d.db.get<OperationRow>(
      operationKey({ deploymentId: s.id, operationId: previous.operationId }),
    );
    if (previous.size === size && previous.generation === w.mappingGeneration) {
      if (op.value?.phase === 'RUNNING') return;
      if (!op.value) {
        // A lost reservation response is safe to resume only under its same identity.
        requireEvidence(
          Number.isSafeInteger(previous.reservedAt) &&
            previous.reservedAt <= now &&
            /^grow-[a-f0-9]{64}$/.test(previous.operationId),
          'INVALID_CLAIM',
        );
        if (now - previous.reservedAt < 15) return;
        resumed = previous.operationId;
      } else {
        requireEvidence(
          op.value.phase === 'SUCCEEDED' &&
            op.value.outcome?.status === 'NO_OP' &&
            sampleAt > Math.max(previous.sampleAt, op.value.updatedAt),
          'GROWTH_NOT_RETRYABLE',
        );
        after = previous.operationId;
      }
    } else {
      requireEvidence(
        op.value?.phase === 'SUCCEEDED' &&
          previous.generation <= w.mappingGeneration &&
          (previous.size < size || previous.generation < w.mappingGeneration),
        'UNRESOLVED_GROWTH',
      );
    }
  }
  const operationId =
    resumed ?? 'grow-' + hash(canonical([s.id, w.volumeId, w.mappingGeneration, size, after]));
  const next: PressureClaim = {
    operationId,
    size,
    generation: w.mappingGeneration,
    sampleAt,
    reservedAt: now,
  };
  try {
    await d.db.write([check(row), check(writer), check(permit), put(slot, next)]);
  } catch (error) {
    if (!(error instanceof Blocked && error.code === 'CONFLICT')) throw error;
    const winner = await required<PressureClaim>(d.db, slot.key);
    requireEvidence(
      winner.stamp !== slot.stamp &&
        winner.value.operationId === operationId &&
        winner.value.generation === w.mappingGeneration &&
        winner.value.size === size,
      'CLAIM_CONFLICT',
    );
    return;
  }
  return operationId;
}

function boundedTransition(p: StartPermit, w: WalRecord, now: number) {
  if (p.queueGeneration !== w.queueGeneration) return false;
  if (p.state === 'STARTING')
    return Number.isSafeInteger(p.expiresAt) && p.expiresAt > now && p.expiresAt <= now + 120;
  const { stopRequestedAt: from, stopExpiresAt: until } = p;
  return (
    (p.state === 'STOPPING' || p.state === 'STOPPED') &&
    from !== undefined &&
    until !== undefined &&
    Number.isSafeInteger(from) &&
    Number.isSafeInteger(until) &&
    from <= now &&
    now < until &&
    until <= from + 90
  );
}

async function inspect(s: Scope, db: Store, api: WalApi, row: Disk, observeTransitions = false) {
  const w = row.value;
  const expected = active(w);
  const [slotRow, permit] = await Promise.all([
    db.get<Slot>(deployment(s.id, 'SLOT#' + w.owner + '#collector')),
    required<StartPermit>(db, deployment(s.id, 'START#' + w.owner + '#' + w.startId)),
  ]);
  const slot = slotRow.value,
    p = permit.value;
  requireEvidence(
    (p.state === 'STOPPED'
      ? !slot
      : slot &&
        slot.startId === w.startId &&
        slot.instanceId === w.owner &&
        slot.state === p.state &&
        slot.unit === 'collector') &&
      p.startId === w.startId &&
      p.instanceId === w.owner &&
      p.unit === 'collector' &&
      (p.state === 'RUNNING' || (observeTransitions && boundedTransition(p, w, api.now()))) &&
      p.bootId === w.mount?.bootId &&
      p.volumeId === w.volumeId &&
      p.filesystemUuid === w.uuid &&
      p.revision === w.revision &&
      !p.recoveryGeneration,
    'UNKNOWN_WAL_WRITER',
  );
  // The exit transaction retires the collector slot before the final
  // journal read. Keep monitoring only within the original stop window.
  if (!slot) await verifiedWriterExit(db, s.id, w, p, api.now());
  const writer = slot ? { ...slotRow, value: slot } : undefined;
  const { size, maxWalGiB } = await api.capacity(w);
  const ceiling = Math.min(maxWalGiB, api.ceiling);
  const { dimensions } = await bindAlarms(s, db, api.alarms, row);
  const pressure = await api.pressure(w);
  const current = api.now();
  requireEvidence(
    pressure.latest.identity === canonical([expected.identity, dimensions]) &&
      pressure.latest.time >= w.attachedAt &&
      pressure.latest.time <= current &&
      current - pressure.latest.time <= 180 &&
      (await db.get(row.key)).stamp === row.stamp,
    'STALE_MAPPING',
  );
  return { size, ceiling, pressure, writer, permit };
}

export async function validateStorageRetry(
  s: Scope,
  db: Store,
  api: WalApi,
  work: WorkRow,
  status: WorkServices['status'],
) {
  const i = work.input;
  if (i.kind === 'extend') return validateExtensionRetry(s, db, api, work, i, status);
  requireEvidence(s.mode === 'ebs' && (i.kind === 'grow' || i.kind === 'preserve'), 'WRONG_MODE');
  const row = await required<WalRecord>(db, location(s, i.volumeId));
  const w = row.value;
  requireEvidence(w.owner === i.instanceId && w.volumeId === i.volumeId, 'DISK_CHANGED');
  if (i.kind === 'preserve') {
    requireEvidence(
      work.operationId === preserveId(s, w) &&
        w.disposition === 'PARKED' &&
        w.parked.length &&
        !w.snapshotId &&
        !w.sourceVolumeId &&
        !w.purpose,
      'PRESERVE_INELIGIBLE',
    );
    return detached(s, db, api, row);
  }
  const slot = await required<PressureClaim>(db, pressureRecord(s, w.volumeId));
  requireEvidence(
    i.mappingGeneration === w.mappingGeneration &&
      slot.value.operationId === work.operationId &&
      slot.value.generation === w.mappingGeneration,
    'STALE_CLAIM',
  );
  const { size, ceiling, pressure } = await inspect(s, db, api, row);
  requireEvidence(
    pressure.trigger && size === slot.value.size && Math.ceil(size * 1.5) <= ceiling,
    'PRESSURE_CHANGED',
  );
}

export async function reconcileWal(s: Scope, d: Dispatch, api: WalApi, only?: AlarmSignal) {
  requireEvidence(
    s.mode === 'ebs' &&
      Number.isSafeInteger(api.ceiling) &&
      api.ceiling > 0 &&
      api.ceiling <= 65536,
    'WAL_MODE',
  );
  const report = {
    WalAlarmGaps: 0,
    WalGrowthCapped: 0,
    WalGrowthStalled: 0,
    BlockedRecoveries: 0,
    WalLockExpiring: 0,
    ParkedVolumes: 0,
    ...(!only ? await recoveryInventory(s, d.db, api.now(), api.recoveryPage) : {}),
  };
  const db = d.db;
  const rows = only
    ? [await required<WalRecord>(db, location(s, only.volumeId))]
    : await db.list<WalRecord>(deployment(s.id, '').pk, 'WAL#', 4096);
  if (!only) {
    const slots = await db.list<Slot>(deployment(s.id, '').pk, 'SLOT#', 1024);
    report.WalAlarmGaps += await visit(
      slots.filter(
        ({ value: slot }) =>
          slot.unit === 'collector' && ['STARTING', 'RUNNING', 'STOPPING'].includes(slot.state),
      ),
      async ({ value: slot }) => {
        const { value: p } = await required<StartPermit>(
          db,
          deployment(s.id, 'START#' + slot.instanceId + '#' + slot.startId),
        );
        requireEvidence(
          p.startId === slot.startId &&
            p.instanceId === slot.instanceId &&
            p.state === slot.state &&
            p.volumeId,
          'UNKNOWN_WAL_WRITER',
        );
        if (!p.recoveryGeneration)
          requireEvidence(
            rows.some(
              ({ value: w }) =>
                w.disposition === 'OPEN' &&
                w.owner === slot.instanceId &&
                w.volumeId === p.volumeId &&
                w.startId === slot.startId,
            ),
            'UNMAPPED_WRITER',
          );
      },
    );
  }
  const errors = await visit(rows, async (row) => {
    const w = row.value;
    requireEvidence(
      row.key.sk === location(s, w.volumeId).sk && volumeId.safeParse(w.volumeId).success,
      'WAL_IDENTITY',
    );
    if (only && (only.generation !== w.mappingGeneration || w.disposition !== 'OPEN')) return;
    if (w.purpose || w.sourceVolumeId) return; // inspection and replay clones are never growable
    if ('recoveryStatus' in w && w.recoveryStatus === 'QUARANTINED') report.BlockedRecoveries++;
    if (w.snapshotId) {
      try {
        const expires = await api.verifyLock(w);
        if (expires <= api.now() + 7 * 86400) report.WalLockExpiring++;
        // A standby replacement can leave its old owner in the group. Once
        // protected, retry cleanup independently of the termination hook.
        if (w.disposition !== 'OPEN' && w.protectedBy) {
          requireEvidence(expires > api.now(), 'SNAPSHOT_PROTECTION');
          await retireAlarms(s, db, api.alarms, row, api.now(), () => api.detached(w));
        }
      } catch {
        report.BlockedRecoveries++;
      }
    }
    if (w.disposition === 'PARKED') report.ParkedVolumes++;
    if (w.disposition !== 'OPEN') {
      if (
        w.protectedBy &&
        !w.snapshotId &&
        (w.disposition === 'PARKED' || w.disposition === 'CLEAN_EMPTY')
      ) {
        const hook = await db.get<Hook>(
          hookKey({
            deploymentId: s.id,
            role: 'ingress',
            instanceId: w.owner,
            transition: 'terminate',
          }),
        );
        if (hook.value?.attemptId !== w.protectedBy || !hook.value.verified) return; // standby or not confirmed
        try {
          await detached(s, db, api, row);
          if (w.disposition === 'PARKED') await preserve(s, d, api, row);
          await retireAlarms(s, db, api.alarms, row, api.now());
        } catch {
          report.BlockedRecoveries++;
        }
      }
      return;
    }
    try {
      const { size, ceiling, pressure, writer, permit } = await inspect(s, db, api, row, true);
      if (w.growth && w.growth.phase !== 'COMPLETED') {
        try {
          await api.monitorChange(w);
        } catch {
          report.WalGrowthStalled++;
        }
        return;
      }
      if (Math.ceil(size * 1.5) > ceiling) {
        report.WalGrowthCapped++;
        return;
      }
      if (writer?.value.state !== 'RUNNING' || !pressure.trigger) return;
      const operationId = await claim(
        s,
        d,
        row,
        size,
        pressure.latest.time,
        api.now(),
        writer,
        permit,
      );
      if (!operationId) return;
      await accept(
        d,
        { deploymentId: s.id, operationId },
        'expandWalVolume',
        {
          kind: 'grow',
          instanceId: w.owner,
          volumeId: w.volumeId,
          mappingGeneration: w.mappingGeneration,
        },
        api.now(),
        async () => {
          const authority = [row, writer, permit];
          const current = await Promise.all(authority.map((proof) => db.get(proof.key)));
          requireEvidence(
            current.every((proof, i) => proof.stamp === authority[i]?.stamp) &&
              api.now() - pressure.latest.time <= 180,
            'ATTACHMENT_CHANGED',
          );
        },
      );
    } catch {
      report.WalAlarmGaps++;
    }
  });
  report.WalAlarmGaps += errors;
  return report;
}

export function walServices(s: Scope, now: () => number): WalApi {
  const detached = async (w: WalRecord) => {
    const v = await describeVolume(s, w.volumeId);
    return (
      v.State === 'available' &&
      v.Attachments?.length === 0 &&
      v.AvailabilityZone === w.az &&
      v.KmsKeyId === env('WAL_KEY_ARN') &&
      tag(v.Tags, 'StorageRole') === 'wal' &&
      tag(v.Tags, 'Fleet') === 'ingress'
    );
  };
  return {
    alarms: alarmServices(s),
    now,
    ceiling: Number(env('MAX_WAL_GIB')),
    capacity: (w) => verifiedCapacity(s, w),
    pressure: (w) => diskPressure(s, w, now()),
    detached,
    async departed(w) {
      const [g, available] = await Promise.all([group(s, 'ingress'), detached(w)]);
      return !!g.Instances && !g.Instances.some((i) => i.InstanceId === w.owner) && available;
    },
    async verifyLock(w) {
      const id = w.snapshotId;
      requireEvidence(id && /^snap-[0-9a-f]{17}$/.test(id) && w.lockExpiresAt, 'LOCK_EVIDENCE');
      const SnapshotIds = [id];
      const [info, locks] = await Promise.all([
        compute(s).send(
          new DescribeSnapshotsCommand({ SnapshotIds, OwnerIds: [s.account] }),
          bounded(),
        ),
        compute(s).send(new DescribeLockedSnapshotsCommand({ SnapshotIds }), bounded()),
      ]);
      const snapshot = info.Snapshots?.[0],
        lock = locks.Snapshots?.[0];
      requireEvidence(
        !info.NextToken &&
          !locks.NextToken &&
          info.Snapshots?.length === 1 &&
          locks.Snapshots?.length === 1 &&
          snapshot?.SnapshotId === id &&
          snapshot.VolumeId === w.volumeId &&
          snapshot.OwnerId === s.account &&
          snapshot.State === 'completed' &&
          snapshot.Encrypted &&
          snapshot.KmsKeyId === env('WAL_KEY_ARN') &&
          lock?.OwnerId === s.account &&
          lock.SnapshotId === id &&
          lock.LockState === 'compliance' &&
          lock.LockExpiresOn &&
          Math.floor(lock.LockExpiresOn.getTime() / 1000) >= w.lockExpiresAt,
        'SNAPSHOT_PROTECTION',
      );
      return w.lockExpiresAt;
    },
    async monitorChange(w) {
      const intent = w.growth;
      requireEvidence(intent && intent.mappingGeneration === w.mappingGeneration, 'GROWTH_MAPPING');
      const m = await modification(s, w.volumeId);
      const age = now() - intent.startedAt;
      requireEvidence(age >= 0 && age < 43200, 'GROWTH_STALLED');
      // During propagation EC2 can return no change or the preceding completed
      // modification. Neither is authority to issue a second request.
      if (!m || (m.StartTime && m.StartTime.getTime() < (intent.startedAt - 5) * 1000)) {
        requireEvidence(
          intent.phase === 'REQUESTED' &&
            age < 120 &&
            (!m || (m.ModificationState === 'completed' && m.TargetSize === intent.size)),
          'GROWTH_STALLED',
        );
        return;
      }
      requireEvidence(m.StartTime && Number.isFinite(m.StartTime.getTime()), 'GROWTH_STALLED');
      const state = changeState(m, w.volumeId, intent.size, intent.target, intent.startedAt);
      requireEvidence(intent.phase === 'REQUESTED' || state !== 'waiting', 'GROWTH_STALLED');
    },
  };
}
