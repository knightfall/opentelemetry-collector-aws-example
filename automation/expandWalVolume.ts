import { DescribeVolumesModificationsCommand, ModifyVolumeCommand } from '@aws-sdk/client-ec2';
import { bounded, env, type Scope } from './aws.js';
import { inventoryOf } from './configureInventory.js';
import { compute, describeVolume, exactAttachment, inspectInstance, tag } from './compute.js';
import {
  Blocked,
  canonical,
  deployment,
  requireEvidence,
  type WorkflowInput,
} from './contracts.js';
import { actionKey, cancelPrepared } from './intents.js';
import { held, type Lock } from './leases.js';
import type { Source } from './recovery-state.js';
import {
  checkBudget,
  changeState,
  diskBinding,
  GiB,
  growthTarget,
  verifyGeometry,
  type GrowthIntent,
  type WalRecord,
} from './growth.js';
import { enqueue, dequeue, hostAvailability, verifyDelegation } from './growth-queue.js';
import { diskPressure, emit } from './metrics.js';
import { limits, storageUsage, changesInProgress } from './quotas.js';
import { durable, type Run } from './runtime.js';
import { command, inspect } from './ssm.js';
import { check, put, required, type Store } from './store.js';

type Grow = Extract<WorkflowInput, { kind: 'grow' }>;
export async function activeWal(db: Store, s: Scope, input: Grow) {
  const row = await required<WalRecord>(
    db,
    deployment(s.id, 'WAL#' + input.volumeId),
    'UNKNOWN_VOLUME',
  );
  const w = row.value;
  requireEvidence(
    s.mode === 'ebs' &&
      w.volumeId === input.volumeId &&
      w.owner === input.instanceId &&
      w.mappingGeneration === input.mappingGeneration &&
      w.disposition === 'OPEN' &&
      w.uuid &&
      w.mount &&
      !w.sourceVolumeId &&
      !w.protectedBy &&
      !w.purpose,
    'VOLUME_NOT_ACTIVE',
  );
  requireEvidence(
    !w.growth ||
      w.growth.phase === 'COMPLETED' ||
      w.growth.mappingGeneration === w.mappingGeneration,
    'GROWTH_MAPPING',
  );
  diskBinding(w);
  return row;
}
export async function verifiedCapacity(s: Scope, wal: WalRecord) {
  const [node, v] = await Promise.all([
    inspectInstance(s, wal.owner, 'ingress'),
    describeVolume(s, wal.volumeId),
  ]);
  requireEvidence(
    node.az === wal.az &&
      tag(v.Tags, 'StorageRole') === 'wal' &&
      tag(v.Tags, 'Fleet') === 'ingress' &&
      tag(v.Tags, 'AllowWalGrowth') === 'true' &&
      exactAttachment(v, node, env('WAL_KEY_ARN')) &&
      v.Size,
    'DISK_IDENTITY',
  );
  const maxWalGiB = node.maxWalGiB;
  requireEvidence(
    maxWalGiB && Number.isSafeInteger(maxWalGiB) && maxWalGiB >= v.Size && maxWalGiB <= 65536,
    'MISSING_CEILING',
  );
  return { size: v.Size, maxWalGiB };
}
async function verifyDisk(s: Scope, wal: WalRecord) {
  return (await verifiedCapacity(s, wal)).size;
}
export async function modification(s: Scope, id: string) {
  const result = await compute(s)
    .send(new DescribeVolumesModificationsCommand({ VolumeIds: [id] }), bounded())
    .catch((error: unknown) => {
      // Only the modification record is absent. Disk identity is verified
      // separately. After issue this is still an inconclusive observation.
      if (error instanceof Error && error.name === 'InvalidVolumeModification.NotFound')
        return undefined;
      throw error;
    });
  if (!result) return undefined;
  const v = result.VolumesModifications?.[0];
  requireEvidence(
    !result.NextToken &&
      (result.VolumesModifications?.length ?? 0) <= 1 &&
      (!v || v.VolumeId === id),
    'MODIFICATION_UNKNOWN',
  );
  return v;
}
async function verifyHost(w: Run, wal: WalRecord, label: string) {
  const observed = await inspect(w, wal.owner, 'ingress', label);
  const live = observed.mount;
  requireEvidence(
    live &&
      live.mountId === wal.mount?.mountId &&
      live.bootId === wal.mount.bootId &&
      observed.bootId === live.bootId &&
      live.majorMinor === wal.mount.majorMinor &&
      live.device === wal.mount.device &&
      live.serial === wal.mount.serial &&
      live.uid === 981 &&
      live.gid === 981 &&
      live.mode === 0o700 &&
      live.writable &&
      live.filesystemUuid === wal.uuid &&
      live.volumeId === wal.volumeId &&
      observed.collector.state === 'RUNNING' &&
      observed.collector.startId === wal.startId &&
      observed.collector.runningRevision === wal.revision,
    'MOUNT_CHANGED',
  );
  return observed.sampledAt;
}
function sameChange(growth: GrowthIntent | undefined, plan: GrowthIntent) {
  requireEvidence(
    growth &&
      growth.operationId === plan.operationId &&
      growth.target === plan.target &&
      growth.size === plan.size &&
      growth.mappingGeneration === plan.mappingGeneration,
    'GROWTH_FENCED',
  );
  return growth;
}

async function approvedBudget(w: Run, maxWalGiB: number) {
  const { buffer, policy } = await inventoryOf(w.db, w.s);
  requireEvidence(
    buffer.durability === 'ebs' &&
      policy.costCeilingRef &&
      buffer.maxWalGiB === Number(env('MAX_WAL_GIB')),
    'MISSING_CEILING',
  );
  return {
    ceiling: Math.min(maxWalGiB, buffer.maxWalGiB),
    reserve: (buffer.reserveGiB ?? 8) * GiB,
  };
}

async function assessGrowth(w: Run, wal: WalRecord) {
  const { size, maxWalGiB } = await w.read('verify-attachment', () => verifiedCapacity(w.s, wal));
  const pressure = await w.read('remeasure-pressure', (now) => diskPressure(w.s, wal, now));
  if (!pressure.trigger) return null;
  const settings = await w.read('approved-budget', () => approvedBudget(w, maxWalGiB));
  const latest = pressure.latest;
  requireEvidence(
    latest.total <= size * GiB && latest.total >= size * GiB * 0.95,
    'METRIC_SIZE_MISMATCH',
  );
  const approved = growthTarget({
    ...settings,
    size,
    used: latest.total - latest.free,
    bytesPerSecond: pressure.bytesPerSecond,
  });
  return { approved, size, latest, pressure };
}
async function reportCapped(w: Run) {
  await w.write('report-capped', () => emit(w.s, { WalGrowthCapped: 1 }));
  return 'deferred' as const;
}
async function planGrowth(w: Run, input: Grow, wal: WalRecord, sampledAt: number) {
  const assessment = await assessGrowth(w, wal).catch(async (error: unknown) => {
    if (!(error instanceof Blocked) || !['WAL_CAP', 'MISSING_CEILING'].includes(error.code))
      throw error;
    // No action reservation exists during planning. Match the original
    // source and lease before releasing this operation's own queue entry.
    await w.change('withdraw-unplanned-growth', async (now) => {
      const [action, current, lock] = await Promise.all([
        w.db.get(actionKey(w.ref, w.id('resize-' + wal.volumeId))),
        activeWal(w.db, w.s, input),
        held(w.db, w.lease('WAL#' + wal.volumeId), now, 60),
      ]);
      requireEvidence(
        !action.value &&
          !lock.value.outstanding?.length &&
          w.leases.length === 1 &&
          canonical(current.value.growth) === canonical(wal.growth) &&
          diskBinding(current.value).identity === diskBinding(wal).identity,
        'GROWTH_FENCED',
      );
      return [check(action), check(current), ...(await dequeue(w, current.value))];
    });
    await w.unlockAll();
    if (error.code === 'WAL_CAP') return reportCapped(w);
    throw error;
  });
  if (!assessment || assessment === 'deferred') return assessment;
  const { approved, size, latest, pressure } = assessment;
  const { target } = approved;
  const quota = await w.read('read-gp3-quotas', () => limits(w.s));
  const totalGiB = await w.read('read-gp3-usage', () => storageUsage(w.s));
  const modifyingGiB = await w.read('read-gp3-changes', () => changesInProgress(w.s));
  const { history, checkedAtMs } = await w.read('modification-budget', async (now) => {
    const m = await modification(w.s, wal.volumeId);
    requireEvidence(
      !m || (m.ModificationState === 'completed' && m.StartTime && m.TargetSize === size),
      'MODIFICATION_OUTSTANDING',
    );
    const observed = m?.StartTime ? Math.floor(m.StartTime.getTime() / 1000) : 0;
    const previous = wal.modificationTimes ?? [];
    // Refuse an unexplained modification in a window for which our own issuance ledger is incomplete.
    requireEvidence(
      !observed || observed <= now - 86400 || previous.includes(observed),
      'UNTRACKED_MODIFICATION',
    );
    const history = previous.filter((time) => time > now - 86400);
    checkBudget({ now, size, target, history, ...quota, totalGiB, modifyingGiB });
    return { history, checkedAtMs: m?.StartTime?.getTime() ?? null };
  });
  await w.write('report-growth-limits', () =>
    emit(w.s, {
      WalForecastClipped: approved.clipped ? 1 : 0,
      WalGrowthCapped: approved.capped ? 1 : 0,
      WalForecastMissing: pressure.trend === 'unknown' ? 1 : 0,
    }),
  );
  const plan: GrowthIntent = {
    operationId: w.ref.operationId,
    size,
    target,
    startedAt: w.at,
    mappingGeneration: input.mappingGeneration,
    phase: 'REQUESTED',
    originalBytes: latest.total,
  };
  const request = {
    id: 'resize-' + wal.volumeId,
    verb: 'ModifyVolume' as const,
    parameters: { ...plan, volumeId: wal.volumeId },
  };
  const usable = await w
    .effect<{ start: number }>({
      ...request,
      interval: 30,
      seconds: Math.max(1, w.deadline - w.at - 90),
      guard: async (now) => {
        const current = await activeWal(w.db, w.s, input);
        requireEvidence(canonical(current.value.growth) === canonical(wal.growth), 'GROWTH_FENCED');
        const live = await verifiedCapacity(w.s, wal);
        const budget = await approvedBudget(w, live.maxWalGiB);
        requireEvidence(target <= budget.ceiling, 'WAL_CAP');
        requireEvidence(
          now - sampledAt <= 120 &&
            now - latest.time <= 180 &&
            diskBinding(current.value).identity === diskBinding(wal).identity &&
            live.size === size,
          'PRESSURE_STALE',
        );
        const prior = await modification(w.s, wal.volumeId);
        requireEvidence(
          prior
            ? prior.ModificationState === 'completed' &&
                prior.TargetSize === size &&
                prior.StartTime?.getTime() === checkedAtMs
            : checkedAtMs === null,
          'MODIFICATION_OUTSTANDING',
        );
        // Persist the target with ISSUING, never on the earlier reservation.
        return [put(current, { ...current.value, growth: plan })];
      },
      issue: async () => {
        const result = await compute(w.s).send(
          new ModifyVolumeCommand({ VolumeId: wal.volumeId, Size: target }),
          bounded(),
        );
        return result.VolumeModification?.StartTime?.toISOString();
      },
      observe: async () => {
        const m = await modification(w.s, wal.volumeId);
        if (
          changeState(m, wal.volumeId, size, target, plan.startedAt) === 'waiting' ||
          !m?.StartTime
        )
          return { state: 'waiting' };
        if ((await verifyDisk(w.s, wal)) !== target) return { state: 'waiting' };
        return { state: 'verified', result: { start: Math.floor(m.StartTime.getTime() / 1000) } };
      },
      commit: async ({ start }) => {
        const current = await activeWal(w.db, w.s, input);
        sameChange(current.value.growth, plan);
        return [
          put(current, {
            ...current.value,
            modificationTimes: [...history, start],
            growth: { ...plan, phase: 'USABLE', changedAt: start },
          }),
        ];
      },
    })
    .catch(async (error: unknown) => {
      if (!(error instanceof Blocked)) throw error;
      const cancelled = await w.read('withdraw-unissued-resize', (now) =>
        cancelPrepared(
          w.db,
          w.ref,
          {
            actionId: w.id(request.id),
            verb: request.verb,
            parameters: request.parameters,
            leases: [...w.leases],
          },
          now,
          error.code,
          async () => {
            const current = await activeWal(w.db, w.s, input);
            requireEvidence(
              canonical(current.value.growth) === canonical(wal.growth),
              'GROWTH_FENCED',
            );
            return [{ before: current }, ...(await dequeue(w, current.value))];
          },
        ),
      );
      if (cancelled) {
        await w.unlockAll();
        if (error.code === 'WAL_CAP') {
          await reportCapped(w);
          return null;
        }
        if (error.code === 'PRESSURE_STALE' || error.code === 'MODIFICATION_OUTSTANDING')
          return null;
      }
      throw error;
    });
  if (!usable) return 'deferred' as const;
  return { ...plan, phase: 'USABLE' as const, changedAt: usable.start };
}

async function interruptedChange(w: Run, wal: WalRecord, plan: GrowthIntent) {
  // The first read after a lost response may still show the old volume.
  // Reserve time for the host step and never renew the original deadline.
  const limit = Math.min(w.deadline, plan.startedAt + 12 * 3600) - 90;
  const interval = 30;
  const polls = Math.ceil((limit - w.at) / interval);
  for (let i = 0; i < polls; i++) {
    const when = await w.read(
      'inspect-interrupted-change',
      async () => {
        const m = await modification(w.s, wal.volumeId);
        if (
          !m?.StartTime ||
          changeState(m, wal.volumeId, plan.size, plan.target, plan.startedAt) === 'waiting'
        )
          return null;
        const size = await verifyDisk(w.s, wal);
        requireEvidence(size === plan.size || size === plan.target, 'MODIFICATION_CONFLICT');
        return size === plan.target ? Math.floor(m.StartTime.getTime() / 1000) : null;
      },
      limit,
    );
    if (when !== null) return when;
    if (w.at + interval >= limit || i + 1 === polls) break;
    await w.wait(interval, limit);
  }
  throw new Blocked('MODIFICATION_UNRESOLVED');
}

async function extendFilesystem(w: Run, input: Grow, wal: WalRecord, plan: GrowthIntent) {
  const { target } = plan;
  w.lease('HOST#' + wal.owner);
  const volume = await w.lock('WAL#' + wal.volumeId, 'volume-extend');
  const check = await w.read('verify-post-modification', async () => {
    const current = (await activeWal(w.db, w.s, input)).value;
    const g = sameChange(current.growth, plan);
    requireEvidence(
      (g.phase === 'USABLE' || g.phase === 'EXTENDED') &&
        current.uuid &&
        (await verifyDisk(w.s, current)) === target &&
        diskBinding(current).identity === diskBinding(wal).identity,
      'RESIZE_UNVERIFIED',
    );
    return { uuid: current.uuid, phase: g.phase };
  });
  await verifyHost(w, wal, 'inspect-before-extend');
  if (check.phase === 'USABLE') {
    const result = await command(w, wal.owner, 'ingress', 'extend-xfs', {
      verb: 'grow-wal',
      expectedRevision: wal.revision,
      filesystemUuid: check.uuid,
      volumeId: wal.volumeId,
      volumeGeneration: volume.generation,
      targetGiB: target,
    });
    const geometryBytes = verifyGeometry(target, plan.originalBytes, result.geometry);
    await w.change('record-extension', async (now) => {
      const current = await activeWal(w.db, w.s, input);
      const g = sameChange(current.value.growth, plan);
      return [
        put(current, {
          ...current.value,
          growth: { ...g, phase: 'EXTENDED', geometryBytes, changedAt: now },
        }),
      ];
    });
  }
  await verifyHost(w, wal, 'inspect-grown-xfs');
  await w.unlockAll();
}

async function takeHost(w: Run, wal: WalRecord, tag: string) {
  try {
    await w.lock('HOST#' + wal.owner, tag);
    return true;
  } catch (error) {
    if (error instanceof Blocked && ['LEASE_BUSY', 'LOCK_CHANGED'].includes(error.code))
      return false;
    throw error;
  }
}
async function witness(w: Run, wal: WalRecord, key: string) {
  for (let i = 0; i < 120; i++) {
    const availability = await hostAvailability(w, wal);
    if (availability.at) return availability.at;
    if (availability.free && (await takeHost(w, wal, 'verify-host-' + i))) {
      await w.lock(key, 'verify-volume');
      const sampledAt = await verifyHost(w, wal, 'inspect-original');
      await w.unlockAll();
      return sampledAt;
    }
    await w.wait(15);
  }
  throw new Blocked('NO_MOUNT_WITNESS');
}
async function extendOrDelegate(w: Run, input: Grow, wal: WalRecord, plan: GrowthIntent) {
  for (let i = 0; i < 120; i++) {
    const progress = await w.read('extension-progress', async () =>
      sameChange((await activeWal(w.db, w.s, input)).value.growth, plan),
    );
    if (progress.phase === 'EXTENDED') return;
    requireEvidence(progress.phase === 'USABLE', 'GROWTH_FENCED');
    const a = await hostAvailability(w, wal);
    if (a.free && (await takeHost(w, wal, 'host-extend-' + i))) {
      await extendFilesystem(w, input, wal, plan);
      return;
    }
    // A drain with the host lease may delegate the exact extension on our behalf.
    await w.wait(15);
  }
  throw new Blocked('EXTENSION_DELAYED');
}
export async function expand(w: Run) {
  const input = w.input;
  if (input.kind === 'extend') {
    const source = { ...input, kind: 'grow' as const };
    const { wal, plan } = await w.read('confirm-delegation', async () => {
      const wal = (await activeWal(w.db, w.s, source)).value;
      const plan = await verifyDelegation(w, input, wal);
      return { wal, plan };
    });
    await extendFilesystem(w, source, wal, plan);
    return w.success('XFS_EXTENDED', wal.revision);
  }
  requireEvidence(input.kind === 'grow' && w.s.mode === 'ebs' && !w.row.parent, 'WRONG_MODE');
  const wal = await w.read(
    'verified-volume',
    async () => (await activeWal(w.db, w.s, input)).value,
  );
  const key = 'WAL#' + wal.volumeId;
  // Measurement and removal from the maintenance queue are one transaction.
  // A resumed EC2 optimization poll must not recreate that reservation.
  if (wal.growth?.phase !== 'EXTENDED' || !wal.growth.measuredAt) await enqueue(w, wal);
  let plan: GrowthIntent;
  if (wal.growth && wal.growth.phase !== 'COMPLETED') {
    // A controller successor may only finish the original exact target. It cannot grow again.
    plan = wal.growth;
    if (plan.phase === 'REQUESTED') {
      await w.lock(key, 'adopt-original');
      const retained = plan;
      const when = await interruptedChange(w, wal, retained);
      await w.change('adopt-positive-readback', async () => {
        const current = await activeWal(w.db, w.s, input);
        const growth = sameChange(current.value.growth, retained);
        return [
          put(current, {
            ...current.value,
            modificationTimes: [...new Set([...(current.value.modificationTimes ?? []), when])],
            growth: { ...growth, phase: 'USABLE', changedAt: when },
          }),
        ];
      });
      await w.unlockAll();
    }
  } else {
    const sampledAt = await witness(w, wal, key);
    await w.lock(key, 'poll-device');
    const target = await planGrowth(w, input, wal, sampledAt);
    if (target === 'deferred') return w.success('RESIZE_NOT_ISSUED', wal.revision, true);
    if (!target) {
      await w.change('pressure-relieved', () => dequeue(w, wal));
      return w.success('PRESSURE_CLEARED', wal.revision, true);
    }
    plan = target;
    await w.unlockAll();
  }
  await extendOrDelegate(w, input, wal, plan);
  const changed = await w.read('read-confirmed-growth', async () =>
    sameChange((await activeWal(w.db, w.s, input)).value.growth, plan),
  );
  requireEvidence(
    changed.phase === 'EXTENDED' && changed.changedAt && changed.geometryBytes,
    'NO_XFS_EVIDENCE',
  );
  // Hold no host or volume lease while waiting for CloudWatch or the
  // potentially hours-long optimization. The immutable growth intent blocks
  // further modifications. Transfer control back to shutdown after XFS proof.
  let measuredAt = changed.measuredAt ?? 0;
  for (let i = 0; i < 1440; i++) {
    const state = await w.read('final-capacity', async (now) => {
      const m = await modification(w.s, wal.volumeId);
      const status = changeState(m, wal.volumeId, plan.size, plan.target, plan.startedAt);
      if (status === 'waiting') return null;
      requireEvidence(
        m?.StartTime && Number.isFinite(m.StartTime.getTime()),
        'MODIFICATION_CONFLICT',
      );
      const changeAt = Math.floor(m.StartTime.getTime() / 1000);
      if (measuredAt) return { status, at: measuredAt, changeAt };
      const current = (await activeWal(w.db, w.s, input)).value;
      sameChange(current.growth, plan);
      requireEvidence(
        (await verifyDisk(w.s, current)) === plan.target &&
          diskBinding(current).identity === diskBinding(wal).identity,
        'MODIFICATION_CONFLICT',
      );
      const pressure = await diskPressure(w.s, current, now);
      const p = pressure.latest;
      if (p.time <= changed.changedAt!) return null;
      requireEvidence(
        p.free > 0 &&
          p.total > plan.originalBytes &&
          p.total >= changed.geometryBytes! * 0.95 &&
          p.total <= plan.target * GiB,
        'EXTENSION_METRICS',
      );
      return { status, at: p.time, changeAt };
    });
    if (state && (!measuredAt || state.status === 'completed')) {
      const complete = state.status === 'completed';
      await w.change(complete ? 'close-growth' : 'confirm-measurement', async (now) => {
        const current = await required<WalRecord & { preservationId?: string }>(
          w.db,
          deployment(w.s.id, key),
        );
        // Shutdown may have unmounted a measured filesystem while EC2 was still
        // optimizing. Bind completion to the original mapping even in that case.
        requireEvidence(
          current.value.mappingGeneration === plan.mappingGeneration &&
            current.value.volumeId === wal.volumeId &&
            current.value.owner === wal.owner,
          'GROWTH_MAPPING',
        );
        const g = sameChange(current.value.growth, plan);
        if (g.phase === 'COMPLETED') return [];
        // A retry after the first measurement committed must not write it
        // again or recreate its already released queue reservation.
        if (!complete && g.phase === 'EXTENDED' && g.measuredAt === state.at) return [];
        // After measurement the reservation is gone. A custodian may already
        // have read this exact growth record under the WAL lease, or sealed it
        // and released the lease. Never rewrite either preservation witness.
        const lock = g.measuredAt
          ? await w.db.get<Lock>(deployment(w.s.id, 'LOCK#' + key))
          : undefined;
        requireEvidence(
          (!measuredAt || measuredAt === g.measuredAt) &&
            g.phase === 'EXTENDED' &&
            (!g.measuredAt || g.measuredAt === state.at),
          'GROWTH_FENCED',
        );
        if (current.value.preservationId || lock?.value?.owner) {
          // A live drain may hold this lease during ordinary unmount. Never
          // supersede it or a preservation claim. Reconcile the result below.
          requireEvidence(
            complete &&
              measuredAt &&
              (current.value.preservationId ||
                (lock?.value?.expiresAt && lock.value.expiresAt > now)),
            'GROWTH_FENCED',
          );
          return [];
        }
        if (!g.measuredAt)
          requireEvidence(
            diskBinding(current.value).identity === diskBinding(wal).identity,
            'DISK_CHANGED',
          );
        return [
          ...(lock ? [check(lock)] : await dequeue(w, current.value)),
          put(current, {
            ...current.value,
            attachedAt: g.changedAt,
            growth: {
              ...g,
              measuredAt: state.at,
              ...(complete ? { phase: 'COMPLETED', completedAt: now } : {}),
            },
          }),
        ];
      });
      if (complete && measuredAt) {
        // Read the committed result in a durable step. A local flag set by the
        // transaction callback would be lost on checkpoint replay.
        const outcome = await w.read('verify-optimization-owner', async () => {
          const current = (
            await required<WalRecord & Partial<Source>>(w.db, deployment(w.s.id, key))
          ).value;
          const g = sameChange(current.growth, plan);
          requireEvidence(
            current.volumeId === wal.volumeId &&
              current.owner === wal.owner &&
              current.mappingGeneration === plan.mappingGeneration &&
              g.measuredAt === state.at,
            'GROWTH_MAPPING',
          );
          if (g.phase === 'COMPLETED') return 'completed';
          requireEvidence(g.phase === 'EXTENDED', 'GROWTH_FENCED');
          if (!current.preservationId) return 'deferred';
          requireEvidence(
            current.protectedBy &&
              (['PARKED', 'RETAINED'].includes(current.disposition) ||
                (current.disposition === 'CLEARED' &&
                  current.snapshotId &&
                  current.recoveryStatus === 'CLEARED' &&
                  current.lastRecovery === current.protectedBy)) &&
              current.preservedChangeAt === state.changeAt,
            'GROWTH_FENCED',
          );
          return 'preserved';
        });
        if (outcome === 'preserved')
          return w.success('PRESERVATION_OWNS_GROWTH', wal.revision, true);
        if (outcome === 'deferred') {
          await w.wait(30);
          continue;
        }
      }
      if (complete) return w.success('FILESYSTEM_VERIFIED', wal.revision);
      measuredAt = state.at;
    }
    await w.wait(30);
  }
  throw new Blocked('MODIFICATION_DEADLINE');
}
export const handler = durable('expandWalVolume', expand);
