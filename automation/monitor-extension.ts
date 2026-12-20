import { isDeepStrictEqual } from 'node:util';
import type { Slot, StartPermit } from '../scripts/ubuntu/contract.js';
import type { Scope } from './aws.js';
import {
  deployment,
  operation,
  operationKey,
  workKey,
  requireEvidence,
  type OperationRow,
  type WorkRow,
} from './contracts.js';
import { reference } from './dispatch.js';
import { activeWal } from './expandWalVolume.js';
import { delegationProof, type Extension } from './growth-queue.js';
import { hookKey, hookTiming, type Hook } from './hooks.js';
import { guardLeases, type Lock } from './leases.js';
import type { WalApi } from './monitor-wal.js';
import { validateWork, type WorkServices } from './monitor-work.js';
import { check, required, type Store } from './store.js';

type Window = { instanceId: string; startId: string; openedAt: number; deadline: number };

// The draining writer only delegates XFS on the already resized device.
// No permission to grow, detach, start a writer or reopen rollout grants follows.
export async function validateExtensionRetry(
  s: Scope,
  db: Store,
  api: WalApi,
  work: WorkRow,
  input: Extension,
  status: WorkServices['status'],
) {
  const leases = work.parentLeases ?? [],
    deadline = work.deadline;
  requireEvidence(
    work.phase === 'PREPARED' && !work.executionArn && deadline > api.now() + 120,
    'NO_EXTENSION_WINDOW',
  );
  const disk = await activeWal(db, s, { ...input, kind: 'grow' });
  const wal = disk.value;
  const {
    plan,
    slot: queue,
    prior,
    owner,
  } = await delegationProof({ s, db, row: work, leases, deadline }, input, wal);
  const parent = prior.value,
    growth = owner.value;
  const [op, child, source, window, slot, permit, volume] = await Promise.all([
    required<OperationRow>(db, operationKey(work)),
    required<WorkRow>(db, workKey(work)),
    required<WorkRow>(db, workKey(reference(growth, 'root', growth.attempt))),
    required<Window>(db, operation(parent, 'DRAIN_WINDOW#' + parent.workId)),
    required<Slot>(db, deployment(s.id, 'SLOT#' + input.instanceId + '#collector')),
    required<StartPermit>(db, deployment(s.id, 'START#' + input.instanceId + '#' + input.startId)),
    db.get<Lock>(deployment(s.id, 'LOCK#WAL#' + input.volumeId)),
  ]);
  validateWork(s, op.value, child);
  validateWork(s, op.value, prior);
  validateWork(s, growth, source);
  const d = window.value,
    writer = slot.value,
    p = permit.value;
  requireEvidence(
    isDeepStrictEqual(child.value, work) &&
      op.value.phase === 'RUNNING' &&
      parent.input.kind === 'drain' &&
      parent.executionArn &&
      d.instanceId === input.instanceId &&
      d.startId === input.startId &&
      d.openedAt <= work.updatedAt &&
      d.deadline <= d.openedAt + 900 &&
      d.deadline <= parent.deadline &&
      deadline === Math.min(d.deadline, growth.deadline) &&
      source.value.workflow === 'expandWalVolume' &&
      source.value.phase === 'RUNNING' &&
      source.value.executionArn &&
      queue.value.reservedAt <= plan.startedAt &&
      plan.startedAt <= work.updatedAt &&
      plan.target > plan.size &&
      plan.target <= api.ceiling &&
      !volume.value?.owner &&
      !volume.value?.outstanding?.length &&
      !wal.unmountedAt &&
      writer.instanceId === wal.owner &&
      writer.unit === 'collector' &&
      writer.startId === wal.startId &&
      writer.state === 'RUNNING' &&
      p.instanceId === wal.owner &&
      p.unit === 'collector' &&
      p.startId === wal.startId &&
      p.state === 'RUNNING' &&
      p.volumeId === wal.volumeId &&
      p.filesystemUuid === wal.uuid &&
      p.bootId === wal.mount?.bootId &&
      p.revision === wal.revision &&
      p.queueGeneration === wal.queueGeneration &&
      !p.recoveryGeneration,
    'UNAUTHORIZED_EXTENSION',
  );
  const guards = [op, child, source, window, slot, permit, volume, disk, queue, prior, owner].map(
    (row) => check(row),
  );
  const hook = parent.input.hookAttempt
    ? await required<Hook>(
        db,
        hookKey({
          deploymentId: s.id,
          role: 'ingress',
          instanceId: wal.owner,
          transition: 'terminate',
        }),
      )
    : undefined;
  if (hook) guards.push(check(hook));
  const { size, maxWalGiB } = await api.capacity(wal);
  requireEvidence(size === plan.target && plan.target <= maxWalGiB, 'RESIZE_UNVERIFIED');
  await api.monitorChange(wal);
  const [draining, growing] = await Promise.all([
    status(parent.executionArn, parent),
    status(source.value.executionArn, source.value),
  ]);
  requireEvidence(draining === 'RUNNING' && growing === 'RUNNING', 'UNAUTHORIZED_EXTENSION');
  const now = api.now();
  if (hook) {
    const h = hook.value;
    requireEvidence(
      h.deploymentId === s.id &&
        h.attemptId === parent.operationId &&
        h.role === 'ingress' &&
        h.transition === 'terminate' &&
        h.instanceId === wal.owner &&
        h.phase === 'WAITING' &&
        h.deadline >= deadline &&
        ['CURRENT', 'DUE'].includes(hookTiming(h, now)),
      'HOOK_EXPIRED',
    );
  }
  requireEvidence(deadline > now + 120, 'NO_EXTENSION_WINDOW');
  // Compare every version after the service reads. Invoke and worker entry
  // independently recheck the live parent and inherited lease generations.
  await db.write([...guards, ...(await guardLeases(db, leases, now))]);
}
