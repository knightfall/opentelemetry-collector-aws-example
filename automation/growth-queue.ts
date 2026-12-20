import { isDeepStrictEqual } from 'node:util';
import type { HostInspection, StartPermit } from '../scripts/ubuntu/contract.js';
import {
  Blocked,
  deployment,
  operationKey,
  requireEvidence,
  workKey,
  type OperationRow,
  type WorkRow,
  type WorkflowInput,
} from './contracts.js';
import { diskBinding, type WalRecord } from './growth.js';
import { reference } from './dispatch.js';
import { proofFor, type Lock } from './leases.js';
import type { Run } from './runtime.js';
import { verifyOpen, walKey } from './shutdown.js';
import { check, put, required, remove } from './store.js';

export type Extension = Extract<WorkflowInput, { kind: 'extend' }>;
type Queue = {
  mappingGeneration: number;
  volumeId: string;
  instanceId: string;
  growthOperationId: string;
  startId: string;
  reservedAt: number;
  witness?: {
    operationId: string;
    workId: string;
    sampledAt: number;
    hostGeneration: number;
    binding: string;
  };
};
export const growthKey = (id: string, volume: string) => deployment(id, 'GROWING#' + volume);
function sameSource(q: Queue, wal: WalRecord) {
  requireEvidence(
    q.instanceId === wal.owner &&
      q.volumeId === wal.volumeId &&
      q.mappingGeneration === wal.mappingGeneration &&
      q.startId === wal.startId &&
      wal.disposition === 'OPEN' &&
      !wal.protectedBy &&
      wal.mount &&
      !wal.sourceVolumeId,
    'GROWTH_SOURCE_CHANGED',
  );
}
export async function enqueue(w: Run, wal: WalRecord) {
  await w.change('queue-growth', async (now) => {
    const [slot, disk, volume] = await Promise.all([
      w.db.get<Queue>(growthKey(w.s.id, wal.volumeId)),
      required<WalRecord>(w.db, walKey(w.s.id, wal.volumeId)),
      w.db.get<Lock>(deployment(w.s.id, 'LOCK#WAL#' + wal.volumeId)),
    ]);
    requireEvidence(wal.startId, 'NO_WAL_WRITER');
    const q = {
      volumeId: wal.volumeId,
      instanceId: wal.owner,
      mappingGeneration: wal.mappingGeneration,
      startId: wal.startId,
      growthOperationId: w.ref.operationId,
      reservedAt: now,
    };
    sameSource(q, disk.value);
    if (slot.value) {
      sameSource(slot.value, disk.value);
      requireEvidence(slot.value.growthOperationId === w.ref.operationId, 'GROWTH_ALREADY_QUEUED');
      return [];
    }
    const changes = [check(disk), check(volume), put(slot, q)];
    if (volume.value?.owner) {
      requireEvidence((volume.value.expiresAt ?? Infinity) <= now, 'VOLUME_IN_TRANSITION');
      changes.push(check(await proofFor(w.db, w.ref, 'WAL#' + wal.volumeId, volume.value, now)));
    }
    return changes;
  });
}
export async function dequeue(w: Run, wal: WalRecord) {
  const slot = await w.db.get<Queue>(growthKey(w.s.id, wal.volumeId));
  if (!slot.value) return [];
  sameSource(slot.value, wal);
  requireEvidence(slot.value.growthOperationId === w.ref.operationId, 'GROWTH_FENCED');
  return [remove(slot)];
}

// A lost host cannot measure XFS on the original disk. Only the source
// custodian can retire this reservation, atomically with snapshot protection.
export async function preservedGrowth(w: Run, wal: WalRecord, sealed: boolean) {
  const slot = await w.db.get<Queue>(growthKey(w.s.id, wal.volumeId));
  const q = slot.value;
  if (!q) return [check(slot)];
  // A measured extension and its dequeue commit together. A remaining
  // reservation contradicts that proof, even if its owner has since failed.
  requireEvidence(
    wal.growth &&
      wal.growth.measuredAt === undefined &&
      q.growthOperationId === wal.growth.operationId &&
      q.instanceId === wal.owner &&
      q.volumeId === wal.volumeId &&
      q.mappingGeneration === wal.mappingGeneration &&
      q.startId === wal.startId,
    'GROWTH_SOURCE_CHANGED',
  );
  const owner = await required<OperationRow>(
    w.db,
    operationKey({ deploymentId: w.s.id, operationId: q.growthOperationId }),
  );
  const o = owner.value;
  requireEvidence(
    o.operationId === q.growthOperationId &&
      o.deploymentId === w.s.id &&
      (o.phase === 'BLOCKED' || o.phase === 'FAILED') &&
      o.request.kind === 'grow' &&
      o.request.volumeId === wal.volumeId &&
      o.request.instanceId === wal.owner &&
      o.request.mappingGeneration === wal.mappingGeneration,
    'ACTIVE_GROWTH',
  );
  return [check(owner), sealed ? remove(slot) : check(slot)];
}
export async function yieldToGrowth(w: Run) {
  if (w.s.mode !== 'ebs') return;
  for (let i = 0; i < 60; i++) {
    const queued = await w.read('priority-work', async (now) => {
      const rows = await w.db.list<Queue>('DEPLOY#' + w.s.id, 'GROWING#', 512);
      const first = rows.map((r) => r.value).sort((a, b) => a.reservedAt - b.reservedAt)[0];
      if (!first) return null;
      const owner = await required<OperationRow>(
        w.db,
        operationKey({ deploymentId: w.s.id, operationId: first.growthOperationId }),
      );
      requireEvidence(
        first.reservedAt <= now && owner.value.phase === 'RUNNING' && owner.value.deadline > now,
        'GROWTH_NEEDS_ATTENTION',
      );
      return first.growthOperationId;
    });
    if (!queued) return;
    await w.wait(15);
  }
  throw new Blocked('GROWTH_UNRESOLVED');
}
export async function hostAvailability(w: Run, wal: WalRecord) {
  return w.read('check-host-owner', async (now) => {
    const [lock, slot] = await Promise.all([
      w.db.get<Lock>(deployment(w.s.id, 'LOCK#HOST#' + wal.owner)),
      required<Queue>(w.db, growthKey(w.s.id, wal.volumeId)),
    ]);
    const q = slot.value;
    sameSource(q, wal);
    requireEvidence(q.growthOperationId === w.ref.operationId, 'SUPERSEDED_GROWTH');
    const l = lock.value;
    // This is permission only to attempt a claim. reserve and acquire both
    // require the exact predecessor fence and a matching lock version.
    if (!l?.owner || (l.expiresAt ?? Infinity) <= now) return { free: true, at: 0 };
    const proof = q.witness;
    const usable =
      proof &&
      proof.operationId === l.owner &&
      proof.hostGeneration === l.generation &&
      proof.workId === l.workId &&
      (l.expiresAt ?? 0) > now + 60 &&
      proof.sampledAt >= now - 45 &&
      proof.sampledAt <= now + 3 &&
      proof.binding === diskBinding(wal).identity;
    return { free: false, at: usable ? proof.sampledAt : 0 };
  });
}

// While draining, offer a fresh mounted-volume witness to the independent pressure
// worker. That worker owns ModifyVolume. Only the short XFS operation inherits HOST.
export async function serveGrowth(w: Run, p: StartPermit, x: HostInspection, deadline: number) {
  if (!p.volumeId) return false;
  const volumeId = p.volumeId,
    id = p.instanceId,
    key = growthKey(w.s.id, volumeId);
  const host = w.lease('HOST#' + id);
  const action = await w.read(
    'check-growth-request',
    async (now) => {
      const q = await w.db.get<Queue>(key);
      if (!q.value) return null;
      const [disk, op] = await Promise.all([
        required<WalRecord>(w.db, walKey(w.s.id, volumeId)),
        required<OperationRow>(
          w.db,
          operationKey({ deploymentId: w.s.id, operationId: q.value.growthOperationId }),
        ),
      ]);
      const wal = disk.value;
      sameSource(q.value, wal);
      verifyOpen(p, wal, x);
      requireEvidence(
        op.value.phase === 'RUNNING' &&
          op.value.request.kind === 'grow' &&
          op.value.request.instanceId === id &&
          op.value.request.volumeId === volumeId &&
          op.value.request.mappingGeneration === q.value.mappingGeneration &&
          op.value.deadline > now,
        'BLOCKED_GROWTH',
      );
      const g = wal.growth;
      const target =
        g?.phase === 'USABLE' && g.operationId === q.value.growthOperationId ? g.target : null;
      return {
        growthOperationId: q.value.growthOperationId,
        growthDeadline: op.value.deadline,
        mappingGeneration: q.value.mappingGeneration,
        observed: q.value.witness?.sampledAt ?? 0,
        binding: diskBinding(wal).identity,
        target,
      };
    },
    deadline,
  );
  if (!action) return false;
  if (action.target) {
    const through = Math.min(deadline, action.growthDeadline);
    requireEvidence(through > w.at + 120, 'NO_EXTENSION_WINDOW');
    const args: Extension = {
      kind: 'extend',
      instanceId: id,
      volumeId,
      mappingGeneration: action.mappingGeneration,
      startId: p.startId,
      growthOperationId: action.growthOperationId,
      target: action.target,
      hostGeneration: host.generation,
      through,
    };
    const result = await w.child(
      w.id('delegate-xfs-' + action.growthOperationId),
      'expandWalVolume',
      args,
      through - w.at,
    );
    requireEvidence(
      result.phase === 'XFS_EXTENDED' && result.observedRevision === p.revision,
      'UNVERIFIED_EXTENSION',
    );
  } else if (x.sampledAt - action.observed >= 30) {
    await w.change(
      'share-disk-witness',
      async (now) => {
        const slot = await w.db.get<Queue>(key);
        if (!slot.value) return [];
        const row = await required<WalRecord>(w.db, walKey(w.s.id, volumeId));
        verifyOpen(p, row.value, x);
        sameSource(slot.value, row.value);
        requireEvidence(
          slot.value.growthOperationId === action.growthOperationId &&
            x.sampledAt >= now - 15 &&
            x.sampledAt <= now + 3,
          'STALE_HOST',
        );
        return [
          check(row),
          put(slot, {
            ...slot.value,
            witness: {
              operationId: w.ref.operationId,
              workId: w.ref.workId,
              binding: action.binding,
              sampledAt: x.sampledAt,
              hostGeneration: host.generation,
            },
          }),
        ];
      },
      deadline,
    );
  }
  return true;
}

export async function delegationProof(
  w: Pick<Run, 's' | 'db' | 'row' | 'leases' | 'deadline'>,
  input: Extension,
  wal: WalRecord,
) {
  const parent = w.row.parent;
  const host = w.leases.find((l) => l.resource === 'HOST#' + input.instanceId);
  requireEvidence(
    parent &&
      w.s.mode === 'ebs' &&
      w.row.workflow === 'expandWalVolume' &&
      w.row.workId !== 'root' &&
      w.row.deploymentId === w.s.id &&
      parent.deploymentId === w.s.id &&
      parent.operationId === w.row.operationId &&
      parent.attempt === w.row.attempt &&
      host &&
      w.leases.every(
        (l) =>
          l.deploymentId === w.s.id &&
          l.operationId === parent.operationId &&
          l.attempt === parent.attempt &&
          (l === host || l.resource === 'ROLLOUT'),
      ) &&
      host.generation === input.hostGeneration &&
      w.deadline === input.through,
    'NO_GROWTH_DELEGATION',
  );
  const [slot, prior, owner] = await Promise.all([
    required<Queue>(w.db, growthKey(w.s.id, input.volumeId)),
    required<WorkRow>(w.db, workKey(parent)),
    required<OperationRow>(
      w.db,
      operationKey({ deploymentId: w.s.id, operationId: input.growthOperationId }),
    ),
  ]);
  sameSource(slot.value, wal);
  const p = prior.value,
    g = wal.growth;
  requireEvidence(
    p.phase === 'RUNNING' &&
      isDeepStrictEqual(reference(p, p.workId, p.attempt), parent) &&
      p.deadline >= input.through &&
      p.workflow === 'drainCollector' &&
      p.input.kind === 'drain' &&
      p.input.role === 'ingress' &&
      p.input.instanceId === input.instanceId &&
      (p.input.hookAttempt
        ? p.input.hookAttempt === parent.operationId &&
          p.workId === 'root' &&
          !p.parent &&
          w.leases.length === 1 &&
          host.workId === parent.workId
        : p.parent &&
          p.input.targetRevision &&
          w.leases.length === 2 &&
          isDeepStrictEqual(p.parentLeases, w.leases) &&
          host.workId === p.parent.workId) &&
      owner.value.operationId === input.growthOperationId &&
      owner.value.deploymentId === w.s.id &&
      owner.value.phase === 'RUNNING' &&
      input.through <= owner.value.deadline &&
      owner.value.request.kind === 'grow' &&
      owner.value.request.volumeId === input.volumeId &&
      owner.value.request.instanceId === input.instanceId &&
      owner.value.request.mappingGeneration === input.mappingGeneration &&
      slot.value.growthOperationId === input.growthOperationId &&
      wal.owner === input.instanceId &&
      wal.volumeId === input.volumeId &&
      wal.mappingGeneration === input.mappingGeneration &&
      wal.startId === input.startId &&
      g?.operationId === input.growthOperationId &&
      g.mappingGeneration === input.mappingGeneration &&
      g.phase === 'USABLE' &&
      g.target === input.target,
    'UNAUTHORIZED_EXTENSION',
  );
  return { plan: g, slot, prior, owner };
}

export async function verifyDelegation(w: Run, input: Extension, wal: WalRecord) {
  return (await delegationProof(w, input, wal)).plan;
}
