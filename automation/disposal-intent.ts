import type { Scope } from './aws.js';
import {
  canonical,
  deployment,
  hash,
  operationKey,
  requireEvidence,
  type LeaseRef,
  type OperationRow,
  type Role,
} from './contracts.js';
import type { HookSelector } from './hooks.js';
import { guardLeases } from './leases.js';
import { required, type Store } from './store.js';

export type Disposal = {
  instanceId: string;
  role: Role;
  operationId: string;
  priorAttemptId: string;
  approvalId: string;
  issuedAt: number;
  expiresAt: number;
  desiredCapacity: number;
  groupArn: string;
  reviewDigest: string;
  capacityDigest: string;
  leases: LeaseRef[];
  phase: 'ISSUED' | 'AUTHORIZED' | 'DISPOSED';
  activityId?: string;
  authorizedAt?: number;
  disposedAt?: number;
  volumeId?: string;
  az: string;
};
export const disposalKey = (id: string, instance: string) => deployment(id, 'DISPOSAL#' + instance);
export const disposalDigest = (d: Disposal) =>
  hash(
    canonical([
      d.operationId,
      d.priorAttemptId,
      d.instanceId,
      d.role,
      d.issuedAt,
      d.expiresAt,
      d.desiredCapacity,
      d.groupArn,
      d.reviewDigest,
      d.capacityDigest,
      d.leases,
      d.activityId,
      d.authorizedAt,
      d.volumeId,
      d.az,
    ]),
  );

export async function disposalAuthority(
  s: Scope,
  db: Store,
  d: Disposal,
  selector: HookSelector,
  now: number,
) {
  const op = await required<OperationRow>(
    db,
    operationKey({ deploymentId: s.id, operationId: d.operationId }),
  );
  const input = op.value.request;
  requireEvidence(
    selector.deploymentId === s.id &&
      selector.transition === 'terminate' &&
      selector.role === d.role &&
      selector.instanceId === d.instanceId &&
      d.issuedAt <= now &&
      now < d.expiresAt &&
      d.operationId !== d.priorAttemptId &&
      d.leases.some((l) => l.resource === 'HOST#' + d.instanceId) &&
      (s.mode === 'msk'
        ? !d.volumeId
        : d.volumeId && d.leases.some((l) => l.resource === 'WAL#' + d.volumeId)) &&
      d.leases.every(
        (l) =>
          l.operationId === d.operationId &&
          l.deploymentId === s.id &&
          l.workId === 'root' &&
          l.attempt === op.value.attempt,
      ) &&
      op.value.phase === 'RUNNING' &&
      op.value.deadline > now &&
      op.value.operationId === d.operationId &&
      input.kind === 'drain' &&
      input.role === d.role &&
      input.instanceId === d.instanceId &&
      input.hookAttempt === d.operationId &&
      input.disposal?.approvalId === d.approvalId &&
      input.disposal.priorAttemptId === d.priorAttemptId,
    'DISPOSAL_FENCED',
  );
  return { op, guards: await guardLeases(db, d.leases, now, 15) };
}
