import type { Destination, Routes } from '../scripts/ubuntu/contract.js';
import type { Installed } from './configureInventory.js';
import { deployment, operation, requireEvidence, type DeploymentRequest } from './contracts.js';
import type { GroupRow } from './dispositions.js';
import { active, type Lock } from './leases.js';
import { grantKey, type GrantRecord, type Rollout } from './registry.js';
import { check, required, type Store } from './store.js';

// A first native launch has 600 seconds. The first in-place host can also
// enter Standby (600), confirm isolation (240) and drain its former revision.
function budget(strategy: Rollout['strategy'], drain: number) {
  requireEvidence(strategy === 'instance-refresh' || strategy === 'ssm', 'JOIN_STRATEGY');
  if (strategy === 'instance-refresh') return 600;
  requireEvidence(Number.isSafeInteger(drain) && drain > 0 && drain <= 900, 'JOIN_BUDGET');
  return 600 + 240 + drain + 600;
}

// Written in the same transaction as the policy. Grant renewals, sweeps and
// replay of the phase receipt cannot extend the original deadline.
export function joiningWindow(
  p: Rollout,
  routes: Routes,
  now: number,
  deadline: number,
  installed: Installed,
) {
  requireEvidence(
    installed.digest === p.inventoryDigest &&
      installed.phase === 'serving' &&
      p.validUntil &&
      p.validUntil > now &&
      deadline > now,
    'JOIN_SCOPE',
  );
  return {
    routeGeneration: routes.routeGeneration,
    openedAt: now,
    expiresAt: Math.min(
      deadline,
      p.validUntil,
      now + budget(p.strategy, installed.policy.drainTimeoutSeconds),
    ),
  };
}

function same(a: readonly Destination[] | undefined, b: readonly Destination[]) {
  return (
    a && a.length === b.length && new Set(a).size === a.length && a.every((r) => b.includes(r))
  );
}

// A return before the ingress cutover restores a previously running reader.
// The epoch zero used for a never-started group cannot prove its withdrawal.
export function priorSeal(r: GroupRow) {
  return (
    r.hadOwner === true &&
    Number.isSafeInteger(r.lastSealedEpoch) &&
    (r.lastSealedEpoch ?? 0) > 0 &&
    r.memberId === undefined &&
    r.ownerInstanceId === undefined &&
    r.ownerStartId === undefined &&
    r.ownerEpoch === undefined &&
    r.ownerVerifiedAt === undefined
  );
}

export function reversingClose(p: Rollout, routes: Routes, role: Destination) {
  return (
    p.rollback === true &&
    p.joining?.routeGeneration === routes.routeGeneration &&
    role !== 'main' &&
    routes.allowed.includes(role) &&
    routes.ingress.includes(role) &&
    p.previousRoutes &&
    !p.previousRoutes.includes(role) &&
    same(p.approved, routes.ingress)
  );
}

// A rollback may leave the original ingress flags intact. The immutable
// capture must prove it is undoing this exact removal, one generation later.
type Original = {
  policy: Routes;
  first: Routes;
  base: { manifest: { revision: string } };
  candidate: { revision: string };
  rollbackRevision: string;
  generation: number;
  validUntil: number;
};

export async function closingReceipt(
  db: Store,
  request: DeploymentRequest,
  p: Rollout,
  routes: Routes,
) {
  const receipt = await required<Original>(db, operation(request, 'ORIGINAL'), 'JOIN_ROLLBACK');
  const original = receipt.value;
  requireEvidence(
    request.operationId === p.operationId &&
      request.expectedRevision === p.revision &&
      original.generation === p.generation &&
      original.validUntil === p.validUntil &&
      original.rollbackRevision === p.revision &&
      original.base.manifest.revision === p.revision &&
      original.candidate.revision === request.revision &&
      original.policy.phase === 'OPEN' &&
      same(original.policy.allowed, routes.ingress) &&
      same(original.policy.ingress, routes.ingress) &&
      original.first.phase === 'CLOSING' &&
      original.policy.routeGeneration + 1 === original.first.routeGeneration &&
      original.first.routeGeneration + 1 === routes.routeGeneration &&
      same(original.first.ingress, routes.ingress) &&
      same(p.previousRoutes, original.first.allowed),
    'JOIN_ROLLBACK',
  );
  return check(receipt);
}

// Empty observations grant no write access, advancement, or delivery proof.
export async function joiningGuards(
  db: Store,
  installed: Installed,
  routes: Routes,
  role: Destination,
  sampledAt: number,
  now: number,
  lastClosure = 0,
) {
  const { id } = installed;
  const [pending, lock, block] = await Promise.all([
    required<Rollout>(db, deployment(id, 'PENDING')),
    required<Lock>(db, deployment(id, 'LOCK#ROLLOUT')),
    db.get(deployment(id, 'BLOCK')),
  ]);
  const p = pending.value,
    lease = lock.value,
    window = p.joining;
  const unchangedIngress = routes.ingress.includes(role);
  const arming =
    !p.overrideEnabled &&
    !p.role &&
    (p.rollback ? p.phase === 'COMPENSATING' : p.phase === 'FENCED');
  const booting =
    p.overrideEnabled &&
    p.role === 'egress' &&
    p.targetRevision === p.revision &&
    p.phase === (p.strategy === 'ssm' ? 'UPDATING' : 'REFRESHING');
  requireEvidence(
    !block.value &&
      window &&
      window.routeGeneration === routes.routeGeneration &&
      Number.isSafeInteger(window.openedAt) &&
      lastClosure <= window.openedAt &&
      window.openedAt <= sampledAt &&
      Number.isSafeInteger(window.expiresAt) &&
      window.expiresAt > now &&
      window.expiresAt <=
        window.openedAt + budget(p.strategy, installed.policy.drainTimeoutSeconds) &&
      p.validUntil &&
      window.expiresAt <= p.validUntil &&
      p.grantsState === 'OPEN' &&
      (arming || booting) &&
      installed.phase === 'serving' &&
      installed.digest &&
      installed.digest === p.inventoryDigest &&
      lease.owner === p.operationId &&
      lease.generation === p.generation &&
      lease.workId === 'root' &&
      lease.attempt &&
      lease.claimId &&
      (lease.expiresAt ?? 0) > now &&
      role !== 'main' &&
      routes.phase !== 'CLOSED' &&
      routes.ingress.includes('main') &&
      routes.allowed.includes(role) &&
      (unchangedIngress
        ? reversingClose(p, routes, role)
        : same(p.previousRoutes, routes.ingress)) &&
      same(p.approved, routes.allowed) &&
      !p.disabled.includes(role),
    'JOIN_INACTIVE',
  );
  const state = await active(
    db,
    {
      schemaVersion: 1,
      deploymentId: id,
      operationId: p.operationId,
      workId: 'root',
      attempt: lease.attempt,
    },
    now,
  );
  const { work } = state;
  const input = work.value.input;
  requireEvidence(
    work.value.workflow === 'deployConfiguration' &&
      !work.value.parent &&
      input.kind === 'deploy' &&
      input.request.strategy === p.strategy &&
      input.request.operationId === p.operationId &&
      input.request.deploymentId === id &&
      input.request.expectedRevision === p.expectedRevision &&
      (p.rollback ? input.request.expectedRevision : input.request.revision) === p.revision &&
      window.expiresAt <= state.deadline,
    'JOIN_CONTROLLER',
  );
  const guards = [check(pending), check(lock, now), check(block), ...state.guards];
  if (unchangedIngress) guards.push(await closingReceipt(db, input.request, p, routes));
  requireEvidence(Array.isArray(p.granted) && p.granted.length <= 1, 'JOIN_GRANT');
  if (p.granted.length) {
    const host = p.granted[0]!;
    const grant = await required<GrantRecord>(db, grantKey(id, p.operationId, host, 'egress'));
    const g = grant.value;
    requireEvidence(
      booting &&
        g.phase === 'APPROVED' &&
        g.instanceId === host &&
        g.role === 'egress' &&
        g.operationId === p.operationId &&
        g.grantGeneration === p.grantGeneration &&
        g.routeGeneration === routes.routeGeneration &&
        g.revision === p.revision &&
        g.templateId === p.targetTemplate &&
        g.templateVersion === p.targetVersion &&
        g.expiresAt > now,
      'JOIN_GRANT',
    );
    guards.push(check(grant, now));
  }
  return guards;
}
