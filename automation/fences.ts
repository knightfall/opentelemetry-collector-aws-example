import { isDeepStrictEqual } from 'node:util';
import { joiningWindow } from './broker-joining.js';
import type { Installed } from './configureInventory.js';
import type { Destination, Routes, Slot, StartPermit } from '../scripts/ubuntu/contract.js';
import { canonical, deployment, hash, operation, requireEvidence, type Role } from './contracts.js';
import { enrollKey, type Enrollment } from './enrollment.js';
import { pendingKey, routeKey, startKey, type Rollout } from './registry.js';
import type { Run } from './runtime.js';
import { check, put, required, type Change, type Store } from './store.js';

export async function gate(w: Run) {
  const [block, pending] = await Promise.all([
    w.db.get(deployment(w.s.id, 'BLOCK')),
    required<Rollout>(w.db, pendingKey(w.s.id)),
  ]);
  const p = pending.value;
  requireEvidence(
    !block.value &&
      p.operationId === w.ref.operationId &&
      p.generation === w.lease('ROLLOUT').generation &&
      (!p.validUntil || p.validUntil > w.at + 60) &&
      p.grantsState === 'OPEN',
    'ROLLOUT_FENCED',
  );
  return { block, pending, p };
}
export async function gated(w: Run, role?: Role) {
  const { block, pending, p } = await gate(w);
  if (role) requireEvidence(p.role === role && p.overrideEnabled, 'WRONG_FLEET');
  return [check(block), check(pending)];
}

// A start that reserved its slot before the fence is visible in the strongly consistent
// registry. All grants are closed while we inventory. Condition checks prevent stale reads
// of either the process or its slot from certifying a concurrent shutdown.
export async function stageFence(
  db: Store,
  id: string,
  policy: Routes,
  previous: number,
  closeUntil: number,
  validUntil: number,
) {
  const [before, slots] = await Promise.all([
    db.get<Routes>(routeKey(id)),
    db.list<Slot>('DEPLOY#' + id, 'SLOT#', 40),
  ]);
  requireEvidence(
    (before.value?.routeGeneration ?? 0) === previous &&
      policy.routeGeneration === previous + 1 &&
      policy.allowed.includes('main') &&
      (previous > 0 || !slots.length),
    'STALE_ROUTE_POLICY',
  );
  const changes: Change[] = [put(before, policy)];
  for (let i = 0; i < slots.length; i += 8) {
    const batch = await Promise.all(
      slots.slice(i, i + 8).map(async (slot) => {
        const { instanceId: host, startId, unit } = slot.value;
        const start = await required<StartPermit>(db, startKey(id, host, startId));
        const p = start.value;
        requireEvidence(
          slot.key.sk === 'SLOT#' + host + '#' + unit &&
            slot.value.state === 'RUNNING' &&
            p.state === 'RUNNING' &&
            p.instanceId === host &&
            p.startId === startId &&
            p.unit === unit &&
            p.processStart &&
            p.invocationId &&
            p.routeGeneration <= previous &&
            !p.recoveryGeneration,
          'UNRESOLVED_START',
        );
        const checks = [check(slot), check(start)];
        if (unit === 'forwarder') return checks;
        const row = await required<Enrollment>(db, enrollKey(id, host));
        const e = row.value;
        requireEvidence(
          e.phase === 'REGISTERED' &&
            e.bootId === p.bootId &&
            e.instanceId === p.instanceId &&
            e.starts?.collector === p.startId,
          'UNREGISTERED_PROCESS',
        );
        checks.push(check(row));
        if (e.role === 'msk-egress') {
          const continuity = await db.get(deployment(id, 'CONTINUITY#' + host + '#' + startId));
          const retiring = p.routes.filter((r) => !policy.allowed.includes(r));
          requireEvidence(!retiring.length || policy.phase === 'CLOSING', 'FORBIDDEN_CONSUMER');
          const routes = p.routes.filter((r) => policy.allowed.includes(r));
          requireEvidence(routes.includes('main'), 'NO_DELIVERY_ROUTE');
          checks.push(
            put(continuity, {
              from: p.routeGeneration,
              previous,
              to: policy.routeGeneration,
              bootId: p.bootId,
              routes,
              retiring,
              expiresAt: retiring.length ? Math.min(closeUntil, validUntil) : validUntil,
            }),
          );
        }
        return checks;
      }),
    );
    changes.push(...batch.flat());
  }
  requireEvidence(changes.length <= 92, 'FENCE_BUDGET');
  return changes;
}

export async function advance(
  w: Run,
  label: string,
  next: (p: Rollout) => Rollout,
  policy?: Routes,
  qualificationUntil?: number,
) {
  await w.change('transition-' + label, async (now) => {
    const { block, pending, p } = await gate(w);
    const receipt = await w.db.get<{ phase: string }>(operation(w.ref, 'PHASE#' + w.id(label)));
    if (receipt.value) {
      requireEvidence(receipt.value.phase === p.phase, 'PHASE_REPLACED');
      return [];
    }
    const value = next(p);
    requireEvidence(
      value.operationId === p.operationId &&
        value.generation === p.generation &&
        !p.granted?.length &&
        value.grantsState === 'OPEN' &&
        value.grantGeneration >= p.grantGeneration,
      'UNRELEASED_GRANT',
    );
    const guards: Change[] = [];
    if (policy && w.s.mode === 'msk') {
      delete value.joining;
      // Reversing CLOSING can restore a stopped reader without changing the
      // producer flags. Only the original rollback transition may open this wait.
      const reversingClose =
        !p.rollback &&
        value.rollback &&
        p.disabled.some(
          (r) =>
            policy.ingress.includes(r) && policy.allowed.includes(r) && !p.approved.includes(r),
        );
      if (reversingClose || policy.allowed.some((r) => !policy.ingress.includes(r))) {
        const installed = await required<Installed>(w.db, deployment(w.s.id, 'INVENTORY'));
        value.joining = joiningWindow(
          value,
          policy,
          now,
          Math.min(w.deadline, qualificationUntil ?? 0),
          installed.value,
        );
        guards.push(check(installed));
      }
    }
    const changes = [
      ...guards,
      check(block),
      put(pending, value),
      put(receipt, { at: now, phase: value.phase, digest: hash(canonical(value)) }),
    ];
    if (policy) {
      requireEvidence(qualificationUntil && qualificationUntil > now, 'QUALIFICATION_EXPIRED');
      changes.push(
        ...(await stageFence(
          w.db,
          w.s.id,
          policy,
          policy.routeGeneration - 1,
          w.deadline,
          qualificationUntil,
        )),
      );
    }
    return changes;
  });
}

export function withRole(
  p: Rollout,
  phase: string,
  role: Role,
  revision: string,
  template: { id: string; version: number },
  allowance: number,
  variant?: string,
) {
  requireEvidence(
    allowance > 0 && Number.isSafeInteger(allowance) && !p.granted?.length,
    'GRANT_BUDGET',
  );
  const next = {
    ...p,
    phase,
    role,
    targetRevision: revision,
    targetTemplate: template.id,
    targetVersion: template.version,
    allowance,
    overrideEnabled: true,
    granted: [],
    grantGeneration: p.grantGeneration + 1,
  };
  if (variant) next.variant = variant;
  else delete next.variant;
  return next;
}
export function sealed(p: Rollout, phase: string) {
  const next = {
    ...p,
    phase,
    overrideEnabled: false,
    granted: [],
    allowance: 0,
    grantGeneration: p.grantGeneration + 1,
  };
  delete next.role;
  delete next.targetTemplate;
  delete next.targetRevision;
  delete next.targetVersion;
  delete next.variant;
  return next;
}
export function sameRoutes(a: readonly Destination[], b: readonly Destination[]) {
  return isDeepStrictEqual([...a].sort(), [...b].sort()) && new Set(a).size === a.length;
}
