import { isDeepStrictEqual } from 'node:util';
import { type Pointer, projectWindow, verifyTransition } from '../lib/releases/promote.js';
import type { Routes } from '../scripts/ubuntu/contract.js';
import { admit, pointer, roles, type Release } from './admission.js';
import { inventoryOf, type Installed } from './configureInventory.js';
import {
  canonical,
  deployment,
  hash,
  operation,
  requireEvidence,
  type DeploymentRequest,
  type Role,
} from './contracts.js';
import { gate, sameRoutes, stageFence } from './fences.js';
import { atRest, capacityPlan, stableFleet, type FleetState } from './fleet-state.js';
import { requireMskBinding } from './msk-inventory.js';
import { readPointer } from './promotion.js';
import { requireQualified } from './qualification.js';
import { previousRefreshes, refreshes, refreshRequest } from './refresh-native.js';
import { pendingKey, routeKey, type Rollout } from './registry.js';
import type { Run } from './runtime.js';
import { check, put, required, remove } from './store.js';

export type RolloutTarget = {
  current: Release | null;
  base: Pointer | null;
  candidate: Release;
  policy: Routes | null;
  inventory: Installed;
  noop: boolean;
  validUntil: number;
  qualifiedUntil: number;
};
export type Deployment = {
  target: RolloutTarget;
  fleets: FleetState[];
  request: DeploymentRequest;
};
export function verifyRoutes(current: Release | null, policy: Routes | null) {
  requireEvidence(
    current
      ? policy?.phase === 'OPEN' &&
          policy.routeGeneration > 0 &&
          sameRoutes(policy.ingress, current.eligible) &&
          sameRoutes(policy.allowed, current.eligible)
      : policy === null,
    'PREVIOUS_FENCE_UNRESOLVED',
  );
}
export function approvedTemplate(release: Release, role: Role) {
  const t = release.templates?.[role];
  requireEvidence(
    t &&
      t.version > 0 &&
      Number.isSafeInteger(t.version) &&
      /^lt-(?:[0-9a-f]{8}|[0-9a-f]{17})$/.test(t.id),
    'NO_APPROVED_TEMPLATE',
  );
  return t;
}
export function checkFleet(f: FleetState, t: RolloutTarget) {
  const { current, candidate, inventory, noop } = t;
  const role = f.role,
    config = inventory.fleets[role];
  const next = approvedTemplate(candidate, role);
  const active = current ? approvedTemplate(current, role) : next;
  atRest(f);
  requireEvidence(
    config &&
      f.name === config.group &&
      f.max === config.max &&
      isDeepStrictEqual(f.template, active) &&
      f.members.every((m) => m.template === active.id && m.version === active.version) &&
      next.id === config.templateId &&
      next.version === config.version &&
      (current
        ? f.min === config.min &&
          f.desired >= config.min &&
          f.desired <= config.max &&
          (noop || inventory.phase === 'serving')
        : inventory.phase === 'empty' && f.min === 0 && f.desired === 0 && !f.members.length),
    'UNAPPROVED_INVENTORY',
  );
  if (noop) return;
  if (candidate.strategy === 'ssm') {
    requireEvidence(isDeepStrictEqual(next, active), 'TEMPLATE_CHANGE_ON_FAST_PATH');
    capacityPlan(f);
  }
  if (candidate.strategy === 'instance-refresh') {
    const prior = inventory.policies.find(
      (p) => p.role === inventory.mode + '-' + role,
    )?.previousTemplate;
    requireEvidence(
      prior?.id === active.id && prior.version === active.version && next.version > active.version,
      'NO_PREDECESSOR',
    );
    refreshRequest(f, next);
  }
}
export async function deploymentPlan(w: Run, request: DeploymentRequest): Promise<Deployment> {
  const target = await w.read('validate-admission', async (now): Promise<RolloutTarget> => {
    const [inventory, active, route, pending] = await Promise.all([
      inventoryOf(w.db, w.s),
      pointer(w.s, w.db),
      w.db.get<Routes>(routeKey(w.s.id)),
      w.db.get(pendingKey(w.s.id)),
    ]);
    requireEvidence(!pending.value, 'PENDING_ROLLOUT');
    const candidate = await admit(w.s, w.db, request, now, async () => active);
    const current = active?.release ?? null,
      base = active ? { manifest: active.release.candidate, version: active.version } : null;
    const policy = route.value ?? null;
    if (w.s.mode === 'msk') {
      requireMskBinding(inventory, candidate);
      if (current) requireMskBinding(inventory, current);
    }
    verifyRoutes(current, policy);
    const noop = !!current && isDeepStrictEqual(candidate.candidate, current.candidate);
    requireEvidence(
      noop ||
        (current
          ? candidate.rollbackRevision === current.candidate.revision
          : request.strategy === 'bootstrap'),
      'UNAPPROVED_ROLLBACK',
    );
    requireQualified(inventory.policies);
    const qualifiedUntil = Math.min(
      ...inventory.policies
        .filter((p) => p.role !== 'wal-replay')
        .map((p) => p.runtimeProof?.expiresAt ?? 0),
    );
    const validUntil = Math.min(qualifiedUntil, candidate.approvalExpiresAt, w.deadline);
    requireEvidence(validUntil > now + 600, 'QUALIFICATION_EXPIRED');
    return { inventory, candidate, current, policy, base, noop, validUntil, qualifiedUntil };
  });
  const fleets: FleetState[] = [];
  let duration = 0;
  for (const role of roles(w.s).reverse()) {
    const view = await stableFleet(w, role);
    checkFleet(view, target);
    await w.read('check-for-conflicts', async () => {
      previousRefreshes(await refreshes(w.s, view.name), view.name);
      return true;
    });
    if (!target.noop) {
      const count = view.desired || target.inventory.fleets[role]!.desired;
      const parking =
        w.s.mode === 'ebs' &&
        !!target.policy &&
        !sameRoutes(target.policy.allowed, target.candidate.eligible);
      const window = projectWindow(request.strategy, count, parking);
      duration += window.duration;
    }
    fleets.push(view);
  }
  requireEvidence(
    w.at + duration + 300 < target.validUntil && 1600 + Math.ceil(duration / 15) * 2 < 18000,
    'INSUFFICIENT_RELEASE_WINDOW',
  );
  return { target, fleets, request };
}

export function initialRollout(
  d: Deployment,
  generation: number,
  disabled: Rollout['disabled'],
): Rollout {
  const { request, target: t } = d;
  return {
    operationId: request.operationId,
    expectedRevision: request.expectedRevision,
    revision: request.revision,
    strategy: request.strategy,
    generation,
    grantGeneration: 1,
    grantsState: 'OPEN',
    granted: [],
    overrideEnabled: false,
    allowance: 0,
    disabled,
    approved: t.candidate.eligible,
    previousRoutes: t.current?.eligible ?? [],
    inventoryDigest: t.inventory.digest,
    phase: request.strategy === 'bootstrap' ? 'BOOTSTRAPPING' : 'PREPARING',
    validUntil: t.validUntil,
    ...(t.base ? { originalVersion: t.base.version } : {}),
  };
}
export async function openRollout(
  w: Run,
  d: Deployment,
  first: Routes,
  disabled: Rollout['disabled'],
) {
  const { target: t, request } = d;
  const p = initialRollout(d, w.lease('ROLLOUT').generation, disabled);
  const capture = {
    base: t.base,
    candidate: t.candidate.candidate,
    fleets: d.fleets,
    policy: t.policy,
    approvalExpiresAt: t.candidate.approvalExpiresAt,
    validUntil: t.validUntil,
    first,
    generation: p.generation,
    rollbackRevision: t.candidate.rollbackRevision ?? null,
  };
  await w.change('open-rollout', async (now) => {
    const [pending, block, prior, snapshot, inventory, history] = await Promise.all([
      w.db.get<Rollout>(pendingKey(w.s.id)),
      w.db.get(deployment(w.s.id, 'BLOCK')),
      w.db.get<Routes>(routeKey(w.s.id)),
      w.db.get(operation(w.ref, 'ORIGINAL')),
      required<Installed>(w.db, deployment(w.s.id, 'INVENTORY')),
      w.db.get(deployment(w.s.id, 'ACTIVATION')),
    ]);
    if (snapshot.value) {
      requireEvidence(
        !block.value &&
          isDeepStrictEqual(pending.value, p) &&
          isDeepStrictEqual(snapshot.value, capture),
        'ADMISSION_CHANGED',
      );
      return [];
    }
    requireEvidence(
      !pending.value &&
        !block.value &&
        inventory.value.digest === t.inventory.digest &&
        isDeepStrictEqual(prior.value ?? null, t.policy) &&
        now < t.validUntil &&
        (t.base || !history.value),
      'ADMISSION_CHANGED',
    );
    verifyTransition(t.base, await readPointer(w), request.expectedRevision);
    const changes = [
      check(block),
      check(inventory),
      check(history),
      put(pending, p),
      put(snapshot, capture),
    ];
    if (t.base) changes.push(check(prior));
    else changes.push(...(await stageFence(w.db, w.s.id, first, 0, w.deadline, t.qualifiedUntil)));
    return changes;
  });
}
export async function finishRollout(
  w: Run,
  policy: Routes,
  pointer: Pointer,
  digest: string,
  rollback = false,
) {
  await w.unlock(async (now) => {
    const [{ block, pending, p }, route, prior, snapshot, live] = await Promise.all([
      gate(w),
      required<Routes>(w.db, routeKey(w.s.id)),
      w.db.get(deployment(w.s.id, 'ACTIVATION')),
      w.db.get(operation(w.ref, 'COMPLETION')),
      readPointer(w),
    ]);
    requireEvidence(
      !snapshot.value &&
        !p.granted?.length &&
        !p.overrideEnabled &&
        p.phase === (rollback ? 'RESTORED' : 'PUBLISHED') &&
        !!p.rollback === rollback &&
        pointer.manifest.revision === p.revision &&
        isDeepStrictEqual(pointer, live) &&
        policy.phase === 'OPEN' &&
        isDeepStrictEqual(route.value, policy) &&
        sameRoutes(policy.ingress, p.approved) &&
        sameRoutes(policy.allowed, p.approved) &&
        /^[a-f0-9]{64}$/.test(digest),
      'INCOMPLETE_RELEASE',
    );
    const entry = {
      operationId: p.operationId,
      generation: p.generation,
      at: now,
      rollback,
      digest,
      policy: hash(canonical(policy)),
      pointer,
    };
    return [check(block), check(route), remove(pending), put(prior, entry), put(snapshot, entry)];
  });
}
