import { isDeepStrictEqual } from 'node:util';
import type { Routes, StartPermit, Unit } from '../scripts/ubuntu/contract.js';
import { deployment, requireEvidence, type Role } from './contracts.js';
import { enrollKey, type Enrollment } from './enrollment.js';
import {
  currentUnit,
  grantKey,
  pendingKey,
  routeKey,
  type Rollout,
  type GrantRecord,
} from './registry.js';
import type { Run } from './runtime.js';
import { check, put, required, type Store, type Change } from './store.js';
export type GrantBinding = {
  id: string;
  role: Role;
  templateId: string;
  templateVersion: number;
  bootId: string;
  revision: string;
  routeGeneration: number;
  approvalId: string;
  units: readonly Unit[];
  expiresAt: number;
  launchAttempt?: string;
};
export async function issueGrant(
  db: Store,
  id: string,
  op: string,
  generation: number,
  target: GrantBinding,
  now: number,
) {
  const name = target.id;
  const [pending, routes, block, grant] = await Promise.all([
    required<Rollout>(db, pendingKey(id)),
    required<Routes>(db, routeKey(id)),
    db.get(deployment(id, 'BLOCK')),
    db.get<GrantRecord>(grantKey(id, op, name, target.role)),
  ]);
  const p = pending.value;
  const occupied = p.granted ?? [];
  requireEvidence(
    !block.value &&
      p.operationId === op &&
      p.generation === generation &&
      p.grantsState === 'OPEN' &&
      p.role === target.role &&
      p.overrideEnabled &&
      (p.targetRevision ?? p.revision) === target.revision &&
      p.targetVersion === target.templateVersion &&
      p.targetTemplate === target.templateId &&
      target.routeGeneration === routes.value.routeGeneration &&
      target.expiresAt > now &&
      (!p.validUntil || p.validUntil >= target.expiresAt) &&
      target.expiresAt <= now + 600 &&
      target.bootId &&
      ['collector', 'forwarder,collector'].includes(target.units.join(',')),
    'GRANT_DENIED',
  );
  const desired: GrantRecord = {
    operationId: op,
    instanceId: name,
    role: target.role,
    phase: 'APPROVED',
    approvalId: target.approvalId,
    bootId: target.bootId,
    templateId: target.templateId,
    templateVersion: target.templateVersion,
    revision: target.revision,
    routeGeneration: target.routeGeneration,
    grantGeneration: p.grantGeneration,
    expiresAt: target.expiresAt,
    units: target.units,
    ...(target.launchAttempt ? { launchAttempt: target.launchAttempt } : {}),
  };
  if (grant.value?.approvalId === desired.approvalId) {
    const saved = { ...grant.value };
    delete saved.consumed;
    requireEvidence(isDeepStrictEqual(saved, desired) && occupied.includes(name), 'GRANT_CONFLICT');
    return [];
  }
  requireEvidence(
    !occupied.includes(name) &&
      occupied.length < (p.allowance ?? 0) &&
      (!grant.value ||
        (grant.value.phase === 'COMPLETE' && grant.value.grantGeneration < p.grantGeneration)),
    'GRANT_OCCUPIED',
  );
  const changes: Change[] = [
    check(block),
    check(routes),
    put(grant, desired),
    put(pending, { ...p, granted: [...occupied, name] }),
  ];
  if (target.launchAttempt) {
    const row = await required<Enrollment>(db, enrollKey(id, name));
    const e = row.value;
    requireEvidence(
      e.phase === 'PREPARED' &&
        e.operationId === target.launchAttempt &&
        e.instanceId === name &&
        e.role.endsWith('-' + target.role) &&
        e.bootId === target.bootId &&
        e.routeGeneration === target.routeGeneration &&
        e.templateId === target.templateId &&
        e.templateVersion === target.templateVersion &&
        isDeepStrictEqual(e.units, target.units) &&
        e.revision === target.revision &&
        e.expiresAt >= target.expiresAt,
      'GRANT_LAUNCH_MISMATCH',
    );
    changes.push(check(row, now));
  }
  return changes;
}
export async function approveHost(w: Run, binding: GrantBinding) {
  const owner = w.lease('ROLLOUT');
  await w.change('approve-single-host', (now) =>
    issueGrant(w.db, w.s.id, owner.operationId, owner.generation, binding, now),
  );
}
export async function registerHost(w: Run, p: StartPermit, role: Role) {
  await w.change('register-host', async () => {
    const row = await required<Enrollment>(w.db, enrollKey(w.s.id, p.instanceId));
    const e = row.value;
    const live = await currentUnit(w.db, w.s.id, p.instanceId, 'collector');
    const f = await currentUnit(w.db, w.s.id, p.instanceId, 'forwarder');
    requireEvidence(
      e.instanceId === p.instanceId &&
        e.bootId === p.bootId &&
        e.role.endsWith('-' + role) &&
        live?.startId === p.startId &&
        live.state === 'RUNNING' &&
        (e.phase === 'REGISTERED' || e.units.includes('forwarder') === !!f) &&
        (!f || (f.state === 'RUNNING' && f.bootId === p.bootId && f.revision === p.revision)),
      'HOST_NOT_LIVE',
    );
    const starts = { collector: p.startId, ...(f ? { forwarder: f.startId } : {}) };
    return [
      put(row, {
        ...e,
        phase: 'REGISTERED',
        units: f ? ['forwarder', 'collector'] : ['collector'],
        revision: p.revision,
        graphDigest: p.graphDigest,
        routeGeneration: p.routeGeneration,
        starts,
      }),
    ];
  });
}
export async function finishGrant(w: Run, id: string, role: Role, proof: string) {
  const lock = w.lease('ROLLOUT');
  await w.change('release-grant', async (now) => {
    const [pending, grant, block, registered] = await Promise.all([
      required<Rollout>(w.db, pendingKey(w.s.id)),
      required<GrantRecord>(w.db, grantKey(w.s.id, lock.operationId, id, role)),
      w.db.get(deployment(w.s.id, 'BLOCK')),
      required<Enrollment>(w.db, enrollKey(w.s.id, id)),
    ]);
    const p = pending.value,
      g = grant.value,
      e = registered.value;
    requireEvidence(
      !block.value &&
        p.operationId === lock.operationId &&
        p.generation === lock.generation &&
        p.grantsState === 'OPEN' &&
        p.grantGeneration === g.grantGeneration &&
        p.role === role &&
        g.instanceId === id &&
        e.phase === 'REGISTERED' &&
        e.bootId === g.bootId &&
        g.revision === e.revision &&
        g.units.every((u) => g.consumed?.[u] && g.consumed[u] === e.starts?.[u]) &&
        /^[a-f0-9]{64}$/.test(proof),
      'GRANT_INCOMPLETE',
    );
    if (g.phase === 'COMPLETE' && !p.granted?.includes(id)) return [];
    requireEvidence(p.granted?.includes(id) && g.phase === 'APPROVED', 'GRANT_NOT_ACTIVE');
    return [
      check(block),
      check(registered),
      put(pending, { ...p, granted: p.granted!.filter((h) => h !== id) }),
      put(grant, { ...g, phase: 'COMPLETE', verifiedAt: now, proof }),
    ];
  });
}
