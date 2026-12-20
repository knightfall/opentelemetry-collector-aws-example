import { isDeepStrictEqual } from 'node:util';
import type { HostLease } from '../scripts/ubuntu/contract.js';
import {
  deployment,
  operation,
  operationKey,
  requireEvidence,
  workKey,
  type LeaseRef,
  type OperationRow,
  type WorkRef,
  type WorkRow,
} from './contracts.js';
import { check, put, required, type Change, type Store } from './store.js';

export type Lock = Partial<HostLease> & { generation: number; outstanding?: string[] };
type ClaimPlan = WorkRef & {
  resource: string;
  claimId: string;
  previous: number;
  stamp: string | null;
  deadline: number;
};
export type FenceProof = {
  resource: string;
  prior: HostLease;
  observedAt: number;
  executionStopped: true;
  commandsSettled: true;
  effectsVerified: true;
  proofDigest: string;
};
const level = (key: string) =>
  key === 'ROLLOUT' ? 1 : key.startsWith('HOST#') ? 2 : key.startsWith('WAL#') ? 3 : 0;
const lockKey = (ref: WorkRef, resource: string) =>
  deployment(ref.deploymentId, 'LOCK#' + resource);
const receipt = (ref: LeaseRef, prefix: string) =>
  operation(ref, prefix + '#' + ref.workId + '#' + ref.attempt + '#' + ref.claimId);
const matches = (lock: Lock, lease: LeaseRef) =>
  lock.owner === lease.operationId &&
  lock.workId === lease.workId &&
  lock.attempt === lease.attempt &&
  lock.claimId === lease.claimId &&
  lock.generation === lease.generation;
const expiry = (now: number, deadline: number) => Math.min(now + 180, deadline);

export async function active(db: Store, ref: WorkRef, now: number) {
  const [op, work] = await Promise.all([
    required<OperationRow>(db, operationKey(ref), 'OPERATION_MISSING'),
    required<WorkRow>(db, workKey(ref), 'WORK_MISSING'),
  ]);
  requireEvidence(
    op.value.phase === 'RUNNING' &&
      work.value.phase === 'RUNNING' &&
      work.value.attempt === ref.attempt &&
      op.value.attempt === ref.attempt,
    'WORK_FENCED',
  );
  const deadline = Math.min(op.value.deadline, work.value.deadline);
  requireEvidence(deadline > now, 'DEADLINE_EXCEEDED');
  const guards: Change[] = [check(op), check(work)];
  if (work.value.parent) {
    const parent = await required<WorkRow>(db, workKey(work.value.parent));
    requireEvidence(
      parent.value.phase === 'RUNNING' && parent.value.deadline > now,
      'PARENT_FENCED',
    );
    guards.push(check(parent));
  }
  return { deadline, guards, work };
}

export async function held(db: Store, ref: LeaseRef, now: number, margin = 0) {
  const row = await required<Lock>(db, lockKey(ref, ref.resource), 'LEASE_MISSING');
  requireEvidence(
    matches(row.value, ref) && (row.value.expiresAt ?? 0) > now + margin,
    'LEASE_LOST',
  );
  return row;
}

export async function guardLeases(db: Store, refs: readonly LeaseRef[], now: number, margin = 60) {
  return Promise.all(
    refs.map(async (ref) => check(await held(db, ref, now, margin), now + margin)),
  );
}

/** A repeated (even delayed) acquisition is pinned to the exact observed predecessor. */
export async function reserve(
  db: Store,
  ref: WorkRef,
  resource: string,
  claimId: string,
  now: number,
  parents: LeaseRef[] = [],
): Promise<ClaimPlan> {
  requireEvidence(
    level(resource) > 0 &&
      parents.every(
        (p) =>
          p.operationId === ref.operationId &&
          p.deploymentId === ref.deploymentId &&
          (level(p.resource) < level(resource) || (level(resource) === 3 && p.resource < resource)),
      ),
    'LOCK_ORDER',
  );
  const key = operation(ref, 'PLAN#' + ref.workId + '#' + ref.attempt + '#' + claimId);
  const saved = await db.get<ClaimPlan>(key);
  if (saved.value) {
    requireEvidence(saved.value.resource === resource, 'CLAIM_CONFLICT');
    return saved.value;
  }
  const { deadline, guards } = await active(db, ref, now);
  const prior = await db.get<Lock>(lockKey(ref, resource));
  if (prior.value?.owner) {
    requireEvidence((prior.value.expiresAt ?? 0) <= now, 'LEASE_BUSY');
    const proof = await proofFor(db, ref, resource, prior.value, now);
    guards.push(check(proof));
  }
  const plan = {
    ...ref,
    resource,
    claimId,
    deadline,
    previous: prior.value?.generation ?? 0,
    stamp: prior.stamp,
    parents,
  };
  await db.write([
    ...guards,
    ...(await guardLeases(db, parents, now)),
    check(prior),
    put(saved, plan),
  ]);
  return plan;
}

export async function proofFor(
  db: Store,
  ref: WorkRef,
  resource: string,
  prior: Lock,
  now: number,
) {
  requireEvidence(prior.owner && prior.expiresAt && prior.expiresAt <= now, 'LEASE_BUSY');
  const proof = await required<FenceProof>(
    db,
    deployment(ref.deploymentId, 'FENCE#' + resource + '#' + prior.generation),
    'EXPIRED_OWNER_UNRESOLVED',
  );
  const p = proof.value;
  requireEvidence(
    p.resource === resource &&
      p.prior.owner === prior.owner &&
      p.prior.generation === prior.generation &&
      p.prior.claimId === prior.claimId &&
      p.prior.workId === prior.workId &&
      p.prior.attempt === prior.attempt &&
      p.prior.expiresAt === prior.expiresAt &&
      p.observedAt >= p.prior.expiresAt &&
      p.observedAt <= now &&
      p.executionStopped &&
      p.commandsSettled &&
      p.effectsVerified &&
      /^[0-9a-f]{64}$/.test(p.proofDigest),
    'UNPROVEN_FENCE',
  );
  return proof;
}

export async function acquire(db: Store, plan: ClaimPlan, now: number): Promise<LeaseRef> {
  const { deploymentId, operationId, workId, attempt, resource, claimId } = plan;
  const ref: LeaseRef = {
    schemaVersion: 1,
    deploymentId,
    operationId,
    workId,
    attempt,
    resource,
    claimId,
    generation: plan.previous + 1,
  };
  const { guards, deadline } = await active(db, ref, now);
  const saved = await required<ClaimPlan & { parents: LeaseRef[] }>(
    db,
    operation(ref, 'PLAN#' + workId + '#' + attempt + '#' + claimId),
  );
  requireEvidence(
    saved.value.stamp === plan.stamp &&
      saved.value.previous === plan.previous &&
      saved.value.resource === resource,
    'CLAIM_CONFLICT',
  );
  const existing = await db.get<LeaseRef>(receipt(ref, 'CLAIM'));
  if (existing.value) {
    requireEvidence(
      existing.value.resource === resource && existing.value.generation === ref.generation,
      'CLAIM_CONFLICT',
    );
    await held(db, ref, now);
    return ref;
  }
  const old = await db.get<Lock>(lockKey(ref, resource));
  requireEvidence(
    old.stamp === plan.stamp &&
      (old.value?.generation ?? 0) === plan.previous &&
      deadline > now + 60,
    'LOCK_CHANGED',
  );
  if (old.value?.owner) guards.push(check(await proofFor(db, ref, resource, old.value, now)));
  const lease: HostLease = {
    owner: operationId,
    workId,
    attempt,
    claimId,
    generation: ref.generation,
    expiresAt: expiry(now, deadline),
  };
  await db.write([
    ...guards,
    check(saved),
    ...(await guardLeases(db, saved.value.parents, now)),
    put(existing, { ...ref, previous: plan.previous, expiresAt: lease.expiresAt }),
    put(old, lease),
  ]);
  return ref;
}

export async function renew(db: Store, ref: LeaseRef, now: number) {
  const { guards, deadline } = await active(db, ref, now);
  const current = await held(db, ref, now);
  const until = expiry(now, deadline);
  if ((current.value.expiresAt ?? 0) >= until) return;
  const record = await db.get(receipt(ref, 'RENEW#' + until));
  requireEvidence(!record.value, 'RENEWAL_CONFLICT');
  await db.write([
    ...guards,
    { ...put(current, { ...current.value, expiresAt: until }), validAfter: now },
    put(record, { ...ref, before: current.value.expiresAt, until }),
  ]);
}

export async function release(
  db: Store,
  ref: LeaseRef,
  now: number,
  extra?: () => Promise<Change[]>,
  outer: readonly LeaseRef[] = [],
) {
  const { guards } = await active(db, ref, now);
  guards.push(...(await guardLeases(db, outer, now, 0)));
  const record = await db.get<LeaseRef & { releasedAt: number; completion?: true }>(
    receipt(ref, 'RELEASE'),
  );
  if (record.value) {
    const { releasedAt, completion, ...claim } = record.value;
    requireEvidence(
      isDeepStrictEqual(claim, ref) &&
        Number.isSafeInteger(releasedAt) &&
        releasedAt <= now &&
        completion === (extra ? true : undefined),
      'RELEASE_CONFLICT',
    );
    await db.write([...guards, check(record)]);
    return;
  }
  const old = await held(db, ref, now);
  requireEvidence(!old.value.outstanding?.length, 'OUTSTANDING_ACTION');
  await db.write([
    ...guards,
    { ...put(old, { generation: ref.generation }), validAfter: now },
    put(record, { ...ref, releasedAt: now, ...(extra ? { completion: true } : {}) }),
    ...((await extra?.()) ?? []),
  ]);
}
