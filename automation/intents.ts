import { isDeepStrictEqual } from 'node:util';
import type { Intent } from '../scripts/ubuntu/contract.js';
import {
  deployment,
  canonical,
  hash,
  operation,
  requireEvidence,
  type LeaseRef,
  type WorkRef,
} from './contracts.js';
import { active, held } from './leases.js';
import { put, remove, type Change, type Store } from './store.js';

export type PreparedHost = Omit<Intent, 'phase' | 'workId' | 'attempt' | 'expiresAt'>;
export type Effect = {
  actionId: string;
  verb: string;
  parameters: object;
  leases: LeaseRef[];
  host?: PreparedHost;
};
type ConditionalChanges = Change[] | (() => Promise<Change[]> | undefined);
async function conditions(extra: ConditionalChanges) {
  // A checkpoint can be lost after a conditional write succeeded. Never replay
  // the old precondition against a resource that this very intent has changed.
  return typeof extra === 'function' ? ((await extra()) ?? []) : extra;
}
type Phase = 'PREPARED' | 'ISSUING' | 'OBSERVING' | 'VERIFIED' | 'FAILED' | 'BLOCKED';
export type Action = {
  operationId: string;
  workId: string;
  attempt: number;
  actionId: string;
  verb: string;
  parameters: object;
  phase: Phase;
  fingerprint: string;
  expiresAt: number;
  createdAt: number;
  serviceId?: string;
  result?: object;
  leases: LeaseRef[];
};
export const actionKey = (work: WorkRef, id: string) => operation(work, 'ACTION#' + id);
const fingerprint = (effect: Effect) => hash(canonical(effect));
function assertMatch(row: Action, work: WorkRef, effect: Effect) {
  requireEvidence(
    row.fingerprint === fingerprint(effect) &&
      row.operationId === work.operationId &&
      row.actionId === effect.actionId &&
      row.verb === effect.verb &&
      isDeepStrictEqual(row.parameters, effect.parameters) &&
      isDeepStrictEqual(row.leases, effect.leases) &&
      row.workId === work.workId &&
      row.attempt === work.attempt,
    'ACTION_CONFLICT',
  );
}

async function reserveLocks(
  db: Store,
  effect: Effect,
  now: number,
  change: 'reserve' | 'clear' | 'check' | 'retain',
): Promise<Change[]> {
  requireEvidence(effect.leases.length, 'UNFENCED_MUTATION');
  return Promise.all(
    effect.leases.map(async (ref) => {
      // Receipts and terminal observations cannot start an effect. They still
      // need the original live owner and its outstanding reservation.
      const margin = change === 'clear' || change === 'retain' ? 0 : 60;
      const row = await held(db, ref, now, margin);
      const ids = new Set(row.value.outstanding);
      if (change === 'reserve') ids.add(effect.actionId);
      else {
        requireEvidence(ids.has(effect.actionId), 'NO_RESERVATION');
        if (change === 'clear') ids.delete(effect.actionId);
      }
      const before = { before: row, validAfter: now + margin };
      return change === 'check' || change === 'retain'
        ? before
        : { ...before, after: { ...row.value, outstanding: [...ids] } };
    }),
  );
}

export async function begin(
  db: Store,
  work: WorkRef,
  effect: Effect,
  now: number,
  extra: ConditionalChanges = [],
): Promise<Action> {
  const row = await db.get<Action>(actionKey(work, effect.actionId));
  if (row.value) {
    assertMatch(row.value, work, effect);
    return row.value;
  }
  const { guards, deadline } = await active(db, work, now);
  requireEvidence(
    effect.leases.every(
      (l) => l.deploymentId === work.deploymentId && l.operationId === work.operationId,
    ),
    'LEASE_OWNER_MISMATCH',
  );
  requireEvidence(deadline > now + 60, 'DEADLINE_EXCEEDED');
  const action: Action = {
    operationId: work.operationId,
    workId: work.workId,
    attempt: work.attempt,
    verb: effect.verb,
    actionId: effect.actionId,
    parameters: effect.parameters,
    leases: effect.leases,
    phase: 'PREPARED',
    createdAt: now,
    expiresAt: Math.min(now + 120, deadline),
    fingerprint: fingerprint(effect),
  };
  await db.write([
    ...guards,
    ...(await reserveLocks(db, effect, now, 'reserve')),
    ...(await conditions(extra)),
    put(row, action),
  ]);
  return action;
}

async function advance(
  db: Store,
  work: WorkRef,
  effect: Effect,
  now: number,
  to: Phase,
  record: { serviceId?: string; result?: object },
  extra: ConditionalChanges = [],
) {
  const row = await db.get<Action>(actionKey(work, effect.actionId));
  const current = row.value;
  requireEvidence(current, 'MISSING_INTENT');
  assertMatch(current, work, effect);
  if (to === 'ISSUING' && current.phase !== 'PREPARED') return false;
  if (current.phase === to) {
    requireEvidence(
      !record.serviceId || current.serviceId === record.serviceId,
      'SERVICE_ID_CONFLICT',
    );
    requireEvidence(
      !record.result || canonical(current.result) === canonical(record.result),
      'VERDICT_CONFLICT',
    );
    return false;
  }
  const terminal = ['VERIFIED', 'FAILED', 'BLOCKED'].includes(to);
  requireEvidence(
    to === 'ISSUING'
      ? current.phase === 'PREPARED' && current.expiresAt > now
      : current.phase === 'ISSUING' || (current.phase === 'OBSERVING' && terminal),
    'INVALID_ACTION_PHASE',
  );
  const { guards } = await active(db, work, now);
  const locks = await reserveLocks(
    db,
    effect,
    now,
    to === 'ISSUING' ? 'check' : terminal && to !== 'BLOCKED' ? 'clear' : 'retain',
  );
  const changes = [
    ...guards,
    ...locks,
    ...(await conditions(extra)),
    put(row, { ...current, phase: to, ...record }),
  ];
  if (effect.host) {
    const host = effect.host;
    requireEvidence(
      host.actionId === effect.actionId &&
        host.operationId === work.operationId &&
        host.deploymentId === work.deploymentId &&
        effect.leases.some(
          (l) => l.resource === 'HOST#' + host.instanceId && l.generation === host.hostGeneration,
        ),
      'HOST_IDENTITY',
    );
    const key = deployment(
      work.deploymentId,
      'INTENT#' + host.instanceId + '#' + work.operationId + '#' + host.actionId,
    );
    const projection = await db.get<Intent>(key);
    const binding = {
      ...host,
      workId: effect.leases.find((l) => l.resource === 'HOST#' + host.instanceId)!.workId,
      attempt: work.attempt,
      expiresAt: current.expiresAt,
    };
    requireEvidence(
      to === 'ISSUING'
        ? !projection.value
        : isDeepStrictEqual(projection.value, { ...binding, phase: current.phase }),
      'INTENT_FENCED',
    );
    changes.push(terminal ? remove(projection) : put(projection, { ...binding, phase: to }));
  }
  await db.write(changes);
  return true;
}
// A preflight may fail after begin reserved the leases. A conditional
// PREPARED -> FAILED write excludes any concurrent transition to ISSUING.
// Neither a timeout nor a negative service lookup can substitute for this.
export async function cancelPrepared(
  db: Store,
  work: WorkRef,
  effect: Effect,
  now: number,
  code: string,
  extra: ConditionalChanges = [],
) {
  const row = await db.get<Action>(actionKey(work, effect.actionId));
  if (!row.value) return false;
  const current = row.value;
  assertMatch(current, work, effect);
  requireEvidence(
    !effect.host &&
      current.operationId === work.operationId &&
      current.actionId === effect.actionId &&
      current.verb === effect.verb,
    'ACTION_CONFLICT',
  );
  const result = { unissued: true, code };
  if (current.phase === 'FAILED') return canonical(current.result) === canonical(result);
  if (current.phase !== 'PREPARED' || current.serviceId || current.result) return false;
  const { guards } = await active(db, work, now);
  await db.write([
    ...guards,
    ...(await reserveLocks(db, effect, now, 'clear')),
    ...(await conditions(extra)),
    put(row, { ...current, phase: 'FAILED', result }),
  ]);
  return true;
}

export const issue = (
  db: Store,
  work: WorkRef,
  effect: Effect,
  now: number,
  extra: ConditionalChanges = [],
) => advance(db, work, effect, now, 'ISSUING', {}, extra);
export const observe = (db: Store, work: WorkRef, effect: Effect, now: number, serviceId: string) =>
  advance(db, work, effect, now, 'OBSERVING', { serviceId });
export const settle = (
  db: Store,
  work: WorkRef,
  effect: Effect,
  now: number,
  phase: 'VERIFIED' | 'BLOCKED' | 'FAILED',
  result: object,
  extra: ConditionalChanges = [],
) => advance(db, work, effect, now, phase, { result }, extra);
