import { z } from 'zod';
import { strictJson } from '../lib/releases/manifest.js';
import type { Routes, Slot, StartPermit } from '../scripts/ubuntu/contract.js';
import {
  clock,
  env,
  ledger,
  scope,
  stepBudget,
  wake,
  type LambdaIdentity,
  type Scope,
} from './aws.js';
import { Blocked, deployment, hash, instanceId, requireEvidence, type Route } from './contracts.js';
import {
  decimalOffset,
  dispositionRequest,
  type DispositionRequest,
  type DispositionResponse,
} from './partition.js';
import { check, put, required, type Store, type Present, type Change } from './store.js';

export type Caller = { roleId: string; instanceId: string };
export type Assignment = Extract<DispositionRequest, { operation: 'assign' | 'revoke' }>;
type RecordRequest = Exclude<DispositionRequest, Assignment>;
export type DispositionContext = { s: Scope; db: Store; caller: Caller; clusterArn: string };
export type Position = Pick<
  Assignment,
  'deploymentId' | 'clusterArn' | 'topicId' | 'group' | 'partition'
>;
type Identity = Pick<Assignment, 'memberId' | 'bootId' | 'startId' | 'routeGeneration' | 'topic'>;
export type GroupRow = Position & {
  topic: string;
  established: boolean;
  expectedNextOffset: string;
  routeGeneration: number;
  frozen?: boolean;
  observedAt?: number;
  logStartOffset?: string;
  logEndOffset?: string;
  memberId?: string;
  createdBy?: string;
  establishedAt?: number;
  ownerInstanceId?: string;
  ownerStartId?: string;
  ownerEpoch?: number;
  hadOwner?: boolean;
  lastSealedEpoch?: number;
  closure?: {
    routeGeneration: number;
    epoch: number;
    offset: string;
    at: number;
    lagStamp: string | null;
  };
  joiningEpoch?: number;
  joiningOffset?: string;
  ownerVerifiedAt?: number;
};
export type BrokerProof = Position & {
  topic: string;
  memberId?: string;
  observedAt: number;
  logStartOffset: string;
  logEndOffset: string;
  committedNextOffset: string;
  state: string;
};
export type Ownership = {
  epoch: number;
  caller: Caller;
  event: Assignment;
  status: 'pending' | 'granted' | 'sealed' | 'revoking' | 'closing';
  next?: string;
  open?: string;
  held?: string;
  updatedAt: number;
};
export type RecordDisposition = {
  epoch: number;
  attemptId: string;
  state: 'inflight' | 'delivered' | 'excluded' | 'retryable' | 'permanent' | 'unknown';
  owner: string;
};
export type Callback = { fingerprint: string; response: DispositionResponse };
const api = z.object({
  httpMethod: z.literal('POST'),
  path: z.literal('/dispositions'),
  isBase64Encoded: z.literal(false),
  requestContext: z.object({ identity: z.object({ caller: z.string().min(1) }) }),
  body: z.string().max(8192),
});
export function authenticate(event: unknown, roleId: string) {
  const result = api.safeParse(event);
  requireEvidence(result.success, 'INVALID_REQUEST');
  const [role, instance, ...other] = result.data.requestContext.identity.caller.split(':');
  requireEvidence(
    role === roleId &&
      /^AROA[A-Z0-9]{12,28}$/.test(role) &&
      instance &&
      instanceId.safeParse(instance).success &&
      !other.length,
    'INVALID_CALLER',
  );
  const parsed = dispositionRequest.safeParse(strictJson(Buffer.from(result.data.body), 8192));
  requireEvidence(parsed.success, 'INVALID_OPERATION');
  return { caller: { roleId: role, instanceId: instance }, request: parsed.data };
}
function partitionId(p: Position) {
  return (
    'DISPOSITION#' +
    p.deploymentId +
    '#' +
    hash(JSON.stringify([p.clusterArn, p.topicId, p.group, p.partition]))
  );
}
export const ownerKey = (p: Position) => ({ pk: partitionId(p), sk: -1 });
export const groupKey = (p: Position) =>
  deployment(p.deploymentId, 'GROUP#' + p.group + '#' + p.partition);
export const eventKey = (p: Assignment) => ({
  pk: partitionId(p) + '#EVENT#' + hash(p.eventId),
  sk: -1,
});
const sequenceKey = (p: Assignment) => ({
  pk: partitionId(p) + '#SEQUENCE#' + hash(JSON.stringify([p.bootId, p.startId])),
  sk: -1,
});
export function identity(c: Caller, p: Identity) {
  return hash(
    JSON.stringify([
      c.roleId,
      c.instanceId,
      p.bootId,
      p.startId,
      p.topic,
      p.memberId,
      p.routeGeneration,
    ]),
  );
}
function callbackDigest(c: Caller, e: Assignment) {
  return hash(JSON.stringify([identity(c, e), e.eventId, e.sequence, e.operation]));
}
function validate(ctx: DispositionContext, p: DispositionRequest) {
  const [deploymentId, route, signal, ...rest] = p.group.split('.');
  requireEvidence(
    ctx.s.mode === 'msk' &&
      p.deploymentId === ctx.s.id &&
      p.clusterArn === ctx.clusterArn &&
      deploymentId === ctx.s.id &&
      !rest.length &&
      signal &&
      ['traces', 'metrics', 'logs'].includes(signal) &&
      route &&
      ['main', 'a', 'b'].includes(route) &&
      p.topic === ctx.s.id + '.' + signal,
    'NOT_AUTHORIZED',
  );
  return route as Route;
}
export async function binding(
  ctx: DispositionContext,
  e: Assignment,
  now = clock(),
  guards: Change[] = [],
) {
  const route = validate(ctx, e);
  const {
    db,
    s,
    caller: { instanceId: id },
  } = ctx;
  const [slot, permit, routes, group] = await Promise.all([
    required<Slot>(db, deployment(s.id, 'SLOT#' + id + '#collector')),
    required<StartPermit>(db, deployment(s.id, 'START#' + id + '#' + e.startId)),
    required<Routes>(db, deployment(s.id, 'ROUTES')),
    required<GroupRow>(db, groupKey(e)),
  ]);
  // A failed validation also needs the observed versions when closing
  // an existing grant. Do not apply an obsolete failure to a newer start.
  guards.push(check(slot), check(permit), check(routes), check(group));
  for (const state of [slot.value, permit.value])
    requireEvidence(
      state.state === 'RUNNING' &&
        state.unit === 'collector' &&
        state.instanceId === id &&
        state.startId === e.startId,
      'NOT_LIVE',
    );
  const p = permit.value;
  requireEvidence(
    p.bootId === e.bootId &&
      p.invocationId &&
      p.processStart &&
      p.routeGeneration === e.routeGeneration &&
      p.routes.includes(route) &&
      routes.value.phase !== 'CLOSED',
    'ROUTE_FENCED',
  );
  const allowed = routes.value.allowed.includes(route);
  requireEvidence(
    allowed ||
      (routes.value.phase === 'CLOSING' &&
        route !== 'main' &&
        e.routeGeneration < routes.value.routeGeneration),
    'ROUTE_FENCED',
  );
  let predecessor: number | undefined;
  if (routes.value.routeGeneration !== e.routeGeneration) {
    const continuity = await required<{
      bootId: string;
      from: number;
      previous: number;
      to: number;
      routes: Route[];
      retiring?: Route[];
      expiresAt: number;
    }>(db, deployment(s.id, 'CONTINUITY#' + id + '#' + e.startId), 'CONTINUITY_REQUIRED');
    const c = continuity.value;
    const continuityIndex = guards.length;
    guards.push(check(continuity));
    requireEvidence(
      c.bootId === e.bootId &&
        c.from === p.routeGeneration &&
        c.to === routes.value.routeGeneration &&
        c.from <= c.previous &&
        c.previous === c.to - 1 &&
        Array.isArray(c.routes) &&
        Number.isSafeInteger(c.expiresAt) &&
        c.expiresAt > now,
      'CONTINUITY_EXPIRED',
    );
    if (allowed) requireEvidence(c.routes.includes(route), 'CONTINUITY_EXPIRED');
    else {
      const pending = await required<{ disabled: Route[] }>(
        db,
        deployment(s.id, 'PENDING'),
        'ROUTE_FENCED',
      );
      guards.push(check(pending));
      requireEvidence(
        Array.isArray(c.retiring) &&
          c.retiring.includes(route) &&
          Array.isArray(pending.value.disabled) &&
          pending.value.disabled.includes(route),
        'ROUTE_FENCED',
      );
    }
    // A fleet sweep can run after the route fence but before this
    // partition's generation has advanced. Permit that one predecessor.
    predecessor = c.previous;
    // Successful grants also require that continuity has not expired.
    guards[continuityIndex] = check(continuity, now);
  }
  const g = group.value;
  requireEvidence(
    g.established &&
      !g.frozen &&
      g.topic === e.topic &&
      g.topicId === e.topicId &&
      g.clusterArn === e.clusterArn &&
      g.group === e.group &&
      g.partition === e.partition &&
      (g.routeGeneration === routes.value.routeGeneration ||
        (predecessor !== undefined && g.routeGeneration === predecessor)),
    'GROUP_FENCED',
  );
  return { guards, g };
}

// Callback handlers only close access. A separate controller grants the new epoch.
export async function submitEvent(
  ctx: DispositionContext,
  e: Assignment,
  now: number,
): Promise<DispositionResponse> {
  validate(ctx, e);
  const { db, caller } = ctx;
  const fingerprint = callbackDigest(caller, e);
  const [receipt, owner] = await Promise.all([
    db.get<Callback>(eventKey(e)),
    db.get<Ownership>(ownerKey(e)),
  ]);
  const old = owner.value;
  if (receipt.value) {
    requireEvidence(receipt.value.fingerprint === fingerprint, 'EVENT_CONFLICT');
    if (old?.event.eventId !== e.eventId)
      return { status: 'sealed', epoch: receipt.value.response.epoch };
    return receipt.value.response;
  }
  const prior = await db.get<{ sequence: number }>(sequenceKey(e));
  requireEvidence(e.sequence > (prior.value?.sequence ?? 0), 'STALE_CALLBACK');
  const changes = [];
  if (e.operation === 'assign') {
    requireEvidence(!old || (old.status === 'sealed' && !old.open && !old.held), 'OWNER_UNSEALED');
    changes.push(...(await binding(ctx, e, now)).guards);
  } else {
    requireEvidence(
      old &&
        (old.status === 'granted' || old.status === 'pending' || old.status === 'closing') &&
        identity(old.caller, old.event) === identity(caller, e),
      'REVOKE_FENCED',
    );
  }
  const epoch = old?.epoch ?? 0;
  const response: DispositionResponse = { status: 'pending', epoch };
  const next: Ownership = {
    ...old,
    epoch,
    caller,
    event: e,
    status: e.operation === 'assign' ? 'pending' : 'revoking',
    updatedAt: now,
  };
  await db.write([
    ...changes,
    put(owner, next),
    put(prior, { sequence: e.sequence }),
    put(receipt, { fingerprint, response }),
  ]);
  return response;
}
export async function pendingOwnership(db: Store, p: Position) {
  const owner = await db.get<Ownership>(ownerKey(p));
  return owner.value;
}
export async function reconcileOwnership(
  ctx: DispositionContext,
  e: Assignment,
  proof: BrokerProof | undefined,
  now: number,
  sampled?: Present<GroupRow>,
) {
  validate(ctx, e);
  const { db, caller } = ctx;
  const [owner, receipt] = await Promise.all([
    required<Ownership>(db, ownerKey(e)),
    required<Callback>(db, eventKey(e)),
  ]);
  const current = owner.value;
  requireEvidence(
    receipt.value.fingerprint === callbackDigest(caller, e) &&
      current.event.eventId === e.eventId &&
      identity(current.caller, current.event) === identity(caller, e),
    'EVENT_SUPERSEDED',
  );
  if (sampled) {
    // A concurrent controller can settle the receipt before it publishes its GROUP proof.
    // That result belongs to its own sample, even if the GROUP row still has our version.
    requireEvidence(
      current.status === (e.operation === 'assign' ? 'pending' : 'revoking'),
      'EVENT_SUPERSEDED',
    );
    const key = groupKey(e);
    requireEvidence(sampled.key.pk === key.pk && sampled.key.sk === key.sk, 'OBSERVATION_SCOPE');
  }
  if (current.status === 'sealed' || current.status === 'granted') return receipt.value.response;
  requireEvidence(!current.open && !current.held, 'OUTSTANDING_OFFSET');
  const changes = [];
  let next: Ownership;
  if (e.operation === 'revoke') {
    if (sampled) changes.push(check(sampled));
    requireEvidence(current.status === 'revoking', 'REVOKE_FENCED');
    next = { ...current, status: 'sealed', updatedAt: now };
  } else {
    const { guards, g } = await binding(ctx, e, now);
    // The callback must be bound to the exact group version read before the broker call.
    if (sampled)
      requireEvidence(
        guards.some(
          ({ before }) =>
            before.key.pk === sampled.key.pk &&
            before.key.sk === sampled.key.sk &&
            before.stamp === sampled.stamp,
        ),
        'OBSERVATION_SUPERSEDED',
      );
    requireEvidence(
      current.status === 'pending' &&
        proof &&
        partitionId(proof) === partitionId(e) &&
        proof.topic === e.topic &&
        proof.observedAt <= now &&
        proof.observedAt >= now - 15 &&
        proof.memberId === e.memberId &&
        proof.state === 'Stable' &&
        [
          proof.logStartOffset,
          g.expectedNextOffset,
          proof.committedNextOffset,
          proof.logEndOffset,
        ].every((x) => decimalOffset.safeParse(x).success) &&
        BigInt(proof.logStartOffset) <= BigInt(g.expectedNextOffset) &&
        BigInt(g.expectedNextOffset) <= BigInt(proof.committedNextOffset) &&
        BigInt(proof.committedNextOffset) <= BigInt(proof.logEndOffset) &&
        (!current.next || BigInt(proof.committedNextOffset) <= BigInt(current.next)),
      'BROKER_PROOF',
    );
    changes.push(...guards);
    next = {
      ...current,
      status: 'granted',
      epoch: current.epoch + 1,
      next: proof.committedNextOffset,
      updatedAt: now,
    };
  }
  const response: DispositionResponse = {
    status: e.operation === 'revoke' ? 'sealed' : 'granted',
    epoch: next.epoch,
  };
  await db.write([
    ...changes,
    put(owner, next),
    put(receipt, { fingerprint: receipt.value.fingerprint, response }),
  ]);
  return response;
}

// Never consult DEPLOY# on this path. A conflicting revoke invalidates the transaction.
export async function dispatchRecord(
  ctx: DispositionContext,
  e: RecordRequest,
): Promise<DispositionResponse> {
  const route = validate(ctx, e);
  const { caller, db } = ctx;
  const owner = await required<Ownership>(db, ownerKey(e), 'NO_GRANT');
  const current = owner.value;
  const actor = identity(caller, e);
  const offset = BigInt(e.offset),
    epoch = e.epoch;
  requireEvidence(
    current.status === 'granted' &&
      current.next &&
      current.epoch === epoch &&
      identity(current.caller, current.event) === actor &&
      !current.held,
    'OWNER_FENCED',
  );
  const row = await db.get<RecordDisposition>({ pk: partitionId(e), sk: offset });
  const prior = row.value;
  const same =
    prior && prior.epoch === epoch && prior.attemptId === e.attemptId && prior.owner === actor;
  const key = String(offset);
  const advance = () => ({ ...current, next: String(offset + 1n) });
  const exact = current.next === key;
  if (prior?.state === 'delivered' || prior?.state === 'excluded') {
    requireEvidence(
      (e.operation === 'claim' || (same && e.result === prior.state)) &&
        offset <= BigInt(current.next),
      'CONFLICTING_OUTCOME',
    );
    if (exact) await db.write([check(row), put(owner, advance())]);
    return { status: 'mark', epoch };
  }
  requireEvidence(exact, 'OFFSET_GAP');
  if (e.operation === 'claim') {
    if (same) return { status: prior.state === 'inflight' ? 'send' : 'retry', epoch };
    requireEvidence(!current.open && (!prior || prior.state === 'retryable'), 'OFFSET_BUSY');
    const attempt = await db.get({
      pk: partitionId(e) + '#ATTEMPT#' + hash(e.attemptId),
      sk: offset,
    });
    requireEvidence(!attempt.value, 'ATTEMPT_REUSED');
    const record: RecordDisposition = {
      attemptId: e.attemptId,
      epoch,
      state: 'inflight',
      owner: actor,
    };
    await db.write([
      put(owner, { ...current, open: key }),
      put(row, record),
      put(attempt, { epoch, owner: actor }),
    ]);
    return { status: 'send', epoch };
  }
  requireEvidence(same && (route !== 'main' || e.result !== 'excluded'), 'ATTEMPT_MISMATCH');
  if (prior.state === 'retryable' && e.result === 'retryable') return { status: 'retry', epoch };
  requireEvidence(prior.state === 'inflight' && current.open === key, 'ATTEMPT_CLOSED');
  const settled = { ...current };
  delete settled.open;
  let status: DispositionResponse['status'] = 'hold';
  if (e.result === 'delivered' || e.result === 'excluded') {
    settled.next = String(offset + 1n);
    status = 'mark';
  } else if (e.result === 'retryable') status = 'retry';
  else settled.held = key;
  await db.write([put(owner, settled), put(row, { ...prior, state: e.result })]);
  return { status, epoch };
}

export async function handler(event: unknown, context: LambdaIdentity) {
  try {
    const s = scope(context, 'dispositions');
    const { caller, request } = authenticate(event, env('EGRESS_ROLE_ID'));
    const ctx = { s, db: ledger(s, true), caller, clusterArn: env('CLUSTER_ARN') };
    let result: DispositionResponse;
    if (request.operation === 'assign' || request.operation === 'revoke') {
      try {
        result = await submitEvent(ctx, request, clock());
      } catch (error) {
        if (error instanceof Blocked && error.code !== 'CONFLICT') throw error;
        return { statusCode: 503, body: '{"error":"DISPOSITION_UNCONFIRMED"}' };
      }
      if (result.status === 'pending') {
        // The scheduled sweep will find a committed callback even if notification
        // fails. Reserve most of the helper's 4.5s deadline for the receipt.
        const until = Math.min(stepBudget.getStore() ?? Infinity, Date.now() + 750);
        try {
          await stepBudget.run(until, () =>
            wake(s, 'reconciler', {
              kind: 'assignment',
              deploymentId: s.id,
              group: request.group,
              partition: request.partition,
            }),
          );
        } catch {
          console.warn('ASSIGNMENT_WAKE_UNAVAILABLE');
        }
      }
    } else result = await dispatchRecord(ctx, request);
    return { statusCode: 200, body: JSON.stringify(result) };
  } catch {
    return { statusCode: 403, body: '{"error":"DISPOSITION_BLOCKED"}' };
  }
}
