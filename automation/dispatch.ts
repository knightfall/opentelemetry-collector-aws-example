import { isDeepStrictEqual } from 'node:util';
import type { Workflow } from '../lib/types.js';
import {
  Blocked,
  canonical,
  hash,
  identifier,
  nameFor,
  operationKey,
  operation,
  instanceId,
  volumeId,
  parseDeployment,
  requireEvidence,
  workKey,
  type Account,
  type WorkRow,
  type WorkRef,
  type WorkflowInput,
  type Receipt,
  type OperationRow,
  type Identity,
  type LeaseRef,
} from './contracts.js';
import { active, guardLeases } from './leases.js';
import { put, required, check, type Store } from './store.js';

export type Target = Pick<WorkRow, 'functionArn' | 'executionName' | 'payload'>;
export const dispatchGraceSeconds = 15;
function immutableWork({
  phase: _phase,
  updatedAt: _at,
  progress: _progress,
  executionArn: _arn,
  outcome: _outcome,
  ...dispatch
}: WorkRow) {
  return dispatch;
}
export function sameDispatch(first: WorkRow, second: WorkRow) {
  return isDeepStrictEqual(immutableWork(first), immutableWork(second));
}
// Keep membership independent of the mutable worker snapshot. A lost worker
// with no ACTION records must still be visible to a read-only failure review.
export const childKey = (ref: WorkRef) => operation(ref, 'CHILD#' + ref.attempt + '#' + ref.workId);
export const childReceipt = (work: WorkRow) => ({
  workId: work.workId,
  attempt: work.attempt,
  fingerprint: hash(canonical(immutableWork(work))),
});
export type Dispatch = Account & {
  partition: string;
  db: Store;
  start: (command: Target) => Promise<string>;
};
const hours: Record<Workflow, number> = {
  deployConfiguration: 72,
  refreshCollectors: 24,
  updateCollectors: 24,
  drainCollector: 1,
  expandWalVolume: 12,
  recoverWalVolume: 24,
};
const allowed: Record<Workflow, WorkflowInput['kind'][]> = {
  deployConfiguration: ['deploy'],
  refreshCollectors: ['refresh', 'launch'],
  updateCollectors: ['update'],
  drainCollector: ['drain'],
  expandWalVolume: ['grow', 'extend'],
  recoverWalVolume: ['recover', 'replace-standby', 'preserve'],
};

export function functionArn(d: Account & { partition: string }, id: string, name: string) {
  return [
    'arn',
    d.partition,
    'lambda',
    d.region,
    d.account,
    'function',
    'otel-' + id + '-' + name,
    'live',
  ].join(':');
}
export function reference(identity: Identity, workId = 'root', attempt = 1): WorkRef {
  return {
    schemaVersion: 1,
    deploymentId: identity.deploymentId,
    operationId: identity.operationId,
    workId,
    attempt,
  };
}
function target(d: Dispatch, workflow: Workflow, ref: WorkRef): Target {
  return {
    functionArn: functionArn(d, ref.deploymentId, workflow),
    executionName: nameFor(d, workflow, ref),
    payload: JSON.stringify(reference(ref, ref.workId, ref.attempt)),
  };
}

function prepare(
  d: Dispatch,
  ref: WorkRef,
  workflow: Workflow,
  input: WorkflowInput,
  now: number,
  parent?: { ref: WorkRef; leases: LeaseRef[]; deadline: number },
): WorkRow {
  requireEvidence(allowed[workflow].includes(input.kind), 'WORKFLOW_MISMATCH');
  return {
    ...ref,
    ...target(d, workflow, ref),
    workflow,
    input,
    phase: 'PREPARED',
    updatedAt: now,
    // A recovery may span short, independently fenced executions. The admission
    // record and immutable approval cap the whole operation, including handoffs.
    deadline: Math.min(
      now + 3600 * (input.kind === 'recover' ? 72 : hours[workflow]),
      parent?.deadline ?? Infinity,
      input.kind === 'extend' ? input.through : Infinity,
    ),
    ...(parent ? { parent: parent.ref, parentLeases: parent.leases } : {}),
  };
}

// A lost Invoke response never gets a new execution name or a new payload.
export async function startPrepared(
  d: Dispatch,
  ref: WorkRef,
  now: number,
  validated?: WorkRow,
): Promise<string> {
  const key = workKey(ref);
  const { value: work } = await required<WorkRow>(d.db, key);
  if (validated) requireEvidence(sameDispatch(validated, work), 'WORK_CHANGED');
  const exact = target(d, work.workflow, ref);
  requireEvidence(
    work.functionArn === exact.functionArn &&
      work.executionName === exact.executionName &&
      work.payload === exact.payload,
    'INVALID_TARGET',
  );
  if (work.executionArn) return work.executionArn;
  requireEvidence(work.phase === 'PREPARED' && work.deadline > now, 'DISPATCH_DEADLINE');
  const op = await required<OperationRow>(d.db, operationKey(ref));
  requireEvidence(
    op.value.phase === 'RUNNING' && op.value.attempt === ref.attempt && op.value.deadline > now,
    'OPERATION_FENCED',
  );
  if (work.parent) {
    await active(d.db, work.parent, now);
    await guardLeases(d.db, work.parentLeases ?? [], now);
  }
  const executionArn = await d.start(exact);
  for (let i = 0; i < 3; i++) {
    const row = await required<WorkRow>(d.db, key);
    requireEvidence(sameDispatch(work, row.value), 'WORK_CHANGED');
    if (row.value.executionArn) {
      requireEvidence(row.value.executionArn === executionArn, 'EXECUTION_CONFLICT');
      return executionArn;
    }
    try {
      await d.db.write([
        put(row, {
          ...row.value,
          executionArn,
          ...(row.value.phase === 'PREPARED' ? { phase: 'DISPATCHED', updatedAt: now } : {}),
        }),
      ]);
      return executionArn;
    } catch (error) {
      if (!(error instanceof Blocked && error.code === 'CONFLICT')) throw error;
    }
  }
  throw new Blocked('DISPATCH_RACE');
}

export async function accept(
  d: Dispatch,
  identity: Identity,
  workflow: Workflow,
  input: WorkflowInput,
  now: number,
  preflight?: () => Promise<void>,
  through?: number,
): Promise<Receipt> {
  const ref = reference(identity);
  requireEvidence(identifier.safeParse(ref.operationId).success, 'INVALID_OPERATION');
  const { deploymentId, operationId } = ref;
  const canonical = input.kind === 'deploy' ? parseDeployment(input.request, deploymentId) : input;
  if (input.kind === 'deploy')
    requireEvidence(input.request.operationId === operationId, 'INVALID_OPERATION');
  const fingerprint = hash(JSON.stringify(canonical));
  const id = operationKey(ref);
  const prior = await d.db.get<OperationRow>(id);
  let disposition: Receipt['disposition'] = 'JOINED';
  if (!prior.value) {
    const work = prepare(d, ref, workflow, input, now);
    if (through !== undefined) {
      requireEvidence(Number.isSafeInteger(through) && through > now, 'APPROVAL_EXPIRED');
      work.deadline = Math.min(through, work.deadline);
    }
    const pending = await d.db.get(workKey(ref));
    const op: OperationRow = {
      deploymentId,
      operationId,
      phase: 'RUNNING',
      attempt: ref.attempt,
      fingerprint,
      deadline: work.deadline,
      request: input,
      startedAt: now,
      updatedAt: now,
    };
    try {
      requireEvidence(!pending.value, 'ORPHAN_WORK');
      await preflight?.();
      await d.db.write([put(prior, op), put(pending, work)]);
      disposition = 'ACCEPTED';
    } catch (error) {
      // The first writer may have committed while this caller was checking the predecessor.
      if (!(await d.db.get(id)).value) throw error;
    }
  }
  const current = await required<OperationRow>(d.db, id);
  requireEvidence(current.value.fingerprint === fingerprint, 'OPERATION_CONFLICT');
  const joined = reference(identity, 'root', current.value.attempt);
  const work = await required<WorkRow>(d.db, workKey(joined));
  requireEvidence(
    work.value.workflow === workflow && isDeepStrictEqual(work.value.input, input),
    'OPERATION_CONFLICT',
  );
  return { operationId, executionArn: await startPrepared(d, joined, now), disposition };
}

/** Called by the independent reconciler after the service confirms terminal success.
 * A new execution may only observe the same protected copies and the original time budget. */
export async function resumeHandoff(d: Dispatch, submitted: OperationRow, now: number) {
  const ref = reference(submitted, 'root', submitted.attempt);
  const [op, prior, receipt] = await Promise.all([
    required<OperationRow>(d.db, operationKey(ref)),
    required<WorkRow>(d.db, workKey(ref)),
    required<{
      attempt: number;
      operationId: string;
      approvalId: string;
      phase: string;
      volumeId: string;
      copyId: string;
      instanceId: string;
      through: number;
      observedAt: number;
      startId?: string;
    }>(d.db, operation(ref, 'HANDOFF#root#' + ref.attempt)),
  ]);
  const w = prior.value,
    h = receipt.value;
  requireEvidence(
    isDeepStrictEqual(op.value, submitted) &&
      submitted.phase === 'RUNNING' &&
      submitted.attempt === w.attempt &&
      w.workId === 'root' &&
      !w.parent &&
      w.workflow === 'recoverWalVolume' &&
      w.input.kind === 'recover' &&
      isDeepStrictEqual(w.input, submitted.request) &&
      w.phase === 'SUCCEEDED' &&
      w.executionArn &&
      w.outcome?.status === 'SUCCEEDED' &&
      w.outcome.phase === 'HANDOFF_REQUESTED' &&
      isDeepStrictEqual(submitted.outcome, w.outcome) &&
      h.attempt === w.attempt &&
      h.operationId === w.operationId &&
      w.operationId === submitted.operationId &&
      w.deadline === submitted.deadline &&
      h.through === w.deadline &&
      h.observedAt <= now &&
      h.observedAt >= submitted.startedAt &&
      h.approvalId === w.input.approvalId &&
      h.volumeId === w.input.volumeId &&
      h.volumeId !== h.copyId &&
      volumeId.safeParse(h.copyId).success &&
      instanceId.safeParse(h.instanceId).success &&
      (h.phase === 'OPEN'
        ? identifier.safeParse(h.startId).success
        : (h.phase === 'INSPECTING' || h.phase === 'REPLAY_MOUNTED') && h.startId === undefined),
    'INVALID_HANDOFF',
  );
  const successor = reference(submitted, 'root', submitted.attempt + 1);
  const slot = await d.db.get(workKey(successor));
  requireEvidence(!slot.value, 'HANDOFF_CONFLICT');
  // Only a valid, unconsumed handoff can be classified as exhausted.
  requireEvidence(now + 120 < w.deadline, 'HANDOFF_EXPIRED');
  const next = { ...op.value, attempt: successor.attempt, updatedAt: now };
  delete next.outcome;
  const work = prepare(d, successor, w.workflow, w.input, now);
  await d.db.write([
    check(prior),
    check(receipt),
    put(op, next),
    put(slot, { ...work, deadline: w.deadline, previousAttempt: w.attempt }),
  ]);
  return startPrepared(d, successor, now);
}

export async function createChild(
  d: Dispatch,
  parent: WorkRef,
  leases: LeaseRef[],
  workId: string,
  workflow: Workflow,
  input: WorkflowInput,
  now: number,
) {
  requireEvidence(
    workId !== 'root' &&
      identifier.safeParse(workId).success &&
      leases.length > 0 &&
      leases.every(
        (l) => l.operationId === parent.operationId && l.deploymentId === parent.deploymentId,
      ),
    'INVALID_CHILD',
  );
  const ref = reference(parent, workId, parent.attempt);
  const [current, receipt] = await Promise.all([
    d.db.get<WorkRow>(workKey(ref)),
    d.db.get(childKey(ref)),
  ]);
  const { guards, deadline } = await active(d.db, parent, now);
  const checks = await guardLeases(d.db, leases, now);
  if (current.value) {
    requireEvidence(
      current.value.workflow === workflow &&
        (!receipt.value || isDeepStrictEqual(receipt.value, childReceipt(current.value))) &&
        isDeepStrictEqual(current.value.parent, parent) &&
        isDeepStrictEqual(current.value.parentLeases, leases) &&
        isDeepStrictEqual(current.value.input, input),
      'CHILD_CONFLICT',
    );
  } else {
    requireEvidence(!receipt.value, 'CHILD_CONFLICT');
    const work = prepare(d, ref, workflow, input, now, { ref: parent, leases, deadline });
    await d.db.write([...guards, ...checks, put(current, work), put(receipt, childReceipt(work))]);
  }
  return { ref, executionArn: await startPrepared(d, ref, now) };
}
