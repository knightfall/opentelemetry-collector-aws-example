import { isDeepStrictEqual } from 'node:util';
import { commonWorkflows } from '../lib/constructs/functions.js';
import type { Workflow } from '../lib/types.js';
import { z } from 'zod';
import { matchesExecution, type Scope } from './aws.js';
import {
  Blocked,
  deployment,
  isTerminal,
  nameFor,
  operation,
  operationKey,
  parseDeployment,
  requireEvidence,
  workKey,
  workSchema,
  type DeploymentRequest,
  type OperationRow,
  type WorkRow,
} from './contracts.js';
import {
  dispatchGraceSeconds,
  functionArn,
  reference,
  resumeHandoff,
  sameDispatch,
  startPrepared,
  type Dispatch,
} from './dispatch.js';
import { hookKey, hookTiming, type Hook } from './hooks.js';
import { transient } from './history.js';
import type { Lock } from './leases.js';
import {
  check,
  put,
  required,
  type Change,
  type Present,
  type Snapshot,
  type Store,
} from './store.js';
import { approvedDisposal } from './disposal-approval.js';
import { approval } from './monitor-recovery.js';
import { blockKey, fence, observationSeconds, visit } from './monitor-guard.js';

export type WorkServices = {
  dispatch: Dispatch;
  dispatchDeployment: (request: DeploymentRequest) => Promise<unknown>;
  now: () => number;
  status: (arn: string, target: WorkRow) => Promise<string>;
  lookup: (target: WorkRow) => Promise<string | undefined>;
  validateStorage: (w: WorkRow) => Promise<void>;
  metric: (values: Record<string, number>, dimensions?: Record<string, string>) => Promise<void>;
};
type Tracked = OperationRow & { reconciledAt?: number };
type Observed = {
  executionArn?: string;
  attempt: number;
  status: string;
  reasonCode?: string;
  at: number;
};
type Conclusion = { metric?: 'Failed' | 'TimedOut' | 'Stopped' | 'Blocked'; reasonCode?: string };
export const enabledWorkflows = (s: Scope): Workflow[] => [
  ...commonWorkflows,
  ...(s.mode === 'ebs' ? ['expandWalVolume' as const, 'recoverWalVolume' as const] : []),
];
const reviewKey = (w: WorkRow) => operation(w, 'STATUS#' + w.workId + '#' + w.attempt);
type StatusWindow = { executionArn: string; since?: number };

// A service read is independent of a committed worker result. Record the
// first missed read under its own key so retries cannot manufacture progress
// or prolong the observation window. A healthy read ends the streak.
async function readStatus(
  s: Scope,
  api: WorkServices,
  row: Present<WorkRow>,
  review: Snapshot<Observed>,
  executionArn: string,
) {
  const w = row.value,
    db = api.dispatch.db;
  const window = await db.get<StatusWindow>(
    operation(w, 'OBSERVATION#' + w.workId + '#' + w.attempt),
  );
  const since = window.value?.since;
  requireEvidence(
    (!window.value || window.value.executionArn === executionArn) &&
      (since === undefined || (Number.isSafeInteger(since) && since <= api.now() + 5)),
    'EXECUTION_IDENTITY',
  );
  let status: string;
  try {
    status = await api.status(executionArn, w);
  } catch (error) {
    if (!transient(error) || error instanceof Blocked) throw error;
    const now = api.now();
    const guards = [check(row), check(review)];
    if (now >= w.deadline || (since !== undefined && now - since >= observationSeconds)) {
      await fence(
        db,
        s.id,
        { at: now, operationId: w.operationId, reasonCode: 'EXECUTION_UNKNOWN' },
        [...guards, check(window)],
      );
    } else if (since === undefined) {
      await db.write([...guards, put(window, { executionArn, since: now })]);
    }
    // Report this sweep as incomplete, even when no permanent incident is warranted.
    throw new Blocked('STATUS_UNCONFIRMED');
  }
  if (since !== undefined)
    await db.write([check(row), check(review), put(window, { executionArn })]);
  return status;
}

// Service success alone does not imply a safe outcome. The worker returns BLOCKED as a
// normal result. Conversely, retain a committed worker result when Lambda later times out.
export function conclusion(w: WorkRow, status: string): Conclusion {
  if (status === 'SUCCEEDED') {
    if (
      w.phase === 'SUCCEEDED' &&
      w.outcome &&
      ['SUCCEEDED', 'NO_OP'].includes(w.outcome.status) &&
      w.outcome.operationId === w.operationId &&
      w.outcome.workId === w.workId
    )
      return {};
    if (w.phase === 'FAILED') return { metric: 'Failed', reasonCode: 'WORK_FAILED' };
    return {
      metric: 'Blocked',
      reasonCode: w.phase === 'BLOCKED' ? 'WORK_BLOCKED' : 'RESULT_UNKNOWN',
    };
  }
  if (status === 'STOPPED') return { metric: 'Stopped', reasonCode: 'EXECUTION_STOPPED' };
  if (status === 'TIMED_OUT') return { metric: 'TimedOut', reasonCode: 'EXECUTION_TIMEOUT' };
  if (status === 'FAILED') return { metric: 'Failed', reasonCode: 'EXECUTION_FAILED' };
  throw new Blocked('SERVICE_STATUS_UNKNOWN');
}

async function verifyRetry(s: Scope, db: Store, w: WorkRow, api: WorkServices) {
  const { input } = w;
  const now = api.now();
  if (input.kind === 'drain' && input.disposal)
    return approvedDisposal(s, db, w.operationId, input, now);
  if (input.kind === 'recover')
    return approval(
      s,
      db,
      { schemaVersion: 1, deploymentId: s.id, operationId: w.operationId, ...input },
      now,
    );
  if (input.kind === 'grow' || input.kind === 'preserve' || input.kind === 'extend')
    return api.validateStorage(w);
  if (input.kind === 'launch' || (input.kind === 'drain' && input.hookAttempt)) {
    const { value: h } = await required<Hook>(
      db,
      hookKey({
        deploymentId: s.id,
        instanceId: input.instanceId,
        transition: input.kind === 'launch' ? 'launch' : 'terminate',
        role: input.role,
      }),
    );
    requireEvidence(
      h.attemptId === input.hookAttempt &&
        h.attemptId === w.operationId &&
        h.role === input.role &&
        h.instanceId === input.instanceId &&
        h.phase === 'WAITING' &&
        ['CURRENT', 'DUE'].includes(hookTiming(h, now)),
      'HOOK_EXPIRED',
    );
    return;
  }
  requireEvidence(!(await db.get(blockKey(s.id))).value, 'RELEASE_BLOCKED');
  if (input.kind === 'deploy') {
    const { value: op } = await required<OperationRow>(db, operationKey(w));
    requireEvidence(
      !w.parent &&
        w.workId === 'root' &&
        w.workflow === 'deployConfiguration' &&
        w.operationId === input.request.operationId &&
        w.deploymentId === input.request.deploymentId &&
        op.phase === 'RUNNING' &&
        op.attempt === w.attempt &&
        op.deadline > now &&
        isDeepStrictEqual(op.request, input),
      'BAD_DEPLOYMENT_RETRY',
    );
  } else requireEvidence(w.parent && w.parentLeases?.length, 'ORPHAN_CHILD');
}

export function validateWork(s: Scope, op: OperationRow, row: Present<WorkRow>) {
  const w = row.value;
  const ref = reference(w, w.workId, w.attempt);
  const expected = workKey(ref);
  requireEvidence(
    workSchema.safeParse(ref).success &&
      enabledWorkflows(s).includes(w.workflow) &&
      expected.pk === row.key.pk &&
      expected.sk === row.key.sk &&
      op.operationId === w.operationId &&
      w.deploymentId === s.id &&
      op.deploymentId === s.id &&
      op.attempt === w.attempt &&
      w.deadline <= op.deadline &&
      w.functionArn === functionArn(s, s.id, w.workflow) &&
      w.executionName === nameFor(s, w.workflow, ref) &&
      w.payload === JSON.stringify(ref) &&
      (!w.executionArn || matchesExecution(w, w.executionArn)) &&
      (w.workId === 'root'
        ? !w.parent && w.deadline === op.deadline && isDeepStrictEqual(op.request, w.input)
        : w.parent?.operationId === w.operationId &&
          w.parent?.attempt === w.attempt &&
          w.parent?.deploymentId === s.id),
    'INVALID_WORK_RECORD',
  );
  return ref;
}

async function terminal(
  s: Scope,
  api: WorkServices,
  row: Present<WorkRow>,
  status: string,
  expiredHandoff?: Present<OperationRow>,
) {
  const db = api.dispatch.db;
  const w = row.value,
    now = api.now();
  const { metric, reasonCode }: Conclusion = expiredHandoff
    ? { metric: 'Blocked', reasonCode: 'HANDOFF_EXPIRED' }
    : conclusion(w, status);
  const prior = await db.get<Observed>(reviewKey(w));
  if (prior.value) {
    requireEvidence(
      prior.value.executionArn === w.executionArn && prior.value.status === status,
      'SERVICE_CONFLICT',
    );
    return;
  }
  if (metric && reasonCode) {
    await fence(
      db,
      s.id,
      { at: now, operationId: w.operationId, reasonCode },
      expiredHandoff ? [check(expiredHandoff), check(row)] : [],
    );
    // Publish before the marker. Lost responses may duplicate alarms but cannot hide a failure.
    await api.metric({ [metric]: 1 }, { Workflow: w.workflow });
  }
  const changes: Change[] = [
    put(prior, {
      executionArn: w.executionArn,
      status,
      at: now,
      attempt: w.attempt,
      ...(reasonCode ? { reasonCode } : {}),
    }),
  ];
  if (reasonCode && (!isTerminal(w.phase) || w.outcome?.phase === 'HANDOFF_REQUESTED')) {
    const outcome = {
      operationId: w.operationId,
      workId: w.workId,
      status: 'BLOCKED',
      phase: 'PRESERVED',
      reasonCode,
    };
    const changed = { phase: 'BLOCKED', outcome, updatedAt: now };
    changes.push(isTerminal(w.phase) ? check(row) : put(row, { ...w, ...changed }));
    const op = expiredHandoff ?? (await required<OperationRow>(db, operationKey(w)));
    // A stranded child revokes the parent's ability to queue another action.
    if (!isTerminal(op.value.phase) && op.value.attempt === w.attempt) {
      changes.push(put(op, { ...op.value, ...changed, outcome: { ...outcome, workId: 'root' } }));
    }
  } else changes.push(check(row));
  await db.write(changes);
}

// The public dispatcher alone may start deployment work. A retry has to join the
// original operation and the service ARN has to match its durable work receipt.
const joined = z.strictObject({
  disposition: z.literal('JOINED'),
  operationId: z.string(),
  executionArn: z.string(),
});
async function rejoinDeployment(
  s: Scope,
  api: WorkServices,
  initial: WorkRow,
  request: DeploymentRequest,
) {
  const result = joined.safeParse(await api.dispatchDeployment(parseDeployment(request, s.id)));
  requireEvidence(
    result.success &&
      result.data.operationId === initial.operationId &&
      matchesExecution(initial, result.data.executionArn),
    'DEPLOYMENT_RECEIPT_MISMATCH',
  );
  const db = api.dispatch.db;
  const [row, { value: op }] = await Promise.all([
    required<WorkRow>(db, workKey(initial)),
    required<OperationRow>(db, operationKey(initial)),
  ]);
  validateWork(s, op, row);
  requireEvidence(
    row.value.executionArn === result.data.executionArn &&
      row.value.payload === initial.payload &&
      isDeepStrictEqual(row.value.input, initial.input),
    'DEPLOYMENT_RECEIPT_UNRECORDED',
  );
}

function unconfirmed(w: WorkRow) {
  return (
    w.phase === 'BLOCKED' &&
    w.outcome?.status === 'BLOCKED' &&
    w.outcome.phase === 'PRESERVED' &&
    w.outcome.reasonCode === 'DISPATCH_UNCONFIRMED' &&
    w.outcome.operationId === w.operationId &&
    w.outcome.workId === w.workId
  );
}

// Closing local admission does not assert that Lambda never ran, or that an
// external effect is complete. Attach no STATUS or reconciliation receipt.
async function preserveDispatch(
  s: Scope,
  api: WorkServices,
  record: Present<OperationRow>,
  row: Present<WorkRow>,
  review: Snapshot<Observed>,
  executionArn?: string,
) {
  const w = row.value;
  if (unconfirmed(w) && !executionArn) return;
  const now = api.now(),
    reasonCode = 'DISPATCH_UNCONFIRMED';
  const outcome = {
    operationId: w.operationId,
    workId: w.workId,
    status: 'BLOCKED',
    phase: 'PRESERVED',
    reasonCode,
  };
  const blocked = { phase: 'BLOCKED', outcome, updatedAt: now };
  const changes = [
    check(review),
    put(row, {
      ...w,
      ...(!unconfirmed(w) ? blocked : {}),
      ...(executionArn ? { executionArn } : {}),
    }),
    isTerminal(record.value.phase)
      ? check(record)
      : put(record, { ...record.value, ...blocked, outcome: { ...outcome, workId: 'root' } }),
  ];
  await fence(api.dispatch.db, s.id, { at: now, operationId: w.operationId, reasonCode }, changes);
  if (!unconfirmed(w)) await api.metric({ Blocked: 1 }, { Workflow: w.workflow });
}

async function observe(
  s: Scope,
  api: WorkServices,
  record: Present<OperationRow>,
  first: Present<WorkRow>,
  eventArn?: string,
) {
  const original = record.value;
  const ref = validateWork(s, original, first);
  const initial = first.value,
    db = api.dispatch.db;
  const prior = await db.get<Observed>(reviewKey(initial));
  if (prior.value) {
    requireEvidence(
      initial.executionArn &&
        prior.value.executionArn === initial.executionArn &&
        isTerminal(initial.phase),
      'STATUS_MISMATCH',
    );
    return true;
  }
  let arn = initial.executionArn;
  const exhausted = () => initial.deadline <= api.now() || isTerminal(original.phase);
  if (!arn)
    requireEvidence(
      initial.phase === 'PREPARED' || (unconfirmed(initial) && isTerminal(original.phase)),
      'UNRESOLVED_INVOCATION',
    );
  if (!arn && !eventArn && !exhausted()) {
    // Give a new in-flight dispatcher a chance to save its receipt.
    if (api.now() - initial.updatedAt >= dispatchGraceSeconds) {
      await verifyRetry(s, db, initial, api);
      if (initial.input.kind === 'deploy')
        await rejoinDeployment(s, api, initial, initial.input.request);
      else await startPrepared(api.dispatch, ref, api.now(), initial);
    }
    return false;
  }
  // After expiry, use the original named execution or the event only as a
  // candidate. Never Invoke, stop a worker, or infer absence from an empty list.
  if (!arn) arn = eventArn ?? (await api.lookup(initial));
  if (!arn) {
    await preserveDispatch(s, api, record, first, prior);
    return false;
  }
  requireEvidence(matchesExecution(initial, arn), 'EXECUTION_SCOPE');
  const status = await readStatus(s, api, first, prior, arn);
  const live = ['RUNNING', 'PAUSED', 'PAUSING', 'DELETING'].includes(status);
  requireEvidence(
    live || ['SUCCEEDED', 'FAILED', 'STOPPED', 'TIMED_OUT'].includes(status),
    'SERVICE_STATUS_UNKNOWN',
  );
  if (!initial.executionArn) {
    if (live && exhausted()) {
      await preserveDispatch(s, api, record, first, prior, arn);
      return false;
    }
    await db.write([
      check(record),
      check(prior),
      put(first, {
        ...initial,
        executionArn: arn,
        ...(initial.phase === 'PREPARED' ? { phase: 'DISPATCHED' } : {}),
      }),
    ]);
  }
  if (live) {
    if ((status !== 'RUNNING' || initial.deadline <= api.now()) && !unconfirmed(initial)) {
      await fence(db, s.id, {
        at: api.now(),
        operationId: initial.operationId,
        reasonCode: 'EXECUTION_UNRESOLVED',
      });
    }
    return false;
  }
  // Worker completion and service observation may race. Use fresh, immutable work
  // identity before recording a permanent blocker or accepting a handoff.
  const [row, current] = await Promise.all([
    required<WorkRow>(db, workKey(ref)),
    required<OperationRow>(db, operationKey(ref)),
  ]);
  const op = current.value;
  if (op.attempt !== original.attempt) return false;
  validateWork(s, op, row);
  const w = row.value;
  requireEvidence(w.executionArn === arn && sameDispatch(initial, w), 'WORK_CHANGED');
  if (
    status === 'SUCCEEDED' &&
    (op.outcome?.phase === 'HANDOFF_REQUESTED' || w.outcome?.phase === 'HANDOFF_REQUESTED') &&
    w.workId === 'root'
  ) {
    requireEvidence(
      s.mode === 'ebs' &&
        w.workflow === 'recoverWalVolume' &&
        w.input.kind === 'recover' &&
        !w.parent &&
        w.phase === 'SUCCEEDED' &&
        w.outcome?.status === 'SUCCEEDED' &&
        w.outcome.phase === 'HANDOFF_REQUESTED' &&
        w.outcome.operationId === w.operationId &&
        w.outcome.workId === 'root' &&
        op.phase === 'RUNNING' &&
        isDeepStrictEqual(op.outcome, w.outcome),
      'INVALID_HANDOFF',
    );
    try {
      await resumeHandoff(api.dispatch, op, api.now());
      return false;
    } catch (error) {
      if (!(error instanceof Blocked && error.code === 'HANDOFF_EXPIRED')) throw error;
      await terminal(s, api, row, status, current);
      return true;
    }
  }
  await terminal(s, api, row, status);
  return true;
}

export async function reconcileWork(
  s: Scope,
  api: WorkServices,
  only?: { arn: string; name: string },
) {
  const db = api.dispatch.db;
  const pk = deployment(s.id, '').pk;
  const now = api.now();
  const records = await db.list<Tracked>(pk, 'OP#', 4096);
  const ages = new Map<Workflow, number>();
  let stale = 0,
    matched = 0;
  const errors = await visit(
    records.filter((row) => !row.value.reconciledAt),
    async (record) => {
      const { value: op, key } = record;
      requireEvidence(
        key.sk === operationKey(op).sk && op.deploymentId === s.id,
        'INVALID_OPERATION',
      );
      const works = (await db.list<WorkRow>(operation(op, '').pk, 'WORK#')).filter(
        (r) => r.value.attempt === op.attempt,
      );
      requireEvidence(
        works.filter((r) => r.value.workId === 'root').length === 1,
        'MISSING_WORKER',
      );
      let settled = true;
      for (const row of works) {
        const w = row.value;
        if (
          only &&
          (w.executionArn ? w.executionArn !== only.arn : w.executionName !== only.name)
        ) {
          settled = false;
          continue;
        }
        if (only) requireEvidence(w.executionName === only.name, 'INVALID_EXECUTION_EVENT');
        matched++;
        const age = Math.max(0, now - w.updatedAt);
        if (!isTerminal(w.phase)) {
          ages.set(w.workflow, Math.max(ages.get(w.workflow) ?? 0, age));
          if (w.deadline <= now || age >= (w.workflow === 'recoverWalVolume' ? 420 : 180)) {
            stale++;
            if (w.executionArn || w.deadline > now)
              await fence(db, s.id, {
                at: now,
                operationId: w.operationId,
                reasonCode: 'STALE_WORK',
              });
          }
        }
        try {
          if (!(await observe(s, api, record, row, only?.arn))) settled = false;
        } catch (error) {
          if (error instanceof Blocked && error.code === 'CONFLICT') {
            settled = false;
            continue;
          }
          if (error instanceof Blocked && error.code === 'STATUS_UNCONFIRMED') throw error;
          const invalid =
            error instanceof Blocked &&
            [
              'EXECUTION_IDENTITY',
              'EXECUTION_SCOPE',
              'EXECUTION_UNKNOWN',
              'INVALID_WORK_RECORD',
              'STATUS_MISMATCH',
              'SERVICE_CONFLICT',
              'WORK_CHANGED',
              'SERVICE_STATUS_UNKNOWN',
            ].includes(error.code);
          if (invalid || w.deadline <= now || age >= 180 || isTerminal(w.phase))
            await fence(db, s.id, {
              at: now,
              operationId: op.operationId,
              reasonCode: 'EXECUTION_UNKNOWN',
            });
          throw error;
        }
      }
      if (settled) {
        const current = await required<Tracked>(db, key);
        requireEvidence(
          isTerminal(current.value.phase) && current.value.attempt === op.attempt,
          'OPERATION_NOT_SETTLED',
        );
        if (!current.value.reconciledAt) {
          try {
            await db.write([put(current, { ...current.value, reconciledAt: now })]);
          } catch (error) {
            if (!(error instanceof Blocked && error.code === 'CONFLICT')) throw error;
          }
        }
      }
    },
  );
  if (!only) {
    const locks = await db.list<Lock>(pk, 'LOCK#', 4096);
    for (const { value: lock } of locks) {
      if (lock.owner && (lock.expiresAt ?? 0) <= now) {
        stale++;
        await fence(db, s.id, { at: now, operationId: lock.owner, reasonCode: 'STALE_LEASE' });
      }
    }
    for (const workflow of enabledWorkflows(s))
      await api.metric({ ProgressAgeSeconds: ages.get(workflow) ?? 0 }, { Workflow: workflow });
    await api.metric({ StaleOperations: stale });
  }
  requireEvidence(!errors, 'WORK_OBSERVATION_INCOMPLETE');
  return { matched, stale };
}
