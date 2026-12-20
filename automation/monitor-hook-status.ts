import type { Scope } from './aws.js';
import {
  Blocked,
  deployment,
  requireEvidence,
  type OperationRow,
  type WorkRow,
} from './contracts.js';
import { transient } from './history.js';
import { decisionKey, type Decision, type Hook } from './hooks.js';
import type { WatchServices } from './monitor-fleet.js';
import { fence, observationSeconds } from './monitor-guard.js';
import { check, put, required, type Present, type Store } from './store.js';

type Window = { executionArn: string; since?: number };

// The watchdog may check worker rows but may only write the deployment
// partition. Keep its read streak independent of worker progress and heartbeats.
export async function hookStatus(
  s: Scope,
  db: Store,
  aws: WatchServices,
  row: Present<Hook>,
  op: Present<OperationRow>,
  worker: Present<WorkRow>,
  executionArn: string,
  now: number,
  transitionComplete: boolean,
) {
  const h = row.value,
    w = worker.value;
  const window = await db.get<Window>(
    deployment(h.deploymentId, 'HOOK_OBSERVATION#' + h.attemptId),
  );
  const since = window.value?.since;
  requireEvidence(
    (!window.value || window.value.executionArn === executionArn) &&
      (since === undefined ||
        (Number.isSafeInteger(since) && since >= h.startedAt && since <= now + 5)),
    'HOOK_WORKER_IDENTITY',
  );
  let status: string;
  try {
    status = await aws.status(executionArn, w);
  } catch (error) {
    if (error instanceof Blocked || !transient(error)) throw error;
    requireEvidence(
      (op.value.phase === 'RUNNING' || op.value.phase === 'SUCCEEDED') &&
        (['PREPARED', 'DISPATCHED', 'RUNNING'].includes(w.phase) ||
          (w.phase === 'SUCCEEDED' &&
            w.outcome?.status === 'SUCCEEDED' &&
            w.outcome.operationId === w.operationId &&
            w.outcome.workId === w.workId)) &&
        (h.phase === 'WAITING' ||
          (h.phase === 'ACKNOWLEDGED' &&
            h.decision === 'CONTINUE' &&
            h.completedAt &&
            h.completedAt < h.deadline &&
            h.completedAt <= now + 5)),
      'UNVERIFIED_HOOK_RESULT',
    );
    if (h.phase === 'ACKNOWLEDGED') {
      const { value: decision } = await required<Decision>(db, decisionKey(s, h.attemptId));
      requireEvidence(
        decision.attemptId === h.attemptId &&
          decision.instanceId === h.instanceId &&
          decision.decision === 'CONTINUE',
        'HOOK_DECISION_MISMATCH',
      );
    }
    // A due heartbeat may already have advanced the hook's stamp. Pin the
    // current attempt so late misses cannot fence a verified or replaced hook.
    const current = await required<Hook>(db, row.key);
    if (
      current.value.attemptId !== h.attemptId ||
      current.value.verified ||
      current.value.phase !== h.phase
    )
      return { fenced: false };
    const guards = [check(current), check(op), check(worker)];
    // A launch can spend up to ten minutes checking serving health after
    // InService. The transition limit applies only until the fleet confirms it.
    const through = Math.min(
      h.deadline,
      w.deadline,
      w.updatedAt + 180,
      !transitionComplete && h.completedAt ? h.completedAt + 180 : Infinity,
    );
    try {
      if (now >= through || (since !== undefined && now - since >= observationSeconds)) {
        await fence(
          db,
          h.deploymentId,
          {
            at: now,
            operationId: h.attemptId,
            instanceId: h.instanceId,
            reasonCode: 'HOOK_OBSERVATION_UNKNOWN',
          },
          [...guards, check(window)],
        );
        return { fenced: true };
      }
      if (since === undefined)
        await db.write([...guards, put(window, { executionArn, since: now })]);
    } catch (conflict) {
      if (!(conflict instanceof Blocked && conflict.code === 'CONFLICT')) throw conflict;
    }
    return { fenced: false };
  }
  if (since !== undefined && (status === 'RUNNING' || status === 'SUCCEEDED')) {
    try {
      await db.write([check(op), check(worker), put(window, { executionArn })]);
    } catch (conflict) {
      if (!(conflict instanceof Blocked && conflict.code === 'CONFLICT')) throw conflict;
    }
  }
  return status;
}
