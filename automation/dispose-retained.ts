import { TerminateInstanceInAutoScalingGroupCommand } from '@aws-sdk/client-auto-scaling';
import { fleet } from './admission.js';
import { bounded } from './aws.js';
import { Blocked, canonical, hash, requireEvidence } from './contracts.js';
import { approvedDisposal, type DisposalReview } from './disposal-approval.js';
import { disposalActivity, disposalCapacity } from './disposal-capacity.js';
import { offlineEvidence, priorEvidence, priorFences, priorKey } from './disposal-evidence.js';
import { disposalDigest, disposalKey, type Disposal } from './disposal-intent.js';
import { completeHook, hookTiming, preserveHook, type Hook } from './hooks.js';
import type { Run } from './runtime.js';
import { check, put, required } from './store.js';

async function requestTermination(w: Run, a: DisposalReview) {
  const id = a.instanceId,
    key = disposalKey(w.s.id, id);
  const parameters = { InstanceId: id, ShouldDecrementDesiredCapacity: false };
  return w.effect<{ activityId: string }>({
    id: 'dispose-' + id,
    verb: 'dispose-retained',
    parameters,
    interval: 5,
    seconds: 60,
    guard: async (now) => {
      const row = await w.db.get<Disposal>(key);
      requireEvidence(!row.value, 'DISPOSAL_EXISTS');
      const view = await disposalCapacity(w, a, 'retained');
      const guards = await priorEvidence(w, a, now, false);
      const proof = await offlineEvidence(w, a, now, view.state, view.az);
      const intent: Disposal = {
        instanceId: id,
        role: a.role,
        priorAttemptId: a.priorAttemptId,
        operationId: a.operationId,
        approvalId: a.approvalId,
        issuedAt: now,
        expiresAt: Math.min(a.expiresAt, w.deadline),
        leases: [...w.leases],
        phase: 'ISSUED',
        capacityDigest: view.capacityDigest,
        reviewDigest: hash(canonical(a)),
        desiredCapacity: a.desiredCapacity,
        groupArn: a.groupArn,
        az: view.az,
        ...(a.volumeId ? { volumeId: a.volumeId } : {}),
      };
      return [...guards, ...proof, put(row, intent)];
    },
    issue: async () =>
      (await fleet(w.s).send(new TerminateInstanceInAutoScalingGroupCommand(parameters), bounded()))
        .Activity?.ActivityId,
    observe: async (serviceId, now) => {
      const { value: d } = await required<Disposal>(w.db, key);
      requireEvidence(
        d.phase === 'ISSUED' &&
          d.operationId === a.operationId &&
          d.reviewDigest === hash(canonical(a)),
        'DISPOSAL_MISMATCH',
      );
      const activity = await disposalActivity(w, a, d.issuedAt, serviceId);
      const { value: h } = await required<Hook>(w.db, priorKey(a));
      if (!activity || h.attemptId === a.priorAttemptId) return { state: 'waiting' };
      requireEvidence(
        activity.state !== 'Successful' &&
          h.attemptId === a.operationId &&
          h.disposalOf === a.priorAttemptId &&
          h.phase === 'WAITING' &&
          h.startedAt >= d.issuedAt &&
          ['CURRENT', 'DUE'].includes(hookTiming(h, now)),
        'DISPOSAL_WAIT_UNKNOWN',
      );
      return { state: 'verified', result: { activityId: activity.id } };
    },
  });
}

async function authorizeDisposal(w: Run, a: DisposalReview, activityId: string) {
  const key = disposalKey(w.s.id, a.instanceId);
  await w.change('repeat-disposal-proofs', async (now) => {
    const row = await required<Disposal>(w.db, key);
    const d = row.value;
    requireEvidence(
      d.operationId === a.operationId && d.reviewDigest === hash(canonical(a)),
      'DISPOSAL_MISMATCH',
    );
    if (d.phase === 'AUTHORIZED' && d.activityId === activityId) return [];
    const [hook, view, activity] = await Promise.all([
      required<Hook>(w.db, priorKey(a)),
      disposalCapacity(w, a, 'waiting'),
      disposalActivity(w, a, d.issuedAt, activityId),
    ]);
    const h = hook.value;
    requireEvidence(
      d.phase === 'ISSUED' &&
        view.capacityDigest === d.capacityDigest &&
        view.az === d.az &&
        activity &&
        activity.state !== 'Successful' &&
        h.attemptId === a.operationId &&
        h.disposalOf === a.priorAttemptId &&
        h.phase === 'WAITING' &&
        h.startedAt >= d.issuedAt &&
        ['CURRENT', 'DUE'].includes(hookTiming(h, now)),
      'DISPOSAL_WAIT_UNKNOWN',
    );
    const guards = await priorEvidence(w, a, now, true);
    const proof = await offlineEvidence(w, a, now, view.state, view.az);
    return [
      ...guards,
      ...proof,
      check(hook),
      put(row, { ...d, phase: 'AUTHORIZED', activityId, authorizedAt: now }),
    ];
  });
  return w.read('disposal-proof', async () =>
    disposalDigest((await required<Disposal>(w.db, key)).value),
  );
}

async function confirmDisposal(w: Run, a: DisposalReview, activityId: string, digest: string) {
  const key = disposalKey(w.s.id, a.instanceId);
  for (let i = 0; i < 36; i++) {
    const verified = await w.read('confirm-disposal', async () => {
      const { value: d } = await required<Disposal>(w.db, key);
      const [activity, view] = await Promise.all([
        disposalActivity(w, a, d.issuedAt, activityId),
        disposalCapacity(w, a, 'finished'),
      ]);
      requireEvidence(
        disposalDigest(d) === digest && view.capacityDigest === d.capacityDigest,
        'CAPACITY_CHANGED',
      );
      return view.ended && activity?.state === 'Successful';
    });
    if (!verified) {
      await w.wait(5);
      continue;
    }
    await w.change('record-disposal', async (now) => {
      const [row, hook] = await Promise.all([
        required<Disposal>(w.db, key),
        required<Hook>(w.db, priorKey(a)),
      ]);
      const d = row.value,
        h = hook.value;
      requireEvidence(
        disposalDigest(d) === digest &&
          h.attemptId === a.operationId &&
          h.disposalOf === a.priorAttemptId &&
          h.phase === 'ACKNOWLEDGED' &&
          h.decision === 'CONTINUE' &&
          h.completedAt &&
          h.completedAt <= now &&
          now < d.expiresAt,
        'DISPOSAL_UNCONFIRMED',
      );
      if (d.phase === 'DISPOSED') return [];
      return [check(hook), put(row, { ...d, phase: 'DISPOSED', disposedAt: now })];
    });
    return w.success('DISPOSED');
  }
  throw new Blocked('DISPOSAL_UNCONFIRMED');
}

export async function disposeRetained(w: Run) {
  requireEvidence(
    !w.row.parent && w.ref.workId === 'root' && !w.leases.length && w.ref.attempt === 1,
    'UNTRUSTED_DISPOSAL',
  );
  const a = await w.read(
    'confirm-disposal-review',
    async (now) => (await approvedDisposal(w.s, w.db, w.ref.operationId, w.input, now)).value,
  );
  await w.change('settle-prior-drain', async (now) => {
    await disposalCapacity(w, a, 'retained');
    return priorFences(w, a, now);
  });
  await w.lock('HOST#' + a.instanceId, 'dispose-host');
  if (a.volumeId) await w.lock('WAL#' + a.volumeId, 'dispose-source');
  const { activityId } = await requestTermination(w, a);
  w.armDisposalHook();
  let digest: string;
  try {
    digest = await authorizeDisposal(w, a, activityId);
  } catch (error) {
    if (error instanceof Blocked) await preserveHook(w, hash(canonical([w.ref, error.code])));
    throw error;
  }
  await completeHook(w, 'DISPOSAL', digest);
  return confirmDisposal(w, a, activityId, digest);
}
