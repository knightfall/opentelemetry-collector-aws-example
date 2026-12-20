import { isDeepStrictEqual } from 'node:util';
import type { Destination, HostInspection, StartPermit } from '../scripts/ubuntu/contract.js';
import { serveGrowth, growthKey } from './growth-queue.js';
import { group } from './admission.js';
import { inventoryOf } from './configureInventory.js';
import {
  Blocked,
  canonical,
  deployment,
  hash,
  operation,
  requireEvidence,
  type Role,
} from './contracts.js';
import { disposeRetained } from './dispose-retained.js';
import { ingressWindow, sameProcess, targets } from './drain.js';
import { preserveHook, completeHook, hookKey, type Hook } from './hooks.js';
import { currentUnit, pendingKey, type Rollout } from './registry.js';
import { durable, type Run } from './runtime.js';
import {
  approvedParks,
  confirmProgress,
  protectPark,
  settleDisk,
  stopUnits,
  type MovingCoverage,
  type StopGate,
} from './shutdown.js';
import { inspect } from './ssm.js';
import { check, put, required, type Change } from './store.js';
import { captureAssignments, proveWithdrawal } from './withdrawal.js';

export type DrainReceipt = {
  instanceId: string;
  operationId: string;
  startId: string;
  revision: string;
  role: Role;
  at: number;
  gateDigest: string;
  disposition: 'PARKED' | 'CLEAN_EMPTY' | 'WITHDRAWN' | 'PRODUCER_SETTLED';
  volumeId?: string;
  journalDigest?: string;
  handoffDigest?: string;
};
export const drainKey = (id: string, host: string, op: string, workId?: string) =>
  deployment(id, 'DRAIN#' + host + '#' + op + (workId ? '#' + workId : ''));
async function isolated(w: Run, id: string, role: Role, hook: boolean) {
  return w.read('verify-isolation', async () => {
    const g = await group(w.s, role);
    const instance = g.Instances?.filter((h) => h.InstanceId === id);
    requireEvidence(
      instance?.length === 1 &&
        instance[0]?.LifecycleState === (hook ? 'Terminating:Wait' : 'Standby'),
      'SERVING_HOST',
    );
    return role === 'egress' || targets(w.s, id, false);
  });
}
const busy = new Set([
  'DRAIN_BUSY',
  'QUEUE_NOT_EMPTY',
  'PRODUCER_BUSY',
  'SENDER_UNSETTLED',
  'EXPORT_FAILED',
  'QUEUE_UNOBSERVED',
  'MISSING_DRAIN_SAMPLE',
  'DRAIN_WINDOW',
]);
async function localGate(
  w: Run,
  p: StartPermit,
  parked: Destination[],
  deadline: number,
  start: number,
  movement?: MovingCoverage,
) {
  const samples: HostInspection[] = [];
  for (let i = start; i < 90 && w.at < deadline; i++) {
    const x = await inspect(w, p.instanceId, 'ingress', 'drain-' + i, deadline);
    sameProcess(p, x);
    if (i === start && movement) confirmProgress(x, movement, parked);
    if (p.volumeId && (await serveGrowth(w, p, x, deadline))) {
      samples.length = 0;
      await w.wait(10, deadline);
      continue;
    }
    samples.push(x);
    if (samples.length > 3) samples.shift();
    if (samples.length === 3) {
      try {
        const gate = ingressWindow(w.s.mode, p, samples, parked, w.at);
        if (p.volumeId) {
          const volume = p.volumeId;
          // Do not reserve storage during NLB withdrawal or the 15-minute
          // queue window. Recheck a racing priority request after the lock.
          await w.lock('WAL#' + volume, 'shutdown-volume-' + i);
          if (
            await w.read(
              'check-extension-priority',
              async () => !!(await w.db.get(growthKey(w.s.id, volume))).value,
              deadline,
            )
          ) {
            await w.unlock();
            samples.length = 0;
            continue;
          }
        }
        return { x, gate, next: i + 1 };
      } catch (e) {
        if (!(e instanceof Blocked) || !busy.has(e.code)) throw e;
      }
    }
    if (w.at + 10 >= deadline) break;
    await w.wait(10, deadline);
  }
  throw new Blocked('DRAIN_TIMEOUT');
}
async function withdraw(w: Run, p: StartPermit, deadline: number) {
  const assignments = await captureAssignments(w, p, deadline);
  const x = await inspect(w, p.instanceId, 'egress', 'withdraw', deadline);
  sameProcess(p, x);
  const gate: StopGate = {
    gateDigest: hash(canonical([p.startId, x, assignments])),
    times: [x.sampledAt],
    parked: [],
    assignments,
  };
  await stopUnits(w, 'egress', p, x, gate, deadline);
  return {
    disposition: 'WITHDRAWN' as const,
    gateDigest: gate.gateDigest,
    handoffDigest: await proveWithdrawal(w, assignments, p, deadline),
  };
}
async function shutdown(
  w: Run,
  p: StartPermit,
  hook: boolean,
  parked: Destination[],
  deadline: number,
) {
  let movement: MovingCoverage | undefined, through: string | undefined;
  let start = 0;
  // At most 30 complete windows fit the 90-sample budget. Releasing the WAL
  // lets priority growth proceed while the host remains isolated and leased.
  while (start < 90 && w.at < deadline) {
    const { x, gate: window, next } = await localGate(w, p, parked, deadline, start, movement);
    start = next;
    movement = undefined;
    try {
      const gate = await protectPark(w, p, x, window, deadline, through);
      if ('result' in gate) {
        movement = gate;
        through = gate.result.through;
      } else {
        through = gate.coverage?.through;
        requireEvidence(await isolated(w, p.instanceId, 'ingress', hook), 'DEREGISTRATION_LOST');
        requireEvidence(w.at < deadline, 'DRAIN_TIMEOUT');
        const exited = await stopUnits(w, 'ingress', p, x, gate, w.deadline, deadline);
        const receipt =
          w.s.mode === 'ebs'
            ? await settleDisk(w, p, exited, gate, hook)
            : { disposition: 'PRODUCER_SETTLED' };
        return { ...receipt, gateDigest: gate.gateDigest };
      }
    } catch (e) {
      if (!(e instanceof Blocked && e.code === 'STALE_DRAIN')) throw e;
    }
    await w.read(
      'verify-retryable-window',
      async () => {
        const [writer, stop] = await Promise.all([
          currentUnit(w.db, w.s.id, p.instanceId, 'collector'),
          w.db.get(deployment(w.s.id, 'STOP#' + p.instanceId + '#' + p.startId)),
        ]);
        requireEvidence(!stop.value && isDeepStrictEqual(p, writer), 'WRITER_CHANGED');
        return true;
      },
      deadline,
    );
    if (p.volumeId) await w.unlock();
  }
  throw new Blocked('DRAIN_TIMEOUT');
}
type LocalWindow = { startId: string; instanceId: string; openedAt: number; deadline: number };
async function localDeadline(w: Run, p: StartPermit, role: Role, hook: boolean) {
  const key = operation(w.ref, 'DRAIN_WINDOW#' + w.ref.workId);
  await w.change('open-drain-window', async (now) => {
    const current = await w.db.get<LocalWindow>(key);
    if (current.value) {
      requireEvidence(
        current.value.startId === p.startId && current.value.instanceId === p.instanceId,
        'DRAIN_WINDOW_CONFLICT',
      );
      return [];
    }
    const { policy } = await inventoryOf(w.db, w.s);
    const seconds = policy.drainTimeoutSeconds;
    requireEvidence(
      Number.isSafeInteger(seconds) && seconds > 0 && seconds <= 900,
      'INVALID_DRAIN_POLICY',
    );
    let deadline = Math.min(w.deadline, now + seconds);
    const changes: Change[] = [];
    if (hook) {
      const row = await required<Hook>(
        w.db,
        hookKey({ deploymentId: w.s.id, instanceId: p.instanceId, role, transition: 'terminate' }),
      );
      requireEvidence(
        row.value.phase === 'WAITING' &&
          row.value.attemptId === w.ref.operationId &&
          row.value.role === role,
        'HOOK_MISMATCH',
      );
      deadline = Math.min(deadline, row.value.deadline);
      changes.push(check(row));
    }
    requireEvidence(deadline > now, 'DRAIN_TIMEOUT');
    return [
      ...changes,
      put(current, { instanceId: p.instanceId, startId: p.startId, openedAt: now, deadline }),
    ];
  });
  return w.read('read-drain-window', async (now) => {
    const { value } = await required<LocalWindow>(w.db, key);
    requireEvidence(
      value.startId === p.startId &&
        value.instanceId === p.instanceId &&
        value.deadline > now &&
        value.deadline <= value.openedAt + 900,
      'DRAIN_TIMEOUT',
    );
    return value.deadline;
  });
}
async function runDrain(w: Run) {
  const input = w.input;
  requireEvidence(input.kind === 'drain', 'INVALID_WORK');
  const { instanceId: id, role, hookAttempt } = input;
  const hook = !!hookAttempt;
  if (hook) {
    requireEvidence(hookAttempt === w.ref.operationId && !w.row.parent, 'HOOK_MISMATCH');
    await w.lock('HOST#' + id, 'drain');
  } else {
    requireEvidence(
      w.row.parent &&
        input.targetRevision &&
        w.lease('ROLLOUT').operationId === w.ref.operationId &&
        w.lease('HOST#' + id).operationId === w.ref.operationId,
      'UNAUTHORIZED_STANDBY',
    );
  }
  const { p, parked } = await w.read('locate-writer', async () => {
    const current = await currentUnit(w.db, w.s.id, id, 'collector');
    requireEvidence(
      current?.state === 'RUNNING' && !!current.volumeId === (w.s.mode === 'ebs'),
      'WRITER_UNKNOWN',
    );
    const pending = await w.db.get<Rollout>(pendingKey(w.s.id));
    requireEvidence(
      hook ||
        (pending.value?.operationId === w.ref.operationId &&
          pending.value.revision === input.targetRevision &&
          pending.value.grantsState === 'OPEN'),
      'STALE_STANDBY',
    );
    return {
      p: current,
      parked:
        w.s.mode === 'ebs'
          ? approvedParks(current, pending.value, input.parked, input.targetRevision)
          : [],
    };
  });
  // Standby and the termination wait come after ASG's configured 180-second NLB drain.
  // Allow propagation, then require explicit NotRegistered on BOTH ports, including on recheck.
  const until = w.at + 240;
  for (let retry = 0; !(await isolated(w, id, role, hook)); retry++) {
    requireEvidence(retry < 15, 'DEREGISTRATION_TIMEOUT');
    await w.wait(15, until);
  }
  const deadline = await localDeadline(w, p, role, hook);
  const result =
    role === 'egress'
      ? await withdraw(w, p, deadline)
      : await shutdown(w, p, hook, parked, deadline);
  await w.change('record-handoff', async (now) => {
    const receipt = await w.db.get<DrainReceipt>(
      drainKey(w.s.id, id, w.ref.operationId, hook ? undefined : w.ref.workId),
    );
    if (receipt.value) {
      requireEvidence(receipt.value.gateDigest === result.gateDigest, 'HANDOFF_CONFLICT');
      return [];
    }
    return [
      put(receipt, {
        instanceId: id,
        operationId: w.ref.operationId,
        role,
        revision: p.revision,
        startId: p.startId,
        at: now,
        ...result,
      }),
    ];
  });
  return {
    digest: hook ? hash(canonical(result)) : undefined,
    outcome: w.success('DRAINED', p.revision),
  };
}
export async function drain(w: Run) {
  if (w.input.kind === 'drain' && w.input.disposal) return disposeRetained(w);
  let result;
  try {
    result = await runDrain(w);
  } catch (e) {
    if (
      e instanceof Blocked &&
      w.input.kind === 'drain' &&
      w.input.hookAttempt === w.ref.operationId
    ) {
      await preserveHook(w, hash(canonical([w.ref, e.code])));
    }
    throw e;
  }
  if (result.digest) await completeHook(w, 'DRAINED', result.digest);
  return result.outcome;
}
export const handler = durable('drainCollector', drain);
