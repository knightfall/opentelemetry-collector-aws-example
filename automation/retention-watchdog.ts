import { isDeepStrictEqual } from 'node:util';
import type { StartPermit, Slot } from '../scripts/ubuntu/contract.js';
import { roles } from './admission.js';
import {
  clock,
  ledger,
  matchesExecution,
  sanitized,
  scope,
  stepBudget,
  type Scope,
  type LambdaIdentity,
} from './aws.js';
import {
  Blocked,
  canonical,
  deployment,
  hash,
  identifier,
  instanceId,
  nameFor,
  operationKey,
  requireEvidence,
  workKey,
  type Role,
  type OperationRow,
  type WorkRow,
} from './contracts.js';
import { dispatchGraceSeconds, functionArn, reference, sameDispatch } from './dispatch.js';
import type { DrainReceipt } from './drainCollector.js';
import type { WalRecord } from './growth.js';
import {
  decisionKey,
  hookKey,
  hookTiming,
  type Decision,
  type Hook,
  type HookSelector,
} from './hooks.js';
import { emit } from './metrics.js';
import { blockKey, fence, sweep, visit, type Incident } from './monitor-guard.js';
import { watchServices, type FleetView, type WatchServices } from './monitor-fleet.js';
import { hookStatus } from './monitor-hook-status.js';
import { check, put, required, type Change, type Present, type Store } from './store.js';

type Report = {
  RetainedHosts: number;
  HeartbeatAgeSeconds: number;
  HookIncidents: number;
  RetentionCheckSuccess: number;
};
const hex = (v?: string) => /^[0-9a-f]{64}$/.test(v ?? '');
const ready = (status: unknown) =>
  !!status && typeof status === 'object' && 'accepted' in status && status.accepted === true;

async function evidence(s: Scope, db: Store, h: Hook, decision: Decision, aws: WatchServices) {
  const { value: r, ...receipt } = await required<DrainReceipt>(
    db,
    deployment(s.id, 'DRAIN#' + h.instanceId + '#' + h.attemptId),
    'MISSING_DRAIN',
  );
  const { instanceId: id, operationId, role, startId, revision, at, ...result } = r;
  requireEvidence(
    id === h.instanceId &&
      role === h.role &&
      operationId === h.attemptId &&
      at >= h.startedAt &&
      at <= decision.at &&
      hex(result.gateDigest) &&
      decision.digest === hash(canonical(result)),
    'DRAIN_MISMATCH',
  );
  const [start, slot, exit] = await Promise.all([
    required<StartPermit>(db, deployment(s.id, 'START#' + id + '#' + startId)),
    db.get<Slot>(deployment(s.id, 'SLOT#' + id + '#collector')),
    required<{
      startId: string;
      operationId: string;
      gateDigest: string;
      at: number;
      digest: string;
    }>(db, deployment(s.id, 'EXIT#' + id + '#' + startId)),
  ]);
  requireEvidence(
    start.value.startId === startId &&
      start.value.instanceId === id &&
      start.value.revision === revision &&
      start.value.state === 'STOPPED' &&
      start.value.unit === 'collector' &&
      exit.value.startId === startId &&
      exit.value.operationId === operationId &&
      exit.value.gateDigest === r.gateDigest &&
      exit.value.at >= h.startedAt &&
      exit.value.at <= at &&
      hex(exit.value.digest) &&
      !slot.value,
    'EXIT_UNKNOWN',
  );
  const guards: Change[] = [
    check({ ...receipt, value: r }),
    check(start),
    check(slot),
    check(exit),
  ];
  if (s.mode === 'msk') {
    requireEvidence(
      !r.volumeId &&
        (role === 'egress'
          ? r.disposition === 'WITHDRAWN' && hex(r.handoffDigest)
          : r.disposition === 'PRODUCER_SETTLED'),
      'MSK_HANDOFF_MISSING',
    );
  } else {
    requireEvidence(
      role === 'ingress' &&
        r.volumeId &&
        start.value.volumeId === r.volumeId &&
        (r.disposition === 'PARKED' || r.disposition === 'CLEAN_EMPTY'),
      'BAD_TERMINATION_WAL',
    );
    const wal = await required<WalRecord>(db, deployment(s.id, 'WAL#' + r.volumeId));
    const w = wal.value;
    requireEvidence(
      w.volumeId === r.volumeId &&
        w.owner === id &&
        w.startId === startId &&
        w.revision === revision &&
        w.disposition === r.disposition &&
        w.gateDigest === r.gateDigest &&
        w.journalDigest === r.journalDigest &&
        hex(w.journalDigest) &&
        w.protectedBy === operationId &&
        w.lastDispositionAt &&
        w.lastDispositionAt >= h.startedAt &&
        !w.mount &&
        w.unmountedAt &&
        w.unmountedAt >= w.lastDispositionAt &&
        w.unmountedAt <= at &&
        (await aws.detached(r.volumeId)),
      'UNRESOLVED_WAL',
    );
    guards.push(check(wal));
  }
  return guards;
}

// Only the sealed handler may resolve a lifecycle action. Verification is a separate,
// conditional record after the service confirms both the worker and the transition.
async function reconcileHook(
  s: Scope,
  db: Store,
  row: Present<Hook>,
  view: FleetView,
  aws: WatchServices,
  now: number,
  report: Report,
) {
  const h = row.value;
  const id = h.instanceId;
  requireEvidence(
    h.deploymentId === s.id &&
      h.role === view.role &&
      row.key.sk === hookKey(h).sk &&
      instanceId.safeParse(id).success &&
      identifier.safeParse(h.attemptId).success &&
      h.startedAt <= h.lastHeartbeat &&
      h.lastHeartbeat <= now + 5 &&
      h.maxGap >= 0,
    'INVALID_HOOK',
  );
  const state = view.states.get(id);
  const launch = h.transition === 'launch';
  const waited = state === (launch ? 'Pending:Wait' : 'Terminating:Wait');
  const age = Math.max(h.maxGap, (h.completedAt ?? now) - h.lastHeartbeat);
  report.HeartbeatAgeSeconds = Math.max(report.HeartbeatAgeSeconds, age);
  requireEvidence(
    age <= 60 &&
      !state?.endsWith(':Retained') &&
      h.phase !== 'ABANDONED' &&
      h.phase !== 'MISSED' &&
      h.decision !== 'ABANDON',
    'HOOK_UNSAFE',
  );
  if (h.phase === 'WAITING') {
    const timing = hookTiming(h, now);
    requireEvidence(waited && timing !== 'EXPIRED' && timing !== 'MISSED', 'MISSED_HOOK');
    if (timing === 'DUE') {
      const response = await aws.action({
        kind: 'heartbeat',
        deploymentId: s.id,
        attemptId: h.attemptId,
      });
      requireEvidence(ready(response), 'HEARTBEAT_UNKNOWN');
    }
  } else if (h.phase === 'COMPLETING') {
    // A lost response remains uncertain. Never infer an acknowledgement from fleet size.
    requireEvidence(now < h.deadline && waited && age <= 30, 'HOOK_COMPLETION_UNKNOWN');
    return;
  }
  const ref = reference({ deploymentId: s.id, operationId: h.attemptId });
  const [op, worker] = await Promise.all([
    required<OperationRow>(db, operationKey(ref), 'MISSING_OPERATION'),
    required<WorkRow>(db, workKey(ref), 'MISSING_WORKER'),
  ]);
  const w = worker.value;
  const workflow = launch ? 'refreshCollectors' : 'drainCollector';
  const input = w.input;
  requireEvidence(
    w.workflow === workflow &&
      w.functionArn === functionArn(s, s.id, workflow) &&
      w.executionName === nameFor(s, workflow, ref) &&
      w.payload === JSON.stringify(ref) &&
      !w.parent &&
      w.deploymentId === s.id &&
      w.attempt === ref.attempt &&
      w.operationId === h.attemptId &&
      w.workId === 'root' &&
      (input.kind === 'launch' || input.kind === 'drain') &&
      (input.kind === 'launch') === launch &&
      input.instanceId === id &&
      input.hookAttempt === h.attemptId &&
      input.role === h.role &&
      op.value.deploymentId === s.id &&
      op.value.attempt === ref.attempt &&
      op.value.operationId === h.attemptId &&
      isDeepStrictEqual(input, op.value.request) &&
      w.deadline === op.value.deadline,
    'HOOK_WORKER_IDENTITY',
  );
  let executionArn = w.executionArn;
  if (!executionArn) {
    requireEvidence(
      h.phase === 'WAITING' &&
        op.value.phase === 'RUNNING' &&
        w.phase === 'PREPARED' &&
        w.updatedAt === op.value.startedAt &&
        w.updatedAt >= h.startedAt &&
        w.updatedAt <= now + 5 &&
        w.deadline > now,
      'HOOK_WORKER_IDENTITY',
    );
    if (now - w.updatedAt < dispatchGraceSeconds) return;
    // Invoke can return while discovery is in flight. Re-read the receipt and
    // never turn an old PREPARED snapshot into a permanent deployment incident.
    const candidate = await aws.lookup(w);
    const current = await required<WorkRow>(db, worker.key);
    const acknowledged = current.value.executionArn;
    requireEvidence(
      sameDispatch(w, current.value) && (!candidate || !acknowledged || acknowledged === candidate),
      'HOOK_WORKER_IDENTITY',
    );
    executionArn = acknowledged ?? candidate;
    if (!executionArn) {
      try {
        await fence(
          db,
          s.id,
          {
            at: now,
            instanceId: id,
            operationId: h.attemptId,
            reasonCode: 'HOOK_DISPATCH_UNKNOWN',
          },
          [check(op), check(worker)],
        );
        report.HookIncidents++;
      } catch (error) {
        if (!(error instanceof Blocked && error.code === 'CONFLICT')) throw error;
      }
      return;
    }
  }
  requireEvidence(matchesExecution(w, executionArn), 'HOOK_WORKER_IDENTITY');
  const final = launch
    ? state === 'InService' && view.members.has(id) && view.machines.get(id) === 'running'
    : !state && !view.members.has(id) && view.machines.get(id) === 'terminated';
  const status = await hookStatus(s, db, aws, row, op, worker, executionArn, now, final);
  if (typeof status !== 'string') {
    report.RetentionCheckSuccess = 0;
    if (status.fenced) report.HookIncidents++;
    return;
  }
  if (status === 'RUNNING') {
    requireEvidence(
      (op.value.phase === 'RUNNING' || op.value.phase === 'SUCCEEDED') &&
        w.deadline > now &&
        now - w.updatedAt < 180 &&
        now < h.deadline,
      'STALLED_HOOK_WORKER',
    );
    return;
  }
  if (
    status === 'SUCCEEDED' &&
    w.phase !== 'SUCCEEDED' &&
    (await db.get(worker.key)).stamp !== worker.stamp
  )
    return; // The scheduled pass will verify the committed exit under its new stamp.
  requireEvidence(
    status === 'SUCCEEDED' &&
      op.value.phase === 'SUCCEEDED' &&
      w.phase === 'SUCCEEDED' &&
      w.outcome?.status === 'SUCCEEDED' &&
      h.phase === 'ACKNOWLEDGED' &&
      h.decision === 'CONTINUE' &&
      h.completedAt &&
      h.completedAt < h.deadline &&
      h.completedAt <= now + 5,
    'UNVERIFIED_HOOK_RESULT',
  );
  const decision = await required<Decision>(db, decisionKey(s, h.attemptId));
  const d = decision.value;
  requireEvidence(
    d.attemptId === h.attemptId &&
      d.instanceId === id &&
      d.decision === 'CONTINUE' &&
      d.gate === (launch ? 'LOCAL_READY' : 'DRAINED') &&
      d.at >= h.startedAt &&
      d.at <= h.completedAt &&
      hex(d.digest),
    'HOOK_DECISION_MISMATCH',
  );
  if (!final) {
    requireEvidence(
      now - h.completedAt < 180 && !state?.endsWith(':Retained'),
      'TRANSITION_UNVERIFIED',
    );
    return;
  }
  const proof = launch ? [] : await evidence(s, db, h, d, aws);
  await db.write([
    check(op),
    check(worker),
    check(decision),
    ...proof,
    put(row, { ...h, verified: true, verifiedAt: now }),
  ]);
}

type WatchInventory = { ids: string[]; observedAt: number };
async function monitorRole(
  s: Scope,
  db: Store,
  aws: WatchServices,
  role: Role,
  hooks: Present<Hook>[],
  now: number,
  report: Report,
  refreshing: Set<Role>,
) {
  const past = await db.get<WatchInventory>(deployment(s.id, 'WATCH#' + role));
  const prior = past.value?.ids ?? [];
  const related = hooks.filter((row) => row.value.role === role);
  const active = related.filter((row) => !row.value.verified);
  const view = await aws.inventory(role, [...prior, ...active.map((row) => row.value.instanceId)]);
  const problems: Incident[] = [];
  if (s.mode === 'ebs' && role === 'ingress') {
    // Retain a positive EC2 observation before terminated instances disappear
    // from inventory. This receipt alone never authorizes a detach or replay.
    const departed = [...view.machines].filter(
      ([id, state]) => state === 'terminated' && !view.states.has(id) && !view.members.has(id),
    );
    const failures = await visit(departed, async ([id]) => {
      const row = await db.get(deployment(s.id, 'TERMINATED#' + id));
      if (!row.value)
        await db.write([
          put(row, {
            deploymentId: s.id,
            account: s.account,
            region: s.region,
            instanceId: id,
            role,
            state: 'terminated',
            observedAt: now,
          }),
        ]);
    });
    if (failures) problems.push({ at: now, reasonCode: 'TERMINATION_EVIDENCE' });
  }
  if (view.refreshing && !view.suspended) refreshing.add(role);
  const waits: HookSelector[] = [];
  if (!view.retention) problems.push({ at: now, reasonCode: 'INVALID_RETENTION_POLICY' });
  for (const [id, state] of view.states) {
    if (state.endsWith(':Retained')) {
      report.RetainedHosts++;
      problems.push({ at: now, reasonCode: 'RETAINED_INSTANCE', instanceId: id });
    }
    if (state === 'Pending:Wait' || state === 'Terminating:Wait') {
      waits.push({
        deploymentId: s.id,
        instanceId: id,
        role,
        transition: state === 'Pending:Wait' ? 'launch' : 'terminate',
      });
    }
  }
  // A worker whose initial invoke failed can be rediscovered without creating a second attempt.
  const registrationFailures = await visit(waits, async (selector) => {
    try {
      const found = await db.get<Hook>(hookKey(selector));
      if (found.value) {
        const attempt = found.value.attemptId;
        if (
          found.value.phase !== 'WAITING' ||
          (await db.get(operationKey({ deploymentId: s.id, operationId: attempt }))).value
        )
          return;
      }
      requireEvidence(
        ready(await aws.action({ ...selector, kind: 'discover' })),
        'HOOK_NOT_REGISTERED',
      );
      await required<Hook>(db, hookKey(selector), 'HOOK_NOT_REGISTERED');
    } catch {
      // A simultaneous event delivery may have won the conditional write.
      if (!(await db.get(hookKey(selector))).value)
        problems.push({
          at: now,
          instanceId: selector.instanceId,
          reasonCode: 'MISSED_REGISTRATION',
        });
    }
  });
  const observationFailures = await visit(active, async (row) => {
    try {
      await reconcileHook(s, db, row, view, aws, now, report);
    } catch (error) {
      const current = await db.get<Hook>(row.key);
      // A concurrent receipt or heartbeat has a different stamp. Re-read it before drawing
      // a conclusion from an old snapshot, but never restart the original waiting window.
      if (
        current.stamp !== row.stamp &&
        current.value?.attemptId === row.value.attemptId &&
        (current.value.verified ||
          current.value.phase === 'ACKNOWLEDGED' ||
          (error instanceof Blocked &&
            error.code === 'HEARTBEAT_UNKNOWN' &&
            current.value.phase === 'WAITING' &&
            hookTiming(current.value, now) === 'CURRENT'))
      )
        return;
      problems.push({
        at: now,
        instanceId: row.value.instanceId,
        operationId: row.value.attemptId,
        reasonCode: error instanceof Blocked ? error.code : 'HOOK_OBSERVATION_UNKNOWN',
      });
    }
  });
  const tracked = new Set([...prior, ...view.machines.keys()]);
  for (const id of tracked) {
    if (view.states.has(id)) continue;
    const machine = view.machines.get(id);
    // One EC2 view during a launch may precede membership. Never lose a previously
    // observed member or silently forget an instance tagged for this deployment.
    if (!prior.includes(id) && machine !== 'terminated') continue;
    if (!related.some(({ value: h }) => h.instanceId === id && h.transition === 'terminate')) {
      problems.push({ at: now, instanceId: id, reasonCode: 'UNACCOUNTED_DEPARTURE' });
    }
  }
  if (registrationFailures || observationFailures)
    problems.push({ at: now, reasonCode: 'WATCH_INVENTORY_FAILED' });
  report.HookIncidents += problems.length;
  const failed = await visit(problems, (issue) => fence(db, s.id, issue), 1);
  requireEvidence(failed === 0, 'INCIDENT_RECORD_FAILED');
  const ids = [
    ...new Set([
      ...view.states.keys(),
      ...[...view.machines.keys()].filter((id) => view.machines.get(id) !== 'terminated'),
    ]),
  ].sort();
  requireEvidence(ids.length <= 1024, 'INVENTORY_LIMIT');
  if (!past.value || canonical(past.value.ids) !== canonical(ids)) {
    try {
      await db.write([put(past, { ids, observedAt: now })]);
    } catch (error) {
      if (!(error instanceof Blocked && error.code === 'CONFLICT')) throw error;
    }
  }
}

export async function watch(s: Scope, db: Store, aws: WatchServices, now: number) {
  const report: Report = {
    RetainedHosts: 0,
    HeartbeatAgeSeconds: 0,
    HookIncidents: 0,
    RetentionCheckSuccess: 1,
  };
  const hooks = await db.list<Hook>(deployment(s.id, '').pk, 'HOOK#', 4096);
  requireEvidence(
    hooks.every((h) => roles(s).includes(h.value.role)),
    'UNKNOWN_HOOK_ROLE',
  );
  const refreshing = new Set<Role>();
  const failures = await visit(roles(s), (role) =>
    monitorRole(s, db, aws, role, hooks, now, report, refreshing),
  );
  // An incident on one fleet must stop a concurrent refresh on the other as well.
  const blocked = failures || report.HookIncidents || (await db.get(blockKey(s.id))).value;
  const suspensionFailures = blocked
    ? await visit([...refreshing], (role) => aws.suspend(role))
    : 0;
  requireEvidence(!failures && !suspensionFailures, 'RETENTION_CHECK_FAILED');
  return report;
}

export function handler(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'retention-watchdog');
    const parsed = sweep.safeParse(event);
    requireEvidence(parsed.success && parsed.data.deploymentId === s.id, 'INVALID_WATCH_TRIGGER');
    const db = ledger(s);
    try {
      const report = await stepBudget.run(Date.now() + 50000, () =>
        watch(s, db, watchServices(s), clock()),
      );
      await emit(s, report);
      return report;
    } catch {
      await Promise.allSettled([
        fence(db, s.id, { at: clock(), reasonCode: 'RETENTION_CHECK_FAILED' }),
        emit(s, { RetentionCheckSuccess: 0, HookIncidents: 1 }),
      ]);
      throw new Blocked('RETENTION_CHECK_FAILED');
    }
  });
}
