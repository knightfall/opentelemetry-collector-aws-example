import { isDeepStrictEqual } from 'node:util';
import type { HostInspection, StartPermit } from '../scripts/ubuntu/contract.js';
import {
  Blocked,
  canonical,
  hash,
  operationKey,
  requireEvidence,
  type OperationRow,
  type Role,
} from './contracts.js';
import { sameProcess, targets } from './drain.js';
import { drainKey, type DrainReceipt } from './drainCollector.js';
import { enrollKey, type Enrollment } from './enrollment.js';
import { sameRoutes } from './fences.js';
import {
  activeHost,
  atRest,
  liveFleet,
  stableFleet,
  type Member,
  type FleetState,
} from './fleet-state.js';
import { approveHost } from './grants.js';
import { readyGroups } from './group-health.js';
import type { WalRecord } from './growth.js';
import { hookKey, decisionKey, type Hook, type Decision } from './hooks.js';
import { preserveId } from './monitor-wal.js';
import { protectedRecord, type Source } from './recovery-storage.js';
import { grantKey, currentUnit, type GrantRecord } from './registry.js';
import { releaseHealth } from './release-health.js';
import type { Run } from './runtime.js';
import { preservationReady, verifyOpen, walKey } from './shutdown.js';
import { inspect } from './ssm.js';
import type { StartPlan } from './start.js';
import { required } from './store.js';

export function servingProcess(
  role: Role,
  p: StartPermit,
  f: StartPermit | null,
  x: HostInspection,
  plan: StartPlan,
) {
  sameProcess(p, x);
  requireEvidence(
    p.state === 'RUNNING' &&
      p.revision === plan.revision &&
      p.graphDigest === plan.graphDigest &&
      sameRoutes(p.routes, plan.routes) &&
      x.collector.ready &&
      x.collector.slot?.state === 'RUNNING' &&
      x.collector.slot.startId === p.startId &&
      x.collector.installedRevision === plan.revision &&
      (role !== 'ingress' || x.admission),
    'HOST_NOT_CONVERGED',
  );
  if (plan.forwarder) {
    requireEvidence(
      f &&
        f.graphDigest === plan.forwarder &&
        f.revision === plan.revision &&
        f.state === 'RUNNING' &&
        x.forwarder.ready &&
        x.forwarder.slot?.startId === f.startId,
      'FORWARDER_UNVERIFIED',
    );
    sameProcess(f, x);
  } else
    requireEvidence(
      !f &&
        !x.forwarder.pid &&
        ['ABSENT', 'STOPPED'].includes(x.forwarder.state) &&
        x.forwarder.slot === null &&
        x.forwarder.queuedJob === false &&
        x.forwarder.listeners?.length === 0,
      'UNEXPECTED_FORWARDER',
    );
  if (p.volumeId)
    requireEvidence(
      p.markerVerdict === 'PASS' && p.schemaDigest === plan.schema,
      'MARKERS_UNVERIFIED',
    );
  else {
    const sender = x.drain?.sender;
    requireEvidence(
      !x.mount &&
        sender &&
        sender.handshake &&
        sender.startId === p.startId &&
        !sender.gap &&
        sender.generation === p.invocationId &&
        !sender.sealed &&
        !sender.unknown,
      'UNVERIFIED_SENDER',
    );
  }
}
export async function verifyMember(
  w: Run,
  member: Member,
  role: Role,
  plan: StartPlan,
  label: string,
  retiring: readonly import('../scripts/ubuntu/contract.js').Destination[] = [],
  removal?: 'a' | 'b',
) {
  const id = member.id;
  const x = await inspect(w, id, role, label);
  const result = await w.read('reconcile-host', async (now) => {
    const [p, f, enrollment] = await Promise.all([
      currentUnit(w.db, w.s.id, id, 'collector'),
      currentUnit(w.db, w.s.id, id, 'forwarder'),
      required<Enrollment>(w.db, enrollKey(w.s.id, id)),
    ]);
    const e = enrollment.value;
    requireEvidence(
      p &&
        x.sampledAt >= now - 15 &&
        e.phase === 'REGISTERED' &&
        e.starts?.collector === p.startId &&
        e.revision === p.revision &&
        e.bootId === x.bootId &&
        e.role.endsWith('-' + role) &&
        e.az === member.zone &&
        e.templateId === member.template &&
        e.templateVersion === member.version &&
        activeHost(member),
      'HOST_IDENTITY',
    );
    servingProcess(role, p, f, x, plan);
    if (p.volumeId) {
      verifyOpen(p, (await required<WalRecord>(w.db, walKey(w.s.id, p.volumeId))).value, x);
      if (removal) await preservationReady(w, p, x, removal, now);
    } else requireEvidence(!removal || w.s.mode !== 'ebs', 'PRESERVATION_UNVERIFIED');
    if (role === 'ingress') requireEvidence(await targets(w.s, id, true), 'LISTENER_UNHEALTHY');
    return p;
  });
  if (role === 'egress') {
    // Withdrawing groups are proved independently by drainCollector. A joining
    // health test for those groups would require the forbidden route to reopen.
    const continuing = result.routes.filter((r) => !retiring.includes(r));
    requireEvidence(continuing.includes('main'), 'NO_DELIVERY_ROUTE');
    await readyGroups(w, { ...result, routes: continuing }, w.at + 180);
  }
  return result;
}
async function hookEvidence(
  w: Run,
  id: string,
  role: Role,
  transition: 'launch' | 'terminate',
  since: number,
  now: number,
) {
  const hook = await w.db.get<Hook>(
    hookKey({ deploymentId: w.s.id, instanceId: id, role, transition }),
  );
  const h = hook.value;
  if (!h) return null;
  requireEvidence(
    h.deploymentId === w.s.id &&
      h.role === role &&
      h.instanceId === id &&
      h.transition === transition &&
      h.maxGap <= 60 &&
      !['ABANDONED', 'MISSED'].includes(h.phase) &&
      h.startedAt >= since - 3,
    'HOOK_NOT_HEALTHY',
  );
  if (h.phase !== 'ACKNOWLEDGED' || (transition === 'terminate' && !h.verified)) return null;
  const [decision, operation] = await Promise.all([
    required<Decision>(w.db, decisionKey(w.s, h.attemptId)),
    required<OperationRow>(w.db, operationKey({ deploymentId: w.s.id, operationId: h.attemptId })),
  ]);
  requireEvidence(
    h.decision === 'CONTINUE' &&
      h.completedAt &&
      h.completedAt <= now &&
      h.completedAt < h.deadline &&
      decision.value.instanceId === id &&
      decision.value.attemptId === h.attemptId &&
      decision.value.decision === 'CONTINUE' &&
      decision.value.gate === (transition === 'launch' ? 'LOCAL_READY' : 'DRAINED') &&
      !['BLOCKED', 'FAILED'].includes(operation.value.phase),
    'DISPOSITION_UNVERIFIED',
  );
  return operation.value.phase === 'SUCCEEDED' ? h.attemptId : null;
}
// Preservation completes while the original is PARKED. RETAINED belongs
// to a separately approved recovery and cannot satisfy a retirement.
async function preserved(w: Run, wal: Source, now: number) {
  const operationId = preserveId(w.s, wal);
  const { value: op } = await w.db.get<OperationRow>(
    operationKey({ deploymentId: w.s.id, operationId }),
  );
  if (!op || op.phase === 'RUNNING') return false;
  requireEvidence(
    op.phase === 'SUCCEEDED' &&
      op.operationId === operationId &&
      op.deploymentId === w.s.id &&
      op.request.kind === 'preserve' &&
      op.request.instanceId === wal.owner &&
      op.request.volumeId === wal.volumeId &&
      op.outcome?.operationId === operationId &&
      op.outcome.workId === 'root' &&
      op.outcome.phase === 'PRESERVED' &&
      op.outcome.status === 'SUCCEEDED' &&
      op.outcome.observedRevision === wal.revision &&
      wal.preservationId === operationId &&
      wal.writerFence === 'ORDERLY' &&
      !wal.recoveryStatus &&
      !wal.lastRecovery &&
      wal.parked.length &&
      wal.parked.every((r) => r === 'a' || r === 'b') &&
      wal.snapshotId &&
      wal.lockExpiresAt &&
      wal.lockExpiresAt > now,
    'PRESERVATION_UNCONFIRMED',
  );
  const row = await protectedRecord(
    w,
    {
      ...wal,
      snapshotId: wal.snapshotId,
      lockExpiresAt: wal.lockExpiresAt,
    },
    now,
  );
  requireEvidence(
    isDeepStrictEqual(row.value, wal) && (await w.db.get(row.key)).stamp === row.stamp,
    'PRESERVATION_CHANGED',
  );
  return true;
}

export async function retired(w: Run, id: string, role: Role, since: number, limit: number) {
  for (let i = 0; i < 240; i++) {
    const done = await w.read(
      'prove-retirement',
      async (now) => {
        const attempt = await hookEvidence(w, id, role, 'terminate', since, now);
        if (!attempt) return null;
        const [row, collector, forwarder] = await Promise.all([
          required<DrainReceipt>(w.db, drainKey(w.s.id, id, attempt)),
          currentUnit(w.db, w.s.id, id, 'collector'),
          currentUnit(w.db, w.s.id, id, 'forwarder'),
        ]);
        const r = row.value;
        requireEvidence(
          !collector &&
            !forwarder &&
            r.instanceId === id &&
            r.role === role &&
            r.operationId === attempt &&
            r.at >= since - 3 &&
            r.gateDigest,
          'RETAINED_HOST',
        );
        if (w.s.mode === 'ebs') {
          requireEvidence(
            r.volumeId && r.journalDigest && ['CLEAN_EMPTY', 'PARKED'].includes(r.disposition),
            'UNKNOWN_WAL',
          );
          const wal = (await required<Source>(w.db, walKey(w.s.id, r.volumeId))).value;
          requireEvidence(
            wal.owner === id &&
              wal.volumeId === r.volumeId &&
              wal.revision === r.revision &&
              wal.disposition === r.disposition &&
              wal.unmountedAt &&
              wal.unmountedAt <= r.at &&
              wal.startId === r.startId &&
              wal.gateDigest === r.gateDigest &&
              wal.journalDigest === r.journalDigest &&
              wal.protectedBy === attempt &&
              !wal.mount,
            'UNKNOWN_WAL',
          );
          if (r.disposition === 'PARKED') {
            if (!(await preserved(w, wal, now))) return null;
          } else requireEvidence(wal.parked.length === 0, 'UNKNOWN_WAL');
        } else
          requireEvidence(
            role === 'ingress'
              ? r.disposition === 'PRODUCER_SETTLED'
              : r.disposition === 'WITHDRAWN' && r.handoffDigest,
            'BROKER_UNCONFIRMED',
          );
        return hash(canonical(r));
      },
      limit,
    );
    if (done) return done;
    await w.wait(15, limit);
  }
  throw new Blocked('RETIREMENT_UNRESOLVED');
}

export async function grantLaunch(
  w: Run,
  m: Member,
  role: Role,
  plan: StartPlan,
  since: number,
  serving: boolean,
) {
  const op = w.ref.operationId;
  const action = await w.read('check-replacement', async (now) => {
    const [grant, enroll] = await Promise.all([
      w.db.get<GrantRecord>(grantKey(w.s.id, op, m.id, role)),
      w.db.get<Enrollment>(enrollKey(w.s.id, m.id)),
    ]);
    const e = enroll.value;
    if (grant.value?.phase === 'APPROVED' || grant.value?.phase === 'COMPLETE') {
      requireEvidence(
        e &&
          grant.value.launchAttempt === e.operationId &&
          grant.value.bootId === e.bootId &&
          grant.value.revision === plan.revision,
        'GRANT_REUSED',
      );
      if (grant.value.phase === 'COMPLETE') return { state: 'complete' } as const;
      const attempt = await hookEvidence(w, m.id, role, 'launch', since, now);
      if (!attempt || !activeHost(m)) return { state: 'waiting' } as const;
      requireEvidence(
        attempt === e.operationId &&
          e.phase === 'REGISTERED' &&
          (role === 'egress' || (await targets(w.s, m.id, true))),
        'LAUNCH_UNVERIFIED',
      );
      return { state: 'registered' } as const;
    }
    if (!e) return { state: 'waiting' } as const;
    const hook = await required<Hook>(
      w.db,
      hookKey({ deploymentId: w.s.id, instanceId: m.id, role, transition: 'launch' }),
    );
    requireEvidence(
      ['ENROLLING', 'PREPARED'].includes(e.phase) &&
        (m.state === 'Pending' || m.state === 'Pending:Wait') &&
        e.instanceId === m.id &&
        e.role === w.s.mode + '-' + role &&
        e.az === m.zone &&
        e.templateId === m.template &&
        e.templateVersion === m.version &&
        e.revision === plan.revision &&
        e.graphDigest === plan.graphDigest &&
        !e.previousBootId &&
        hook.value.deploymentId === w.s.id &&
        hook.value.instanceId === m.id &&
        hook.value.role === role &&
        hook.value.transition === 'launch' &&
        hook.value.attemptId === e.operationId &&
        hook.value.maxGap <= 60 &&
        hook.value.deadline > now &&
        hook.value.phase === 'WAITING' &&
        hook.value.startedAt >= since - 3 &&
        hook.value.lastHeartbeat >= now - 60 &&
        hook.value.lastHeartbeat <= now + 3 &&
        e.expiresAt > now + 60,
      'LAUNCH_NOT_APPROVED',
    );
    // Enrollment can advance after the fleet snapshot. Only the caller's
    // next bounded inventory poll may establish Pending:Wait for this host.
    if (e.phase === 'ENROLLING') return { state: 'waiting' } as const;
    requireEvidence(e.bootId, 'LAUNCH_NOT_APPROVED');
    if (m.state === 'Pending') return { state: 'waiting' } as const;
    return { state: 'approve', e, bootId: e.bootId } as const;
  });
  if (action.state !== 'approve') return action.state;
  await releaseHealth(w, serving);
  const e = action.e;
  await approveHost(w, {
    id: m.id,
    role,
    templateId: m.template,
    templateVersion: m.version,
    bootId: action.bootId,
    revision: plan.revision,
    routeGeneration: e.routeGeneration,
    approvalId: w.id('grant-' + role + '-' + m.id),
    units: e.units,
    launchAttempt: e.operationId,
    expiresAt: e.expiresAt,
  });
  return 'waiting' as const;
}

export async function convergence(
  w: Run,
  role: Role,
  plan: StartPlan,
  label: string,
  desired: number,
  template: { id: string; version: number },
  minimum: number,
  removal?: 'a' | 'b',
) {
  const fleet = await stableFleet(w, role);
  requireEvidence(
    fleet.desired === desired &&
      fleet.min === minimum &&
      isDeepStrictEqual(fleet.template, template) &&
      fleet.members.every((m) => m.template === template.id && m.version === template.version),
    'FLEET_NOT_CONVERGED',
  );
  const starts: object[] = [];
  for (const member of fleet.members) {
    await w.lock('HOST#' + member.id, label + '-' + member.id);
    const p = await verifyMember(w, member, role, plan, label + '-' + member.id, [], removal);
    starts.push([p.instanceId, p.startId, p.bootId, p.revision, p.graphDigest, p.volumeId ?? null]);
    await w.unlock();
  }
  await w.read('recheck-membership', async () => {
    const after = await liveFleet(w.s, role);
    atRest(after);
    requireEvidence(isDeepStrictEqual(fleet, after), 'FLEET_CHANGED');
    return true;
  });
  return hash(canonical({ role, fleet, starts }));
}
export async function bake(w: Run, expected: FleetState, seconds: number, canary?: string) {
  const until = w.at + seconds;
  for (let poll = 0; poll < Math.ceil(seconds / 15) + 2; poll++) {
    await releaseHealth(w);
    await w.read('canary-health', async () => {
      const view = await liveFleet(w.s, expected.role);
      requireEvidence(isDeepStrictEqual(expected, view), 'MEMBERSHIP_CHANGED');
      if (expected.role === 'ingress') {
        const health = await Promise.all(view.members.map((m) => targets(w.s, m.id, true)));
        const lost = view.members.filter((_, index) => !health[index]);
        const isolated = canary && lost.length === 1 && lost[0]?.id === canary;
        requireEvidence(!lost.length, isolated ? 'CANARY_UNHEALTHY' : 'TARGET_LOSS');
      }
      return true;
    });
    if (w.at >= until) return;
    await w.wait(15);
  }
  throw new Blocked('BAKE_INCOMPLETE');
}
