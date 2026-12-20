import { reconciliationDigest } from '../scripts/ubuntu/wal-reconciliation.js';
import { reconciliationFor } from './recovery-overlap.js';
import { isDeepStrictEqual } from 'node:util';
import type {
  Destination,
  Grant,
  Pending,
  Routes,
  Slot,
  StartPermit,
  Unit,
} from '../scripts/ubuntu/contract.js';
import { matchesSourceWriter, recoveryCredentialDigest } from '../scripts/ubuntu/contract.js';
import { recoveryApprovalKey, type RecoveryApproval } from './recovery-approval.js';
import type { ReleaseRow } from '../lib/releases/register.js';
import { registeredPin } from '../lib/releases/wal-lock.js';
import type { Installed } from './configureInventory.js';
import {
  matchesOriginalWriter,
  recoveryEvidenceDigest,
  writerBindingDigest,
  type Source,
  type Worker,
  type Copy,
} from './recovery-state.js';
import type { Selection } from './recovery-evidence.js';
import {
  canonical,
  deployment,
  hash,
  operation,
  releaseKey,
  requireEvidence,
  type Role,
} from './contracts.js';
import type { Lock } from './leases.js';
import type { WalRecord } from './growth.js';
import { check, put, remove, required, type Change, type Store } from './store.js';

export const slotKey = (id: string, host: string, unit: Unit) =>
  deployment(id, 'SLOT#' + host + '#' + unit);
export const startKey = (id: string, host: string, startId: string) =>
  deployment(id, 'START#' + host + '#' + startId);
export const grantKey = (id: string, op: string, host: string, role: Role) =>
  deployment(id, 'GRANT#' + op + '#' + role + '#' + host);
export type GrantRecord = Grant & {
  launchAttempt?: string;
  consumed?: Partial<Record<Unit, string>>;
};
export type Rollout = Pending & {
  joining?: { routeGeneration: number; openedAt: number; expiresAt: number };
  strategy: 'bootstrap' | 'ssm' | 'instance-refresh';
  disabled: Destination[];
  approved: Destination[];
  validUntil?: number;
  previousRoutes?: Destination[];
  role?: Role;
  overrideEnabled?: boolean;
  variant?: string;
  rollback?: boolean;
  originalVersion?: number;
  inventoryDigest: string;
  granted?: string[];
  targetRevision?: string;
  targetVersion?: number;
  targetTemplate?: string;
  allowance?: number;
  oldHosts?: string[];
};
export const routeKey = (id: string) => deployment(id, 'ROUTES');
export const pendingKey = (id: string) => deployment(id, 'PENDING');

export async function currentUnit(db: Store, id: string, host: string, unit: Unit) {
  const slot = await db.get<Slot>(slotKey(id, host, unit));
  if (!slot.value) return null;
  const p = await required<StartPermit>(
    db,
    startKey(id, host, slot.value.startId),
    'UNRESOLVED_SLOT',
  );
  requireEvidence(
    slot.value.instanceId === host &&
      slot.value.unit === unit &&
      p.value.instanceId === host &&
      p.value.unit === unit &&
      p.value.startId === slot.value.startId &&
      p.value.state === slot.value.state,
    'SLOT_MISMATCH',
  );
  return p.value;
}

function slotOf(p: StartPermit): Slot {
  return { unit: p.unit, instanceId: p.instanceId, state: p.state, startId: p.startId };
}
export async function startAuthority(
  db: Store,
  id: string,
  p: StartPermit,
  now: number,
  role: Role,
  ownRollout: boolean,
  consume: boolean,
) {
  const pending = await db.get<Rollout>(pendingKey(id));
  const incident = await db.get(deployment(id, 'BLOCK'));
  requireEvidence(!incident.value, 'RECOVERY_REQUIRED');
  const guards: Change[] = [check(pending), check(incident)];
  if (!pending.value) {
    requireEvidence(!p.approvalId && !p.rolloutGeneration && !p.grantGeneration, 'STALE_GRANT');
    return guards;
  }
  const gate = pending.value;
  const rollout = await required<Lock>(db, deployment(id, 'LOCK#ROLLOUT'));
  const op = p.rolloutOperationId ?? p.operationId;
  requireEvidence(
    gate.grantsState === 'OPEN' &&
      gate.generation === p.rolloutGeneration &&
      gate.operationId === op &&
      (!gate.validUntil || gate.validUntil > now) &&
      gate.grantGeneration === p.grantGeneration &&
      rollout.value.owner === op &&
      rollout.value.generation === gate.generation &&
      (rollout.value.expiresAt ?? 0) > now + 60,
    'LAUNCH_GATE_CLOSED',
  );
  if (!ownRollout) guards.push(check(rollout, now + 60));
  const grant = await required<GrantRecord>(db, grantKey(id, op, p.instanceId, role));
  const g = grant.value;
  requireEvidence(
    g.phase === 'APPROVED' &&
      g.operationId === op &&
      (g.launchAttempt ? g.launchAttempt === p.operationId : op === p.operationId) &&
      p.approvalId === g.approvalId &&
      g.bootId === p.bootId &&
      g.instanceId === p.instanceId &&
      g.role === role &&
      g.revision === p.revision &&
      g.routeGeneration === p.routeGeneration &&
      g.grantGeneration === p.grantGeneration &&
      g.expiresAt > now &&
      g.units.includes(p.unit),
    'GRANT_BINDING',
  );
  const used = g.consumed?.[p.unit];
  if (consume) {
    requireEvidence(!used, 'GRANT_USED');
    guards.push(put(grant, { ...g, consumed: { ...g.consumed, [p.unit]: p.startId } }));
  } else {
    requireEvidence(used === p.startId, 'GRANT_REPLACED');
    guards.push(check(grant));
  }
  return guards;
}

// Reconciliation must observe the same frozen authority as a new reservation.
// In particular an unresolved STARTING slot cannot survive a route revocation.
export async function replayReservation(
  db: Store,
  id: string,
  p: StartPermit,
  policy: Routes,
  existing: boolean,
) {
  const { instanceId, unit, operationId, startId } = p;
  const opened = existing && unit === 'collector';
  const recovery = await required<Worker>(db, deployment(id, 'RECOVERY#' + instanceId));
  const r = recovery.value;
  const routes = (Object.keys(r.destinations ?? {}) as Destination[]).sort();
  const expected = routes.filter((route) => unit === 'collector' || route !== 'main');
  requireEvidence(
    policy.phase === 'OPEN' &&
      r.authorized &&
      (opened
        ? r.phase === 'OPEN' && r.startId === startId
        : r.phase === 'REPLAY_READY' && !r.startId) &&
      r.instanceId === instanceId &&
      r.operationId === operationId &&
      r.approvalId &&
      r.authorizationRevision &&
      r.authorizationDigest &&
      r.readerDigest &&
      r.manifestDigest &&
      r.templateId &&
      r.templateVersion &&
      r.generation &&
      r.expiresAt >= p.expiresAt &&
      r.hostGeneration === p.hostGeneration &&
      r.recoveryGeneration === p.recoveryGeneration &&
      r.routeGeneration === p.routeGeneration &&
      r.bootId === p.bootId &&
      r.revision === p.revision &&
      r.copyGeneration === p.volumeGeneration &&
      r.filesystemUuid === p.filesystemUuid &&
      r.replayVolumeId &&
      r.replayVolumeId === p.volumeId &&
      r.inspectionVolumeId &&
      r.sourceVolumeId &&
      new Set([r.inspectionVolumeId, r.replayVolumeId, r.sourceVolumeId]).size === 3 &&
      r.inspectionDigest &&
      r.inspectionDigest === p.baselineRef &&
      r.queues?.length &&
      r.replayConfig?.key ===
        'recovery/' + id + '/' + operationId + '/' + p.volumeId + '/collector.yaml' &&
      r.replayConfig.versionId &&
      r.replayConfig.versionId !== 'null' &&
      (unit === 'collector' ? r.replayConfig.sha256 : r.forwarderDigest) === p.graphDigest &&
      r.credentialDigest &&
      r.credentialDigest === p.credentialDigest &&
      recoveryCredentialDigest(r) === p.credentialDigest &&
      isDeepStrictEqual(expected, [...p.routes].sort()) &&
      routes.every((route) => policy.allowed.some((v) => v === route)),
    'REPLAY_FENCED',
  );
  const [source, inspection, copy, approved, audit, inventory, authorizer] = await Promise.all([
    required<Source>(db, deployment(id, 'WAL#' + r.sourceVolumeId)),
    required<Copy>(db, deployment(id, 'WAL#' + r.inspectionVolumeId)),
    required<Copy>(db, deployment(id, 'WAL#' + r.replayVolumeId)),
    required<RecoveryApproval>(db, recoveryApprovalKey(id, r.approvalId)),
    required<{
      inspectionVolumeId: string;
      snapshotId: string;
      sourceVolumeId: string;
      selection: Selection;
    }>(db, operation({ deploymentId: id, operationId }, 'INSPECTION')),
    required<Installed>(db, deployment(id, 'INVENTORY')),
    required<ReleaseRow>(db, releaseKey(id, r.authorizationRevision)),
  ]);
  const config = inventory.value,
    release = authorizer.value;
  requireEvidence(
    config.id === id &&
      config.mode === 'ebs' &&
      config.replay?.templateId === r.templateId &&
      config.replay.version === r.templateVersion &&
      config.replay.generation === r.generation &&
      config.fleets.ingress.templateGeneration === r.generation &&
      release.deploymentId === id &&
      release.durability === 'ebs' &&
      release.candidate.revision === r.authorizationRevision &&
      release.candidate.sha256 === r.authorizationDigest &&
      release.approvalExpiresAt >= r.expiresAt &&
      routes.every(
        (route) =>
          release.eligible.includes(route) &&
          release.destinations[route] === r.destinations?.[route] &&
          release.credentialRefs[route] === r.credentialRefs?.[route] &&
          release.credentialVersions[route] === r.credentialVersions?.[route],
      ),
    'REPLAY_AUTHORIZATION_DRIFT',
  );
  const a = approved.value,
    j = audit.value;
  requireEvidence(
    !a.preserveOnly &&
      a.deploymentId === id &&
      hash(canonical(j)) === r.inspectionBinding &&
      a.operationId === operationId &&
      a.approvalId === r.approvalId &&
      a.volumeId === r.sourceVolumeId &&
      a.expiresAt >= r.expiresAt &&
      a.routeGeneration === p.routeGeneration &&
      a.revision === p.revision &&
      a.manifestDigest === r.manifestDigest &&
      a.readerDigest === r.readerDigest &&
      a.deliveryProofDigest === r.deliveryProofDigest &&
      isDeepStrictEqual(reconciliationFor(j.selection), r.reconcile) &&
      (r.reconcile
        ? r.reconciledDigest === reconciliationDigest(r)
        : r.reconciledDigest === undefined) &&
      a.authorizationRevision === r.authorizationRevision &&
      a.authorizationDigest === r.authorizationDigest &&
      routes.every((route) => a.routes.some((v) => v === route)) &&
      j.inspectionVolumeId === r.inspectionVolumeId &&
      j.snapshotId === r.snapshotId &&
      j.sourceVolumeId === r.sourceVolumeId &&
      j.selection.inspectionDigest === r.inspectionDigest &&
      isDeepStrictEqual(j.selection.queues, r.queues) &&
      isDeepStrictEqual([...j.selection.roles].sort(), routes),
    'REPLAY_SCOPE_CHANGED',
  );
  const s = source.value,
    i = inspection.value,
    d = copy.value;
  requireEvidence(
    [s, i, d].every(
      (v) =>
        v.protectedBy === operationId &&
        v.snapshotId === r.snapshotId &&
        v.az === r.az &&
        v.uuid === p.filesystemUuid &&
        v.queueGeneration === p.queueGeneration &&
        v.revision === p.revision,
    ) &&
      s.volumeId === r.sourceVolumeId &&
      !s.sourceVolumeId &&
      !s.purpose &&
      !s.mount &&
      s.disposition === 'RETAINED' &&
      s.recoveryStatus === 'RECOVERING' &&
      s.startId &&
      s.startId === a.startId &&
      matchesSourceWriter(s, r) &&
      s.releaseDigest === r.manifestDigest &&
      s.lockExpiresAt &&
      s.lockExpiresAt >= r.expiresAt &&
      [i, d].every((v) => v.owner === instanceId && v.sourceVolumeId === s.volumeId) &&
      i.volumeId === r.inspectionVolumeId &&
      i.purpose === 'INSPECT' &&
      i.disposition === 'HELD' &&
      i.unmountedAt &&
      !i.mount &&
      i.journalDigest === r.inspectionDigest,
    'SOURCE_NOT_FENCED',
  );
  const [writer, historical, baseline] = await Promise.all([
    required<StartPermit>(db, startKey(id, s.owner, s.startId)),
    r.revision === r.authorizationRevision
      ? authorizer
      : required<ReleaseRow>(db, releaseKey(id, r.revision)),
    required<{ writerDigest: string }>(
      db,
      operation({ deploymentId: id, operationId }, 'BASELINE'),
    ),
  ]);
  const record = historical.value;
  const { walRuntime } = record;
  const pin = registeredPin(walRuntime);
  requireEvidence(
    record.deploymentId === id &&
      record.durability === 'ebs' &&
      record.candidate.revision === r.revision &&
      record.candidate.sha256 === r.manifestDigest &&
      recoveryEvidenceDigest(a, baseline.value) === r.evidenceBinding &&
      baseline.value.writerDigest === writerBindingDigest(record, writer.value.graphDigest) &&
      (!walRuntime || walRuntime.reader.sha256 === r.readerDigest) &&
      writer.value.state === 'STOPPED' &&
      matchesOriginalWriter(s, writer.value, walRuntime !== undefined, {
        releaseDigest: r.manifestDigest,
        binaryDigest: pin.collector.binarySha256,
        readerDigest: r.readerDigest,
      }),
    'WRITER_MISMATCH',
  );
  requireEvidence(
    d.purpose === 'REPLAY' &&
      d.volumeId === p.volumeId &&
      !d.parked.length &&
      !d.unmountedAt &&
      (opened
        ? d.disposition === 'OPEN' && d.startId === startId
        : d.disposition === 'REPLAY_ATTACHED' && !d.startId) &&
      d.mountPhase === 'READY' &&
      d.mount?.writable &&
      !d.mount.creation &&
      p.volumeGeneration &&
      d.mount.volumeGeneration === (r.reconcile ? r.replayMountGeneration : p.volumeGeneration) &&
      d.mount.bootId === p.bootId &&
      d.mount.volumeId === p.volumeId &&
      d.mount.filesystemUuid === p.filesystemUuid,
    'UNSAFE_REOPEN',
  );
  const change = !existing && unit === 'collector';
  return [
    check(source),
    check(writer),
    check(baseline),
    ...(r.revision === r.authorizationRevision ? [] : [check(historical)]),
    check(inventory),
    check(authorizer),
    check(inspection),
    check(audit),
    check(approved, p.expiresAt - 1),
    change ? put(recovery, { ...r, phase: 'OPEN', startId }) : check(recovery, p.expiresAt - 1),
    change ? put(copy, { ...d, disposition: 'OPEN', startId }) : check(copy),
  ];
}

export async function reserveUnit(db: Store, id: string, p: StartPermit, now: number) {
  const { instanceId, unit, startId } = p;
  const [policy, slot, start, challenge] = await Promise.all([
    required<Routes>(db, routeKey(id)),
    db.get<Slot>(slotKey(id, instanceId, unit)),
    db.get<StartPermit>(startKey(id, instanceId, startId)),
    db.get(
      deployment(id, 'CHALLENGE#' + hash(JSON.stringify([instanceId, p.bootId, p.challenge]))),
    ),
  ]);
  if (start.value) {
    requireEvidence(
      isDeepStrictEqual(start.value, p) &&
        isDeepStrictEqual(slot.value, slotOf(p)) &&
        p.expiresAt > now,
      'START_CONFLICT',
    );
    if (!p.recoveryGeneration) return [];
    requireEvidence(isDeepStrictEqual(challenge.value, { startId }), 'CHALLENGE_CHANGED');
  } else
    requireEvidence(
      !slot.value &&
        !challenge.value &&
        p.state === 'STARTING' &&
        p.expiresAt > now &&
        p.expiresAt <= now + 120 &&
        /^[a-f0-9]{64}$/.test(p.challenge) &&
        /^[a-f0-9]{64}$/.test(p.graphDigest),
      'BUSY_SLOT',
    );
  const routes = policy.value;
  requireEvidence(
    routes.routeGeneration === p.routeGeneration &&
      p.routes.length &&
      p.routes.every((r) => routes.allowed.includes(r)) &&
      new Set(p.routes).size === p.routes.length,
    'ROUTE_FENCED',
  );
  const changes: Change[] = [
    check(policy),
    put(challenge, { startId }),
    put(start, p),
    put(slot, slotOf(p)),
  ];
  if (p.recoveryGeneration) {
    const guards = await replayReservation(db, id, p, routes, !!start.value);
    return start.value ? [] : [...changes, ...guards];
  }
  if (p.volumeId) {
    const row = await required<WalRecord>(db, deployment(id, 'WAL#' + p.volumeId));
    const wal = row.value;
    requireEvidence(
      wal.owner === instanceId &&
        wal.volumeId === p.volumeId &&
        wal.uuid &&
        wal.uuid === p.filesystemUuid &&
        p.volumeGeneration &&
        p.queueGeneration === wal.queueGeneration &&
        !wal.parked.length &&
        !wal.protectedBy &&
        !wal.sourceVolumeId &&
        ['NEW_EMPTY', 'CLEAN_EMPTY'].includes(wal.disposition),
      'UNSAFE_REOPEN',
    );
    if (unit === 'collector') {
      // The per-start INTERVAL audit remains immutable. A crash of this new
      // writer must never be compared with the previous writer's final digest.
      const runtime = p.walRuntime;
      requireEvidence(
        runtime &&
          [runtime.releaseDigest, runtime.binaryDigest, runtime.readerDigest].every((digest) =>
            /^[a-f0-9]{64}$/.test(digest),
          ),
        'MISSING_WAL_RUNTIME',
      );
      const opened = {
        ...wal,
        releaseDigest: runtime.releaseDigest,
        binaryDigest: runtime.binaryDigest,
        readerDigest: runtime.readerDigest,
        startId,
        revision: p.revision,
        disposition: 'OPEN',
      };
      delete opened.journalDigest;
      delete opened.gateDigest;
      delete opened.lastDispositionAt;
      if (opened.drainedRoutes) {
        opened.drainedRoutes = { ...opened.drainedRoutes };
        for (const route of p.routes) if (route !== 'main') delete opened.drainedRoutes[route];
        if (!Object.keys(opened.drainedRoutes).length) delete opened.drainedRoutes;
      }
      changes.push(put(row, opened));
    } else changes.push(check(row));
  }
  return changes;
}

export async function transitionUnit(
  db: Store,
  id: string,
  p: StartPermit,
  from: Slot['state'],
  next: StartPermit,
): Promise<Change[]> {
  const [slot, start] = await Promise.all([
    required<Slot>(db, slotKey(id, p.instanceId, p.unit)),
    required<StartPermit>(db, startKey(id, p.instanceId, p.startId)),
  ]);
  if (from === 'STARTING' && next.state === 'RUNNING') {
    const { invocationId, processStart, pid, markerVerdict, ...binding } = next;
    requireEvidence(
      invocationId &&
        processStart &&
        (pid === undefined || (Number.isSafeInteger(pid) && pid > 1)) &&
        (!p.probeId || markerVerdict === 'PASS') &&
        isDeepStrictEqual({ ...binding, state: from }, p),
      'START_FENCED',
    );
    if (isDeepStrictEqual(start.value, next) && isDeepStrictEqual(slot.value, slotOf(next)))
      return [check(slot), check(start)];
    requireEvidence(
      isDeepStrictEqual(start.value, p) && isDeepStrictEqual(slot.value, slotOf(p)),
      'START_FENCED',
    );
  }
  requireEvidence(
    start.value.startId === p.startId &&
      slot.value.startId === p.startId &&
      start.value.unit === p.unit &&
      start.value.bootId === p.bootId &&
      next.startId === p.startId &&
      start.value.state === from &&
      slot.value.state === from,
    'START_FENCED',
  );
  return [put(slot, slotOf(next)), put(start, next)];
}
export async function retireUnit(db: Store, id: string, p: StartPermit, aborted: boolean) {
  const [slot, start] = await Promise.all([
    required<Slot>(db, slotKey(id, p.instanceId, p.unit)),
    required<StartPermit>(db, startKey(id, p.instanceId, p.startId)),
  ]);
  const from = aborted ? 'REVOKED' : 'STOPPING';
  requireEvidence(
    slot.value.startId === p.startId &&
      slot.value.state === from &&
      start.value.state === from &&
      start.value.unit === p.unit &&
      start.value.bootId === p.bootId,
    'STOP_FENCED',
  );
  return [remove(slot), put(start, { ...start.value, state: aborted ? 'ABORTED' : 'STOPPED' })];
}
