import { isDeepStrictEqual } from 'node:util';
import type {
  Destination,
  Grant,
  HostAction,
  HostLease,
  HostRole,
  Intent,
  MountReceipt,
  Pending,
  Recovery,
  Routes,
  Slot,
  StartPermit,
  Unit,
  UnitInspection,
  Wal,
} from './contract.js';

export function requireProof(condition: unknown, code: string): asserts condition {
  if (!condition) throw new Error(code);
}

export function validateAgent(version: string, snapActive: boolean, debPresent: boolean): void {
  requireProof(snapActive && !debPresent && /^\d+\.\d+\.\d+\.\d+$/.test(version), 'SSM_AGENT');
  const minimum = [3, 3, 2746, 0];
  const parts = version.split('.').map(Number);
  for (const [index, n] of minimum.entries()) {
    const current = parts[index];
    requireProof(
      current !== undefined && Number.isSafeInteger(current) && current >= n,
      'SSM_VERSION',
    );
    if (current > n) return;
  }
}

export function requireLease(
  lease: HostLease | undefined,
  owner: string,
  generation: number,
  now: number,
  mutation = true,
): void {
  requireProof(
    lease &&
      lease.owner === owner &&
      lease.generation === generation &&
      Number.isSafeInteger(generation) &&
      generation > 0 &&
      lease.claimId &&
      Number.isSafeInteger(lease.expiresAt) &&
      lease.expiresAt > now + (mutation ? 60 : 0),
    'LEASE',
  );
}

export function authorizeAction(
  action: HostAction,
  instanceId: string,
  intent: Intent,
  host: HostLease,
  now: number,
  volume?: HostLease,
): void {
  const fields = [
    'verb',
    'deploymentId',
    'operationId',
    'actionId',
    'hostGeneration',
    'expectedRevision',
    'revision',
    'volumeId',
    'volumeGeneration',
    'filesystemUuid',
    'targetGiB',
    'snapshotId',
    'sourceVolumeId',
  ] as const;
  requireProof(
    intent.instanceId === instanceId &&
      fields.every((key) => action[key] === intent[key]) &&
      (intent.phase === 'ISSUING' || intent.phase === 'OBSERVING') &&
      Number.isSafeInteger(intent.expiresAt) &&
      intent.expiresAt > now &&
      intent.expiresAt <= now + 120 &&
      intent.attempt === host.attempt &&
      intent.workId === host.workId,
    'INTENT',
  );
  requireLease(host, action.operationId, action.hostGeneration, now, action.verb !== 'inspect');
  if (action.volumeGeneration)
    requireLease(volume, action.operationId, action.volumeGeneration, now);
}

export function expectedRevision(unit: UnitInspection): string {
  if (unit.state === 'RUNNING' && unit.runningRevision) return unit.runningRevision;
  if (
    unit.state === 'ABSENT' &&
    unit.slot === null &&
    unit.queuedJob === false &&
    unit.listeners?.length === 0 &&
    !unit.pid &&
    unit.installedRevision
  )
    return unit.installedRevision;
  if (unit.state === 'STOPPED' && !unit.queuedJob && !unit.pid) {
    if (unit.lastStoppedRevision) return unit.lastStoppedRevision;
    if (!unit.installedRevision && unit.preparedRevision) return unit.preparedRevision;
  }
  throw new Error('UNKNOWN_UNIT_REVISION');
}

export type Prepared = {
  bootId: string;
  unit: Unit;
  revision: string;
  challenge: string;
  graphDigest: string;
  routes: readonly Destination[];
  mount?: MountReceipt;
  credentialDigest?: string;
  consumed?: boolean;
  invocationId?: string;
  startId?: string;
};
export type StartProof = {
  now: number;
  instanceId: string;
  bootId: string;
  role: HostRole;
  unit: Unit;
  prepared: Prepared;
  slot: Slot;
  permit: StartPermit;
  routes: Routes;
  hostLease: HostLease;
  activeRevision?: string | undefined;
  pending?: Pending | undefined;
  grant?: Grant | undefined;
  rolloutLease?: HostLease | undefined;
  templateId?: string;
  templateVersion?: number;
  wal?: Wal | undefined;
  volumeLease?: HostLease | undefined;
  sourceLease?: HostLease | undefined;
  recovery?: Recovery | undefined;
};

function sameRoutes(left: readonly string[], right: readonly Destination[]): boolean {
  return (
    left.length > 0 &&
    left.every((name) => ['main', 'a', 'b'].includes(name)) &&
    new Set(left).size === left.length &&
    isDeepStrictEqual([...left].sort(), [...right].sort())
  );
}

function verifyRecoveryStart(proof: StartProof) {
  const { recovery: r, permit: p, prepared, now, wal } = proof;
  requireProof(
    r &&
      r.authorized &&
      proof.routes.phase === 'OPEN' &&
      r.instanceId === p.instanceId &&
      r.bootId === p.bootId &&
      r.revision === p.revision &&
      r.operationId === p.operationId &&
      r.hostGeneration === p.hostGeneration &&
      r.copyGeneration === p.volumeGeneration &&
      r.filesystemUuid === p.filesystemUuid &&
      prepared.mount &&
      prepared.mount.volumeGeneration ===
        (r.reconcile ? r.replayMountGeneration : p.volumeGeneration) &&
      r.recoveryGeneration === p.recoveryGeneration &&
      r.routeGeneration === p.routeGeneration &&
      r.credentialDigest &&
      r.credentialDigest === prepared.credentialDigest &&
      r.credentialDigest === p.credentialDigest &&
      r.expiresAt >= p.expiresAt &&
      r.inspectionDigest &&
      /^[a-f0-9]{64}$/.test(r.inspectionDigest) &&
      r.inspectionDigest === p.baselineRef &&
      (p.unit === 'collector' ? r.replayConfig?.sha256 : r.forwarderDigest) === p.graphDigest &&
      r.replayVolumeId === p.volumeId &&
      r.inspectionVolumeId &&
      r.inspectionVolumeId !== r.sourceVolumeId &&
      r.replayVolumeId !== r.inspectionVolumeId &&
      r.replayVolumeId !== r.sourceVolumeId &&
      wal?.purpose === 'REPLAY' &&
      wal.az === r.az &&
      wal.sourceVolumeId === r.sourceVolumeId &&
      wal.snapshotId === r.snapshotId &&
      r.destinations &&
      sameRoutes(
        Object.keys(r.destinations).filter((route) => p.unit === 'collector' || route !== 'main'),
        p.routes,
      ) &&
      p.routes.every((route) => !!r.destinations?.[route]),
    'RECOVERY_START',
  );
  requireProof(
    p.unit === 'collector'
      ? r.phase === 'OPEN' && r.startId === p.startId
      : r.phase === 'REPLAY_READY' &&
          !r.startId &&
          wal.disposition === 'REPLAY_ATTACHED' &&
          !wal.startId,
    'RECOVERY_PHASE',
  );
  requireLease(proof.sourceLease, p.operationId, r.sourceGeneration, now);
}

function verifyFleetStart(proof: StartProof) {
  const { permit: p, pending, grant, now } = proof;
  if (!pending) {
    requireProof(
      !p.grantGeneration &&
        !p.approvalId &&
        !p.rolloutGeneration &&
        !p.rolloutOperationId &&
        proof.activeRevision === p.revision,
      'ACTIVE_REVISION',
    );
    return;
  }
  const role = proof.role === 'msk-egress' ? 'egress' : 'ingress';
  requireProof(
    pending.grantsState === 'OPEN' &&
      pending.operationId === (p.rolloutOperationId ?? p.operationId) &&
      pending.grantGeneration === p.grantGeneration &&
      pending.generation === p.rolloutGeneration &&
      grant &&
      grant.instanceId === p.instanceId &&
      grant.bootId === p.bootId &&
      grant.operationId === pending.operationId &&
      grant.role === role &&
      grant.templateId === proof.templateId &&
      grant.templateVersion === proof.templateVersion &&
      grant.phase === 'APPROVED' &&
      grant.approvalId === p.approvalId &&
      grant.grantGeneration === p.grantGeneration &&
      grant.routeGeneration === p.routeGeneration &&
      grant.revision === p.revision &&
      grant.units.includes(p.unit) &&
      grant.expiresAt > now,
    'GRANT',
  );
  requireLease(proof.rolloutLease, pending.operationId, pending.generation, now);
}

// Re-evaluate from consistent reads under the host lock immediately before exec.
// The caller must durably record consumption before returning to systemd.
export function authorizeStart(proof: StartProof): void {
  const { now, prepared, permit: p, slot, role, unit, routes, wal } = proof;
  requireProof(
    slot.instanceId === proof.instanceId &&
      p.instanceId === proof.instanceId &&
      p.unit === unit &&
      slot.unit === unit &&
      p.state === 'STARTING' &&
      slot.state === 'STARTING' &&
      slot.startId === p.startId &&
      p.expiresAt > now &&
      p.expiresAt <= now + 120 &&
      prepared.bootId === proof.bootId &&
      p.bootId === proof.bootId &&
      prepared.unit === unit &&
      !prepared.consumed &&
      prepared.challenge === p.challenge &&
      /^[a-f0-9]{64}$/.test(p.challenge) &&
      prepared.revision === p.revision &&
      prepared.graphDigest === p.graphDigest &&
      /^[a-f0-9]{64}$/.test(p.graphDigest) &&
      sameRoutes(prepared.routes, p.routes),
    'START_PERMIT',
  );
  requireLease(proof.hostLease, p.operationId, p.hostGeneration, now);
  requireProof(
    routes.routeGeneration === p.routeGeneration &&
      p.routes.every((route) => routes.allowed.includes(route)) &&
      (role !== 'msk-ingress' || (unit === 'collector' && sameRoutes(routes.ingress, p.routes))),
    'ROUTE_FENCE',
  );
  if (role === 'ebs-ingress' || role === 'wal-replay') {
    const mount = prepared.mount;
    requireProof(
      mount &&
        mount.bootId === p.bootId &&
        mount.writable &&
        mount.volumeId === p.volumeId &&
        mount.filesystemUuid === p.filesystemUuid &&
        p.volumeGeneration &&
        wal &&
        wal.volumeId === p.volumeId &&
        wal.uuid === p.filesystemUuid &&
        wal.owner === p.instanceId,
      'WAL_START',
    );
    requireLease(proof.volumeLease, p.operationId, p.volumeGeneration, now);
    if (unit === 'collector') {
      requireProof(wal.disposition === 'OPEN' && wal.startId === p.startId, 'WAL_NOT_OPEN');
      if (role === 'ebs-ingress') requireProof(p.probeId && p.schemaDigest, 'MISSING_PROBE');
    }
  } else requireProof(!prepared.mount && !p.volumeId, 'UNEXPECTED_WAL');
  if (role === 'wal-replay') verifyRecoveryStart(proof);
  else verifyFleetStart(proof);
}

type Admission = {
  role: HostRole;
  slot: Slot;
  permit: StartPermit;
  bootId: string;
  startId: string;
  invocationId: string;
  processStart: string;
  revision: string;
  graphDigest: string;
  schemaDigest?: string;
  probeId?: string;
  durable: boolean;
  monitored: boolean;
  sockets: boolean;
  tls: boolean;
  healthy: boolean;
};
export function canAdmit(facts: Admission): boolean {
  const { slot, permit: p } = facts;
  return (
    facts.durable &&
    facts.monitored &&
    facts.sockets &&
    facts.tls &&
    facts.healthy &&
    p.unit === 'collector' &&
    slot.unit === p.unit &&
    slot.instanceId === p.instanceId &&
    p.state === 'RUNNING' &&
    slot.state === 'RUNNING' &&
    slot.startId === facts.startId &&
    p.startId === facts.startId &&
    p.bootId === facts.bootId &&
    p.invocationId === facts.invocationId &&
    p.processStart === facts.processStart &&
    p.revision === facts.revision &&
    p.graphDigest === facts.graphDigest &&
    (facts.role === 'msk-ingress' ||
      (facts.role === 'ebs-ingress' &&
        !!facts.probeId &&
        facts.probeId === p.probeId &&
        !!facts.schemaDigest &&
        p.schemaDigest === facts.schemaDigest &&
        p.markerVerdict === 'PASS'))
  );
}
