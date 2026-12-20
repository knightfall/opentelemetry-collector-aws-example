import type { Destination, HostInspection, StartPermit } from '../scripts/ubuntu/contract.js';
import { invokeControl } from './aws.js';
import { canonical, deployment, hash, requireEvidence } from './contracts.js';
import { exited, sameProcess } from './drain.js';
import type { WalRecord } from './growth.js';
import {
  validateCoverage,
  validateInterval,
  type CoverageRequest,
  type Interval,
  type IntervalRequest,
} from './readJournal.js';
import { currentUnit, pendingKey, retireUnit, transitionUnit, type Rollout } from './registry.js';
import type { Run } from './runtime.js';
import { command, inspect } from './ssm.js';
import type { FleetRole } from './start.js';
import { check, put, required } from './store.js';

export function approvedParks(
  p: StartPermit,
  pending: Pick<Rollout, 'disabled' | 'approved' | 'grantsState' | 'revision'> | undefined,
  requested: Destination[],
  revision?: string,
) {
  const authorized =
    pending?.grantsState === 'OPEN' && pending.revision !== p.revision
      ? pending.disabled.filter(
          (r) => r !== 'main' && !pending.approved.includes(r) && p.routes.includes(r),
        )
      : [];
  requireEvidence(
    (!revision || pending?.revision === revision) && requested.every((r) => authorized.includes(r)),
    'PARK_UNAUTHORIZED',
  );
  return authorized;
}
export function journalDisposition(
  p: StartPermit,
  queues: Interval['queues'],
  authorized: readonly Destination[],
) {
  const keys = new Set(
    p.routes.flatMap((r) => ['metrics', 'traces', 'logs'].map((s) => r + '/' + s)),
  );
  const parked = new Set<Destination>();
  for (const q of queues) {
    // A terminal sink receipt can precede deletion of the dispatched WAL
    // wrapper. Only isolated offline recovery can disambiguate that state.
    requireEvidence(!q.deliveredBatches, 'DELIVERY_REQUIRES_INSPECTION');
    requireEvidence(
      keys.delete(q.route + '/' + q.signal) &&
        BigInt(q.admitted) === BigInt(q.delivered) + BigInt(q.pending),
      'JOURNAL_MISMATCH',
    );
    if (BigInt(q.pending) > 0n) {
      requireEvidence(q.route !== 'main' && authorized.includes(q.route), 'DELIVERY_INCOMPLETE');
      parked.add(q.route);
    }
  }
  requireEvidence(keys.size === 0, 'QUEUE_UNACCOUNTED');
  return { parked: [...parked].sort(), disposition: parked.size ? 'PARKED' : 'CLEAN_EMPTY' };
}
export const walKey = (id: string, volume: string) => deployment(id, 'WAL#' + volume);
export function verifyOpen(p: StartPermit, wal: WalRecord, x: HostInspection) {
  const mount = x.mount;
  requireEvidence(
    p.volumeId &&
      wal.volumeId === p.volumeId &&
      wal.startId === p.startId &&
      wal.disposition === 'OPEN' &&
      wal.owner === p.instanceId &&
      wal.uuid &&
      wal.uuid === p.filesystemUuid &&
      wal.queueGeneration === p.queueGeneration &&
      wal.revision === p.revision &&
      !wal.protectedBy &&
      mount &&
      mount.writable &&
      mount.bootId === p.bootId &&
      mount.volumeId === wal.volumeId &&
      mount.filesystemUuid === wal.uuid &&
      wal.mount?.mountId === mount.mountId &&
      wal.mount.bootId === mount.bootId &&
      wal.mount.serial === mount.serial &&
      wal.mount.device === mount.device &&
      wal.mount.majorMinor === mount.majorMinor,
    'WAL_REPLACED',
  );
}
export type StopGate = {
  gateDigest: string;
  times: number[];
  parked: Destination[];
  assignments?: object;
  coverage?: { observedAt: number; digest: string; through: string; windowDigest: string };
};

type Coverage = ReturnType<typeof validateCoverage>;
export type MovingCoverage = { prior: HostInspection; result: Coverage };

function compareCoverage(x: HostInspection, result: Coverage, parked: readonly Destination[]) {
  const queues = x.drain?.queues;
  requireEvidence(queues && queues.length === result.queues.length, 'PARK_COVERAGE_GAP');
  let matches = true;
  for (const q of queues) {
    const item = result.queues.find((r) => r.route === q.destination && r.signal === q.signal);
    requireEvidence(
      item &&
        q.inFlight !== null &&
        q.pendingBytes !== null &&
        BigInt(item.persistedItems) >= BigInt(item.dispatchedCalls),
      'PARK_COVERAGE_GAP',
    );
    const pending = q.inFlight > 0 || q.pendingBytes > 0;
    const recorded = BigInt(item.persistedItems) > 0n;
    requireEvidence(!(pending || recorded) || parked.includes(q.destination), 'PARK_COVERAGE_GAP');
    if (item.dispatchedCalls === q.inFlight && pending === recorded) continue;
    // Only a dispatch from an existing backlog or settlement of an outstanding
    // call can explain a mismatch. A new admission never qualifies.
    requireEvidence(
      pending &&
        (item.dispatchedCalls < q.inFlight ||
          (item.dispatchedCalls > q.inFlight && q.pendingBytes > 0) ||
          (!recorded && q.pendingBytes > 0)),
      'PARK_COVERAGE_GAP',
    );
    matches = false;
  }
  return matches;
}

// The journal raced the last sample. Confirm its exact new dispatch counts
// on the same quiescent writer before beginning a wholly new window.
export function confirmProgress(
  x: HostInspection,
  movement: MovingCoverage,
  parked: Destination[],
) {
  const { prior, result } = movement;
  const before = prior.drain,
    after = x.drain;
  requireEvidence(
    before &&
      after &&
      x.sampledAt >= result.observedAt &&
      before.accepted === after.accepted &&
      before.refused === after.refused &&
      after.activeConnections === 0 &&
      before.uptime !== null &&
      after.uptime !== null &&
      after.uptime > before.uptime &&
      before.queues.every((q) =>
        after.queues.some(
          (next) =>
            next.destination === q.destination &&
            next.signal === q.signal &&
            next.capacityBytes === q.capacityBytes &&
            (parked.includes(q.destination) || q.failures === next.failures),
        ),
      ) &&
      compareCoverage(x, result, parked),
    'PARK_COVERAGE_GAP',
  );
}

async function parkCoverage(
  w: Run,
  p: StartPermit,
  x: HostInspection,
  gateDigest: string,
  now: number,
) {
  requireEvidence(p.volumeId && p.queueGeneration && x.drain, 'NO_QUEUE_IDENTITY');
  const query: CoverageRequest = {
    schemaVersion: 1,
    kind: 'park-coverage',
    deploymentId: w.s.id,
    operationId: w.ref.operationId,
    sourceVolumeId: p.volumeId,
    volumeId: p.volumeId,
    queueGeneration: p.queueGeneration,
    startId: p.startId,
    sampledAt: x.sampledAt,
    gateDigest,
  };
  requireEvidence(x.sampledAt >= now - 15 && x.sampledAt <= now + 3, 'STALE_DRAIN');
  const result = validateCoverage(query, await invokeControl(w.s, 'readJournal', query));
  requireEvidence(
    result.observedAt >= now - 15 && result.observedAt <= now + 5,
    'PARK_COVERAGE_GAP',
  );
  return result;
}

// Serving traffic may still move between the two reads. Require complete,
// durable dispatch coverage now. The later stop gate independently matches
// the quiescent window and seals the writer before any disk is retired.
export async function preservationReady(
  w: Run,
  p: StartPermit,
  x: HostInspection,
  route: 'a' | 'b',
  now: number,
) {
  const d = x.drain;
  const paths = new Set(
    p.routes.flatMap((r) => ['logs', 'traces', 'metrics'].map((signal) => r + '/' + signal)),
  );
  requireEvidence(
    w.s.mode === 'ebs' &&
      p.routes.includes(route) &&
      p.routes.includes('main') &&
      x.admission &&
      x.mount?.freeBytes &&
      x.mount.freeBytes > 0 &&
      d &&
      d.uptime !== null &&
      d.accepted !== null &&
      d.refused !== null &&
      d.queues.length === paths.size &&
      d.queues.every(
        (q) =>
          paths.has(q.destination + '/' + q.signal) &&
          q.inFlight !== null &&
          q.failures !== null &&
          q.pendingBytes !== null &&
          q.capacityBytes !== null &&
          q.pendingBytes >= 0 &&
          q.pendingBytes < q.capacityBytes &&
          (q.destination === route || q.pendingBytes < 0.85 * q.capacityBytes),
      ) &&
      new Set(d.queues.map((q) => q.destination + '/' + q.signal)).size === paths.size,
    'PRESERVATION_UNVERIFIED',
  );
  const digest = hash(canonical(['preflight', p.instanceId, p.startId, p.revision, route, x]));
  const coverage = await parkCoverage(w, p, x, digest, now);
  requireEvidence(
    coverage.queues.length === paths.size &&
      coverage.queues.every((q) => {
        const local = d.queues.find(
          (row) => row.destination === q.route && row.signal === q.signal,
        );
        return (
          local &&
          BigInt(q.persistedItems) >= BigInt(q.dispatchedCalls) &&
          (q.route !== route ||
            (!local.inFlight && !local.pendingBytes) ||
            BigInt(q.persistedItems) > 0n)
        );
      }),
    'PARK_COVERAGE_GAP',
  );
}

// Only the independent journal can attest that outstanding calls remain
// recoverable from persistent storage. This evidence never certifies exit.
export async function protectPark(
  w: Run,
  p: StartPermit,
  x: HostInspection,
  gate: StopGate,
  deadline: number,
  previousThrough?: string,
): Promise<StopGate | MovingCoverage> {
  if (!gate.parked.length && !previousThrough) return gate;
  const result = await w.read(
    'attest-parked-work',
    async (now) => {
      const result = await parkCoverage(w, p, x, gate.gateDigest, now);
      requireEvidence(
        !previousThrough || BigInt(result.through) >= BigInt(previousThrough),
        'JOURNAL_REGRESSION',
      );
      return result;
    },
    deadline,
  );
  if (!compareCoverage(x, result, gate.parked)) return { prior: x, result };
  const proof = {
    observedAt: result.observedAt,
    digest: result.digest,
    through: result.through,
    windowDigest: gate.gateDigest,
  };
  return { ...gate, coverage: proof, gateDigest: hash(canonical(proof)) };
}
export async function stopUnits(
  w: Run,
  role: FleetRole,
  p: StartPermit,
  x: HostInspection,
  gate: StopGate,
  limit: number,
  authorizeBy = limit,
) {
  const id = p.instanceId;
  sameProcess(p, x);
  const forwarder = await w.read(
    'identify-forwarder',
    () => currentUnit(w.db, w.s.id, id, 'forwarder'),
    limit,
  );
  if (forwarder) {
    sameProcess(forwarder, x);
    requireEvidence(
      forwarder.state === 'RUNNING' && forwarder.revision === p.revision,
      'FOREIGN_FORWARDER',
    );
  } else
    requireEvidence(
      ['STOPPED', 'ABSENT'].includes(x.forwarder.state) &&
        x.forwarder.queuedJob === false &&
        !x.forwarder.pid &&
        x.forwarder.listeners?.length === 0 &&
        x.forwarder.slot === null,
      'UNKNOWN_FORWARDER',
    );
  const reason = role === 'egress' ? 'WITHDRAW' : role === 'replay' ? 'REPLAY_COMPLETE' : 'DRAINED';
  const deadline = Math.min(limit, w.at + 90);
  let observed = x;
  for (const unit of forwarder ? [p, forwarder] : [p]) {
    const label = 'stop-' + unit.unit + '-' + unit.startId;
    await w.change(
      'authorize-stop',
      async (now) => {
        const evidence = await w.db.get<{ gateDigest: string }>(
          deployment(w.s.id, 'STOP#' + id + '#' + unit.startId),
        );
        if (evidence.value) {
          requireEvidence(evidence.value.gateDigest === gate.gateDigest, 'STOP_CONFLICT');
          return [];
        }
        const changes = await transitionUnit(w.db, w.s.id, unit, 'RUNNING', {
          ...unit,
          state: 'STOPPING',
          stopRequestedAt: now,
          stopExpiresAt: Math.min(now + 90, deadline),
        });
        if (unit.unit === 'collector') {
          requireEvidence(now < authorizeBy, 'DRAIN_TIMEOUT');
          requireEvidence(gate.times.length && gate.times.at(-1)! >= now - 15, 'STALE_DRAIN');
          if (role === 'ingress' && p.volumeId) {
            const wal = await required<WalRecord>(w.db, walKey(w.s.id, p.volumeId));
            const pending = await w.db.get<Rollout>(pendingKey(w.s.id));
            verifyOpen(p, wal.value, x);
            approvedParks(p, pending.value, gate.parked);
            if (gate.parked.length)
              requireEvidence(
                gate.coverage &&
                  gate.coverage.observedAt >= now - 15 &&
                  gate.coverage.observedAt <= now + 3 &&
                  hash(canonical(gate.coverage)) === gate.gateDigest,
                'PARK_COVERAGE_UNKNOWN',
              );
            changes.push(check(pending), check(wal));
          }
        }
        return [
          ...changes,
          put(evidence, {
            ...gate,
            reason,
            phase: 'STOP_ALLOWED',
            unit: unit.unit,
            operationId: w.ref.operationId,
            startId: unit.startId,
            bootId: unit.bootId,
            invocationId: unit.invocationId,
            revision: unit.revision,
            hostGeneration: w.lease('HOST#' + id).generation,
            at: now,
            ...(unit.volumeId
              ? {
                  volumeId: unit.volumeId,
                  queueGeneration: unit.queueGeneration,
                  queues: x.drain?.queues ?? [],
                }
              : {}),
          }),
        ];
      },
      deadline,
    );
    await command(
      w,
      id,
      role,
      label,
      {
        verb: 'stop',
        unit: unit.unit,
        expectedRevision: unit.revision,
        startId: unit.startId,
        isolated: true,
        reason,
        gateDigest: gate.gateDigest,
      },
      deadline,
    );
    observed = await inspect(w, id, role, label + '-exit', deadline);
    exited(observed, unit, unit.unit === 'collector' && (role === 'replay' || w.s.mode === 'msk'));
    await w.change(
      'confirm-exit',
      async (now) => {
        const receipt = await w.db.get<{ startId: string }>(
          deployment(w.s.id, 'EXIT#' + id + '#' + unit.startId),
        );
        if (receipt.value?.startId === unit.startId) return [];
        requireEvidence(!receipt.value && observed.sampledAt >= now - 15, 'EXIT_CHANGED');
        return [
          ...(await retireUnit(w.db, w.s.id, unit, false)),
          put(receipt, {
            startId: unit.startId,
            at: now,
            gateDigest: gate.gateDigest,
            operationId: w.ref.operationId,
            digest: hash(canonical(observed)),
          }),
        ];
      },
      deadline,
    );
  }
  return observed;
}
export async function finalJournal(w: Run, p: StartPermit, sourceVolumeId: string) {
  requireEvidence(p.volumeId && p.queueGeneration, 'NO_QUEUE_IDENTITY');
  const query: IntervalRequest = {
    schemaVersion: 1,
    deploymentId: w.s.id,
    operationId: w.ref.operationId,
    sourceVolumeId,
    volumeId: p.volumeId,
    startId: p.startId,
    queueGeneration: p.queueGeneration,
  };
  return w.read('read-closed-journal', async () =>
    validateInterval(query, await invokeControl(w.s, 'readJournal', query)),
  );
}
export async function unmount(
  w: Run,
  id: string,
  role: 'ingress' | 'replay',
  volumeId: string,
  revision: string,
  uuid: string,
  boot: string,
  sourceGeneration?: number,
) {
  const label = 'unmount-' + volumeId;
  await command(w, id, role, label, {
    verb: 'unmount-wal',
    expectedRevision: revision,
    filesystemUuid: uuid,
    volumeId,
    volumeGeneration: w.lease('WAL#' + volumeId).generation,
    ...(sourceGeneration ? { sourceGeneration } : {}),
  });
  const x = await inspect(w, id, role, label + '-proof');
  requireEvidence(
    x.bootId === boot &&
      x.mount === null &&
      [x.collector, x.forwarder].every(
        (u) =>
          ['STOPPED', 'ABSENT'].includes(u.state) &&
          !u.pid &&
          u.queuedJob === false &&
          u.slot === null &&
          u.listeners?.length === 0,
      ),
    'UNMOUNT_UNCONFIRMED',
  );
  await w.change('confirm-unmounted', async (now) => {
    const wal = await required<WalRecord>(w.db, walKey(w.s.id, volumeId));
    requireEvidence(
      wal.value.volumeId === volumeId &&
        wal.value.owner === id &&
        wal.value.uuid === uuid &&
        ['CLEAN_EMPTY', 'PARKED', 'REPLAY_STOPPED', 'INSPECT_ATTACHED'].includes(
          wal.value.disposition,
        ),
      'WAL_STATE',
    );
    const next = { ...wal.value, unmountedAt: now };
    delete next.mount;
    return [put(wal, next)];
  });
}
export async function settleDisk(
  w: Run,
  p: StartPermit,
  x: HostInspection,
  gate: StopGate,
  terminating: boolean,
) {
  const { instanceId: id, volumeId, filesystemUuid } = p;
  requireEvidence(volumeId && filesystemUuid, 'MISSING_WAL');
  const interval = await finalJournal(w, p, volumeId);
  if (gate.coverage)
    requireEvidence(
      BigInt(interval.through) >= BigInt(gate.coverage.through),
      'JOURNAL_REGRESSION',
    );
  const result = journalDisposition(p, interval.queues, gate.parked);
  // The journal is authoritative after exit. A permitted parked queue can finish
  // while the process is stopping. journalDisposition rejects any new backlog.
  await w.change('certify-wal', async (now) => {
    const wal = await required<WalRecord>(w.db, walKey(w.s.id, volumeId));
    const audit = await w.db.get<{ digest: string }>(
      deployment(w.s.id, 'INTERVAL#' + volumeId + '#' + p.startId),
    );
    if (audit.value) {
      requireEvidence(
        audit.value.digest === interval.digest && wal.value.disposition === result.disposition,
        'WAL_CONFLICT',
      );
      return [];
    }
    verifyOpen(p, wal.value, x);
    requireEvidence(x.bootId === p.bootId && x.collector.state === 'STOPPED', 'EXIT_UNVERIFIED');
    const pending = await w.db.get<Rollout>(pendingKey(w.s.id));
    approvedParks(p, pending.value, result.parked);
    const drainedRoutes = { ...wal.value.drainedRoutes };
    if (!terminating && !result.parked.length) {
      for (const route of p.routes) {
        if (route !== 'main')
          drainedRoutes[route] = {
            startId: p.startId,
            operationId: interval.operationId,
            digest: interval.digest,
          };
      }
    }
    return [
      check(pending),
      put(audit, interval),
      put(wal, {
        ...wal.value,
        ...result,
        lastDispositionAt: now,
        ...(Object.keys(drainedRoutes).length ? { drainedRoutes } : {}),
        journalDigest: interval.digest,
        gateDigest: gate.gateDigest,
        ...(terminating || result.parked.length ? { protectedBy: w.ref.operationId } : {}),
      }),
    ];
  });
  if (terminating || result.parked.length)
    await unmount(w, id, 'ingress', volumeId, p.revision, filesystemUuid, p.bootId);
  return { ...result, volumeId, journalDigest: interval.digest };
}
