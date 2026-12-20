import { randomBytes } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { S3Client } from '@aws-sdk/client-s3';
import { s3Objects } from '../lib/releases/aws.js';
import { resolveBindings, variants, type Variant } from '../lib/releases/manifest.js';
import { loadRelease, loadWalRelease } from '../lib/releases/register.js';
import type {
  Destination,
  HostInspection,
  Recovery,
  Routes,
  StartPermit,
  Unit,
} from '../scripts/ubuntu/contract.js';
import { pointer, releaseFor } from './admission.js';
import { config, env, invokeControl } from './aws.js';
import { deployment, hash, requireEvidence, Blocked, type Role } from './contracts.js';
import { sameProcess } from './drain.js';
import type { WalRecord } from './growth.js';
import type { Run } from './runtime.js';
import { command, inspect } from './ssm.js';
import { check, required } from './store.js';
import {
  grantKey,
  pendingKey,
  replayReservation,
  reserveUnit,
  routeKey,
  startAuthority,
  transitionUnit,
  type GrantRecord,
  type Rollout,
} from './registry.js';

export type FleetRole = Role | 'replay';
export type StartPlan = {
  observationOnly?: true;
  walRuntime?: StartPermit['walRuntime'];
  revision: string;
  routes: Destination[];
  schema: string;
  graphDigest: string;
  forwarder?: string;
  variant?: Variant;
};
export function selectVariant(routes: readonly Destination[]): Variant {
  return ((routes.includes('a') ? '1' : '0') + (routes.includes('b') ? '1' : '0')) as Variant;
}
export async function startPlan(
  w: Run,
  role: FleetRole,
  revision: string,
  choice?: string,
  recovery?: Recovery,
  purpose: 'start' | 'observe-predecessor' = 'start',
) {
  return w.read('resolve-unit-graphs', async (now) => {
    const row = await releaseFor(w.s, w.db, revision);
    const context = { deploymentId: w.s.id, mode: w.s.mode, now: now * 1000 };
    const store = s3Objects(env('ARTIFACT_BUCKET'), new S3Client(config(w.s)));
    const observe = purpose === 'observe-predecessor';
    requireEvidence(
      !observe || (role === 'ingress' && w.s.mode === 'ebs' && !recovery),
      'INVALID_OBSERVATION',
    );
    const manifest =
      role === 'replay' || observe
        ? await loadWalRelease(row, context, store)
        : await loadRelease({ schemaVersion: 1, ...row }, context, store);
    const variant = role === 'egress' ? variants.find((v) => v === choice) : undefined;
    requireEvidence(
      (role === 'egress') === !!variant && (role === 'replay') === !!recovery,
      'START_MODE',
    );
    if (recovery)
      requireEvidence(
        recovery.revision === revision &&
          recovery.manifestDigest === row.candidate.sha256 &&
          recovery.readerDigest === manifest.offlineReader?.sha256,
        'HISTORICAL_RELEASE',
      );
    const bindings = resolveBindings(manifest, variant);
    const routes = bindings.routes.filter((r) => !recovery || recovery.destinations?.[r.role]);
    const refs = recovery?.credentialRefs ?? bindings.credentialRefs;
    const versions = recovery?.credentialVersions ?? bindings.credentialVersions;
    const graphDigest =
      recovery?.replayConfig?.sha256 ??
      (variant ? manifest.templates.egress?.[variant]?.sha256 : manifest.templates.ingress.sha256);
    requireEvidence(graphDigest && routes.length > 0, 'NO_GRAPH');
    const plan: StartPlan = {
      ...(observe && { observationOnly: true }),
      revision,
      graphDigest,
      routes: routes.map((r) => r.role),
      schema: manifest.artifacts.schema.sha256,
      ...(variant ? { variant } : {}),
    };
    if (!observe && role === 'ingress' && manifest.offlineReader) {
      plan.walRuntime = {
        releaseDigest: row.candidate.sha256,
        binaryDigest: manifest.collector.binarySha256,
        readerDigest: manifest.offlineReader.sha256,
      };
    }
    const forwarded = routes.filter((r) => r.role !== 'main');
    if (forwarded.length && !(w.s.mode === 'msk' && role === 'ingress')) {
      plan.forwarder = hash(
        JSON.stringify([
          manifest.artifacts.forwarder.sha256,
          forwarded,
          forwarded.map(({ role: r }) => [r, refs[r], versions[r]]),
        ]),
      );
    }
    return plan;
  });
}
function sameSet(a: readonly Destination[], b: readonly Destination[]) {
  return isDeepStrictEqual([...a].sort(), [...b].sort());
}
export function verifyPreparation(p: StartPlan, x: HostInspection, unit: Unit) {
  const u = x[unit];
  const routes = unit === 'collector' ? p.routes : p.routes.filter((route) => route !== 'main');
  requireEvidence(
    (u.state === 'STOPPED' || (unit === 'forwarder' && u.state === 'ABSENT')) &&
      !u.pid &&
      u.queuedJob === false &&
      u.slot === null &&
      u.listeners?.length === 0 &&
      u.stagedRevision === p.revision &&
      u.graphDigest &&
      u.graphDigest === (unit === 'collector' ? p.graphDigest : p.forwarder) &&
      u.challenge &&
      /^[a-f0-9]{64}$/.test(u.challenge) &&
      u.routes &&
      sameSet(u.routes, routes),
    'PREPARATION_MISMATCH',
  );
  if (unit === 'collector') {
    const f = x.forwarder;
    requireEvidence(
      p.forwarder
        ? f.ready &&
            f.state === 'RUNNING' &&
            f.runningRevision === p.revision &&
            f.runningGraphDigest === p.forwarder &&
            f.slot?.state === 'RUNNING' &&
            f.slot.startId === f.startId
        : (f.state === 'STOPPED' || f.state === 'ABSENT') &&
            !f.queuedJob &&
            !f.pid &&
            f.listeners?.length === 0 &&
            f.slot === null,
      'FORWARDER_UNVERIFIED',
    );
  }
  return { challenge: u.challenge, graphDigest: u.graphDigest, routes };
}
async function buildPermit(
  w: Run,
  id: string,
  role: FleetRole,
  plan: StartPlan,
  unit: Unit,
  x: HostInspection,
  label: string,
  recovery?: Recovery,
) {
  const { challenge, graphDigest, routes } = verifyPreparation(plan, x, unit);
  const startId = w.id(label + '-' + unit);
  return w.read('bind-start', async (now) => {
    const p: StartPermit = {
      instanceId: id,
      startId,
      unit,
      state: 'STARTING',
      operationId: w.ref.operationId,
      hostGeneration: w.lease('HOST#' + id).generation,
      bootId: x.bootId,
      revision: plan.revision,
      graphDigest,
      challenge,
      routes,
      expiresAt: Math.min(now + 120, w.deadline),
      routeGeneration: (await required<Routes>(w.db, routeKey(w.s.id))).value.routeGeneration,
    };
    if (w.s.mode === 'ebs') {
      const m = x.mount;
      requireEvidence(m && m.bootId === p.bootId && m.writable, 'INVALID_MOUNT');
      const wal = await required<WalRecord>(w.db, deployment(w.s.id, 'WAL#' + m.volumeId));
      requireEvidence(
        wal.value.mount?.mountId === m.mountId &&
          wal.value.mount.bootId === m.bootId &&
          wal.value.mount.device === m.device &&
          wal.value.mount.serial === m.serial,
        'MOUNT_REPLACED',
      );
      p.volumeId = m.volumeId;
      p.filesystemUuid = m.filesystemUuid;
      p.volumeGeneration = w.lease('WAL#' + m.volumeId).generation;
      p.queueGeneration = wal.value.queueGeneration;
      if (role === 'ingress' && unit === 'collector') {
        requireEvidence(plan.walRuntime, 'MISSING_WAL_RUNTIME');
        p.walRuntime = plan.walRuntime;
        p.probeId = randomBytes(16).toString('hex');
        p.schemaDigest = plan.schema;
      }
    }
    if (role === 'replay') {
      requireEvidence(
        recovery?.credentialDigest &&
          recovery.inspectionDigest &&
          recovery.revision === plan.revision,
        'REPLAY_GUARD',
      );
      p.credentialDigest = recovery.credentialDigest;
      p.recoveryGeneration = recovery.recoveryGeneration;
      p.baselineRef = recovery.inspectionDigest;
    } else {
      const pending = (await w.db.get<Rollout>(pendingKey(w.s.id))).value;
      if (pending) {
        const grant = await required<GrantRecord>(
          w.db,
          grantKey(w.s.id, pending.operationId, id, role),
        );
        p.approvalId = grant.value.approvalId;
        p.grantGeneration = grant.value.grantGeneration;
        p.rolloutGeneration = pending.generation;
        p.rolloutOperationId = pending.operationId;
      } else {
        const active = await pointer(w.s, w.db);
        requireEvidence(active?.release.candidate.revision === plan.revision, 'ACTIVE_MISMATCH');
      }
      if (w.s.mode === 'msk') {
        const bound = await required<{ baseline: string; routeGeneration: number }>(
          w.db,
          deployment(w.s.id, 'BROKER_BASELINE'),
        );
        requireEvidence(
          bound.value.baseline && bound.value.routeGeneration === p.routeGeneration,
          'MISSING_BASELINE',
        );
        p.baselineRef = bound.value.baseline;
      }
    }
    return p;
  });
}
async function authorize(w: Run, role: FleetRole, p: StartPermit) {
  await w.change(
    'authorize-' + p.unit,
    async (now) => {
      const mutations = await reserveUnit(w.db, w.s.id, p, now);
      if (!mutations.length) return [];
      if (role !== 'replay') {
        mutations.push(
          ...(await startAuthority(
            w.db,
            w.s.id,
            p,
            now,
            role,
            w.leases.some((l) => l.resource === 'ROLLOUT'),
            true,
          )),
        );
        if (w.s.mode === 'msk' && role === 'ingress') {
          const policy = await required<Routes>(w.db, routeKey(w.s.id));
          requireEvidence(
            policy.value.routeGeneration === p.routeGeneration &&
              sameSet(policy.value.ingress, p.routes),
            'POLICY_CHANGED',
          );
        }
      }
      return mutations;
    },
    p.expiresAt,
  );
}

export async function attestMarker(w: Run, live: StartPermit, x: HostInspection, label: string) {
  const end = live.expiresAt;
  requireEvidence(
    live.unit === 'collector' &&
      w.s.mode === 'ebs' &&
      live.probeId &&
      live.schemaDigest &&
      x.probe?.probeId === live.probeId &&
      x.probe.schemaDigest === live.schemaDigest &&
      x.probe.status === 'SUBMITTED' &&
      x.collector.ready &&
      x.collector.pid &&
      x.collector.slot?.startId === live.startId,
    'MARKER_MISMATCH',
  );
  sameProcess(live, x);
  const request = {
    schemaVersion: 1,
    deploymentId: w.s.id,
    instanceId: live.instanceId,
    bootId: live.bootId,
    startId: live.startId,
    invocationId: live.invocationId,
    processStart: live.processStart,
    revision: live.revision,
    schema: 'ch-v1',
    probeId: live.probeId,
  };
  for (let attempt = 0; attempt < 24; attempt++) {
    const complete = await w.read(
      'verify-markers',
      async () => {
        const result = await invokeControl(w.s, 'verifyMarkers', request);
        if (isDeepStrictEqual(result, { ...request, verdict: 'PASS', reason: 'MATCH' }))
          return true;
        requireEvidence(
          isDeepStrictEqual(result, { ...request, verdict: 'BLOCKED', reason: 'INCOMPLETE' }),
          'MARKER_BLOCKED',
        );
        return false;
      },
      end,
    );
    if (!complete) {
      await w.wait(5, end);
      continue;
    }
    const after = await inspect(w, live.instanceId, 'ingress', label + '-verify-marker-start', end);
    sameProcess(live, after);
    requireEvidence(
      after.collector.ready &&
        after.collector.pid === x.collector.pid &&
        after.collector.slot?.startId === live.startId &&
        isDeepStrictEqual(after.probe, x.probe) &&
        after.sampledAt >= x.sampledAt &&
        after.sampledAt >= w.at - 15 &&
        after.sampledAt <= w.at + 3,
      'MARKER_CHANGED',
    );
    return;
  }
  throw new Blocked('MARKER_TIMEOUT');
}

async function confirmationGuards(w: Run, role: FleetRole, p: StartPermit, now: number) {
  const policy = await required<Routes>(w.db, routeKey(w.s.id));
  requireEvidence(
    policy.value.routeGeneration === p.routeGeneration &&
      p.routes.every((r) => policy.value.allowed.includes(r)),
    'ROUTE_FENCED',
  );
  const guards = [check(policy)];
  if (role === 'replay') {
    guards.push(...(await replayReservation(w.db, w.s.id, p, policy.value, true)));
  } else {
    guards.push(
      ...(await startAuthority(
        w.db,
        w.s.id,
        p,
        now,
        role,
        w.leases.some((l) => l.resource === 'ROLLOUT'),
        false,
      )),
    );
    if (!p.rolloutGeneration) {
      const active = await pointer(w.s, w.db);
      requireEvidence(active?.release.candidate.revision === p.revision, 'ACTIVE_MISMATCH');
    }
    if (w.s.mode === 'msk') {
      const bound = await required<{ baseline: string; routeGeneration: number }>(
        w.db,
        deployment(w.s.id, 'BROKER_BASELINE'),
      );
      requireEvidence(
        bound.value.baseline &&
          bound.value.baseline === p.baselineRef &&
          bound.value.routeGeneration === p.routeGeneration,
        'MISSING_BASELINE',
      );
      guards.push(check(bound));
    } else {
      const disk = await required<WalRecord>(w.db, deployment(w.s.id, 'WAL#' + p.volumeId));
      const wal = disk.value;
      requireEvidence(
        p.volumeId &&
          wal.volumeId === p.volumeId &&
          wal.owner === p.instanceId &&
          wal.uuid === p.filesystemUuid &&
          wal.queueGeneration === p.queueGeneration &&
          !wal.protectedBy &&
          !wal.sourceVolumeId &&
          !wal.parked.length &&
          (p.unit === 'collector'
            ? wal.disposition === 'OPEN' && wal.startId === p.startId && wal.revision === p.revision
            : ['CLEAN_EMPTY', 'NEW_EMPTY'].includes(wal.disposition)),
        'WAL_START',
      );
      guards.push(check(disk));
    }
  }
  return guards;
}

async function confirm(
  w: Run,
  role: FleetRole,
  p: StartPermit,
  initial: HostInspection,
  label: string,
) {
  const end = p.expiresAt;
  for (let i = 0; i < 24; i++) {
    const x = await inspect(w, p.instanceId, role, label + '-observe-' + p.unit + '-' + i, end);
    const u = x[p.unit];
    requireEvidence(x.bootId === initial.bootId, 'BOOT_CHANGED');
    if (u.state === 'RUNNING' && u.ready) {
      const live: StartPermit = { ...p, state: 'RUNNING' };
      requireEvidence(
        u.invocationId && u.processStart && u.pid && u.pid > 1 && u.slot?.startId === p.startId,
        'PROBE_FAILED',
      );
      live.invocationId = u.invocationId;
      live.pid = u.pid;
      live.processStart = u.processStart;
      sameProcess(live, x);
      if (p.probeId) {
        if (
          !x.probe ||
          (x.probe.status === 'SUBMITTING' &&
            x.probe.probeId === p.probeId &&
            x.probe.schemaDigest === p.schemaDigest)
        ) {
          await w.wait(5, end);
          continue;
        }
        requireEvidence(role === 'ingress', 'MARKER_MISMATCH');
        await attestMarker(w, live, x, label);
        live.markerVerdict = 'PASS';
      }
      const changed = await w.change(
        'confirm-' + p.unit,
        async (now) => [
          ...(await confirmationGuards(w, role, p, now)),
          ...(await transitionUnit(w.db, w.s.id, p, 'STARTING', live)),
        ],
        end,
      );
      if (!changed) {
        // The previous inspection may itself have been checkpointed. Never
        // use a past process as evidence that the writer is still running.
        const latest = await inspect(w, p.instanceId, role, label + '-recheck-' + p.unit, end);
        sameProcess(live, latest);
        const observed = latest[p.unit];
        requireEvidence(
          observed.ready &&
            observed.slot?.startId === p.startId &&
            observed.slot.state === 'RUNNING' &&
            latest.sampledAt >= x.sampledAt &&
            latest.sampledAt >= w.at - 15 &&
            latest.sampledAt <= w.at + 3,
          'PROCESS_CHANGED',
        );
        await w.change(
          'recheck-confirmation-' + p.unit,
          async (now) => {
            const current = await transitionUnit(w.db, w.s.id, p, 'STARTING', live);
            requireEvidence(
              current.every((change) => change.after === undefined),
              'START_FENCED',
            );
            return [...(await confirmationGuards(w, role, p, now)), ...current];
          },
          end,
        );
      }
      return live;
    }
    await w.wait(5, end);
  }
  throw new Blocked('START_DEADLINE');
}

export async function startUnits(
  w: Run,
  id: string,
  role: FleetRole,
  plan: StartPlan,
  initial: HostInspection,
  label: string,
  mode: 'launch' | 'activate' | 'replay',
  recovery?: Recovery,
) {
  requireEvidence(!plan.observationOnly, 'OBSERVATION_ONLY');
  let x = initial;
  const order: Unit[] = plan.forwarder ? ['forwarder', 'collector'] : ['collector'];
  let started: StartPermit | undefined;
  for (const unit of order) {
    if (started) x = await inspect(w, id, role, label + '-after-forwarder');
    const p = await buildPermit(w, id, role, plan, unit, x, label, recovery);
    await authorize(w, role, p);
    if (mode !== 'launch') {
      const u = x[unit];
      const expectedRevision =
        u.lastStoppedRevision ?? u.preparedRevision ?? u.installedRevision ?? plan.revision;
      const action = {
        expectedRevision,
        unit,
        startId: p.startId,
        ...(p.rolloutGeneration ? { rolloutGeneration: p.rolloutGeneration } : {}),
      };
      if (mode === 'replay') {
        requireEvidence(
          p.volumeGeneration && p.volumeId && p.filesystemUuid && recovery,
          'NO_REPLAY_DISK',
        );
        await command(
          w,
          id,
          role,
          label + '-execute-' + unit,
          {
            ...action,
            verb: 'replay-wal',
            replayPhase: 'START_UNIT',
            volumeId: p.volumeId,
            volumeGeneration: p.volumeGeneration,
            filesystemUuid: p.filesystemUuid,
            sourceGeneration: recovery.sourceGeneration,
          },
          p.expiresAt,
        );
      } else
        await command(
          w,
          id,
          role,
          label + '-execute-' + unit,
          { ...action, verb: 'activate', revision: plan.revision },
          p.expiresAt,
        );
    }
    started = await confirm(w, role, p, x, label);
  }
  requireEvidence(started, 'NO_COLLECTOR');
  if (role === 'ingress') {
    for (let i = 0; i < 24; i++) {
      const check = await inspect(w, id, role, label + '-ready-' + i);
      sameProcess(started, check);
      if (check.admission && check.collector.ready) return started;
      await w.wait(5);
    }
    throw new Blocked('ADMISSION_CLOSED');
  }
  return started;
}
