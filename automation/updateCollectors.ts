import { isDeepStrictEqual } from 'node:util';
import type { HostInspection, Routes, StartPermit } from '../scripts/ubuntu/contract.js';
import { checkReservation, validateHeadroom } from './capacity.js';
import { Blocked, canonical, hash, operation, requireEvidence, type Role } from './contracts.js';
import { bake, convergence, retired, verifyMember } from './convergence.js';
import { sameProcess } from './drain.js';
import { drainKey, type DrainReceipt } from './drainCollector.js';
import { gate, gated, sameRoutes } from './fences.js';
import {
  activities,
  confirmMembership,
  liveFleet,
  reservation,
  stableFleet,
  startedActivity,
  type FleetState,
  type Member,
  type Reservation,
} from './fleet-state.js';
import { approveHost, finishGrant, registerHost } from './grants.js';
import { yieldToGrowth } from './growth-queue.js';
import { readyGroups } from './group-health.js';
import { confirmedServing } from './launch.js';
import { proveDelivery } from './offsets.js';
import { routeKey, type Rollout } from './registry.js';
import { releaseHealth } from './release-health.js';
import { durable, type Run } from './runtime.js';
import { command, inspect } from './ssm.js';
import { classifyStandby, rebalance, removeSpare, standby } from './standby.js';
import { selectVariant, startPlan, startUnits, type StartPlan } from './start.js';
import { put, required } from './store.js';

export function staged(x: HostInspection, old: StartPermit, next: StartPlan, now: number) {
  sameProcess(old, x);
  const c = x.collector,
    f = x.forwarder;
  requireEvidence(
    x.sampledAt >= now - 15 &&
      x.sampledAt <= now + 3 &&
      c.ready &&
      c.installedRevision === old.revision &&
      c.stagedRevision === next.revision &&
      c.graphDigest === next.graphDigest &&
      c.routes &&
      sameRoutes(c.routes, next.routes) &&
      c.challenge &&
      /^[a-f0-9]{64}$/.test(c.challenge) &&
      c.challenge !== old.challenge &&
      (!next.forwarder ||
        (f.graphDigest === next.forwarder &&
          f.stagedRevision === next.revision &&
          f.challenge &&
          /^[a-f0-9]{64}$/.test(f.challenge) &&
          f.routes &&
          sameRoutes(
            f.routes,
            next.routes.filter((r) => r !== 'main'),
          ))),
    'STAGE_NOT_VERIFIED',
  );
}
export function handoff(
  receipt: DrainReceipt,
  old: StartPermit,
  op: string,
  role: Role,
  since: number,
) {
  const r = receipt;
  requireEvidence(
    r.operationId === op &&
      r.instanceId === old.instanceId &&
      r.role === role &&
      r.at >= since &&
      r.revision === old.revision &&
      r.startId === old.startId &&
      r.gateDigest &&
      (old.volumeId
        ? r.journalDigest &&
          r.volumeId === old.volumeId &&
          ['CLEAN_EMPTY', 'PARKED'].includes(r.disposition)
        : !r.volumeId &&
          (role === 'ingress'
            ? r.disposition === 'PRODUCER_SETTLED'
            : r.disposition === 'WITHDRAWN' && r.handoffDigest)),
    'DRAIN_UNVERIFIED',
  );
  return r.disposition;
}
export function sourceDisk(old: StartPermit, x: HostInspection, parked: boolean) {
  requireEvidence(
    !x.admission && (parked ? x.bootId !== old.bootId : x.bootId === old.bootId),
    'BOOT_CHANGED',
  );
  if (!old.volumeId) {
    requireEvidence(!x.mount && !parked, 'UNEXPECTED_DISK');
    return;
  }
  const m = x.mount;
  requireEvidence(
    m &&
      m.bootId === x.bootId &&
      m.writable &&
      (parked
        ? m.volumeId !== old.volumeId &&
          m.filesystemUuid !== old.filesystemUuid &&
          m.creation === 'COMPLETE'
        : m.volumeId === old.volumeId && m.filesystemUuid === old.filesystemUuid),
    'DISK_MISMATCH',
  );
}

async function drainAndReplace(
  w: Run,
  old: StartPermit,
  role: Role,
  plan: StartPlan,
  p: Rollout,
  label: string,
) {
  const id = old.instanceId,
    op = w.ref.operationId;
  const drainWorkId = w.id(label + '-drain');
  const since = w.at;
  const result = await w.child(
    drainWorkId,
    'drainCollector',
    {
      kind: 'drain',
      instanceId: id,
      role,
      targetRevision: plan.revision,
      parked: old.volumeId ? p.disabled.filter((r) => old.routes.includes(r)) : [],
    },
    3600,
  );
  requireEvidence(
    result.phase === 'DRAINED' && result.observedRevision === old.revision,
    'DRAIN_INCOMPLETE',
  );
  const disposition = await w.read('prove-drain', async () => {
    const row = await required<DrainReceipt>(w.db, drainKey(w.s.id, id, op, drainWorkId));
    return handoff(row.value, old, op, role, since);
  });
  if (disposition === 'PARKED') {
    requireEvidence(old.volumeId && role === 'ingress' && w.s.mode === 'ebs', 'PARK_UNAUTHORIZED');
    const fresh = await w.child(
      w.id(label + '-replace'),
      'recoverWalVolume',
      {
        kind: 'replace-standby',
        instanceId: id,
        volumeId: old.volumeId,
        bootId: old.bootId,
        revision: plan.revision,
        drainWorkId,
      },
      7200,
    );
    requireEvidence(fresh.phase === 'NEW_EMPTY', 'REPLACEMENT_UNVERIFIED');
  }
  const x = await inspect(w, id, role, label + '-ready-to-start');
  sourceDisk(old, x, disposition === 'PARKED');
  return x;
}
async function activate(
  w: Run,
  member: Member,
  role: Role,
  plan: StartPlan,
  x: HostInspection,
  label: string,
) {
  const { id } = member;
  if (x.mount) await w.lock('WAL#' + x.mount.volumeId, label + '-wal');
  const routeGeneration = await w.read('verify-current-generation', async () => {
    const { p } = await gate(w);
    const policy = (await required<Routes>(w.db, routeKey(w.s.id))).value;
    requireEvidence(
      p.role === role &&
        p.targetRevision === plan.revision &&
        sameRoutes(policy.allowed, plan.routes) &&
        sameRoutes(p.approved, plan.routes) &&
        policy.phase !== 'CLOSED',
      'FORBIDDEN_REVISION',
    );
    return policy.routeGeneration;
  });
  await approveHost(w, {
    id,
    role,
    templateId: member.template,
    templateVersion: member.version,
    bootId: x.bootId,
    revision: plan.revision,
    routeGeneration,
    approvalId: w.id(label + '-activate'),
    units: plan.forwarder ? ['forwarder', 'collector'] : ['collector'],
    expiresAt: Math.min(w.at + 600, w.deadline),
  });
  const permit = await startUnits(w, id, role, plan, x, label + '-start', 'activate');
  await registerHost(w, permit, role);
  if (x.mount) await w.unlock();
  if (role === 'egress') await readyGroups(w, permit, w.at + 300);
  return permit;
}
async function reconfigure(
  w: Run,
  r: Reservation,
  member: Member,
  previous: StartPlan,
  plan: StartPlan,
  p: Rollout,
) {
  const id = member.id,
    role = r.base.role,
    label = 'host-' + id;
  await w.lock('HOST#' + id, label);
  const old = await verifyMember(w, member, role, previous, label + '-prior', p.disabled);
  const stage = await command(w, id, role, label + '-stage', {
    verb: 'stage',
    expectedRevision: old.revision,
    revision: plan.revision,
    rolloutGeneration: p.generation,
    ...(plan.variant ? { variant: plan.variant } : {}),
  });
  requireEvidence(
    stage.observedRevision === old.revision && stage.stagedRevision === plan.revision,
    'STAGE_MISMATCH',
  );
  const prepared = await inspect(w, id, role, label + '-staged');
  staged(prepared, old, plan, w.at);
  const before = await stableFleet(w, role);
  checkReservation(r, before);
  await validateHeadroom(w, before, [member]);
  await releaseHealth(w);
  const entered = await standby(w, before, id, true);
  const stopped = await drainAndReplace(w, old, role, plan, p, label);
  const started = await activate(w, member, role, plan, stopped, label);
  const isolated = await w.read('recheck-standby', () => liveFleet(w.s, role));
  requireEvidence(classifyStandby(before, isolated, id, true) === 'confirmed', 'ISOLATION_LOST');
  const exited = await standby(w, isolated, id, false);
  checkReservation(r, exited.view);
  await confirmedServing(w, started, role, w.at + 600);
  const permit = await verifyMember(w, member, role, plan, label + '-post');
  requireEvidence(permit.startId === started.startId, 'PROCESS_CHANGED');
  const proof = {
    instance: id,
    old: old.startId,
    current: started.startId,
    enter: entered.activityId,
    exit: exited.activityId,
    revision: plan.revision,
  };
  await finishGrant(w, id, role, hash(canonical(proof)));
  await w.change('journal-switch', async () => {
    const key = operation(w.ref, 'UPDATED#' + w.ref.workId + '#' + id);
    const row = await w.db.get(key);
    if (row.value) {
      requireEvidence(isDeepStrictEqual(row.value, proof), 'SWITCH_CONFLICT');
      return [];
    }
    return [...(await gated(w, role)), put(row, proof)];
  });
  await w.unlock();
  return exited.view;
}

export async function retireSpares(w: Run, r: Reservation, view: FleetState) {
  checkReservation(r, view);
  const role = r.base.role;
  for (let i = r.spares.length - 1; i >= 0; i--) {
    const spare = r.spares[i]!,
      remaining = [...r.base.members, ...r.spares.slice(0, i)];
    const receipt = await w.read('confirm-owned-spare', async () => {
      const events = await activities(w.s, role, r.reservedAt);
      return startedActivity(events, spare.id, 'launch', r.reservedAt);
    });
    requireEvidence(receipt && receipt === r.activities[i], 'SPARE_NOT_OWNED');
    await releaseHealth(w);
    await validateHeadroom(w, view, [spare]);
    const since = w.at;
    await removeSpare(w, view, spare, remaining, 'retire');
    await retired(w, spare.id, role, since, w.at + 1800);
    view = await stableFleet(w, role);
    confirmMembership(view, remaining, []);
  }
  if (r.suspendedByUs) view = await rebalance(w, view, false, 'restore');
  requireEvidence(isDeepStrictEqual(r.base, view), 'RESTORE_INCOMPLETE');
}
export function reverseOrder(r: Reservation) {
  const hosts = r.base.members;
  const subset = r.changed ?? hosts.map((m) => m.id);
  requireEvidence(
    subset.length <= hosts.length && subset.every((id, i) => hosts[i]?.id === id),
    'REVERSE_ORDER',
  );
  return hosts.slice(0, subset.length).reverse();
}
export async function update(w: Run) {
  const input = w.input;
  requireEvidence(
    input.kind === 'update' &&
      w.row.parent?.workId === 'root' &&
      input.request.strategy === 'ssm' &&
      input.request.operationId === w.ref.operationId &&
      input.request.deploymentId === w.s.id,
    'INVALID_UPDATE',
  );
  const { role, rollback, request } = input;
  const p = await w.read('authorize-maintenance', async () => (await gate(w)).p);
  const r = await reservation(w, role, rollback);
  requireEvidence(
    p.role === role &&
      p.strategy === 'ssm' &&
      !!p.rollback === rollback &&
      p.overrideEnabled &&
      p.targetRevision === p.revision &&
      p.revision === r.revision &&
      (rollback ? request.expectedRevision : request.revision) === p.revision &&
      p.targetTemplate === r.base.template.id &&
      p.targetVersion === r.base.template.version &&
      p.allowance === 1 &&
      !p.granted?.length &&
      input.variant === selectVariant(p.approved),
    'MAINTENANCE_SCOPE',
  );
  const previous = await startPlan(
    w,
    role,
    r.previous,
    role === 'egress' ? selectVariant(p.previousRoutes ?? []) : undefined,
  );
  const plan = await startPlan(w, role, p.revision, role === 'egress' ? input.variant : undefined);
  requireEvidence(sameRoutes(plan.routes, p.approved), 'ROUTES_MISMATCH');
  let view = await stableFleet(w, role);
  checkReservation(r, view);
  const ordered = rollback ? reverseOrder(r) : r.base.members;
  for (const [index, member] of ordered.entries()) {
    await yieldToGrowth(w);
    view = await reconfigure(w, r, member, previous, plan, p);
    try {
      await releaseHealth(w);
      if (role === 'egress') await proveDelivery(w, plan.routes);
      if (index === 0) await bake(w, view, 300, member.id);
    } catch (error) {
      // Only a settled host boundary can return control for automatic reversal.
      // Retain the zonal surge and never report convergence for a partial batch.
      if (
        !rollback &&
        error instanceof Blocked &&
        ['RELEASE_ALARM', 'PROGRESS_UNVERIFIED', 'CANARY_UNHEALTHY'].includes(error.code)
      ) {
        await w.change('request-reversal', async () => {
          const receipt = await w.db.get(operation(w.ref, 'REVERSE#' + role));
          const value = {
            workId: w.ref.workId,
            reasonCode: error.code,
            changed: ordered.slice(0, index + 1).map((m) => m.id),
          };
          if (receipt.value) {
            requireEvidence(isDeepStrictEqual(receipt.value, value), 'REVERSE_CONFLICT');
            return [];
          }
          return [...(await gated(w, role)), put(receipt, value)];
        });
        return w.success('REVERSAL_REQUIRED', p.revision);
      }
      throw error;
    }
  }
  await retireSpares(w, r, view);
  await convergence(w, role, plan, 'updated', r.base.desired, r.base.template, r.base.min);
  return w.success('UPDATED', p.revision);
}
export const handler = durable('updateCollectors', update);
