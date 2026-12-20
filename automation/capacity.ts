import { isDeepStrictEqual } from 'node:util';
import { Blocked, canonical, hash, operation, requireEvidence } from './contracts.js';
import { grantLaunch, verifyMember } from './convergence.js';
import { targets } from './drain.js';
import { gated } from './fences.js';
import {
  activities,
  activeHost,
  atRest,
  capacityPlan,
  checkAbsence,
  confirmMembership,
  fleetKey,
  liveFleet,
  memberIds,
  sameBounds,
  startedActivity,
  type Activity,
  type FleetState,
  type Member,
  type Reservation,
} from './fleet-state.js';
import { finishGrant } from './grants.js';
import { releaseHealth } from './release-health.js';
import type { Run } from './runtime.js';
import { capacity, rebalance } from './standby.js';
import type { StartPlan } from './start.js';
import { put } from './store.js';

export function newMembers(base: FleetState, view: FleetState, desired: number) {
  const before = memberIds(base.members);
  requireEvidence(
    sameBounds(base, view) &&
      isDeepStrictEqual(base.suspended, view.suspended) &&
      view.desired === desired &&
      view.members.length <= desired &&
      base.members.every((old) => view.members.some((live) => isDeepStrictEqual(live, old))),
    'UNRELATED_SCALING',
  );
  const added = view.members.filter((m) => !before.includes(m.id));
  requireEvidence(
    added.every(
      (m) =>
        m.template === base.template.id &&
        m.version === base.template.version &&
        (activeHost(m) ||
          ['Pending', 'Pending:Wait', 'Pending:Proceed', 'InService'].includes(m.state)),
    ),
    'UNKNOWN_REPLACEMENT',
  );
  return added;
}
export function launchReceipts(added: Member[], events: Activity[], since: number) {
  const ids = memberIds(added);
  requireEvidence(
    events.every((a) => a.at < since - 3 || (a.kind === 'launch' && ids.includes(a.instance))),
    'ACTIVITY_CONFLICT',
  );
  const receipt = added.map((m) => startedActivity(events, m.id, 'launch', since));
  if (receipt.some((a) => a === null)) return null;
  requireEvidence(new Set(receipt).size === added.length, 'DUPLICATE_ACTIVITY');
  return receipt.filter((a): a is string => !!a);
}
export async function acceptLaunch(
  w: Run,
  m: Member,
  base: FleetState,
  plan: StartPlan,
  since: number,
  label: string,
  serving: boolean,
) {
  const result = await grantLaunch(w, m, base.role, plan, since, serving);
  if (result === 'waiting') return false;
  if (result === 'registered') {
    await w.lock('HOST#' + m.id, label + '-' + m.id);
    const running = await verifyMember(w, m, base.role, plan, label + '-' + m.id);
    await finishGrant(
      w,
      m.id,
      base.role,
      hash(canonical([running.startId, running.bootId, running.graphDigest, m.id])),
    );
    await w.unlock();
  }
  return true;
}
async function populate(
  w: Run,
  base: FleetState,
  plan: StartPlan,
  desired: number,
  bootstrap: boolean,
  reverse: boolean,
) {
  const phase = bootstrap ? 'bootstrap' : 'surge';
  const { since } = await capacity(w, base, desired, phase, base.min, reverse);
  const limit = since + 1800;
  const seen = new Set<string>();
  for (let poll = 0; poll < 120; poll++) {
    const view = await w.read('capacity-inventory', () => liveFleet(w.s, base.role), limit);
    const added = newMembers(base, view, desired);
    for (const m of added) seen.add(m.id);
    requireEvidence(seen.size === added.length, 'SPARE_REPLACED');
    let ready = added.length === desired - base.desired;
    for (const m of added) {
      if (
        !(await acceptLaunch(
          w,
          m,
          base,
          plan,
          since,
          reverse ? 'restore-' + phase : phase,
          !bootstrap,
        ))
      )
        ready = false;
    }
    if (ready) {
      const events = await w.read(
        'capacity-activities',
        () => activities(w.s, base.role, since),
        limit,
      );
      const receipts = launchReceipts(added, events, since);
      if (receipts) {
        atRest(view);
        return { view, spares: added, activities: receipts, since };
      }
    }
    await w.wait(15, limit);
  }
  throw new Blocked('CAPACITY_TIMEOUT');
}
export async function validateHeadroom(w: Run, view: FleetState, originals: Member[]) {
  for (const member of originals) checkAbsence(view, member.id);
  if (view.role === 'ingress') {
    for (let i = 0; i < view.members.length; i += 4) {
      const part = view.members.slice(i, i + 4);
      await w.read('verify-zonal-targets', async () => {
        requireEvidence(
          (await Promise.all(part.map((m) => targets(w.s, m.id, true)))).every(Boolean),
          'TARGET_LOSS',
        );
        return true;
      });
    }
  }
}
export async function saveReservation(w: Run, r: Reservation, reverse = false) {
  await w.change('persist-reservation', async () => {
    const slot = await w.db.get<Reservation>(fleetKey(w, r.base.role, reverse));
    if (slot.value) {
      requireEvidence(isDeepStrictEqual(slot.value, r), 'RESERVATION_CONFLICT');
      return [];
    }
    return [...(await gated(w)), put(slot, r)];
  });
}
export async function arrangeCapacity(
  w: Run,
  base: FleetState,
  plan: StartPlan,
  revision: string,
  bootstrapDesired?: number,
  reverse = false,
) {
  const bootstrap = bootstrapDesired !== undefined;
  const desired = bootstrapDesired ?? capacityPlan(base);
  const suspendedByUs = !bootstrap && !base.suspended.includes('AZRebalance');
  const receipt = operation(w.ref, (reverse ? 'REVERSE-' : '') + 'CAPACITY#' + base.role);
  await w.change('capture-fleet', async () => {
    const prior = await w.db.get(receipt);
    const before = { base, desired, suspendedByUs, revision };
    if (prior.value) {
      requireEvidence(isDeepStrictEqual(prior.value, before), 'CAPACITY_CONFLICT');
      return [];
    }
    return [...(await gated(w, base.role)), put(prior, before)];
  });
  await releaseHealth(w, !bootstrap);
  const prepared = suspendedByUs
    ? await rebalance(w, base, true, (reverse ? 'reverse-' : '') + 'prepare-' + base.role)
    : base;
  const result =
    desired > base.desired
      ? await populate(w, prepared, plan, desired, bootstrap, reverse)
      : { view: prepared, spares: [], activities: [], since: w.at };
  if (!bootstrap) await validateHeadroom(w, result.view, base.members);
  const r: Reservation = {
    base,
    previous: plan.revision,
    revision,
    capacity: desired,
    suspendedByUs,
    spares: result.spares,
    activities: result.activities,
    reservedAt: result.since,
  };
  await saveReservation(w, r, reverse);
  return result.view;
}
export function checkReservation(r: Reservation, live: FleetState) {
  const { base, spares, capacity, activities, suspendedByUs } = r;
  requireEvidence(
    sameBounds(base, live) &&
      capacity === live.desired &&
      capacity === capacityPlan(base) &&
      spares.length === activities.length &&
      new Set(activities).size === activities.length &&
      suspendedByUs === !base.suspended.includes('AZRebalance') &&
      isDeepStrictEqual(live.suspended, ['AZRebalance']),
    'INVALID_RESERVATION',
  );
  confirmMembership(live, base.members, spares);
  for (const m of base.members) checkAbsence(live, m.id);
}
