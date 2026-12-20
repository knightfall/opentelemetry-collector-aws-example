import { isDeepStrictEqual } from 'node:util';
import { arrangeCapacity, checkReservation, saveReservation } from './capacity.js';
import { Blocked, canonical, hash, operation, requireEvidence, type Role } from './contracts.js';
import { convergence, verifyMember } from './convergence.js';
import { approvedTemplate, type Deployment } from './deployment-state.js';
import { advance, sealed, withRole } from './fences.js';
import {
  capacityPlan,
  reservation,
  stableFleet,
  type FleetState,
  type Reservation,
} from './fleet-state.js';
import { yieldToGrowth } from './growth-queue.js';
import { proveDelivery } from './offsets.js';
import { releaseHealth } from './release-health.js';
import type { Run } from './runtime.js';
import { selectVariant, startPlan } from './start.js';
import { required } from './store.js';
import type { Release } from './admission.js';
export function planFor(w: Run, release: Release, role: Role) {
  return startPlan(
    w,
    role,
    release.candidate.revision,
    role === 'egress' ? selectVariant(release.eligible) : undefined,
  );
}
export async function inspectFleets(
  w: Run,
  d: Deployment,
  release: Release,
  label: string,
  emptyMinimum = false,
  retiring?: 'a' | 'b',
) {
  const results: string[] = [];
  for (const f of d.fleets) {
    const role = f.role,
      config = d.target.inventory.fleets[role]!;
    const predecessor =
      d.request.strategy === 'instance-refresh' &&
      w.s.mode === 'ebs' &&
      d.target.current?.candidate.revision === release.candidate.revision &&
      d.target.candidate.candidate.revision !== release.candidate.revision;
    const plan = predecessor
      ? await startPlan(
          w,
          role,
          release.candidate.revision,
          undefined,
          undefined,
          'observe-predecessor',
        )
      : await planFor(w, release, role);
    results.push(
      await convergence(
        w,
        role,
        plan,
        label + '-' + role,
        f.desired || config.desired,
        approvedTemplate(release, role),
        emptyMinimum ? 0 : config.min,
        retiring,
      ),
    );
  }
  // Membership and committed-offset bounds remain mandatory even when a
  // corroborated retiring route cannot advance. Withdrawal proves closure.
  if (w.s.mode === 'msk')
    await proveDelivery(
      w,
      release.eligible.filter((r) => r !== retiring),
    );
  return hash(canonical(results));
}
async function reserveSpares(
  w: Run,
  f: FleetState,
  source: Release,
  revision: string,
  reverse: boolean,
) {
  const role = f.role,
    phase = reverse ? 'RESERVING_REVERSE' : 'RESERVING';
  const needed = capacityPlan(f) - f.desired;
  const plan = await planFor(w, source, role);
  await advance(w, phase + '-' + role, (p) =>
    withRole(p, phase, role, plan.revision, f.template, Math.max(needed, 1), plan.variant),
  );
  await arrangeCapacity(w, f, plan, revision, undefined, reverse);
  await advance(w, phase + '-done-' + role, (p) => sealed(p, 'RESERVED'));
}

function baseReservation(
  f: FleetState,
  previous: string,
  revision: string,
  at: number,
): Reservation {
  return {
    base: f,
    previous,
    revision,
    capacity: f.desired,
    spares: [],
    activities: [],
    suspendedByUs: false,
    reservedAt: at,
  };
}
export async function reserveFleets(w: Run, d: Deployment) {
  const { current, candidate } = d.target;
  requireEvidence(current, 'MISSING_PREDECESSOR');
  for (const f of d.fleets) {
    requireEvidence(isDeepStrictEqual(f, await stableFleet(w, f.role)), 'FLEET_CHANGED');
    if (d.request.strategy === 'ssm')
      await reserveSpares(w, f, current, candidate.candidate.revision, false);
    else
      await saveReservation(
        w,
        baseReservation(f, current.candidate.revision, candidate.candidate.revision, w.at),
      );
  }
}
export type ForwardState = { completed: Role[]; partial?: { role: Role; workId: string } };
async function switched(w: Run, f: FleetState, workId: string, revision: string) {
  return w.read('verify-change-journal', async () => {
    const receipt = await required<{ workId: string; changed: string[] }>(
      w.db,
      operation(w.ref, 'REVERSE#' + f.role),
    );
    const ids = receipt.value.changed;
    requireEvidence(
      receipt.value.workId === workId &&
        ids.length > 0 &&
        ids.length <= f.members.length &&
        ids.every((id, i) => id === f.members[i]?.id),
      'INCOMPLETE_JOURNAL',
    );
    const rows = await Promise.all(
      f.members.map((m) =>
        w.db.get<{
          instance: string;
          revision: string;
          old: string;
          current: string;
        }>(operation(w.ref, 'UPDATED#' + workId + '#' + m.id)),
      ),
    );
    requireEvidence(
      rows.every(({ value: v }, i) =>
        i < ids.length
          ? v?.instance === ids[i] &&
            v?.revision === revision &&
            v.current &&
            v.old &&
            v.current !== v.old
          : !v,
      ),
      'MISSING_HOST_RECEIPT',
    );
    return ids;
  });
}
export async function reserveReturn(
  w: Run,
  d: Deployment,
  state: ForwardState,
  retiring?: 'a' | 'b',
) {
  const { current, candidate } = d.target;
  requireEvidence(
    current && candidate.rollbackRevision === current.candidate.revision,
    'RETURN_UNAPPROVED',
  );
  for (const f of d.fleets) {
    const view = await stableFleet(w, f.role);
    const from = candidate.candidate.revision,
      to = current.candidate.revision;
    if (state.completed.includes(f.role)) {
      await convergence(
        w,
        f.role,
        await planFor(w, candidate, f.role),
        'before-reverse-' + f.role,
        f.desired,
        approvedTemplate(candidate, f.role),
        f.min,
        retiring,
      );
      if (d.request.strategy === 'ssm') await reserveSpares(w, view, candidate, to, true);
      else await saveReservation(w, baseReservation(view, from, to, w.at), true);
    } else if (d.request.strategy === 'ssm') {
      const old = await reservation(w, f.role);
      checkReservation(old, view);
      const changed =
        state.partial?.role === f.role ? await switched(w, f, state.partial.workId, from) : [];
      if (retiring && changed.length && w.s.mode === 'ebs') {
        const plan = await planFor(w, candidate, f.role);
        for (const member of f.members.slice(0, changed.length)) {
          const label = 'before-reverse-' + member.id;
          await w.lock('HOST#' + member.id, label);
          await verifyMember(w, member, f.role, plan, label, [], retiring);
          await w.unlock();
        }
      }
      await saveReservation(w, { ...old, previous: from, revision: to, changed }, true);
    } else requireEvidence(isDeepStrictEqual(view, f), 'UNEXPECTED_REPLACEMENT');
  }
}
export async function changeFleet(
  w: Run,
  d: Deployment,
  f: FleetState,
  state: ForwardState,
  reverse: boolean,
) {
  const { request, target } = d,
    role = f.role;
  const destination = reverse ? target.current : target.candidate;
  requireEvidence(destination, 'MISSING_PREDECESSOR');
  const revision = destination.candidate.revision;
  const variant = selectVariant(destination.eligible);
  const native = request.strategy === 'instance-refresh',
    bootstrap = request.strategy === 'bootstrap';
  if (reverse && native && !state.completed.includes(role)) return;
  const tmpl = approvedTemplate(destination, role);
  if (!bootstrap) await yieldToGrowth(w);
  const label = (reverse ? 'restore-' : 'deploy-') + role;
  const phase = bootstrap ? 'BOOTSTRAPPING' : native ? 'REFRESHING' : 'UPDATING';
  const count = bootstrap ? target.inventory.fleets[role]!.desired : 1;
  await releaseHealth(w, !bootstrap);
  await advance(w, label + '-arm', (p) =>
    withRole(p, phase, role, revision, tmpl, count, role === 'egress' ? variant : undefined),
  );
  try {
    await releaseHealth(w, !bootstrap);
  } catch (error) {
    // No child was dispatched. Revoke only our empty grant generation.
    // A concurrent grant, controller fence or outstanding action still blocks.
    if (error instanceof Blocked)
      await advance(w, label + '-disarm', (p) => {
        requireEvidence(
          p.overrideEnabled &&
            p.phase === phase &&
            p.role === role &&
            p.targetRevision === revision &&
            p.targetTemplate === tmpl.id &&
            p.targetVersion === tmpl.version,
          'OVERRIDE_CHANGED',
        );
        return sealed(p, 'COMPENSATING');
      });
    throw error;
  }
  if (bootstrap) {
    requireEvidence(
      !reverse && isDeepStrictEqual(f, await stableFleet(w, role)),
      'NONEMPTY_BOOTSTRAP',
    );
    await arrangeCapacity(w, f, await planFor(w, destination, role), revision, count);
  } else {
    const workId = w.id(label);
    const result = await w.child(
      workId,
      native ? 'refreshCollectors' : 'updateCollectors',
      {
        kind: native ? 'refresh' : 'update',
        role,
        rollback: reverse,
        request,
        variant,
      },
      24 * 3600,
    );
    requireEvidence(
      result.operationId === request.operationId &&
        result.workId === workId &&
        result.observedRevision === revision,
      'WRONG_CHILD',
    );
    if (!reverse && result.phase === 'REVERSAL_REQUIRED') {
      if (native) {
        await w.read('verify-terminal-reversal', async () => {
          const [refresh, receipt] = await Promise.all([
            required<{ id: string; role: Role }>(w.db, operation(w.ref, 'REFRESH#' + workId)),
            required<{ workId: string; refreshId: string; revision: string; digest: string }>(
              w.db,
              operation(w.ref, 'REVERSE#' + role),
            ),
          ]);
          requireEvidence(
            receipt.value.workId === workId &&
              receipt.value.revision === revision &&
              receipt.value.digest &&
              refresh.value.role === role &&
              receipt.value.refreshId === refresh.value.id,
            'UNVERIFIED_REVERSAL',
          );
          return true;
        });
        state.completed.push(role);
      }
      state.partial = { role, workId };
      await advance(w, label + '-stop', (p) => sealed(p, 'COMPENSATING'));
      return;
    }
    requireEvidence(result.phase === (native ? 'REFRESHED' : 'UPDATED'), 'INVALID_CHILD_RESULT');
  }
  await advance(w, label + '-seal', (p) => sealed(p, 'RECONCILING'));
  await convergence(
    w,
    role,
    await planFor(w, destination, role),
    label + '-reconcile',
    bootstrap ? count : f.desired,
    tmpl,
    bootstrap ? 0 : f.min,
  );
  if (!reverse) state.completed.push(role);
}
