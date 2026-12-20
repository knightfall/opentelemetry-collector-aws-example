import { isDeepStrictEqual } from 'node:util';
import { acceptLaunch } from './capacity.js';
import { Blocked, operation, requireEvidence } from './contracts.js';
import { bake, convergence, retired } from './convergence.js';
import { targets } from './drain.js';
import { gate, gated, sameRoutes } from './fences.js';
import {
  activities,
  liveFleet,
  reservation,
  stableFleet,
  startedActivity,
  type FleetState,
} from './fleet-state.js';
import { launch, type Template } from './launch.js';
import { proveDelivery } from './offsets.js';
import {
  refreshRequest,
  refreshes,
  replacementInventory,
  startRefresh,
  stopRefresh,
  verifyRefresh,
} from './refresh-native.js';
import { put, required } from './store.js';
import { releaseHealth } from './release-health.js';
import { durable, type Run } from './runtime.js';
import { selectVariant, startPlan, type StartPlan } from './start.js';

async function observeRefresh(
  w: Run,
  base: FleetState,
  target: Template,
  plan: StartPlan,
  id: string,
  since: number,
) {
  const request = refreshRequest(base, target),
    role = base.role;
  const proven: string[] = [],
    removed: string[] = [];
  let canaryAt = 0;
  let candidate: string | undefined;
  // The refresh percentage is advisory. Bind every grant to an observed candidate.
  // The service can skip or repeat checkpoints, but cannot self-issue a grant.
  for (let poll = 0; poll < 4800; poll++) {
    await releaseHealth(w);
    const { status, view } = await w.read('observe-refresh', async () => {
      const [rows, view] = await Promise.all([refreshes(w.s, base.name), liveFleet(w.s, role)]);
      const row = rows[0];
      requireEvidence(row && row.InstanceRefreshId === id, 'REFRESH_REPLACED');
      const current = verifyRefresh(row, request, since);
      if (current.status === 'Successful')
        requireEvidence(
          row.EndTime && row.InstancesToUpdate === 0 && row.PercentageComplete === 100,
          'REFRESH_UNCONFIRMED',
        );
      return { status: current.status, view };
    });
    const { added, missing } = replacementInventory(base, view, target, proven, removed);
    const arriving = added.find((m) => !proven.includes(m.id));
    if (candidate) requireEvidence(arriving?.id === candidate, 'CANARY_REPLACED');
    if (arriving) candidate = arriving.id;
    const leaving = missing.find((m) => !removed.includes(m.id));
    if (leaving) {
      await retired(w, leaving.id, role, since, Math.min(w.deadline, w.at + 1800));
      removed.push(leaving.id);
    }
    if (
      arriving &&
      (proven.length === 0 || (removed.length >= proven.length && w.at >= canaryAt + 300))
    ) {
      if (await acceptLaunch(w, arriving, base, plan, since, 'replacement', true)) {
        if (!proven.length) canaryAt = w.at;
        proven.push(arriving.id);
        candidate = undefined;
      }
    }
    if (proven.length === 1 && w.at < canaryAt + 300 && role === 'ingress') {
      const canary = proven[0]!;
      await w.read('check-refresh-canary', async () => {
        requireEvidence(await targets(w.s, canary, true), 'CANARY_UNHEALTHY');
        return true;
      });
    }
    if (
      status === 'Successful' &&
      proven.length === base.desired &&
      removed.length === base.desired
    ) {
      const completed = await stableFleet(w, role);
      requireEvidence(
        isDeepStrictEqual(completed, view) &&
          isDeepStrictEqual(completed.template, target) &&
          completed.members.every((m) => proven.includes(m.id)),
        'REFRESH_INCOMPLETE',
      );
      const events = await w.read('account-refresh-activities', () => activities(w.s, role, since));
      requireEvidence(
        proven.every((host) => startedActivity(events, host, 'launch', since)) &&
          removed.every((host) => startedActivity(events, host, 'terminate', since)) &&
          events.every(
            (a) =>
              a.at < since - 3 ||
              (a.state === 'Successful' &&
                (a.kind === 'launch'
                  ? proven.includes(a.instance)
                  : a.kind === 'terminate' && removed.includes(a.instance))),
          ),
        'REFRESH_ACTIVITY',
      );
      const digest = await convergence(
        w,
        role,
        plan,
        'refresh-completed',
        base.desired,
        target,
        base.min,
      );
      return { completed, digest };
    }
    await w.wait(15);
  }
  throw new Blocked('REFRESH_BUDGET');
}
export async function refresh(w: Run) {
  const input = w.input;
  if (input.kind === 'launch') return launch(w);
  requireEvidence(
    input.kind === 'refresh' &&
      w.row.parent?.workId === 'root' &&
      input.request.strategy === 'instance-refresh' &&
      input.request.operationId === w.ref.operationId &&
      input.request.deploymentId === w.s.id,
    'INVALID_REFRESH',
  );
  const { role, rollback, request } = input;
  const p = await w.read('authorize-refresh', async () => (await gate(w)).p);
  const r = await reservation(w, role, rollback);
  const { base } = r;
  requireEvidence(
    p.role === role &&
      p.strategy === 'instance-refresh' &&
      !!p.rollback === rollback &&
      p.overrideEnabled &&
      p.targetRevision === p.revision &&
      p.revision === r.revision &&
      (rollback ? request.expectedRevision : request.revision) === p.revision &&
      p.targetTemplate === base.template.id &&
      p.targetVersion &&
      p.allowance === 1 &&
      !p.granted?.length &&
      input.variant === selectVariant(p.approved) &&
      !r.spares.length,
    'REFRESH_SCOPE',
  );
  const plan = await startPlan(w, role, p.revision, role === 'egress' ? input.variant : undefined);
  requireEvidence(sameRoutes(plan.routes, p.approved), 'ROUTES_MISMATCH');
  const target = { id: p.targetTemplate, version: p.targetVersion };
  const params = refreshRequest(base, target);
  requireEvidence(isDeepStrictEqual(await stableFleet(w, role), base), 'FLEET_CHANGED');
  await releaseHealth(w);
  const handle = await startRefresh(w, base, params);
  try {
    const { completed, digest } = await observeRefresh(
      w,
      base,
      target,
      plan,
      handle.id,
      handle.startedAt,
    );
    try {
      await bake(w, completed, 300);
      if (role === 'egress') await proveDelivery(w, plan.routes);
    } catch (error) {
      // Only a fully replaced fleet with all drain receipts can request an
      // automatic return. An active or ambiguous refresh stays fenced below.
      if (
        rollback ||
        !(error instanceof Blocked) ||
        !['RELEASE_ALARM', 'PROGRESS_UNVERIFIED', 'TARGET_LOSS'].includes(error.code)
      )
        throw error;
      await w.change('reverse-completed-refresh', async () => {
        const refresh = await required<{ id: string; role: string }>(
          w.db,
          operation(w.ref, 'REFRESH#' + w.ref.workId),
        );
        requireEvidence(
          refresh.value.id === handle.id && refresh.value.role === role,
          'REFRESH_REPLACED',
        );
        const row = await w.db.get(operation(w.ref, 'REVERSE#' + role));
        const reversal = {
          workId: w.ref.workId,
          refreshId: handle.id,
          reasonCode: error.code,
          digest,
          revision: p.revision,
        };
        if (row.value) {
          requireEvidence(isDeepStrictEqual(row.value, reversal), 'REVERSE_CONFLICT');
          return [];
        }
        return [...(await gated(w, role)), put(row, reversal)];
      });
      return w.success('REVERSAL_REQUIRED', p.revision);
    }
    return w.success('REFRESHED', p.revision);
  } catch (e) {
    if (e instanceof Blocked) await stopRefresh(w, base, handle.id, e.code);
    throw e;
  }
}
export const handler = durable('refreshCollectors', refresh);
