import { isDeepStrictEqual } from 'node:util';
import {
  DescribeInstanceRefreshesCommand,
  StartInstanceRefreshCommand,
  SuspendProcessesCommand,
  type InstanceRefresh,
  type StartInstanceRefreshCommandInput,
} from '@aws-sdk/client-auto-scaling';
import { fleet } from './admission.js';
import { bounded, type Scope } from './aws.js';
import { operation, requireEvidence } from './contracts.js';
import { gated } from './fences.js';
import {
  activeHost,
  atRest,
  liveFleet,
  sameBounds,
  verifyMinimum,
  type FleetState,
} from './fleet-state.js';
import type { Template } from './launch.js';
import { pendingKey, type Rollout } from './registry.js';
import type { Run } from './runtime.js';
import { check, put, required } from './store.js';

const terminal = new Set([
  'Successful',
  'Failed',
  'Cancelled',
  'RollbackFailed',
  'RollbackSuccessful',
]);
export function preferences(desired: number) {
  const first = Math.floor(100 / desired);
  requireEvidence(Number.isSafeInteger(desired) && desired >= 3 && first >= 1, 'UNSAFE_CHECKPOINT');
  return {
    MinHealthyPercentage: 100,
    MaxHealthyPercentage: 100,
    InstanceWarmup: 180,
    CheckpointPercentages: [first, 100],
    CheckpointDelay: 300,
    SkipMatching: true,
    AutoRollback: false,
    ScaleInProtectedInstances: 'Wait',
    StandbyInstances: 'Wait',
  } as const;
}
export function refreshRequest(
  base: FleetState,
  target: Template,
): StartInstanceRefreshCommandInput {
  atRest(base);
  requireEvidence(
    base.template.id === target.id &&
      target.version !== base.template.version &&
      Number.isSafeInteger(target.version) &&
      target.version > 0 &&
      base.max > base.desired &&
      base.members.every(
        (m) => m.template === base.template.id && m.version === base.template.version,
      ),
    'UNSAFE_TEMPLATE',
  );
  const prefs = preferences(base.desired);
  return {
    AutoScalingGroupName: base.name,
    Strategy: 'Rolling',
    DesiredConfiguration: {
      LaunchTemplate: { LaunchTemplateId: target.id, Version: String(target.version) },
    },
    Preferences: { ...prefs, CheckpointPercentages: [...prefs.CheckpointPercentages] },
  };
}
export function verifyRefresh(
  r: InstanceRefresh,
  request: StartInstanceRefreshCommandInput,
  since: number,
) {
  const target = request.DesiredConfiguration?.LaunchTemplate,
    actual = r.DesiredConfiguration?.LaunchTemplate;
  const prefs = r.Preferences;
  requireEvidence(
    r.InstanceRefreshId &&
      r.Status &&
      r.StartTime &&
      Math.floor(r.StartTime.getTime() / 1000) >= since - 3 &&
      r.AutoScalingGroupName === request.AutoScalingGroupName &&
      target &&
      actual &&
      actual.LaunchTemplateId === target.LaunchTemplateId &&
      actual.Version === target.Version &&
      !r.DesiredConfiguration?.MixedInstancesPolicy &&
      r.Strategy === request.Strategy &&
      !r.RollbackDetails &&
      prefs &&
      !prefs.BakeTime &&
      !prefs.AlarmSpecification?.Alarms?.length &&
      Object.entries(request.Preferences ?? {}).every(([key, val]) =>
        isDeepStrictEqual(prefs[key as keyof typeof prefs], val),
      ),
    'REFRESH_CONFLICT',
  );
  requireEvidence(['Pending', 'InProgress', 'Successful'].includes(r.Status), 'REFRESH_FAILED');
  return {
    id: r.InstanceRefreshId,
    status: r.Status,
    startedAt: Math.floor(r.StartTime.getTime() / 1000),
  };
}
export function previousRefreshes(records: InstanceRefresh[], group: string) {
  const ids = records.map((r) => {
    requireEvidence(
      r.InstanceRefreshId &&
        r.AutoScalingGroupName === group &&
        r.Status &&
        terminal.has(r.Status) &&
        r.EndTime &&
        r.StartTime &&
        r.EndTime >= r.StartTime,
      'REFRESH_BUSY',
    );
    return r.InstanceRefreshId;
  });
  requireEvidence(ids.length === new Set(ids).size, 'REFRESH_DUPLICATE');
  return ids;
}
export function adoptRefresh(
  records: InstanceRefresh[],
  request: StartInstanceRefreshCommandInput,
  prior: string[],
  since: number,
  serviceId?: string,
) {
  const created = records.filter(
    (r) => !r.InstanceRefreshId || !prior.includes(r.InstanceRefreshId),
  );
  if (!created.length) return null;
  const [r] = created;
  requireEvidence(
    created.length === 1 && r && (!serviceId || r.InstanceRefreshId === serviceId),
    'AMBIGUOUS_REFRESH',
  );
  return verifyRefresh(r, request, since);
}
export async function refreshes(s: Scope, name: string) {
  // The service returns newest first. Preserve this complete window during adoption.
  const result = await fleet(s).send(
    new DescribeInstanceRefreshesCommand({ AutoScalingGroupName: name, MaxRecords: 50 }),
    bounded(),
  );
  requireEvidence(
    result.InstanceRefreshes && result.InstanceRefreshes.length <= 50,
    'NO_REFRESH_INVENTORY',
  );
  return result.InstanceRefreshes;
}
export async function startRefresh(
  w: Run,
  base: FleetState,
  request: StartInstanceRefreshCommandInput,
) {
  const prior = await w.read('refresh-window', async () =>
    previousRefreshes(await refreshes(w.s, base.name), base.name),
  );
  return w.effect<{ id: string; startedAt: number }>({
    id: 'refresh-' + base.role,
    verb: 'refresh-fleet',
    parameters: { request, prior },
    interval: 15,
    seconds: 180,
    guard: async () => {
      const [live, rows, guards] = await Promise.all([
        liveFleet(w.s, base.role),
        refreshes(w.s, base.name),
        gated(w, base.role),
      ]);
      requireEvidence(
        isDeepStrictEqual(base, live) &&
          isDeepStrictEqual(prior, previousRefreshes(rows, base.name)),
        'BASE_CHANGED',
      );
      return guards;
    },
    issue: async () =>
      (await fleet(w.s).send(new StartInstanceRefreshCommand(request), bounded()))
        .InstanceRefreshId,
    observe: async (serviceId, _now, since) => {
      const seen = adoptRefresh(await refreshes(w.s, base.name), request, prior, since, serviceId);
      return seen
        ? { state: 'verified', result: { id: seen.id, startedAt: seen.startedAt } }
        : { state: 'waiting' };
    },
    commit: async (result, now) => {
      const key = operation(w.ref, 'REFRESH#' + w.ref.workId);
      const slot = await w.db.get(key);
      requireEvidence(!slot.value, 'REFRESH_RECORDED');
      return [
        ...(await gated(w, base.role)),
        put(slot, { ...result, role: base.role, request, at: now }),
      ];
    },
  });
}

export function replacementInventory(
  base: FleetState,
  live: FleetState,
  target: Template,
  completed: string[],
  retired: string[],
) {
  const before = base.members.filter((m) => live.members.some((h) => h.id === m.id));
  const added = live.members.filter((m) => !base.members.some((h) => h.id === m.id));
  const missing = base.members.filter((m) => !before.includes(m));
  requireEvidence(
    (sameBounds(base, live) || sameBounds({ ...base, template: target }, live)) &&
      base.desired === live.desired &&
      isDeepStrictEqual(base.suspended, live.suspended) &&
      live.members.length >= base.desired &&
      live.members.length <= base.desired + 1 &&
      before.every((old) =>
        live.members.some(
          (m) =>
            m.id === old.id &&
            m.zone === old.zone &&
            m.template === old.template &&
            m.version === old.version &&
            (activeHost(m) ||
              ['Terminating', 'Terminating:Wait', 'Terminating:Proceed'].includes(m.state)),
        ),
      ) &&
      added.every(
        (m) =>
          m.template === target.id &&
          m.version === target.version &&
          (activeHost(m) ||
            ['Pending', 'Pending:Wait', 'Pending:Proceed', 'InService'].includes(m.state)),
      ) &&
      completed.every((id) => added.some((m) => m.id === id && activeHost(m))) &&
      retired.every((id) => missing.some((m) => m.id === id)) &&
      added.length <= completed.length + 1 &&
      missing.length <= retired.length + 1 &&
      added.length >= missing.length,
    'REFRESH_BOUNDARY',
  );
  verifyMinimum(live, live.members, base.desired);
  return { added, missing };
}

export async function stopRefresh(w: Run, base: FleetState, id: string, code: string) {
  // Never resume a refresh from an alarm. Freeze starts before requesting suspension.
  await w.change('close-refresh-grants', async () => {
    const slot = await required<Rollout>(w.db, pendingKey(w.s.id));
    const p = slot.value;
    requireEvidence(
      p.operationId === w.ref.operationId && p.generation === w.lease('ROLLOUT').generation,
      'FENCED',
    );
    if (p.grantsState === 'BLOCKED') return [];
    return [
      put(slot, {
        ...p,
        grantsState: 'BLOCKED',
        overrideEnabled: false,
        phase: 'BLOCKED',
        reasonCode: code,
        grantGeneration: p.grantGeneration + 1,
      }),
    ];
  });
  const params = { AutoScalingGroupName: base.name, ScalingProcesses: ['InstanceRefresh'] };
  const needsPause = async () => {
    const [rows, view] = await Promise.all([refreshes(w.s, base.name), liveFleet(w.s, base.role)]);
    const current = rows[0];
    requireEvidence(current?.InstanceRefreshId === id && current.Status, 'REFRESH_REPLACED');
    return !terminal.has(current.Status) && !view.suspended.includes('InstanceRefresh');
  };
  if (!(await w.read('read-refresh-on-failure', needsPause))) return;
  await w.effect({
    id: 'suspend-' + id,
    verb: 'pause-refresh',
    parameters: params,
    interval: 15,
    seconds: 120,
    guard: async () => {
      const p = await required<Rollout>(w.db, pendingKey(w.s.id));
      requireEvidence(
        p.value.operationId === w.ref.operationId &&
          p.value.grantsState === 'BLOCKED' &&
          (await needsPause()),
        'REFRESH_CHANGED',
      );
      return [check(p)];
    },
    issue: async () => {
      await fleet(w.s).send(new SuspendProcessesCommand(params), bounded());
      return id;
    },
    observe: async () =>
      (await needsPause())
        ? { state: 'waiting' }
        : { state: 'verified', result: { pausedOrTerminal: true } },
  });
}
