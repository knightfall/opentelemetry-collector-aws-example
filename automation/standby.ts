import {
  EnterStandbyCommand,
  ExitStandbyCommand,
  SuspendProcessesCommand,
  ResumeProcessesCommand,
  SetDesiredCapacityCommand,
  UpdateAutoScalingGroupCommand,
  TerminateInstanceInAutoScalingGroupCommand,
} from '@aws-sdk/client-auto-scaling';
import { isDeepStrictEqual } from 'node:util';
import { fleet } from './admission.js';
import { bounded } from './aws.js';
import { canonical, hash, requireEvidence, type Role } from './contracts.js';
import { gated } from './fences.js';
import {
  activeHost,
  activities,
  atRest,
  checkAbsence,
  confirmMembership,
  liveFleet,
  sameBounds,
  startedActivity,
  verifyMinimum,
  type FleetState,
  type Member,
} from './fleet-state.js';
import type { Run } from './runtime.js';

export function classifyStandby(
  before: FleetState,
  current: FleetState,
  id: string,
  enter: boolean,
) {
  const old = before.members.find((m) => m.id === id),
    candidate = current.members.find((m) => m.id === id);
  const peers = (f: FleetState) => f.members.filter((m) => m.id !== id);
  const expected = before.desired + (enter ? -1 : 1);
  requireEvidence(
    sameBounds(before, current) &&
      expected >= before.min &&
      expected <= before.max &&
      before.suspended.includes('AZRebalance') &&
      isDeepStrictEqual(before.suspended, current.suspended) &&
      old &&
      candidate &&
      old.zone === candidate.zone &&
      old.template === candidate.template &&
      old.version === candidate.version &&
      (enter ? activeHost(old) : old.state === 'Standby') &&
      [expected, before.desired].includes(current.desired) &&
      isDeepStrictEqual(peers(before), peers(current)),
    'INDEPENDENT_SCALING',
  );
  verifyMinimum(current, peers(current));
  if (
    (enter ? candidate.state === 'Standby' : activeHost(candidate)) &&
    current.desired === expected
  )
    return 'confirmed';
  requireEvidence(
    (enter
      ? ['InService', 'EnteringStandby', 'Standby']
      : ['Standby', 'Pending', 'Pending:Proceed', 'InService']
    ).includes(candidate.state),
    'STANDBY_CONFLICT',
  );
  return 'waiting';
}
async function unchanged(w: Run, before: FleetState, role?: Role) {
  const [current, guards] = await Promise.all([liveFleet(w.s, before.role), gated(w, role)]);
  requireEvidence(isDeepStrictEqual(before, current), 'FLEET_DRIFT');
  return guards;
}
export async function standby(w: Run, before: FleetState, id: string, enter: boolean) {
  if (enter) checkAbsence(before, id);
  else classifyStandby(before, before, id, false);
  w.lease('HOST#' + id);
  const verb = enter ? 'enter-standby' : 'exit-standby';
  const members = { AutoScalingGroupName: before.name, InstanceIds: [id] };
  const parameters = { ...members, ...(enter ? { ShouldDecrementDesiredCapacity: true } : {}) };
  return w.effect<{ view: FleetState; activityId: string }>({
    id: verb + '-' + id,
    verb,
    parameters,
    guard: () => unchanged(w, before, before.role),
    interval: 15,
    seconds: 600,
    issue: async () => {
      const response = enter
        ? await fleet(w.s).send(
            new EnterStandbyCommand({ ...members, ShouldDecrementDesiredCapacity: true }),
            bounded(),
          )
        : await fleet(w.s).send(new ExitStandbyCommand(members), bounded());
      return response.Activities?.[0]?.ActivityId;
    },
    observe: async (serviceId, _now, since) => {
      const [view, events] = await Promise.all([
        liveFleet(w.s, before.role),
        activities(w.s, before.role, since),
      ]);
      const activityId = startedActivity(events, id, 'standby', since);
      if (classifyStandby(before, view, id, enter) === 'waiting' || !activityId)
        return { state: 'waiting' };
      requireEvidence(
        (!serviceId || serviceId === activityId) &&
          events.every((a) => a.at < since - 3 || a.id === activityId),
        'ACTIVITY_CONFLICT',
      );
      return { state: 'verified', result: { view, activityId } };
    },
  });
}
export async function rebalance(w: Run, before: FleetState, suspend: boolean, label: string) {
  atRest(before);
  const name = 'AZRebalance';
  requireEvidence(before.suspended.includes(name) !== suspend, 'PROCESS_OWNERSHIP');
  const parameters = { AutoScalingGroupName: before.name, ScalingProcesses: [name] };
  const expected = suspend
    ? [...before.suspended, name].sort()
    : before.suspended.filter((p) => p !== name);
  const { view } = await w.effect<{ view: FleetState }>({
    id: label + '-' + before.role,
    verb: suspend ? 'suspend-balancing' : 'restore-balancing',
    parameters,
    interval: 15,
    seconds: 120,
    guard: () => unchanged(w, before),
    issue: async () => {
      if (suspend) await fleet(w.s).send(new SuspendProcessesCommand(parameters), bounded());
      else await fleet(w.s).send(new ResumeProcessesCommand(parameters), bounded());
      return undefined;
    },
    observe: async () => {
      const view = await liveFleet(w.s, before.role);
      if (isDeepStrictEqual(before, view)) return { state: 'waiting' };
      requireEvidence(
        isDeepStrictEqual({ ...before, suspended: expected }, view),
        'PROCESS_CHANGED',
      );
      return { state: 'verified', result: { view } };
    },
  });
  return view;
}
export async function capacity(
  w: Run,
  before: FleetState,
  desired: number,
  phase: 'bootstrap' | 'minimum' | 'surge',
  min = before.min,
  reverse = false,
) {
  atRest(before);
  requireEvidence(
    desired <= before.max &&
      min <= desired &&
      min >= before.min &&
      (phase === 'bootstrap'
        ? before.min === 0 && before.desired === 0 && !before.members.length && min === 0
        : phase === 'minimum'
          ? before.desired === desired && before.min === 0 && min >= 3
          : before.min === min &&
            before.suspended.includes('AZRebalance') &&
            desired > before.desired),
    'BAD_CAPACITY_REQUEST',
  );
  const parameters = { AutoScalingGroupName: before.name, DesiredCapacity: desired };
  return w.effect<{ since: number; desired: number }>({
    id: (reverse ? 'restore-' : '') + phase + '-' + before.role,
    verb: `capacity-${phase}`,
    parameters: { ...parameters, MinSize: min },
    interval: 15,
    seconds: 180,
    guard: () => unchanged(w, before, phase === 'minimum' ? undefined : before.role),
    issue: async () => {
      if (phase === 'surge')
        await fleet(w.s).send(
          new SetDesiredCapacityCommand({ ...parameters, HonorCooldown: true }),
          bounded(),
        );
      else
        await fleet(w.s).send(
          new UpdateAutoScalingGroupCommand({ ...parameters, MinSize: min }),
          bounded(),
        );
      return undefined;
    },
    observe: async (_id, _now, since) => {
      const view = await liveFleet(w.s, before.role);
      if (isDeepStrictEqual(before, view)) return { state: 'waiting' };
      requireEvidence(
        sameBounds({ ...before, min }, view) &&
          view.desired === desired &&
          isDeepStrictEqual(before.suspended, view.suspended) &&
          before.members.every((old) => view.members.some((m) => isDeepStrictEqual(old, m))),
        'DESIRED_CONFLICT',
      );
      return { state: 'verified', result: { since, desired } };
    },
  });
}
export async function removeSpare(
  w: Run,
  before: FleetState,
  spare: Member,
  remaining: Member[],
  label: string,
) {
  atRest(before);
  checkAbsence(before, spare.id);
  const desired = before.desired - 1;
  const parameters = { InstanceId: spare.id, ShouldDecrementDesiredCapacity: true };
  confirmMembership(before, remaining, [spare]);
  const result = await w.effect<{ activityId: string; digest: string }>({
    id: label + '-' + spare.id,
    verb: 'retire-owned-spare',
    parameters,
    interval: 15,
    seconds: 1800,
    guard: () => unchanged(w, before, before.role),
    issue: async () =>
      (await fleet(w.s).send(new TerminateInstanceInAutoScalingGroupCommand(parameters), bounded()))
        .Activity?.ActivityId,
    observe: async (serviceId, _now, since) => {
      const [view, rows] = await Promise.all([
        liveFleet(w.s, before.role),
        activities(w.s, before.role, since),
      ]);
      requireEvidence(
        sameBounds(before, view) &&
          isDeepStrictEqual(before.suspended, view.suspended) &&
          [before.desired, desired].includes(view.desired) &&
          remaining.every((host) => view.members.some((m) => isDeepStrictEqual(host, m))) &&
          view.members.every((m) => before.members.some((p) => p.id === m.id)),
        'SPARE_REPLACED',
      );
      const activityId = startedActivity(rows, spare.id, 'terminate', since);
      if (!activityId || view.members.some((m) => m.id === spare.id) || view.desired !== desired)
        return { state: 'waiting' };
      requireEvidence(!serviceId || activityId === serviceId, 'TERMINATION_ACTIVITY');
      confirmMembership(view, remaining, []);
      verifyMinimum(view, view.members);
      return { state: 'verified', result: { activityId, digest: hash(canonical(view)) } };
    },
  });
  return result;
}
