import { isDeepStrictEqual } from 'node:util';
import {
  DescribeScalingActivitiesCommand,
  type AutoScalingGroup,
  type LaunchTemplateSpecification,
} from '@aws-sdk/client-auto-scaling';
import { fleet, group, groupName } from './admission.js';
import { bounded, type Scope } from './aws.js';
import { instanceId, operation, requireEvidence, type Role } from './contracts.js';
import type { Template } from './launch.js';
import type { Run } from './runtime.js';
import { required } from './store.js';

export type Member = {
  id: string;
  zone: string;
  template: string;
  version: number;
  state: string;
  healthy: boolean;
};
export type FleetState = {
  name: string;
  role: Role;
  min: number;
  desired: number;
  max: number;
  zones: string[];
  suspended: string[];
  template: Template;
  members: Member[];
};
export type Activity = { id: string; at: number; instance: string; state: string; kind: string };
export type Reservation = {
  base: FleetState;
  spares: Member[];
  previous: string;
  capacity: number;
  activities: string[];
  suspendedByUs: boolean;
  changed?: string[];
  reservedAt: number;
  revision: string;
};
export function fleetKey(w: Run, role: Role, reverse = false) {
  return operation(w.ref, (reverse ? 'REVERSE-' : '') + 'FLEET#' + role);
}
export async function reservation(w: Run, role: Role, reverse = false) {
  return w.read(
    'original-fleet',
    async () => (await required<Reservation>(w.db, fleetKey(w, role, reverse))).value,
  );
}
function template(raw?: LaunchTemplateSpecification): Template {
  requireEvidence(
    raw?.LaunchTemplateId &&
      /^lt-(?:[0-9a-f]{8}|[0-9a-f]{17})$/.test(raw.LaunchTemplateId) &&
      raw.Version &&
      /^[1-9][0-9]*$/.test(raw.Version) &&
      Number.isSafeInteger(Number(raw.Version)),
    'TEMPLATE_NOT_PINNED',
  );
  return { id: raw.LaunchTemplateId, version: Number(raw.Version) };
}
export function fleetState(role: Role, g: AutoScalingGroup): FleetState {
  const {
    AutoScalingGroupName: name,
    MinSize: min,
    MaxSize: max,
    DesiredCapacity: desired,
    AvailabilityZones: zones,
    Instances,
  } = g;
  requireEvidence(
    name &&
      zones?.length === 3 &&
      new Set(zones).size === 3 &&
      min !== undefined &&
      max !== undefined &&
      desired !== undefined &&
      min >= 0 &&
      min <= desired &&
      desired <= max &&
      Instances &&
      g.InstanceLifecyclePolicy?.RetentionTriggers?.TerminateHookAbandon === 'retain',
    'UNSAFE_FLEET',
  );
  const members = Instances.map((i) => {
    const { id, version } = template(i.LaunchTemplate);
    requireEvidence(
      i.InstanceId &&
        instanceId.safeParse(i.InstanceId).success &&
        i.LifecycleState &&
        !i.LifecycleState.includes('Retained') &&
        i.AvailabilityZone &&
        zones.includes(i.AvailabilityZone) &&
        !i.ProtectedFromScaleIn,
      'UNRESOLVED_MEMBER',
    );
    return {
      id: i.InstanceId,
      zone: i.AvailabilityZone,
      template: id,
      version,
      state: i.LifecycleState,
      healthy: i.HealthStatus === 'Healthy',
    };
  }).sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
  requireEvidence(new Set(members.map((i) => i.id)).size === members.length, 'DUPLICATE_HOST');
  const suspended = (g.SuspendedProcesses ?? [])
    .map((p) => {
      requireEvidence(p.ProcessName, 'PROCESS_UNKNOWN');
      return p.ProcessName;
    })
    .sort();
  return {
    name,
    role,
    min,
    desired,
    max,
    zones: [...zones].sort(),
    members,
    template: template(g.LaunchTemplate),
    suspended,
  };
}
export async function liveFleet(s: Scope, role: Role) {
  return fleetState(role, await group(s, role));
}
export function activeHost(m: Member) {
  return m.state === 'InService' && m.healthy;
}
export function verifyMinimum(f: FleetState, members: Member[], min = f.min) {
  const serving = members.filter(activeHost);
  requireEvidence(
    serving.length >= min && f.zones.every((zone) => serving.some((m) => m.zone === zone)),
    'INSUFFICIENT_ZONAL_CAPACITY',
  );
}
export function atRest(f: FleetState) {
  requireEvidence(
    f.desired === f.members.length &&
      f.members.every(activeHost) &&
      !f.suspended.some((p) => p !== 'AZRebalance'),
    'FLEET_UNSTABLE',
  );
  if (f.desired) verifyMinimum(f, f.members);
}
export function capacityPlan(base: FleetState) {
  atRest(base);
  requireEvidence(base.min >= 3, 'STEADY_MINIMUM_REQUIRED');
  const extra = base.zones.filter(
    (az) => base.members.filter((m) => m.zone === az).length < 2,
  ).length;
  const total = Math.max(base.desired + extra, base.min + 1);
  requireEvidence(total <= base.max, 'NO_ZONAL_SURGE');
  return total;
}
export function checkAbsence(view: FleetState, id: string) {
  atRest(view);
  requireEvidence(
    view.suspended.includes('AZRebalance') &&
      view.members.some((m) => m.id === id) &&
      view.desired - 1 >= view.min,
    'STANDBY_DISALLOWED',
  );
  verifyMinimum(
    view,
    view.members.filter((m) => m.id !== id),
  );
}
export function memberIds(members: Member[]) {
  return members.map((m) => m.id).sort();
}
export function confirmMembership(view: FleetState, original: Member[], spares: Member[]) {
  const expected = [...original, ...spares];
  requireEvidence(
    view.desired === expected.length &&
      view.members.length === expected.length &&
      new Set(memberIds(expected)).size === expected.length &&
      expected.every((e) =>
        view.members.some(
          (m) =>
            e.id === m.id &&
            e.zone === m.zone &&
            m.template === e.template &&
            m.version === e.version &&
            activeHost(m),
        ),
      ),
    'CAPACITY_CHANGED',
  );
}
export function sameBounds(a: FleetState, b: FleetState) {
  return (
    a.name === b.name &&
    a.role === b.role &&
    a.min === b.min &&
    a.max === b.max &&
    isDeepStrictEqual(a.zones, b.zones) &&
    isDeepStrictEqual(a.template, b.template)
  );
}
export async function activities(s: Scope, role: Role, since: number) {
  const result: Activity[] = [];
  let NextToken: string | undefined;
  for (let page = 0; page < 5; page++) {
    const data = await fleet(s).send(
      new DescribeScalingActivitiesCommand({
        AutoScalingGroupName: groupName(role),
        MaxRecords: 50,
        NextToken,
      }),
      bounded(),
    );
    requireEvidence(data.Activities, 'ACTIVITY_UNOBSERVED');
    for (const a of data.Activities) {
      requireEvidence(
        a.AutoScalingGroupName === groupName(role) && a.ActivityId && a.StartTime && a.StatusCode,
        'UNKNOWN_ACTIVITY',
      );
      const at = Math.floor(a.StartTime.getTime() / 1000);
      if (at < since - 3 && a.EndTime) continue;
      const text = a.Description ?? '';
      const instance = /\bi-[a-f0-9]{17}\b/.exec(text)?.[0] ?? '';
      const kind = /launch/i.test(text)
        ? 'launch'
        : /terminat/i.test(text)
          ? 'terminate'
          : /standby/i.test(text)
            ? 'standby'
            : 'other';
      result.push({ id: a.ActivityId, instance, state: a.StatusCode, kind, at });
    }
    NextToken = data.NextToken;
    if (
      !NextToken ||
      data.Activities.some((a) => a.StartTime && a.StartTime.getTime() / 1000 < since - 3)
    )
      return result;
  }
  throw new Error('Activity inventory exceeds supported window');
}
export function startedActivity(rows: Activity[], instance: string, kind: string, after: number) {
  const candidates = rows.filter(
    (r) => r.instance === instance && r.kind === kind && r.at >= after - 3,
  );
  requireEvidence(candidates.length <= 1, 'AMBIGUOUS_ACTIVITY');
  const a = candidates[0];
  if (!a) return null;
  requireEvidence(!['Cancelled', 'Failed'].includes(a.state), 'ACTIVITY_FAILED');
  return a.state === 'Successful' ? a.id : null;
}
export async function stableFleet(w: Run, role: Role) {
  return w.read('verify-fleet', async (now) => {
    const [view, events] = await Promise.all([
      liveFleet(w.s, role),
      activities(w.s, role, now - 300),
    ]);
    atRest(view);
    requireEvidence(
      events.every((a) => ['Successful', 'Failed', 'Cancelled'].includes(a.state)),
      'SCALING_IN_PROGRESS',
    );
    return view;
  });
}
