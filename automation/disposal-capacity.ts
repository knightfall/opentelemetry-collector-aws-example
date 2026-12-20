import {
  DescribeAutoScalingInstancesCommand,
  DescribeInstanceRefreshesCommand,
  DescribeLifecycleHooksCommand,
} from '@aws-sdk/client-auto-scaling';
import { fleet, group } from './admission.js';
import { bounded } from './aws.js';
import { confirmedMachine, inspectInstance } from './compute.js';
import { canonical, hash, requireEvidence } from './contracts.js';
import type { DisposalReview } from './disposal-approval.js';
import { targets } from './drain.js';
import { activities, atRest, fleetState } from './fleet-state.js';
import { hookNames } from './hooks.js';
import type { Run } from './runtime.js';

type Stage = 'retained' | 'waiting' | 'finished';
export async function disposalCapacity(w: Run, a: DisposalReview, stage: Stage) {
  const { instanceId: id, role } = a;
  const names = hookNames(w.s.id, role, 'terminate');
  const { AutoScalingGroupName } = names;
  const [g, live, configuration, refreshes] = await Promise.all([
    group(w.s, role),
    fleet(w.s).send(new DescribeAutoScalingInstancesCommand({ InstanceIds: [id] }), bounded()),
    fleet(w.s).send(new DescribeLifecycleHooksCommand({ AutoScalingGroupName }), bounded()),
    fleet(w.s).send(
      new DescribeInstanceRefreshesCommand({ AutoScalingGroupName, MaxRecords: 10 }),
      bounded(),
    ),
  ]);
  const hooks = configuration.LifecycleHooks?.filter(
      (h) => h.LifecycleTransition === names.LifecycleTransition,
    ),
    hook = hooks?.[0];
  requireEvidence(
    g.AutoScalingGroupARN === a.groupArn &&
      g.AutoScalingGroupName === AutoScalingGroupName &&
      g.Instances &&
      hooks?.length === 1 &&
      hook?.AutoScalingGroupName === AutoScalingGroupName &&
      hook.LifecycleHookName === names.LifecycleHookName &&
      hook.DefaultResult === 'ABANDON' &&
      hook.HeartbeatTimeout === 300 &&
      refreshes.InstanceRefreshes?.every((r) =>
        ['Successful', 'Failed', 'Cancelled', 'RollbackFailed', 'RollbackSuccessful'].includes(
          r.Status ?? '',
        ),
      ),
    'DISPOSAL_GROUP',
  );
  const view = fleetState(role, {
    ...g,
    Instances: g.Instances.filter((m) => m.InstanceId !== id),
  });
  requireEvidence(view.min >= 3 && view.desired === a.desiredCapacity, 'CAPACITY_CHANGED');
  // A watchdog may already have suspended refresh. Never resume it here.
  atRest({ ...view, suspended: view.suspended.filter((p) => p !== 'InstanceRefresh') });
  if (role === 'ingress') {
    const health = await Promise.all([
      targets(w.s, id, false),
      ...view.members.map((m) => targets(w.s, m.id, true)),
    ]);
    requireEvidence(health.every(Boolean), 'DISPOSAL_TARGETS');
  }
  const nodes = live.AutoScalingInstances,
    old = g.Instances.filter((m) => m.InstanceId === id);
  requireEvidence(nodes && !live.NextToken, 'DISPOSAL_UNOBSERVED');
  const capacityDigest = hash(canonical(view));
  if (stage === 'finished') {
    const ended =
      !old.length && !nodes.length && (await confirmedMachine(w.s, id, role, 'terminated'));
    return { ended, capacityDigest, state: 'terminated', az: '' };
  }
  const machine = await inspectInstance(w.s, id, role, 'detached');
  const state = stage === 'retained' ? 'Terminating:Retained' : 'Terminating:Wait';
  requireEvidence(
    nodes.length === 1 &&
      nodes[0]?.InstanceId === id &&
      nodes[0].AutoScalingGroupName === AutoScalingGroupName &&
      nodes[0].LifecycleState === state &&
      nodes[0].AvailabilityZone === machine.az &&
      (old.length === 1
        ? old[0]?.LifecycleState === state && old[0].AvailabilityZone === machine.az
        : old.length === 0 && stage === 'retained') &&
      machine.id === id &&
      machine.fleet === role &&
      !machine.wal &&
      ['running', 'stopped'].includes(machine.state),
    'DISPOSAL_OWNER',
  );
  return { ended: false, capacityDigest, state: machine.state, az: machine.az };
}

export async function disposalActivity(
  w: Run,
  a: DisposalReview,
  since: number,
  expected?: string,
) {
  const rows = await activities(w.s, a.role, since);
  const candidates = rows.filter(
    (r) => r.instance === a.instanceId && r.kind === 'terminate' && r.at >= since,
  );
  requireEvidence(candidates.length <= 1, 'AMBIGUOUS_ACTIVITY');
  const found = candidates[0];
  if (!found) return;
  requireEvidence(
    found.id &&
      (!expected || found.id === expected) &&
      ['MidLifecycleAction', 'InProgress', 'Successful'].includes(found.state),
    'DISPOSAL_ACTIVITY',
  );
  return found;
}
