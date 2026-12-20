import type { WorkRow } from './contracts.js';
import {
  DescribeAutoScalingInstancesCommand,
  DescribeInstanceRefreshesCommand,
  DescribeLifecycleHooksCommand,
  SuspendProcessesCommand,
} from '@aws-sdk/client-auto-scaling';
import { DescribeInstancesCommand } from '@aws-sdk/client-ec2';
import { fleet, group, groupName } from './admission.js';
import {
  bounded,
  env,
  findNamedExecution,
  invokeControl,
  serviceStatus,
  type Scope,
} from './aws.js';
import { compute, describeVolume, tag } from './compute.js';
import { instanceId, requireEvidence, type Role } from './contracts.js';
import { hookNames, type HookSelector } from './hooks.js';

export type FleetView = {
  role: Role;
  retention: boolean;
  desired?: number;
  suspended: boolean;
  refreshing: boolean;
  // Keep EC2 inventory separate. A missing ASG entry is not evidence of termination.
  states: Map<string, string>;
  machines: Map<string, string>;
  members: Set<string>;
};
export type WatchServices = {
  inventory: (role: Role, known: string[]) => Promise<FleetView>;
  action: (
    request:
      | ({ kind: 'discover' } & HookSelector)
      | { kind: 'heartbeat'; deploymentId: string; attemptId: string },
  ) => Promise<unknown>;
  status: (arn: string, target: WorkRow) => Promise<string>;
  lookup: (target: WorkRow) => Promise<string | undefined>;
  detached: (volume: string, owner: string, az: string) => Promise<boolean | 'detaching'>;
  suspend: (role: Role) => Promise<void>;
};

async function inventory(s: Scope, role: Role, known: string[]): Promise<FleetView> {
  const AutoScalingGroupName = groupName(role);
  const [g, config, refreshes] = await Promise.all([
    group(s, role),
    fleet(s).send(new DescribeLifecycleHooksCommand({ AutoScalingGroupName }), bounded()),
    fleet(s).send(
      new DescribeInstanceRefreshesCommand({ AutoScalingGroupName, MaxRecords: 10 }),
      bounded(),
    ),
  ]);
  const hooks = config.LifecycleHooks;
  const retention =
    g.InstanceLifecyclePolicy?.RetentionTriggers?.TerminateHookAbandon === 'retain' &&
    hooks?.length === 2 &&
    (['launch', 'terminate'] as const).every((kind) => {
      const expected = hookNames(s.id, role, kind);
      return hooks.some(
        (h) =>
          h.LifecycleHookName === expected.LifecycleHookName &&
          h.LifecycleTransition === expected.LifecycleTransition &&
          h.HeartbeatTimeout === 300 &&
          h.DefaultResult === 'ABANDON',
      );
    });
  const states = new Map<string, string>(),
    machines = new Map<string, string>(),
    members = new Set<string>();
  requireEvidence(g.Instances && refreshes.InstanceRefreshes, 'FLEET_INCOMPLETE');
  for (const node of g.Instances) {
    const id = node.InstanceId;
    requireEvidence(
      id && instanceId.safeParse(id).success && node.LifecycleState && !states.has(id),
      'FLEET_INCOMPLETE',
    );
    states.set(id, node.LifecycleState);
    members.add(id);
  }
  let NextToken: string | undefined;
  do {
    const page = await compute(s).send(
      new DescribeInstancesCommand({
        Filters: [
          { Name: 'tag:DeploymentId', Values: [s.id] },
          { Name: 'tag:Fleet', Values: [role] },
        ],
        MaxResults: 200,
        NextToken,
      }),
      bounded(),
    );
    requireEvidence(page.Reservations, 'INCOMPLETE_INSTANCE_INVENTORY');
    for (const r of page.Reservations) {
      requireEvidence(r.OwnerId === s.account && r.Instances, 'WRONG_OWNER');
      for (const node of r.Instances) {
        const id = node.InstanceId;
        requireEvidence(
          id &&
            instanceId.safeParse(id).success &&
            node.State?.Name &&
            !machines.has(id) &&
            tag(node.Tags, 'Fleet') === role &&
            tag(node.Tags, 'DeploymentId') === s.id,
          'WRONG_MACHINE',
        );
        machines.set(id, node.State.Name);
      }
    }
    requireEvidence(machines.size <= 1024, 'INVENTORY_LIMIT');
    NextToken = page.NextToken;
  } while (NextToken);
  // Include old hook and EC2 identities, even after the service omits them from desired capacity.
  const ids = [...new Set([...known, ...states.keys(), ...machines.keys()])];
  requireEvidence(
    ids.every((id) => instanceId.safeParse(id).success),
    'INVALID_INSTANCE',
  );
  for (let i = 0; i < ids.length; i += 50) {
    const InstanceIds = ids.slice(i, i + 50);
    const page = await fleet(s).send(
      new DescribeAutoScalingInstancesCommand({ InstanceIds }),
      bounded(),
    );
    requireEvidence(!page.NextToken && page.AutoScalingInstances, 'INCOMPLETE_ASG_INVENTORY');
    for (const node of page.AutoScalingInstances) {
      const id = node.InstanceId;
      requireEvidence(
        id &&
          InstanceIds.includes(id) &&
          node.LifecycleState &&
          node.AutoScalingGroupName === AutoScalingGroupName,
        'FLEET_MISMATCH',
      );
      // Retention in either view is an incident even during propagation.
      if (!states.get(id)?.endsWith(':Retained')) states.set(id, node.LifecycleState);
    }
  }
  const suspended = g.SuspendedProcesses?.some((p) => p.ProcessName === 'InstanceRefresh') ?? false;
  const refreshing = refreshes.InstanceRefreshes.some(
    (r) =>
      !['Successful', 'Failed', 'Cancelled', 'RollbackFailed', 'RollbackSuccessful'].includes(
        r.Status ?? '',
      ),
  );
  return {
    role,
    retention,
    suspended,
    refreshing,
    states,
    machines,
    members,
    ...(g.DesiredCapacity === undefined ? {} : { desired: g.DesiredCapacity }),
  };
}

export function watchServices(s: Scope): WatchServices {
  return {
    inventory: (role, known) => inventory(s, role, known),
    status: (arn, target) => serviceStatus(s, arn, target),
    lookup: (target) => findNamedExecution(s, target),
    action: (request) => invokeControl(s, 'hook', request),
    async detached(volume, owner, az) {
      const v = await describeVolume(s, volume);
      if (
        !az ||
        v.AvailabilityZone !== az ||
        v.KmsKeyId !== env('WAL_KEY_ARN') ||
        tag(v.Tags, 'StorageRole') !== 'wal' ||
        tag(v.Tags, 'Fleet') !== 'ingress'
      )
        return false;
      if (v.State === 'available' && v.Attachments?.length === 0) return true;
      const a = v.Attachments?.[0];
      if (
        v.State === 'in-use' &&
        v.Attachments?.length === 1 &&
        a?.State === 'detaching' &&
        a.InstanceId === owner &&
        a.VolumeId === volume &&
        a.Device === '/dev/sdf' &&
        a.DeleteOnTermination === false
      )
        return 'detaching';
      return false;
    },
    async suspend(role) {
      const before = await group(s, role);
      if (before.SuspendedProcesses?.some((p) => p.ProcessName === 'InstanceRefresh')) return;
      try {
        await fleet(s).send(
          new SuspendProcessesCommand({
            AutoScalingGroupName: groupName(role),
            ScalingProcesses: ['InstanceRefresh'],
          }),
          bounded(),
        );
      } catch {
        // A response can be lost after AWS accepts the suspension. Only readback proves it.
      }
      const verified = await group(s, role);
      requireEvidence(
        verified.SuspendedProcesses?.some((p) => p.ProcessName === 'InstanceRefresh'),
        'SUSPEND_UNCONFIRMED',
      );
    },
  };
}
