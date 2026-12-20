import { isDeepStrictEqual } from 'node:util';
import {
  AutoScalingClient,
  DescribeAutoScalingGroupsCommand,
  type AutoScalingGroup,
} from '@aws-sdk/client-auto-scaling';
import { GetParameterCommand, SSMClient } from '@aws-sdk/client-ssm';
import { manifestRefSchema, strictJson } from '../lib/releases/manifest.js';
import type { ReleaseRow } from '../lib/releases/register.js';
import { bounded, config, env, type Scope } from './aws.js';
import {
  deployment,
  releaseKey,
  requireEvidence,
  type DeploymentRequest,
  type Role,
} from './contracts.js';
import { required, type Store } from './store.js';

export type Release = Omit<ReleaseRow, 'pk' | 'sk'>;
export async function releaseRecord(s: Scope, db: Store, revision: string) {
  const row = await required<Release>(db, releaseKey(s.id, revision), 'UNREGISTERED_RELEASE');
  const release = row.value;
  requireEvidence(
    release.deploymentId === s.id &&
      release.durability === s.mode &&
      release.candidate.revision === revision &&
      manifestRefSchema.safeParse(release.candidate).success &&
      release.eligible.includes('main'),
    'RELEASE_MISMATCH',
  );
  return row;
}
export async function releaseFor(s: Scope, db: Store, revision: string) {
  return (await releaseRecord(s, db, revision)).value;
}

export const activePath = (id: string) => '/otel/' + id + '/active';
let ssm: SSMClient | undefined;
export async function pointer(s: Scope, db: Store) {
  ssm ??= new SSMClient(config(s));
  const Name = activePath(s.id);
  try {
    const { Parameter: p } = await ssm.send(new GetParameterCommand({ Name }), bounded());
    requireEvidence(
      p?.Name === Name && p.Type === 'String' && p.Value && p.Version,
      'INVALID_POINTER',
    );
    const parsed = manifestRefSchema.safeParse(strictJson(Buffer.from(p.Value), 4096));
    requireEvidence(parsed.success, 'INVALID_POINTER');
    const release = await releaseFor(s, db, parsed.data.revision);
    requireEvidence(isDeepStrictEqual(release.candidate, parsed.data), 'POINTER_MISMATCH');
    return { release, version: p.Version };
  } catch (error) {
    if (error instanceof Error && error.name === 'ParameterNotFound') return null;
    throw error;
  }
}
export const groupName = (role: Role) => env(role === 'ingress' ? 'INGRESS_ASG' : 'EGRESS_ASG');
export const roles = (s: Scope): Role[] => (s.mode === 'ebs' ? ['ingress'] : ['ingress', 'egress']);
let scaling: AutoScalingClient | undefined;
export function fleet(s: Scope) {
  return (scaling ??= new AutoScalingClient(config(s)));
}
export async function group(s: Scope, role: Role): Promise<AutoScalingGroup> {
  const name = groupName(role);
  const result = await fleet(s).send(
    new DescribeAutoScalingGroupsCommand({ AutoScalingGroupNames: [name] }),
    bounded(),
  );
  const g = result.AutoScalingGroups?.[0];
  const arn =
    'arn:' + s.partition + ':autoscaling:' + s.region + ':' + s.account + ':autoScalingGroup:';
  requireEvidence(
    name === 'otel-' + s.id + '-' + role &&
      roles(s).includes(role) &&
      result.AutoScalingGroups?.length === 1 &&
      !result.NextToken &&
      g?.AutoScalingGroupName === name &&
      g.AutoScalingGroupARN?.startsWith(arn) &&
      g.AutoScalingGroupARN.endsWith(':autoScalingGroupName/' + name) &&
      g.Tags?.some((t) => t.Key === 'DeploymentId' && t.Value === s.id) &&
      g.Tags.some((t) => t.Key === 'Fleet' && t.Value === role),
    'FLEET_MISMATCH',
  );
  return g;
}

export async function admit(
  s: Scope,
  db: Store,
  request: DeploymentRequest,
  now: number,
  read = () => pointer(s, db),
  describe = (role: Role) => group(s, role),
) {
  const [candidate, active, incident] = await Promise.all([
    releaseFor(s, db, request.revision),
    read(),
    db.get(deployment(s.id, 'BLOCK')),
  ]);
  requireEvidence(!incident.value, 'RECOVERY_REQUIRED');
  requireEvidence(
    request.deploymentId === s.id &&
      candidate.expectedRevision === request.expectedRevision &&
      candidate.strategy === request.strategy &&
      candidate.approvalExpiresAt > now,
    'RELEASE_NOT_APPROVED',
  );
  if (active && isDeepStrictEqual(active.release.candidate, candidate.candidate)) {
    // The durable parent still proves the entire live fleet and route policy.
    return candidate;
  }
  requireEvidence(
    (active?.release.candidate.revision ?? null) === request.expectedRevision,
    'STALE_PREDECESSOR',
  );
  if (request.strategy === 'bootstrap') {
    for (const role of roles(s)) {
      const g = await describe(role);
      requireEvidence(
        g.MinSize === 0 && g.DesiredCapacity === 0 && g.Instances?.length === 0,
        'NONEMPTY_BOOTSTRAP',
      );
    }
  } else {
    requireEvidence(
      active &&
        (request.strategy !== 'ssm' || active.release.compatibility === candidate.compatibility),
      'INCOMPATIBLE_RELEASE',
    );
    // Already registered approvals may carry a compatibility digest that
    // predates WAL queue limits. Check both rows at dispatch and rollout.
    if (request.strategy === 'ssm' && s.mode === 'ebs') {
      const limit = candidate.queueBytesPerSignal;
      requireEvidence(
        limit !== undefined &&
          Number.isSafeInteger(limit) &&
          limit > 0 &&
          active.release.queueBytesPerSignal === limit,
        'INCOMPATIBLE_RELEASE',
      );
    }
  }
  return candidate;
}
