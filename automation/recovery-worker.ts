import type { Worker, WorkerIdentity } from './recovery-state.js';
export type { Worker } from './recovery-state.js';
import { isDeepStrictEqual } from 'node:util';
import { DescribeAutoScalingInstancesCommand } from '@aws-sdk/client-auto-scaling';
import {
  DescribeInstancesCommand,
  DescribeLaunchTemplateVersionsCommand,
  DescribeSecurityGroupsCommand,
  RunInstancesCommand,
} from '@aws-sdk/client-ec2';
import { z } from 'zod';
import { strictJson } from '../lib/releases/manifest.js';
import { matchesNetwork } from '../scripts/ubuntu/network.js';
import { fleet } from './admission.js';
import { bounded, env } from './aws.js';
import { compute, instanceView, tag } from './compute.js';
import { Blocked, deployment, hash, instanceId, operation, requireEvidence } from './contracts.js';
import { targets } from './drain.js';
import type { RecoveryApproval } from './recovery-approval.js';
import { replayAuthority } from './recovery-artifacts.js';
import { sealedHost } from './recovery-evidence.js';
import { closedSlots } from './recovery-source.js';
import { protection, tagsFor, type Protected } from './recovery-storage.js';
import type { Run } from './runtime.js';
import { inspect, online } from './ssm.js';
import { check, put, required, type Change } from './store.js';

export type Session = { w: Run; s: Protected; a: RecoveryApproval; started: number };
export const workerKey = (w: Run, id: string) => deployment(w.s.id, 'RECOVERY#' + id);
export const workerReceipt = (w: Run) => operation(w.ref, 'WORKER');

async function verifyGroup(w: Run, group: string) {
  const info = await compute(w.s).send(
    new DescribeSecurityGroupsCommand({ GroupIds: [group] }),
    bounded(),
  );
  const g = info.SecurityGroups?.[0];
  requireEvidence(
    !info.NextToken &&
      info.SecurityGroups?.length === 1 &&
      g?.GroupId === group &&
      g.OwnerId === w.s.account &&
      g.IpPermissions?.length === 0,
    'UNSAFE_RECOVERY_GROUP',
  );
}
async function template({ w, s, a }: Session, now: number): Promise<WorkerIdentity> {
  const { ami, generation, templateId, templateVersion } = await replayAuthority(w, s, a, now);
  const group = env('RECOVERY_GROUP_ID'),
    profile = env('RECOVERY_PROFILE_ARN');
  const zones = z
    .record(z.string(), z.string().regex(/^subnet-(?:[a-f0-9]{8}|[a-f0-9]{17})$/))
    .parse(strictJson(Buffer.from(env('RECOVERY_SUBNETS'))));
  const subnet = zones[s.az];
  requireEvidence(
    subnet &&
      /^lt-(?:[a-f0-9]{8}|[a-f0-9]{17})$/.test(templateId) &&
      /^sg-(?:[a-f0-9]{8}|[a-f0-9]{17})$/.test(group) &&
      profile.startsWith('arn:' + w.s.partition + ':iam::' + w.s.account + ':instance-profile/') &&
      Number.isSafeInteger(generation) &&
      generation > 0,
    'RECOVERY_CONFIGURATION',
  );
  const response = await compute(w.s).send(
    new DescribeLaunchTemplateVersionsCommand({
      LaunchTemplateId: templateId,
      Versions: [String(templateVersion)],
    }),
    bounded(),
  );
  const t = response.LaunchTemplateVersions?.[0],
    d = t?.LaunchTemplateData,
    n = d?.NetworkInterfaces?.[0],
    root = d?.BlockDeviceMappings?.[0],
    tags = d?.TagSpecifications?.find((spec) => spec.ResourceType === 'instance')?.Tags;
  requireEvidence(
    !response.NextToken &&
      response.LaunchTemplateVersions?.length === 1 &&
      t?.LaunchTemplateId === templateId &&
      t.VersionNumber === templateVersion &&
      d?.ImageId === ami &&
      d.IamInstanceProfile?.Arn === profile &&
      tag(tags, 'DeploymentId') === w.s.id &&
      tag(tags, 'Fleet') === 'replay' &&
      tag(tags, 'HostRole') === 'wal-replay' &&
      tag(tags, 'TemplateGeneration') === String(generation) &&
      d.MetadataOptions?.HttpTokens === 'required' &&
      d.MetadataOptions.HttpEndpoint === 'enabled' &&
      d.MetadataOptions.HttpPutResponseHopLimit === 1 &&
      d.MetadataOptions.InstanceMetadataTags === 'disabled' &&
      d.NetworkInterfaces?.length === 1 &&
      n?.AssociatePublicIpAddress === false &&
      n.DeviceIndex === 0 &&
      n.Groups?.length === 1 &&
      n.Groups[0] === group &&
      d.BlockDeviceMappings?.length === 1 &&
      root?.DeviceName === '/dev/sda1' &&
      root.Ebs?.DeleteOnTermination === true &&
      root.Ebs.Encrypted === true &&
      root.Ebs.KmsKeyId === s.keyArn &&
      root.Ebs.VolumeType === 'gp3' &&
      root.Ebs.VolumeSize === 32,
    'UNSAFE_RECOVERY_TEMPLATE',
  );
  await verifyGroup(w, group);
  return {
    templateId,
    templateVersion: t.VersionNumber,
    generation,
    ami,
    group,
    subnet,
    profile,
    launchToken: hash(w.id('isolated-worker')),
  };
}
function workerTags(w: Run, plan: WorkerIdentity) {
  return {
    DeploymentId: w.s.id,
    Fleet: 'replay',
    HostRole: 'wal-replay',
    TemplateGeneration: String(plan.generation),
    OperationId: w.ref.operationId,
    Purpose: 'RECOVERY',
  };
}
async function machine({ w, s }: Session, plan: WorkerIdentity, match?: string, volume?: string) {
  const result = await compute(w.s).send(
    new DescribeInstancesCommand({
      Filters: [{ Name: 'client-token', Values: [plan.launchToken] }],
    }),
    bounded(),
  );
  requireEvidence(
    !result.NextToken && result.Reservations && result.Reservations.length <= 1,
    'AMBIGUOUS_LAUNCH',
  );
  const r = result.Reservations[0];
  if (!r) return;
  const node = r.Instances?.[0];
  requireEvidence(
    r.OwnerId === w.s.account &&
      r.Instances?.length === 1 &&
      node?.InstanceId &&
      instanceId.safeParse(node.InstanceId).success &&
      node.InstanceId !== s.owner &&
      (!match || node.InstanceId === match) &&
      node.ClientToken === plan.launchToken,
    'UNIDENTIFIED_WORKER',
  );
  if (node.State?.Name === 'pending') return;
  const id = node.InstanceId;
  const identity = instanceView(w.s, id, node, 'replay', r.OwnerId);
  requireEvidence(
    identity.state === 'running' &&
      identity.amiId === plan.ami &&
      identity.templateId === plan.templateId &&
      identity.templateVersion === plan.templateVersion &&
      identity.az === s.az &&
      identity.subnet === plan.subnet &&
      identity.wal === volume &&
      identity.root !== s.volumeId &&
      node.BlockDeviceMappings?.length === (volume ? 2 : 1) &&
      matchesNetwork(node, {
        instanceProfileArn: plan.profile,
        securityGroupId: plan.group,
        subnetIds: [plan.subnet],
      }) &&
      Object.entries(workerTags(w, plan)).every(([key, value]) => tag(node.Tags, key) === value),
    'RECOVERY_HOST_DRIFT',
  );
  const [membership, isolated] = await Promise.all([
    fleet(w.s).send(new DescribeAutoScalingInstancesCommand({ InstanceIds: [id] }), bounded()),
    targets(w.s, id, false),
    verifyGroup(w, plan.group),
  ]);
  requireEvidence(
    !membership.NextToken && membership.AutoScalingInstances?.length === 0 && isolated,
    'WORKER_NOT_ISOLATED',
  );
  return id;
}

export async function authority(session: Session, r: Worker, now: number, volume?: string) {
  const { w, s, a } = session;
  const [row, auth, id] = await Promise.all([
    required<Worker>(w.db, workerKey(w, r.instanceId)),
    replayAuthority(w, s, a, now, r),
    machine(session, r, r.instanceId, volume),
  ]);
  requireEvidence(
    id === r.instanceId &&
      r.authorized &&
      r.operationId === w.ref.operationId &&
      r.approvalId === a.approvalId &&
      r.sourceVolumeId === s.volumeId &&
      r.snapshotId === s.snapshotId &&
      r.filesystemUuid === s.uuid &&
      r.routeGeneration === a.routeGeneration &&
      r.manifestDigest === a.manifestDigest &&
      r.readerDigest === a.readerDigest &&
      r.revision === a.revision &&
      r.expiresAt > now + 60 &&
      r.expiresAt <= auth.expiresAt &&
      r.ami === auth.ami &&
      r.generation === auth.generation &&
      isDeepStrictEqual(r, row.value),
    'WORKER_CLAIM_LOST',
  );
  return { row, guards: auth.guards };
}

export function generations(w: Run, id: string, s: Protected, copyId?: string) {
  return {
    workId: w.ref.workId,
    attempt: w.ref.attempt,
    hostGeneration: w.lease('HOST#' + id).generation,
    sourceGeneration: w.lease('WAL#' + s.volumeId).generation,
    ...(copyId ? { copyGeneration: w.lease('WAL#' + copyId).generation } : {}),
  };
}
export async function acquireWorker({ w, s }: Session, id: string, label: string, copyId?: string) {
  await w.lock('HOST#' + id, 'worker-' + label);
  for (const volume of (copyId ? [s.volumeId, copyId] : [s.volumeId]).sort())
    await w.lock('WAL#' + volume, label + '-' + volume);
}

export async function project(
  session: Session,
  r: Worker,
  patch: Partial<Worker>,
  name: string,
  volume?: string,
  extra?: (now: number) => Promise<Change[]>,
) {
  const { w, s } = session;
  const next = { ...r, ...patch };
  await w.change(name, async (now) => {
    const prior = await required<Worker>(w.db, workerKey(w, r.instanceId));
    if (isDeepStrictEqual(prior.value, next) && !isDeepStrictEqual(r, next)) return [];
    const [{ row, guards }, retained] = await Promise.all([
      authority(session, r, now, volume),
      protection(w, s, now),
    ]);
    return [...guards, ...retained, ...((await extra?.(now)) ?? []), put(row, next)];
  });
  return next;
}

export async function launchWorker(
  session: Session,
  proof: Pick<Worker, 'deliveryProofDigest' | 'terminalOrdinals'> = {},
) {
  const { w, s, a } = session;
  const plan = await w.read('select-isolated-template', (now) => template(session, now));
  const parameters = {
    MinCount: 1,
    MaxCount: 1,
    ClientToken: plan.launchToken,
    LaunchTemplate: { LaunchTemplateId: plan.templateId, Version: String(plan.templateVersion) },
    NetworkInterfaces: [
      {
        DeviceIndex: 0,
        AssociatePublicIpAddress: false,
        Groups: [plan.group],
        SubnetId: plan.subnet,
      },
    ],
    TagSpecifications: [
      { ResourceType: 'instance' as const, Tags: tagsFor(workerTags(w, plan)) },
      {
        ResourceType: 'volume' as const,
        Tags: tagsFor({
          DeploymentId: w.s.id,
          Fleet: 'replay',
          OperationId: w.ref.operationId,
          Purpose: 'ROOT',
        }),
      },
    ],
  };
  const until = w.at + 600;
  const { id } = await w.effect<{ id: string }>({
    id: 'launch-worker',
    verb: 'run-recovery',
    parameters,
    interval: 5,
    seconds: 480,
    guard: async (now) => {
      const record = await w.db.get(workerReceipt(w));
      requireEvidence(!record.value, 'WORKER_ALREADY_ASSIGNED');
      return [
        check(record),
        ...(await protection(w, s, now)),
        ...(await replayAuthority(w, s, a, now, plan)).guards,
      ];
    },
    issue: async () =>
      (await compute(w.s).send(new RunInstancesCommand(parameters), bounded())).Instances?.[0]
        ?.InstanceId,
    observe: async (serviceId) => {
      const id = await machine(session, plan, serviceId);
      return id ? { state: 'verified', result: { id } } : { state: 'waiting' };
    },
  });
  await w.unlockAll();
  await acquireWorker(session, id, 'register');
  const r = await w.read(
    'prepare-recovery',
    async (now) => {
      const { expiresAt } = await replayAuthority(w, s, a, now, plan);
      const projection: Worker = {
        ...plan,
        instanceId: id,
        operationId: w.ref.operationId,
        approvalId: a.approvalId,
        ...generations(w, id, s),
        az: s.az,
        revision: s.revision,
        manifestDigest: a.manifestDigest,
        readerDigest: a.readerDigest,
        sourceVolumeId: s.volumeId,
        ...(s.drainedRoutes
          ? { drainedRoutes: (['a', 'b'] as const).filter((route) => s.drainedRoutes?.[route]) }
          : {}),
        snapshotId: s.snapshotId,
        filesystemUuid: s.uuid,
        recoveryGeneration: w.lease('WAL#' + s.volumeId).generation,
        routeGeneration: a.routeGeneration,
        phase: 'PREPARING',
        ...proof,
        authorized: true,
        expiresAt,
      };
      return projection;
    },
    until,
  );
  await w.change(
    'register-worker',
    async (now) => {
      const [projection, record] = await Promise.all([
        w.db.get<Worker>(workerKey(w, id)),
        w.db.get<{ instanceId: string }>(workerReceipt(w)),
      ]);
      if (record.value?.instanceId === id && isDeepStrictEqual(projection.value, r)) return [];
      requireEvidence(
        !projection.value && !record.value && (await machine(session, plan, id)) === id,
        'HOST_ALREADY_REGISTERED',
      );
      return [
        ...(await protection(w, s, now)),
        ...(await replayAuthority(w, s, a, now, plan)).guards,
        ...(await closedSlots(w, id)),
        put(projection, r),
        put(record, {
          instanceId: id,
          launchToken: plan.launchToken,
          sourceVolumeId: s.volumeId,
          registeredAt: now,
        }),
      ];
    },
    until,
  );
  for (let n = 0; n < 120; n++) {
    if (await w.read('worker-online', () => online(w.s, id), until)) {
      try {
        const x = await inspect(w, id, 'replay', 'worker-ready-' + n, until);
        if (x.collector.preparedRevision) {
          sealedHost(x, x.bootId, w.at);
          requireEvidence(
            x.mount === null && !x.reader && x.collector.preparedRevision === s.revision,
            'WORKER_BOOT',
          );
          return project(session, r, { bootId: x.bootId }, 'bind-worker-boot', undefined, () =>
            closedSlots(w, id),
          );
        }
      } catch (error) {
        if (!(error instanceof Blocked && error.code === 'INSPECTION_NOT_READY')) throw error;
      }
    }
    await w.wait(5, until);
  }
  throw new Blocked('WORKER_UNREACHABLE');
}
