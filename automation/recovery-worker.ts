import {
  recoveryEvidenceDigest,
  type Source,
  type Worker,
  type WorkerIdentity,
} from './recovery-state.js';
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
import {
  Blocked,
  canonical,
  deployment,
  hash,
  instanceId,
  operation,
  requireEvidence,
} from './contracts.js';
import { actionKey, cancelPrepared, type Action } from './intents.js';
import { active, guardLeases, held } from './leases.js';
import { targets } from './drain.js';
import type { RecoveryApproval } from './recovery-approval.js';
import { matchesTemplateCapacity, type HostCapacity } from '../scripts/ubuntu/host-capacity.js';
import { preflightRegistration, replayAuthority } from './recovery-artifacts.js';
import { sealedHost } from './recovery-evidence.js';
import { workerTags, type RecoveryLaunch } from './recovery-launch.js';
import { closedSlots } from './recovery-source.js';
import { protection, tagsFor, type Protected } from './recovery-storage.js';
import type { Run } from './runtime.js';
import { inspect, online } from './ssm.js';
import { walKey } from './shutdown.js';
import { check, put, required, type Change, type Present } from './store.js';

type Preflight = { source: Present<Source>; plan: WorkerIdentity };
export type Session = {
  w: Run;
  s: Protected;
  a: RecoveryApproval;
  started: number;
  preflight?: Preflight;
};
export const workerKey = (w: Run, id: string) => deployment(w.s.id, 'RECOVERY#' + id);
export const workerReceipt = (w: Run) => operation(w.ref, 'WORKER');
export const launchKey = (w: Run) => deployment(w.s.id, 'RECOVERY_LAUNCH#' + w.ref.operationId);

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
async function template(
  w: Run,
  s: Pick<Source, 'az' | 'keyArn'>,
  {
    ami,
    capacity,
    generation,
    templateId,
    templateVersion,
  }: Pick<WorkerIdentity, 'ami' | 'generation' | 'templateId' | 'templateVersion'> & {
    capacity: HostCapacity;
  },
): Promise<WorkerIdentity> {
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
      matchesTemplateCapacity(d, capacity) &&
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

// A detached, already preserved source needs no mutation to evaluate the
// worker template. Only a fresh crash without a protected image needs
// preservation before replay preflight can be evaluated.
export async function preflightWorker(w: Run, a: RecoveryApproval): Promise<Preflight | undefined> {
  const source = await w.read('preflight-source', async (now) => {
    const row = await required<Source>(w.db, walKey(w.s.id, a.volumeId));
    const s = row.value;
    if (
      a.writerFence === 'COMPUTE_STOPPED' &&
      !s.snapshotId &&
      !s.preservationDigest &&
      !s.lastRecovery
    )
      return null;
    requireEvidence(
      !a.preserveOnly &&
        s.writerFence === a.writerFence &&
        (a.writerFence === 'ORDERLY' ||
          (s.lastRecovery ? s.journalDigest : s.preservationDigest) === a.evidenceDigest) &&
        row.stamp &&
        s.volumeId === a.volumeId &&
        s.disposition === 'PARKED' &&
        s.protectedBy &&
        s.protectedBy !== w.ref.operationId &&
        s.snapshotId &&
        s.lockExpiresAt &&
        s.lockExpiresAt > now + 60 &&
        !s.mount &&
        (!s.recoveryStatus || s.recoveryStatus === 'PARKED'),
      'PRESERVATION_REQUIRED',
    );
    return row;
  });
  if (!source) return;
  try {
    const plan = await w.read('preflight-template', async (now) => {
      const approved = await preflightRegistration(w, source.value, a, now);
      return template(w, { az: source.value.az, keyArn: env('WAL_KEY_ARN') }, approved);
    });
    return { source, plan };
  } catch (error) {
    if (error instanceof Blocked) await rejectTemplate(w, a, source, error.code);
    throw error;
  }
}

// Restore only the exact protected source checked before this operation. The
// original snapshot, writer fence, cohorts and prior dispositions stay intact.
export async function rejectTemplate(
  w: Run,
  a: RecoveryApproval,
  source: Present<Source>,
  reasonCode: string,
  claim?: { source: Protected; plan: WorkerIdentity },
) {
  // A release or route revocation can be audited before the claim. After
  // acquisition it must retain the source for independent reconciliation.
  const beforeClaim =
    !claim &&
    [
      'REPLAY_REVOKED',
      'WAL_CAP',
      'UNREGISTERED_RELEASE',
      'RELEASE_MISMATCH',
      'UNQUALIFIED_READER',
      'MANIFEST_DRIFT',
    ].includes(reasonCode);
  if (
    !beforeClaim &&
    ![
      'RECOVERY_CONFIGURATION',
      'UNSAFE_RECOVERY_TEMPLATE',
      'UNSAFE_RECOVERY_GROUP',
      'RECOVERY_INVENTORY_CHANGED',
      'COLLECTOR_NOT_QUALIFIED',
      'RUNTIME_NOT_APPROVED',
    ].includes(reasonCode)
  )
    return;
  const rejected = await w.read('reject-worker-template', async (now) => {
    const actionId = w.id('launch-worker');
    const [row, pending, launch, worker, receipt] = await Promise.all([
      required<Source>(w.db, source.key),
      w.db.get<Action>(actionKey(w.ref, actionId)),
      w.db.get(launchKey(w)),
      w.db.get(workerReceipt(w)),
      w.db.get(operation(w.ref, 'PREFLIGHT_REJECTED')),
    ]);
    if (launch.value || worker.value) return false;
    const resources = [
      ...(a.writerFence === 'COMPUTE_STOPPED' ? ['HOST#' + source.value.owner] : []),
      'WAL#' + a.volumeId,
    ];
    if (
      claim &&
      !receipt.value &&
      (!isDeepStrictEqual(
        w.leases.map((l) => l.resource),
        resources,
      ) ||
        !isDeepStrictEqual(row.value, claim.source) ||
        claim.source.protectedBy !== w.ref.operationId ||
        claim.source.recoveryStatus !== 'RECOVERING' ||
        claim.source.snapshotId !== source.value.snapshotId)
    )
      return false;
    let action = pending;
    if (action.value) {
      if (!claim || !['PREPARED', 'FAILED'].includes(action.value.phase)) return false;
      // Only a conditional PREPARED -> FAILED transition can prove an existing
      // reservation was never issued, including after a lost checkpoint.
      const cancelled = await cancelPrepared(
        w.db,
        w.ref,
        {
          actionId,
          verb: 'run-recovery',
          parameters: launchParameters(w, claim.plan),
          leases: [...w.leases],
        },
        now,
        reasonCode,
        [check(launch), check(worker), check(row)],
      );
      if (!cancelled) return false;
      action = await required<Action>(w.db, pending.key);
      if (
        action.value?.phase !== 'FAILED' ||
        action.value.serviceId ||
        !isDeepStrictEqual(action.value.result, { unissued: true, code: reasonCode })
      )
        return false;
    }
    const proof = {
      volumeId: a.volumeId,
      approvalId: a.approvalId,
      attempt: w.ref.attempt,
      sourceStamp: source.stamp,
      reasonCode,
    };
    if (receipt.value)
      return isDeepStrictEqual(receipt.value, proof) && isDeepStrictEqual(row.value, source.value);
    const { guards } = await active(w.db, w.ref, now);
    if (claim) {
      for (const resource of resources) {
        const lease = await held(w.db, w.lease(resource), now, 60);
        if (lease.value.outstanding?.length) return false;
        guards.push(check(lease, now + 60));
      }
      guards.push(put(row, source.value));
    } else {
      if (row.stamp !== source.stamp || w.leases.length) return false;
      guards.push(check(row));
    }
    await w.db.write([...guards, check(action), check(launch), check(worker), put(receipt, proof)]);
    return true;
  });
  if (claim && rejected) await w.unlockAll();
}
async function machine(
  { w, s }: Session,
  plan: WorkerIdentity,
  match?: string,
  volume?: string,
  allocated?: (id: string) => Promise<void>,
) {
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
  const id = node.InstanceId;
  await allocated?.(id);
  if (node.State?.Name === 'pending') return;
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
      Object.entries(workerTags(w.s.id, w.ref.operationId, plan.generation)).every(
        ([key, value]) => tag(node.Tags, key) === value,
      ),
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
  const [row, auth, id, baseline, inspection] = await Promise.all([
    required<Worker>(w.db, workerKey(w, r.instanceId)),
    replayAuthority(w, s, a, now, r),
    machine(session, r, r.instanceId, volume),
    required(w.db, operation(w.ref, 'BASELINE'), 'BASELINE_CHANGED'),
    r.inspectionDigest
      ? required(w.db, operation(w.ref, 'INSPECTION'), 'INSPECTION_DIVERGED')
      : undefined,
  ]);
  requireEvidence(
    r.evidenceBinding === recoveryEvidenceDigest(a, baseline.value),
    'BASELINE_CHANGED',
  );
  requireEvidence(
    inspection
      ? r.inspectionBinding === hash(canonical(inspection.value))
      : r.inspectionBinding === undefined,
    'INSPECTION_DIVERGED',
  );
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
  return {
    row,
    guards: [...auth.guards, check(baseline), ...(inspection ? [check(inspection)] : [])],
  };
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

function launchParameters(w: Run, plan: WorkerIdentity) {
  return {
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
      {
        ResourceType: 'instance' as const,
        Tags: tagsFor(workerTags(w.s.id, w.ref.operationId, plan.generation)),
      },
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
}

export async function launchWorker(
  session: Session,
  proof: Pick<Worker, 'deliveryProofDigest' | 'terminalOrdinals' | 'evidenceBinding'>,
) {
  const { w, s, a } = session;
  const plan = await w.read('select-isolated-template', async (now) => {
    const approved = await replayAuthority(w, s, a, now, session.preflight?.plan);
    const latest = await template(w, s, approved);
    requireEvidence(
      !session.preflight || isDeepStrictEqual(session.preflight.plan, latest),
      'RECOVERY_INVENTORY_CHANGED',
    );
    return latest;
  });
  const parameters = launchParameters(w, plan);
  const until = w.at + 600;
  const identity = {
    ...plan,
    deploymentId: w.s.id,
    operationId: w.ref.operationId,
    actionId: w.id('launch-worker'),
    workId: w.ref.workId,
    attempt: w.ref.attempt,
    approvalId: a.approvalId,
    owner: s.owner,
    sourceVolumeId: s.volumeId,
    snapshotId: s.snapshotId,
    az: s.az,
  };
  const launchRecord = async (now: number) => {
    const row = await required<RecoveryLaunch>(w.db, launchKey(w), 'MISSING_RECOVERY_LAUNCH');
    const { phase: _phase, instanceId: _instanceId, issuedAt, ...binding } = row.value;
    requireEvidence(
      Number.isSafeInteger(issuedAt) &&
        issuedAt >= session.started &&
        issuedAt <= now &&
        isDeepStrictEqual(identity, binding),
      'RECOVERY_LAUNCH_CHANGED',
    );
    return row;
  };
  const { id } = await w.effect<{ id: string }>({
    id: 'launch-worker',
    verb: 'run-recovery',
    parameters,
    interval: 5,
    seconds: 480,
    guard: async (now) => {
      const [record, launch] = await Promise.all([
        w.db.get(workerReceipt(w)),
        w.db.get(launchKey(w)),
      ]);
      requireEvidence(!record.value && !launch.value, 'WORKER_ALREADY_ASSIGNED');
      await verifyGroup(w, plan.group);
      return [
        check(record),
        put(launch, { ...identity, issuedAt: now, phase: 'ISSUING' } satisfies RecoveryLaunch),
        ...(await protection(w, s, now)),
        ...(await replayAuthority(w, s, a, now, plan)).guards,
      ];
    },
    issue: async () =>
      (await compute(w.s).send(new RunInstancesCommand(parameters), bounded())).Instances?.[0]
        ?.InstanceId,
    observe: async (serviceId, now) => {
      // A unique account and client-token match proves which allocation to
      // track, even if the subsequent placement or isolation checks fail.
      const id = await machine(session, plan, serviceId, undefined, async (instanceId) => {
        const launch = await launchRecord(now);
        requireEvidence(
          launch.value.phase === 'ISSUING' &&
            (!launch.value.instanceId || launch.value.instanceId === instanceId),
          'RECOVERY_LAUNCH_CHANGED',
        );
        if (launch.value.instanceId) return;
        const [{ guards }, leases, action] = await Promise.all([
          active(w.db, w.ref, now),
          guardLeases(w.db, w.leases, now),
          required<Action>(w.db, actionKey(w.ref, identity.actionId)),
        ]);
        requireEvidence(
          ['ISSUING', 'OBSERVING'].includes(action.value.phase) &&
            action.value.operationId === identity.operationId &&
            action.value.workId === identity.workId &&
            action.value.attempt === identity.attempt &&
            action.value.actionId === identity.actionId &&
            action.value.verb === 'run-recovery' &&
            (!action.value.serviceId || action.value.serviceId === instanceId) &&
            isDeepStrictEqual(action.value.parameters, parameters),
          'RECOVERY_LAUNCH_CHANGED',
        );
        await w.db.write([
          ...guards,
          ...leases,
          check(action),
          put(launch, { ...launch.value, instanceId }),
        ]);
      });
      return id ? { state: 'verified', result: { id } } : { state: 'waiting' };
    },
    commit: async ({ id }, now) => {
      const launch = await launchRecord(now);
      requireEvidence(
        launch.value.phase === 'ISSUING' && launch.value.instanceId === id,
        'RECOVERY_LAUNCH_CHANGED',
      );
      return [put(launch, { ...launch.value, phase: 'OBSERVED', instanceId: id })];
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
        sourceWriter: {
          instanceId: s.owner,
          startId: s.startId,
          binaryDigest: s.binaryDigest,
          ...(s.readerDigest && { readerDigest: s.readerDigest }),
        },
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
      const [projection, record, launch] = await Promise.all([
        w.db.get<Worker>(workerKey(w, id)),
        w.db.get<{ instanceId: string; launchToken: string; sourceVolumeId: string }>(
          workerReceipt(w),
        ),
        launchRecord(now),
      ]);
      requireEvidence(launch.value.instanceId === id, 'RECOVERY_LAUNCH_CHANGED');
      if (
        launch.value.phase === 'REGISTERED' &&
        record.value?.instanceId === id &&
        record.value.launchToken === plan.launchToken &&
        record.value.sourceVolumeId === s.volumeId &&
        isDeepStrictEqual(projection.value, r)
      )
        return [];
      requireEvidence(
        launch.value.phase === 'OBSERVED' &&
          !projection.value &&
          !record.value &&
          (await machine(session, plan, id)) === id,
        'HOST_ALREADY_REGISTERED',
      );
      return [
        ...(await protection(w, s, now)),
        ...(await replayAuthority(w, s, a, now, plan)).guards,
        ...(await closedSlots(w, id)),
        put(launch, { ...launch.value, phase: 'REGISTERED' }),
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
