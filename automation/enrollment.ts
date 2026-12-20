import type { Performance } from './recovery-state.js';
import { isDeepStrictEqual } from 'node:util';
import { CreateTagsCommand, EC2Client, type Volume } from '@aws-sdk/client-ec2';
import { AssumeRoleCommand, STSClient } from '@aws-sdk/client-sts';
import {
  filesystemUuid,
  type Enroll,
  type HostInspection,
  type Routes,
  type Unit,
} from '../scripts/ubuntu/contract.js';
import { config, bounded, env, type Scope } from './aws.js';
import {
  describeVolume,
  exactAttachment,
  inspectInstance,
  tag,
  type InstanceView,
} from './compute.js';
import { Blocked, deployment, hash, requireEvidence, type Role } from './contracts.js';
import { diskBinding, GiB, type WalRecord } from './growth.js';
import { readDiskSeries } from './metrics.js';
import { pendingKey, routeKey, slotKey, type Rollout } from './registry.js';
import type { Run } from './runtime.js';
import { walKey } from './shutdown.js';
import { inspect, online } from './ssm.js';
import { verifyPreparation, type StartPlan } from './start.js';
import { check, put, required } from './store.js';

export type Enrollment = Enroll & { bootId?: string; units: Unit[]; graphDigest: string };
export const enrollKey = (id: string, instance: string) => deployment(id, 'ENROLL#' + instance);
export function validateBlank(
  node: InstanceView,
  v: Volume,
  key: string,
  capacity: Performance,
  created: number,
) {
  const a = v.Attachments?.[0];
  requireEvidence(
    node.fleet === 'ingress' &&
      exactAttachment(v, node, key) &&
      v.Encrypted === true &&
      !v.MultiAttachEnabled &&
      v.VolumeType === 'gp3' &&
      !v.SnapshotId &&
      v.Size === capacity.size &&
      v.Iops === capacity.iops &&
      v.Throughput === capacity.throughput &&
      tag(v.Tags, 'Fleet') === 'ingress' &&
      v.CreateTime &&
      a?.AttachTime &&
      Math.abs(v.CreateTime.getTime() / 1000 - created) <= 60 &&
      a.AttachTime.getTime() >= v.CreateTime.getTime() - 3000,
    'NOT_NEW_WAL',
  );
  return {
    createdAt: Math.floor(v.CreateTime.getTime() / 1000),
    attachedAt: Math.floor(a.AttachTime.getTime() / 1000),
  };
}
export async function scopedEc2(
  s: Scope,
  setting: 'ENROLLMENT_ROLE_ARN' | 'REPLACEMENT_ROLE_ARN',
  op: string,
  statements: object[],
) {
  const arn = env(setting);
  requireEvidence(
    arn.startsWith('arn:' + s.partition + ':iam::' + s.account + ':role/') && statements.length,
    'SESSION_SCOPE',
  );
  const response = await new STSClient(config(s)).send(
    new AssumeRoleCommand({
      RoleArn: arn,
      DurationSeconds: 900,
      RoleSessionName: 'volume-' + hash(op).slice(0, 32),
      Policy: JSON.stringify({ Version: '2012-10-17', Statement: statements }),
    }),
    bounded(),
  );
  const c = response.Credentials;
  requireEvidence(c?.AccessKeyId && c.SecretAccessKey && c.SessionToken, 'MISSING_SESSION');
  return new EC2Client({
    ...config(s),
    credentials: {
      accessKeyId: c.AccessKeyId,
      secretAccessKey: c.SecretAccessKey,
      sessionToken: c.SessionToken,
    },
  });
}
export const ec2Resource = (s: Scope, id: string) =>
  'arn:' + s.partition + ':ec2:' + s.region + ':' + s.account + ':' + id;
export async function enrollVolume(
  w: Run,
  node: InstanceView,
  capacity: Performance,
  created: number,
) {
  const volume = node.wal;
  requireEvidence(
    volume && w.lease('WAL#' + volume) && w.lease('HOST#' + node.id),
    'ENROLLMENT_LOCK',
  );
  const parameters = {
    Resources: [volume],
    Tags: [
      { Key: 'StorageRole', Value: 'wal' },
      { Key: 'AllowWalGrowth', Value: 'true' },
    ],
  };
  const eligible = async () => {
    const [current, v] = await Promise.all([
      inspectInstance(
        w.s,
        node.id,
        'ingress',
        w.input.kind === 'replace-standby' ? 'recovery' : 'attached',
      ),
      describeVolume(w.s, volume),
    ]);
    requireEvidence(isDeepStrictEqual(current, node), 'INSTANCE_CHANGED');
    const receipt = validateBlank(current, v, env('WAL_KEY_ARN'), capacity, created);
    return { v, receipt };
  };
  return w.effect<{ createdAt: number; attachedAt: number }>({
    id: 'enroll-' + volume,
    verb: 'authorize-growth',
    parameters,
    interval: 5,
    seconds: 60,
    guard: async () => {
      const [{ v }, wal] = await Promise.all([eligible(), w.db.get(walKey(w.s.id, volume))]);
      requireEvidence(
        !wal.value &&
          (tag(v.Tags, 'StorageRole') === undefined ||
            (w.input.kind === 'replace-standby' && tag(v.Tags, 'StorageRole') === 'replacement')) &&
          !tag(v.Tags, 'AllowWalGrowth'),
        'WAL_ALREADY_ASSIGNED',
      );
      return [check(wal)];
    },
    issue: async () => {
      const client = await scopedEc2(w.s, 'ENROLLMENT_ROLE_ARN', w.ref.operationId, [
        {
          Effect: 'Allow',
          Action: ['ec2:CreateTags'],
          Resource: ec2Resource(w.s, 'volume/' + volume),
          Condition: {
            StringEquals: {
              'ec2:ResourceTag/DeploymentId': w.s.id,
              'ec2:ResourceTag/Fleet': 'ingress',
              'aws:RequestTag/StorageRole': 'wal',
              'aws:RequestTag/AllowWalGrowth': 'true',
            },
            'ForAllValues:StringEquals': { 'aws:TagKeys': ['StorageRole', 'AllowWalGrowth'] },
          },
        },
      ]);
      try {
        await client.send(new CreateTagsCommand(parameters), bounded());
      } finally {
        client.destroy();
      }
      return volume;
    },
    observe: async () => {
      const { v, receipt } = await eligible();
      if (tag(v.Tags, 'StorageRole') !== 'wal' || tag(v.Tags, 'AllowWalGrowth') !== 'true')
        return { state: 'waiting' };
      return { state: 'verified', result: receipt };
    },
  });
}
export function verifyEnrollment(
  enrollment: Enrollment,
  x: HostInspection,
  plan: StartPlan,
  now: number,
) {
  const e = enrollment;
  requireEvidence(
    e.phase === 'ENROLLING' &&
      e.revision === plan.revision &&
      e.graphDigest === plan.graphDigest &&
      e.expiresAt > now &&
      e.previousBootId !== x.bootId &&
      x.sampledAt <= now + 3 &&
      x.sampledAt >= now - 15 &&
      !x.admission &&
      e.units.join(',') === (plan.forwarder ? 'forwarder,collector' : 'collector'),
    'STALE_ENROLLMENT',
  );
  verifyPreparation(plan, x, plan.forwarder ? 'forwarder' : 'collector');
  if (plan.forwarder) {
    const c = x.collector;
    requireEvidence(
      c.slot === null &&
        c.state === 'STOPPED' &&
        !c.queuedJob &&
        !c.pid &&
        c.listeners?.length === 0 &&
        c.stagedRevision === plan.revision &&
        c.graphDigest === plan.graphDigest &&
        c.challenge &&
        c.routes &&
        isDeepStrictEqual([...c.routes].sort(), [...plan.routes].sort()),
      'EARLY_COLLECTOR',
    );
  }
  const m = x.mount;
  if (e.role === 'ebs-ingress')
    requireEvidence(
      m &&
        m.bootId === x.bootId &&
        m.volumeId === e.volumeId &&
        m.volumeGeneration === e.volumeGeneration &&
        filesystemUuid.test(m.filesystemUuid) &&
        m.serial.replace('-', '') === e.volumeId.replace('-', '') &&
        m.creation === 'COMPLETE' &&
        m.actionId === e.operationId &&
        m.writable &&
        m.uid === 981 &&
        m.gid === 981 &&
        m.mode === 0o700,
      'CREATION_UNVERIFIED',
    );
  else requireEvidence(!m && !e.volumeId && !e.volumeGeneration, 'EXTRA_DISK');
}
export async function publishEnrollment(
  w: Run,
  node: InstanceView,
  role: Role,
  plan: StartPlan,
  generation: number,
  times?: { createdAt: number; attachedAt: number },
  previousBootId?: string,
) {
  const host = w.lease('HOST#' + node.id);
  const e: Enrollment = {
    instanceId: node.id,
    operationId: w.ref.operationId,
    attempt: host.attempt,
    workId: host.workId,
    role: role === 'egress' ? 'msk-egress' : w.s.mode === 'ebs' ? 'ebs-ingress' : 'msk-ingress',
    az: node.az,
    hostGeneration: host.generation,
    templateId: node.templateId,
    templateVersion: node.templateVersion,
    revision: plan.revision,
    routeGeneration: generation,
    expiresAt: Math.min(w.at + 600, w.deadline),
    phase: 'ENROLLING',
    units: plan.forwarder ? ['forwarder', 'collector'] : ['collector'],
    graphDigest: plan.graphDigest,
    ...(plan.variant ? { variant: plan.variant } : {}),
    ...(previousBootId ? { previousBootId } : {}),
    ...(node.wal
      ? { volumeId: node.wal, volumeGeneration: w.lease('WAL#' + node.wal).generation }
      : {}),
  };
  await w.change('publish-enrollment', async () => {
    const [enrollment, routes, block] = await Promise.all([
      w.db.get<Enrollment>(enrollKey(w.s.id, node.id)),
      required<Routes>(w.db, routeKey(w.s.id)),
      w.db.get(deployment(w.s.id, 'BLOCK')),
    ]);
    if (isDeepStrictEqual(enrollment.value, e)) return [];
    requireEvidence(
      !block.value &&
        generation === routes.value.routeGeneration &&
        plan.routes.every((r) => routes.value.allowed.includes(r)) &&
        (!enrollment.value ||
          (previousBootId &&
            enrollment.value.phase === 'REGISTERED' &&
            enrollment.value.bootId === previousBootId &&
            enrollment.value.volumeId !== node.wal)),
      'ENROLLMENT_FENCED',
    );
    const changes = [check(routes), check(block), put(enrollment, e)];
    if (previousBootId) {
      const [pending, collector, forwarder] = await Promise.all([
        required<Rollout>(w.db, pendingKey(w.s.id)),
        w.db.get(slotKey(w.s.id, node.id, 'collector')),
        w.db.get(slotKey(w.s.id, node.id, 'forwarder')),
      ]);
      const p = pending.value;
      requireEvidence(
        w.input.kind === 'replace-standby' &&
          role === 'ingress' &&
          w.s.mode === 'ebs' &&
          p.strategy === 'ssm' &&
          p.role === role &&
          p.overrideEnabled &&
          p.grantsState === 'OPEN' &&
          p.operationId === w.ref.operationId &&
          p.generation === w.lease('ROLLOUT').generation &&
          p.targetRevision === plan.revision &&
          p.targetTemplate === node.templateId &&
          p.targetVersion === node.templateVersion &&
          !collector.value &&
          !forwarder.value &&
          !p.granted?.length &&
          enrollment.value?.phase === 'REGISTERED' &&
          enrollment.value.bootId === previousBootId &&
          enrollment.value.instanceId === node.id &&
          enrollment.value.volumeId === w.input.volumeId &&
          w.input.instanceId === node.id &&
          w.input.revision === plan.revision &&
          w.input.bootId === previousBootId,
        'REPLACEMENT_FENCED',
      );
      // Run.change includes the parent work, operation and inherited leases.
      changes.push(check(pending), check(collector), check(forwarder));
    }
    if (node.wal) {
      const wal = await w.db.get<WalRecord>(walKey(w.s.id, node.wal));
      requireEvidence(!wal.value && times && e.role === 'ebs-ingress', 'WAL_NOT_NEW');
      const record: WalRecord = {
        ...times,
        volumeId: node.wal,
        owner: node.id,
        az: node.az,
        disposition: 'ENROLLING',
        mappingGeneration: (enrollment.value?.hostGeneration ?? 0) + 1,
        queueGeneration: 1,
        revision: e.revision,
        parked: [],
      };
      changes.push(put(wal, record));
    }
    return changes;
  });
  return e;
}
export async function confirmMountMetrics(w: Run, e: Enrollment, first: HostInspection) {
  const m = first.mount;
  requireEvidence(e.volumeId && m && e.volumeId === m.volumeId, 'MISSING_WAL');
  const id = e.volumeId;
  for (let poll = 0; poll < 40; poll++) {
    const measurement = await w.read(
      'new-disk-series',
      async (now) => {
        const [source, node, v] = await Promise.all([
          required<WalRecord>(w.db, walKey(w.s.id, id)),
          inspectInstance(w.s, e.instanceId, 'ingress'),
          describeVolume(w.s, id),
        ]);
        requireEvidence(
          source.value.disposition === 'ENROLLING' &&
            source.value.owner === node.id &&
            node.templateId === e.templateId &&
            node.templateVersion === e.templateVersion &&
            node.az === e.az &&
            exactAttachment(v, node, env('WAL_KEY_ARN')) &&
            v.Size &&
            tag(v.Tags, 'StorageRole') === 'wal' &&
            tag(v.Tags, 'AllowWalGrowth') === 'true',
          'DISK_CHANGED',
        );
        const wal = { ...source.value, mount: m, uuid: m.filesystemUuid };
        const { dimensions } = diskBinding(wal);
        const result = await Promise.all(
          [dimensions.device, m.device].map(async (device) => {
            try {
              const pressure = await readDiskSeries(
                w.s,
                wal,
                { ...dimensions, device },
                now,
                first.sampledAt,
              );
              return pressure.latest;
            } catch (error) {
              if (
                error instanceof Blocked &&
                ['DISK_STALE', 'MISSING_DISK_SERIES', 'INCOMPLETE_DISK_SAMPLE'].includes(error.code)
              )
                return null;
              throw error;
            }
          }),
        );
        const valid = result.filter((value) => value !== null);
        if (!valid.length) return null;
        const one = valid[0]!;
        requireEvidence(
          valid.length === 1 &&
            one.time >= first.sampledAt &&
            one.total <= v.Size * GiB &&
            one.total >= 0.95 * v.Size * GiB &&
            one.free > one.total * 0.9,
          'UNSAFE_FRESH_VOLUME',
        );
        return one;
      },
      e.expiresAt,
    );
    if (measurement) return measurement;
    await w.wait(15, e.expiresAt);
  }
  throw new Blocked('NO_MOUNT_METRICS');
}

export async function preparedHost(w: Run, e: Enrollment, role: Role, plan: StartPlan) {
  const limit = e.expiresAt;
  for (let i = 0; i < 120; i++) {
    const connected = await w.read('ssm-online', () => online(w.s, e.instanceId), limit);
    let x: HostInspection | undefined;
    if (connected) {
      try {
        x = await inspect(w, e.instanceId, role, 'prepare-' + i, limit);
      } catch (err) {
        if (!(err instanceof Blocked && err.code === 'INSPECTION_NOT_READY')) throw err;
      }
    }
    if (!x || !x.collector.stagedRevision || x.bootId === e.previousBootId) {
      await w.wait(5, limit);
      continue;
    }
    const observation = x;
    verifyEnrollment(e, observation, plan, w.at);
    const measurement = e.volumeId ? await confirmMountMetrics(w, e, observation) : undefined;
    if (measurement) {
      const refreshed = await inspect(w, e.instanceId, role, 'confirm-mount', limit);
      verifyEnrollment(e, refreshed, plan, w.at);
      requireEvidence(
        refreshed.bootId === observation.bootId &&
          refreshed.mount?.mountId === observation.mount?.mountId &&
          refreshed.mount?.filesystemUuid === observation.mount?.filesystemUuid &&
          refreshed.collector.challenge === observation.collector.challenge &&
          refreshed.forwarder.challenge === observation.forwarder.challenge,
        'MOUNT_REPLACED',
      );
    }
    await w.change(
      'record-preparation',
      async (now) => {
        const current = await required<Enrollment>(w.db, enrollKey(w.s.id, e.instanceId));
        const routes = await required<Routes>(w.db, routeKey(w.s.id));
        requireEvidence(
          routes.value.routeGeneration === e.routeGeneration && e.expiresAt > now,
          'ENROLLMENT_EXPIRED',
        );
        const next = { ...e, phase: 'PREPARED', bootId: observation.bootId };
        if (isDeepStrictEqual(current.value, next)) return [];
        requireEvidence(isDeepStrictEqual(current.value, e), 'ENROLLMENT_CHANGED');
        const changes = [check(routes), put(current, next)];
        if (e.volumeId) {
          const mount = observation.mount!;
          const wal = await required<WalRecord>(w.db, walKey(w.s.id, e.volumeId));
          requireEvidence(
            wal.value.disposition === 'ENROLLING' &&
              wal.value.owner === e.instanceId &&
              !wal.value.uuid,
            'ALREADY_INITIALIZED',
          );
          changes.push(
            put(wal, {
              ...wal.value,
              mount,
              uuid: mount.filesystemUuid,
              measurement,
              disposition: 'NEW_EMPTY',
            }),
          );
        }
        return changes;
      },
      limit,
    );
    return observation;
  }
  throw new Blocked('REGISTRATION_TIMEOUT');
}
