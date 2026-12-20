import type { Source, Performance } from './recovery-state.js';
export type { Source } from './recovery-state.js';
import {
  AttachVolumeCommand,
  CreateSnapshotCommand,
  CreateVolumeCommand,
  DescribeLockedSnapshotsCommand,
  DescribeSnapshotsCommand,
  DescribeVolumesCommand,
  DetachVolumeCommand,
  LockSnapshotCommand,
  type EC2Client,
  type Tag,
  type LockedSnapshotsInfo,
  type Volume,
} from '@aws-sdk/client-ec2';
import type { BufferPlan } from '../lib/types.js';
import { bounded, env } from './aws.js';
import { compute, describeVolume, exactAttachment, inspectInstance, tag } from './compute.js';
import { inventoryOf } from './configureInventory.js';
import { hash, canonical, volumeId, requireEvidence } from './contracts.js';
import { scopedEc2, ec2Resource } from './enrollment.js';
import { changeState, GiB, type WalRecord } from './growth.js';
import { modification } from './expandWalVolume.js';
import { preservedGrowth } from './growth-queue.js';
import { limits, storageUsage } from './quotas.js';
import type { Run } from './runtime.js';
import { walKey } from './shutdown.js';
import { check, put, required, type Change } from './store.js';

export function performanceFor(
  plan: BufferPlan,
  v: Volume,
  purpose: 'allocate' | 'preserve' = 'allocate',
): Performance {
  requireEvidence(
    plan.durability === 'ebs' &&
      v.Size &&
      v.Iops &&
      v.Throughput &&
      [
        plan.maxWalGiB,
        plan.walGiB,
        plan.iops,
        plan.throughputMiBps,
        v.Size,
        v.Iops,
        v.Throughput,
      ].every((n) => Number.isSafeInteger(n) && n > 0),
    'UNKNOWN_PERFORMANCE',
  );
  requireEvidence(
    plan.walGiB <= plan.maxWalGiB && plan.maxWalGiB <= 65536 && v.Size <= 65536,
    'WAL_CAP',
  );
  // A previous template can leave a larger disk behind. Record the existing
  // device for snapshot custody only. A new allocation always needs a fresh plan.
  if (purpose === 'preserve') return { size: v.Size, iops: v.Iops, throughput: v.Throughput };
  requireEvidence(v.Size <= plan.maxWalGiB, 'WAL_CAP');
  return {
    size: Math.max(plan.walGiB, v.Size),
    iops: Math.max(plan.iops, v.Iops),
    throughput: Math.max(plan.throughputMiBps, v.Throughput),
  };
}
export function lockExpiry(
  lock: LockedSnapshotsInfo | undefined,
  owner: string,
  id: string,
  minimum: number,
) {
  requireEvidence(
    lock?.SnapshotId === id &&
      lock.OwnerId === owner &&
      lock.LockState === 'compliance' &&
      !lock.CoolOffPeriod &&
      lock.LockExpiresOn,
    'LOCK_UNVERIFIED',
  );
  const expiry = Math.floor(lock.LockExpiresOn.getTime() / 1000);
  requireEvidence(Number.isSafeInteger(expiry) && expiry >= minimum, 'INSUFFICIENT_LOCK');
  return expiry;
}
export type CopyPlan = {
  operationId: string;
  deploymentId: string;
  az: string;
  key: string;
  sourceVolumeId: string;
  performance: Performance;
} & (
  | { purpose: 'INSPECT' | 'REPLAY'; snapshotId: string }
  | { purpose: 'REPLACEMENT'; instanceId: string }
);
function copyTags(plan: CopyPlan) {
  return {
    DeploymentId: plan.deploymentId,
    OperationId: plan.operationId,
    SourceVolumeId: plan.sourceVolumeId,
    ...(plan.purpose === 'REPLACEMENT'
      ? { Fleet: 'ingress', StorageRole: 'replacement', InstanceId: plan.instanceId }
      : { Fleet: 'replay', StorageRole: 'clone', Purpose: plan.purpose }),
  };
}
export function verifyCopy(plan: CopyPlan, v: Volume) {
  const p = plan.performance;
  requireEvidence(
    v.VolumeId &&
      volumeId.safeParse(v.VolumeId).success &&
      v.VolumeId !== plan.sourceVolumeId &&
      v.AvailabilityZone === plan.az &&
      v.Encrypted === true &&
      v.VolumeType === 'gp3' &&
      !v.MultiAttachEnabled &&
      v.KmsKeyId === plan.key &&
      v.Size === p.size &&
      v.Iops === p.iops &&
      v.Throughput === p.throughput &&
      (plan.purpose === 'REPLACEMENT' ? !v.SnapshotId : v.SnapshotId === plan.snapshotId) &&
      Object.entries(copyTags(plan)).every(([k, value]) => tag(v.Tags, k) === value) &&
      !tag(v.Tags, 'AllowWalGrowth'),
    'COPY_IDENTITY',
  );
  return v.VolumeId;
}

export type Protected = Source & { snapshotId: string; lockExpiresAt: number };
export type Guard = (now: number) => Promise<Change[]>;
export const tagsFor = (map: Record<string, string>): Tag[] =>
  Object.entries(map).map(([Key, Value]) => ({ Key, Value }));
const tagFilters = (map: Record<string, string>) =>
  Object.entries(map).map(([key, value]) => ({ Name: 'tag:' + key, Values: [value] }));
const available = (v: Volume) => v.State === 'available' && v.Attachments?.length === 0;
export function verifySourceVolume(w: Run, wal: WalRecord, v: Volume) {
  requireEvidence(
    v.VolumeId === wal.volumeId &&
      v.Encrypted === true &&
      v.VolumeType === 'gp3' &&
      !v.MultiAttachEnabled &&
      v.AvailabilityZone === wal.az &&
      v.KmsKeyId === env('WAL_KEY_ARN') &&
      v.Size &&
      v.Iops &&
      v.Throughput &&
      tag(v.Tags, 'DeploymentId') === w.s.id &&
      tag(v.Tags, 'StorageRole') === 'wal' &&
      tag(v.Tags, 'Fleet') === 'ingress' &&
      tag(v.Tags, 'AllowWalGrowth') === 'true' &&
      !tag(v.Tags, 'Purpose') &&
      !v.SnapshotId,
    'SOURCE_DRIFT',
  );
  return { size: v.Size, iops: v.Iops, throughput: v.Throughput };
}
// A usable block device may still hold the original filesystem. Preserve
// the EC2 evidence without manufacturing a successful XFS operation.
export async function interruptedChangeAt(w: Run, source: Source, size: number, now: number) {
  const g = source.growth;
  // The first measured extension resets the metric baseline to the XFS
  // change time. That exact update is not a new attachment generation.
  const measured =
    g?.phase === 'EXTENDED' &&
    g.changedAt !== undefined &&
    Number.isSafeInteger(g.changedAt) &&
    g.changedAt >= g.startedAt &&
    g.measuredAt !== undefined &&
    Number.isSafeInteger(g.measuredAt) &&
    g.measuredAt > g.changedAt &&
    g.measuredAt <= now;
  requireEvidence(
    g &&
      ['REQUESTED', 'USABLE', 'EXTENDED'].includes(g.phase) &&
      g.mappingGeneration === source.mappingGeneration &&
      g.operationId &&
      Number.isSafeInteger(g.size) &&
      g.size > 0 &&
      size > g.size &&
      g.target === size &&
      Number.isSafeInteger(g.startedAt) &&
      g.startedAt >= source.createdAt &&
      (g.measuredAt === undefined
        ? g.startedAt >= source.attachedAt
        : measured && g.changedAt === source.attachedAt) &&
      g.startedAt <= now &&
      Number.isSafeInteger(g.originalBytes) &&
      g.originalBytes >= g.size * GiB * 0.95 &&
      g.originalBytes <= g.size * GiB,
    'GROWTH_MAPPING',
  );
  // A sealed snapshot uses its recorded observation after service history expires.
  let start: number;
  if (source.snapshotId) {
    requireEvidence(source.preservedChangeAt && source.sourceSize === size, 'GROWTH_UNVERIFIED');
    start = source.preservedChangeAt;
  } else {
    const m = await modification(w.s, source.volumeId);
    const status = changeState(m, source.volumeId, g.size, g.target, g.startedAt);
    requireEvidence(status !== 'waiting' && m?.StartTime, 'GROWTH_UNVERIFIED');
    start = Math.floor(m.StartTime.getTime() / 1000);
  }
  requireEvidence(
    Number.isSafeInteger(start) &&
      start > 0 &&
      start >= g.startedAt - 5 &&
      start <= now + 5 &&
      (!measured ||
        (Array.isArray(source.modificationTimes) && source.modificationTimes.at(-1) === start)) &&
      (g.phase === 'REQUESTED' ||
        (g.phase === 'USABLE' && g.changedAt === start) ||
        (g.phase === 'EXTENDED' &&
          g.changedAt &&
          g.changedAt >= start - 5 &&
          g.changedAt <= now &&
          g.geometryBytes &&
          Number.isSafeInteger(g.geometryBytes) &&
          g.geometryBytes > g.originalBytes &&
          g.geometryBytes >= g.target * GiB * 0.95 &&
          g.geometryBytes <= g.target * GiB)),
    'GROWTH_UNVERIFIED',
  );
  return start;
}
export async function detachedSource(w: Run, source: Source) {
  const v = await describeVolume(w.s, source.volumeId);
  const p = verifySourceVolume(w, source, v);
  requireEvidence(
    available(v) &&
      p.size === source.sourceSize &&
      v.KmsKeyId === source.keyArn &&
      p.iops <= source.performance.iops &&
      p.throughput <= source.performance.throughput,
    'SOURCE_ATTACHED',
  );
}
export async function sourceRecord(w: Run, source: Source) {
  const row = await required<Source>(w.db, walKey(w.s.id, source.volumeId));
  const s = row.value;
  requireEvidence(
    s.volumeId === source.volumeId &&
      s.owner === source.owner &&
      s.az === source.az &&
      s.uuid === source.uuid &&
      s.startId === source.startId &&
      s.revision === source.revision &&
      s.mappingGeneration === source.mappingGeneration &&
      s.attachedAt === source.attachedAt &&
      s.sourceSize === source.sourceSize &&
      canonical(s.modificationTimes) === canonical(source.modificationTimes) &&
      s.queueGeneration === source.queueGeneration &&
      canonical(s.drainedRoutes) === canonical(source.drainedRoutes) &&
      s.preservationId === source.preservationId &&
      s.preservationDigest === source.preservationDigest &&
      s.writerFence === source.writerFence &&
      s.preservedChangeAt === source.preservedChangeAt &&
      canonical(s.growth) === canonical(source.growth) &&
      s.protectedBy === source.protectedBy &&
      s.disposition === source.disposition &&
      s.recoveryStatus === source.recoveryStatus &&
      s.recoveryStatus !== 'QUARANTINED' &&
      s.lastRecovery === source.lastRecovery &&
      canonical(s.recoveredQueues) === canonical(source.recoveredQueues) &&
      !s.purpose &&
      !s.sourceVolumeId &&
      s.snapshotId === source.snapshotId &&
      s.lockExpiresAt === source.lockExpiresAt &&
      s.keyArn === source.keyArn &&
      s.releaseDigest === source.releaseDigest &&
      s.binaryDigest === source.binaryDigest &&
      s.readerDigest === source.readerDigest &&
      canonical(s.performance) === canonical(source.performance),
    'SOURCE_CLAIM_LOST',
  );
  return row;
}
function snapshotTags(w: Run, s: Source) {
  return {
    DeploymentId: w.s.id,
    OperationId: s.preservationId,
    SourceVolumeId: s.volumeId,
    StorageRole: 'snapshot',
  };
}
async function snapshot(w: Run, s: Source, id?: string) {
  const tags = snapshotTags(w, s);
  const out = await compute(w.s).send(
    new DescribeSnapshotsCommand({
      OwnerIds: [w.s.account],
      Filters: [...tagFilters(tags), { Name: 'volume-id', Values: [s.volumeId] }],
    }),
    bounded(),
  );
  requireEvidence(
    !out.NextToken && out.Snapshots && out.Snapshots.length <= 1,
    'AMBIGUOUS_SNAPSHOT',
  );
  const item = out.Snapshots[0];
  if (!item) return;
  requireEvidence(
    item.SnapshotId &&
      /^snap-[a-f0-9]{17}$/.test(item.SnapshotId) &&
      (!id || item.SnapshotId === id) &&
      item.VolumeId === s.volumeId &&
      item.OwnerId === w.s.account &&
      item.VolumeSize === s.sourceSize &&
      item.Encrypted === true &&
      item.KmsKeyId === s.keyArn &&
      ['pending', 'completed'].includes(item.State ?? '') &&
      Object.entries(tags).every(([key, value]) => tag(item.Tags, key) === value),
    'SNAPSHOT_CONFLICT',
  );
  return item;
}
async function locked(w: Run, id: string) {
  const out = await compute(w.s).send(
    new DescribeLockedSnapshotsCommand({ SnapshotIds: [id] }),
    bounded(),
  );
  requireEvidence(!out.NextToken && out.Snapshots && out.Snapshots.length <= 1, 'AMBIGUOUS_LOCK');
  return out.Snapshots[0];
}
export async function protectedRecord(w: Run, s: Protected, now: number) {
  const [record, info, lock] = await Promise.all([
    sourceRecord(w, s),
    snapshot(w, s, s.snapshotId),
    locked(w, s.snapshotId),
    detachedSource(w, s),
  ]);
  requireEvidence(info?.State === 'completed' && s.lockExpiresAt > now + 120, 'PROTECTION_EXPIRED');
  lockExpiry(lock, w.s.account, s.snapshotId, s.lockExpiresAt);
  return record;
}
export async function protection(w: Run, s: Protected, now: number) {
  return [check(await protectedRecord(w, s, now))];
}
function volumeGrant(keyArn: string) {
  return {
    Effect: 'Allow',
    Action: 'kms:CreateGrant',
    Resource: keyArn,
    Condition: { Bool: { 'kms:GrantIsForAWSResource': 'true' } },
  };
}
export async function scopedMutation<T>(
  w: Run,
  statements: object[],
  fn: (sdk: EC2Client) => Promise<T>,
) {
  const sdk = await scopedEc2(w.s, 'REPLACEMENT_ROLE_ARN', w.ref.operationId, statements);
  try {
    return await fn(sdk);
  } finally {
    sdk.destroy();
  }
}
function snapshotArn(w: Run, id: string) {
  return 'arn:' + w.s.partition + ':ec2:' + w.s.region + '::snapshot/' + id;
}
function snapshotSession<T>(w: Run, s: Source, fn: (sdk: EC2Client) => Promise<T>, id?: string) {
  if (w.input.kind !== 'replace-standby') return fn(compute(w.s));
  const statements = id
    ? [{ Effect: 'Allow', Action: 'ec2:LockSnapshot', Resource: snapshotArn(w, id) }]
    : [
        {
          Effect: 'Allow',
          Action: 'ec2:CreateSnapshot',
          Resource: ec2Resource(w.s, 'volume/' + s.volumeId),
        },
        {
          Effect: 'Allow',
          Action: ['ec2:CreateSnapshot', 'ec2:CreateTags'],
          Resource: snapshotArn(w, '*'),
          Condition: {
            StringEquals: {
              'aws:RequestTag/OperationId': s.preservationId,
              'aws:RequestTag/SourceVolumeId': s.volumeId,
            },
          },
        },
      ];
  return scopedMutation(w, statements, fn);
}
export async function preserve(w: Run, source: Source): Promise<Protected> {
  w.lease('WAL#' + source.volumeId);
  if (source.snapshotId) {
    requireEvidence(source.lockExpiresAt && source.preservationId, 'UNSEALED_SNAPSHOT');
    const sealed = {
      ...source,
      snapshotId: source.snapshotId,
      lockExpiresAt: source.lockExpiresAt,
    };
    await w.read('verify-protection', async (now) => {
      await protection(w, sealed, now);
      return true;
    });
    return sealed;
  }
  const days = await w.read('retention', async () => {
    const days = Number(env('SNAPSHOT_RETENTION_DAYS'));
    requireEvidence(Number.isSafeInteger(days) && days > 0 && days <= 36500, 'INVALID_RETENTION');
    return days;
  });
  const parameters = {
    VolumeId: source.volumeId,
    TagSpecifications: [
      { ResourceType: 'snapshot' as const, Tags: tagsFor(snapshotTags(w, source)) },
    ],
  };
  const { snapshotId } = await w.effect<{ snapshotId: string }>({
    id: 'preserve-' + source.volumeId,
    verb: 'snapshot',
    parameters,
    interval: 30,
    seconds: Math.min(43200, w.deadline - w.at),
    guard: async (now) => {
      await detachedSource(w, source);
      if (source.preservedChangeAt)
        requireEvidence(
          (await interruptedChangeAt(w, source, source.sourceSize, now)) ===
            source.preservedChangeAt,
          'GROWTH_CHANGED',
        );
      requireEvidence(!(await snapshot(w, source)), 'PRESERVATION_EXISTS');
      return [check(await sourceRecord(w, source))];
    },
    issue: () =>
      snapshotSession(
        w,
        source,
        async (sdk) =>
          (await sdk.send(new CreateSnapshotCommand(parameters), bounded())).SnapshotId,
      ),
    observe: async (id, _now, since) => {
      const item = await snapshot(w, source, id);
      if (!item || item.State === 'pending') return { state: 'waiting' };
      requireEvidence(
        item.SnapshotId && item.StartTime && item.StartTime.getTime() / 1000 >= since - 5,
        'STALE_SNAPSHOT',
      );
      return { state: 'verified', result: { snapshotId: item.SnapshotId } };
    },
  });
  const lock = { SnapshotId: snapshotId, LockDuration: days, LockMode: 'compliance' as const };
  const { lockExpiresAt } = await w.effect<{ lockExpiresAt: number }>({
    id: 'protect-' + snapshotId,
    verb: 'lock-snapshot',
    parameters: lock,
    interval: 5,
    seconds: 180,
    guard: async () => {
      await detachedSource(w, source);
      requireEvidence(
        (await snapshot(w, source, snapshotId))?.State === 'completed',
        'SNAPSHOT_CHANGED',
      );
      return [check(await sourceRecord(w, source))];
    },
    issue: () =>
      snapshotSession(
        w,
        source,
        async (sdk) => {
          await sdk.send(new LockSnapshotCommand(lock), bounded());
          return snapshotId;
        },
        snapshotId,
      ),
    observe: async (_id, _now, since) => {
      const info = await locked(w, snapshotId);
      if (!info) return { state: 'waiting' };
      return {
        state: 'verified',
        result: { lockExpiresAt: lockExpiry(info, w.s.account, snapshotId, since + days * 86400) },
      };
    },
    commit: async (result, now) => {
      const row = await sourceRecord(w, source);
      await detachedSource(w, source);
      return [
        ...(source.preservedChangeAt ? await preservedGrowth(w, source, true) : []),
        put(row, {
          ...row.value,
          ...result,
          snapshotId,
          lockState: 'compliance',
          snapshotOwner: w.s.account,
          protectedAt: now,
          reviewAt: Math.max(now, result.lockExpiresAt - 7 * 86400),
        }),
      ];
    },
  });
  return { ...source, snapshotId, lockExpiresAt };
}

export function copyPlan(w: Run, s: Protected, purpose: CopyPlan['purpose']): CopyPlan {
  return {
    deploymentId: w.s.id,
    operationId: w.ref.operationId,
    sourceVolumeId: s.volumeId,
    az: s.az,
    key: s.keyArn,
    performance: s.performance,
    ...(purpose === 'REPLACEMENT'
      ? { purpose, instanceId: s.owner }
      : { purpose, snapshotId: s.snapshotId }),
  };
}
export type Allocation = { volumeId: string; createdAt: number; token: string };
export async function allocate(
  w: Run,
  s: Protected,
  plan: CopyPlan,
  guard: Guard,
): Promise<Allocation> {
  const token = hash(w.id('allocate-' + plan.purpose + '-' + s.volumeId));
  const tags = copyTags(plan);
  const p = plan.performance;
  const parameters = {
    AvailabilityZone: s.az,
    VolumeType: 'gp3' as const,
    Encrypted: true,
    KmsKeyId: s.keyArn,
    Size: p.size,
    Iops: p.iops,
    Throughput: p.throughput,
    ClientToken: token,
    ...(plan.purpose !== 'REPLACEMENT' ? { SnapshotId: plan.snapshotId } : {}),
    TagSpecifications: [{ ResourceType: 'volume' as const, Tags: tagsFor(tags) }],
  };
  const find = async () => {
    const out = await compute(w.s).send(
      new DescribeVolumesCommand({ Filters: tagFilters(tags) }),
      bounded(),
    );
    requireEvidence(!out.NextToken && out.Volumes && out.Volumes.length <= 1, 'AMBIGUOUS_COPY');
    return out.Volumes[0];
  };
  const quota = await w.read('storage-quota', () => limits(w.s));
  const total = await w.read('storage-usage', () => storageUsage(w.s));
  const result = await w.effect<Allocation>({
    id: 'allocate-' + plan.purpose + '-' + s.volumeId,
    verb: 'create-volume',
    parameters,
    interval: 10,
    seconds: 600,
    guard: async (now) => {
      requireEvidence(!(await find()), 'EXISTING_COPY');
      const guards = [...(await protection(w, s, now)), ...(await guard(now))];
      // Replay guards pin the inventory version. Standby pins the rollout
      // that prevents republishing it. Read the ceiling after those guards
      // so an intervening policy change cannot authorize an older plan.
      const inv = await inventoryOf(w.db, w.s);
      requireEvidence(
        inv.buffer.durability === 'ebs' &&
          inv.policy.costCeilingRef &&
          inv.buffer.maxWalGiB === Number(env('MAX_WAL_GIB')) &&
          p.size <= inv.buffer.maxWalGiB &&
          p.size >= s.sourceSize &&
          p.size >= inv.buffer.walGiB &&
          p.iops >= inv.buffer.iops &&
          p.throughput >= inv.buffer.throughputMiBps &&
          total + p.size <= quota.storageQuotaGiB,
        'ALLOCATION_LIMIT',
      );
      return guards;
    },
    issue: async () => {
      const create = async (sdk: EC2Client) =>
        (await sdk.send(new CreateVolumeCommand(parameters), bounded())).VolumeId;
      if (plan.purpose !== 'REPLACEMENT') return create(compute(w.s));
      return scopedMutation(
        w,
        [
          {
            Effect: 'Allow',
            Action: ['ec2:CreateVolume', 'ec2:CreateTags'],
            Resource: ec2Resource(w.s, 'volume/*'),
            Condition: {
              StringEquals: {
                'aws:RequestTag/OperationId': plan.operationId,
                'aws:RequestTag/SourceVolumeId': s.volumeId,
                'aws:RequestTag/InstanceId': s.owner,
                'aws:RequestTag/StorageRole': 'replacement',
              },
            },
          },
          {
            Effect: 'Allow',
            Action: ['kms:Decrypt', 'kms:GenerateDataKeyWithoutPlaintext', 'kms:DescribeKey'],
            Resource: s.keyArn,
          },
          volumeGrant(s.keyArn),
        ],
        create,
      );
    },
    observe: async (id, _now, since) => {
      const v = await find();
      if (!v || v.State === 'creating') return { state: 'waiting' };
      const volumeId = verifyCopy(plan, v);
      requireEvidence(
        (!id || id === volumeId) &&
          available(v) &&
          v.CreateTime &&
          v.CreateTime.getTime() / 1000 >= since - 5,
        'STALE_COPY',
      );
      return {
        state: 'verified',
        result: { volumeId, createdAt: Math.floor(v.CreateTime.getTime() / 1000), token },
      };
    },
  });
  return result;
}

async function changeAttachment(
  w: Run,
  id: string,
  instance: string,
  attach: boolean,
  scoped: boolean,
  guard: Guard,
  az: string,
) {
  w.lease('HOST#' + instance);
  w.lease('WAL#' + id);
  const parameters = { VolumeId: id, InstanceId: instance, Device: '/dev/sdf' };
  const action = attach ? 'AttachVolume' : 'DetachVolume';
  const issue = async (sdk: EC2Client) => {
    if (attach) await sdk.send(new AttachVolumeCommand(parameters), bounded());
    else await sdk.send(new DetachVolumeCommand(parameters), bounded());
    return id;
  };
  return w.effect<{ at: number }>({
    id: action + '-' + id,
    verb: attach ? 'attach-volume' : 'detach-volume',
    parameters,
    interval: 5,
    seconds: 300,
    guard,
    issue: () =>
      scoped
        ? scopedMutation(
            w,
            [
              {
                Effect: 'Allow',
                Action: 'ec2:' + action,
                Resource: [
                  ec2Resource(w.s, 'volume/' + id),
                  ec2Resource(w.s, 'instance/' + instance),
                ],
              },
              ...(attach ? [volumeGrant(env('WAL_KEY_ARN'))] : []),
            ],
            issue,
          )
        : issue(compute(w.s)),
    observe: async (_id, now) => {
      const v = await describeVolume(w.s, id);
      requireEvidence(
        v.AvailabilityZone === az &&
          v.KmsKeyId === env('WAL_KEY_ARN') &&
          v.Attachments &&
          v.Attachments.length <= 1 &&
          v.Attachments.every(
            (a) =>
              a.InstanceId === instance &&
              a.Device === '/dev/sdf' &&
              a.VolumeId === id &&
              !a.DeleteOnTermination,
          ),
        'WRONG_ATTACHMENT',
      );
      if (!attach)
        return available(v) ? { state: 'verified', result: { at: now } } : { state: 'waiting' };
      if (v.State === 'available' || v.Attachments[0]?.State === 'attaching')
        return { state: 'waiting' };
      const node = await inspectInstance(w.s, instance, scoped ? 'ingress' : 'replay', 'recovery');
      if (!node.wal) return { state: 'waiting' };
      requireEvidence(exactAttachment(v, node, env('WAL_KEY_ARN')), 'WRONG_ATTACHMENT');
      return { state: 'verified', result: { at: now } };
    },
  });
}

export async function detachOriginal(w: Run, s: Source, guard: Guard) {
  await changeAttachment(
    w,
    s.volumeId,
    s.owner,
    false,
    true,
    async (now) => {
      const v = await describeVolume(w.s, s.volumeId);
      verifySourceVolume(w, s, v);
      const a = v.Attachments?.[0];
      requireEvidence(
        v.State === 'in-use' &&
          v.Attachments?.length === 1 &&
          a?.VolumeId === s.volumeId &&
          a.InstanceId === s.owner &&
          a.Device === '/dev/sdf' &&
          a.DeleteOnTermination === false &&
          a.State === 'attached',
        'UNSAFE_DETACH',
      );
      return [check(await sourceRecord(w, s)), ...(await guard(now))];
    },
    s.az,
  );
}
export async function moveCopy(
  w: Run,
  s: Protected,
  plan: CopyPlan,
  instance: string,
  id: string,
  attach: boolean,
  guard: Guard,
) {
  const scoped = plan.purpose === 'REPLACEMENT';
  requireEvidence(
    id !== s.volumeId && (scoped ? instance === s.owner && attach : instance !== s.owner),
    'ORIGINAL_FORBIDDEN',
  );
  return changeAttachment(
    w,
    id,
    instance,
    attach,
    scoped,
    async (now) => {
      const [v, node] = await Promise.all([
        describeVolume(w.s, id),
        inspectInstance(w.s, instance, scoped ? 'ingress' : 'replay', 'recovery'),
      ]);
      requireEvidence(
        verifyCopy(plan, v) === id &&
          node.state === 'running' &&
          node.az === s.az &&
          node.root !== id &&
          (attach ? !node.wal && available(v) : exactAttachment(v, node, s.keyArn)),
        'UNSAFE_ATTACHMENT',
      );
      return [...(await protection(w, s, now)), ...(await guard(now))];
    },
    s.az,
  );
}
