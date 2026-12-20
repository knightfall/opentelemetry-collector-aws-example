import { isDeepStrictEqual } from 'node:util';
import { DescribeInstancesCommand } from '@aws-sdk/client-ec2';
import { registeredPin } from '../lib/releases/wal-lock.js';
import { filesystemUuid, type Slot, type StartPermit } from '../scripts/ubuntu/contract.js';
import { group, releaseFor } from './admission.js';
import { bounded, env } from './aws.js';
import { compute, describeVolume, inspectInstance, tag } from './compute.js';
import { inventoryOf } from './configureInventory.js';
import {
  deployment,
  instanceId,
  requireEvidence,
  volumeId,
  type WorkflowInput,
} from './contracts.js';
import { targets } from './drain.js';
import { drainKey, type DrainReceipt } from './drainCollector.js';
import { enrollKey, type Enrollment } from './enrollment.js';
import { gate } from './fences.js';
import type { WalRecord } from './growth.js';
import { preservedGrowth } from './growth-queue.js';
import { hookKey, type Hook } from './hooks.js';
import { preserveId } from './monitor-wal.js';
import { approval } from './monitor-recovery.js';
import { recoveryApprovalKey, type RecoveryApproval } from './recovery-approval.js';
import { sealedHost } from './recovery-evidence.js';
import {
  detachOriginal,
  interruptedChangeAt,
  performanceFor,
  preserve,
  protection,
  verifySourceVolume,
  type Protected,
  type Source,
} from './recovery-storage.js';
import { slotKey, startKey } from './registry.js';
import type { Run } from './runtime.js';
import { walKey } from './shutdown.js';
import { inspect } from './ssm.js';
import { check, put, remove, required, type Change } from './store.js';
import { verifiedWriterExit } from './writer-exit.js';

export type RecoveryInput = Extract<
  WorkflowInput,
  { kind: 'preserve' | 'replace-standby' | 'recover' }
>;
export type StandbyInput = Extract<RecoveryInput, { kind: 'replace-standby' }>;
const hex = (s?: string) => /^[a-f0-9]{64}$/.test(s ?? '');

export async function authorization(w: Run, now: number, review?: RecoveryApproval) {
  const i = w.input;
  requireEvidence(
    i.kind === 'recover' && !w.row.parent && w.ref.workId === 'root',
    'UNTRUSTED_RECOVERY',
  );
  const key = recoveryApprovalKey(w.s.id, i.approvalId);
  const row = await required<RecoveryApproval>(w.db, key, 'RECOVERY_NOT_APPROVED');
  await approval(
    w.s,
    w.db,
    { schemaVersion: 1, deploymentId: w.s.id, operationId: w.ref.operationId, ...i },
    now,
  );
  requireEvidence(
    row.value.expiresAt > now + 60 &&
      (!row.value.preserveOnly || row.value.deliveryProofDigest === undefined) &&
      (!review || isDeepStrictEqual(row.value, review)),
    'APPROVAL_CHANGED',
  );
  return row;
}
export async function closedSlots(w: Run, id: string) {
  const slots = await Promise.all(
    (['collector', 'forwarder'] as const).map((u) => w.db.get(slotKey(w.s.id, id, u))),
  );
  requireEvidence(
    slots.every((s) => !s.value),
    'ACTIVE_SLOT',
  );
  return slots.map((row) => check(row));
}

export async function inStandby(w: Run, i: StandbyInput, az: string, volume?: string) {
  const [node, g, isolated, rollout, slots, hook] = await Promise.all([
    inspectInstance(w.s, i.instanceId, 'ingress', 'recovery'),
    group(w.s, 'ingress'),
    targets(w.s, i.instanceId, false),
    gate(w),
    closedSlots(w, i.instanceId),
    w.db.get<Hook>(
      hookKey({
        deploymentId: w.s.id,
        transition: 'terminate',
        role: 'ingress',
        instanceId: i.instanceId,
      }),
    ),
  ]);
  const member = g.Instances?.filter((m) => m.InstanceId === i.instanceId);
  const { block, pending, p } = rollout;
  requireEvidence(
    w.row.parent &&
      w.row.parentLeases?.length === 2 &&
      w.row.parentLeases.every(
        (l) => l.operationId === w.ref.operationId && l.attempt === w.ref.attempt,
      ) &&
      w.lease('HOST#' + i.instanceId).workId === w.row.parent.workId &&
      member?.length === 1 &&
      member[0]?.LifecycleState === 'Standby' &&
      member[0].AvailabilityZone === az &&
      isolated &&
      node.state === 'running' &&
      node.az === az &&
      node.wal === volume &&
      node.root !== i.volumeId &&
      !hook.value &&
      p.role === 'ingress' &&
      p.strategy === 'ssm' &&
      (p.targetRevision ?? p.revision) === i.revision &&
      p.targetTemplate === node.templateId &&
      p.targetVersion === node.templateVersion &&
      !p.granted?.includes(i.instanceId),
    'STANDBY_LOST',
  );
  return { node, guards: [check(block), check(pending), check(hook), ...slots] };
}
async function departed(w: Run, s: WalRecord) {
  const [g, hook] = await Promise.all([
    group(w.s, 'ingress'),
    required<Hook>(
      w.db,
      hookKey({
        deploymentId: w.s.id,
        instanceId: s.owner,
        transition: 'terminate',
        role: 'ingress',
      }),
    ),
  ]);
  const h = hook.value;
  requireEvidence(
    g.Instances &&
      !g.Instances.some((m) => m.InstanceId === s.owner) &&
      h.deploymentId === w.s.id &&
      h.instanceId === s.owner &&
      h.transition === 'terminate' &&
      h.role === 'ingress' &&
      h.phase === 'ACKNOWLEDGED' &&
      h.decision === 'CONTINUE' &&
      h.verified === true &&
      h.attemptId === s.protectedBy &&
      h.completedAt &&
      s.unmountedAt &&
      s.unmountedAt <= h.completedAt &&
      preserveId(w.s, s) === w.ref.operationId,
    'UNVERIFIED_DETACH',
  );
  return [check(hook), ...(await closedSlots(w, s.owner))];
}
async function isolatedOwner(w: Run, s: WalRecord) {
  const [g, isolated] = await Promise.all([group(w.s, 'ingress'), targets(w.s, s.owner, false)]);
  requireEvidence(
    g.Instances && isolated && !g.Instances.some((m) => m.InstanceId === s.owner),
    'WRITER_NOT_FENCED',
  );
}
async function computeStopped(
  w: Run,
  s: WalRecord,
  attached: boolean,
  now: number,
): Promise<Change[]> {
  if (!attached) {
    const receipt = await w.db.get<{
      deploymentId: string;
      account: string;
      region: string;
      instanceId: string;
      role: string;
      state: string;
      observedAt: number;
    }>(deployment(w.s.id, 'TERMINATED#' + s.owner));
    const r = receipt.value;
    if (r) {
      requireEvidence(
        r.deploymentId === w.s.id &&
          r.account === w.s.account &&
          r.region === w.s.region &&
          r.instanceId === s.owner &&
          r.role === 'ingress' &&
          r.state === 'terminated' &&
          Number.isSafeInteger(r.observedAt) &&
          r.observedAt >= s.attachedAt &&
          r.observedAt <= now,
        'WRITER_NOT_FENCED',
      );
      await isolatedOwner(w, s);
      return [check(receipt)];
    }
  }
  const [out] = await Promise.all([
    compute(w.s).send(new DescribeInstancesCommand({ InstanceIds: [s.owner] }), bounded()),
    isolatedOwner(w, s),
  ]);
  const reservation = out.Reservations?.[0],
    node = reservation?.Instances?.[0];
  const mappings = node?.BlockDeviceMappings?.filter((m) => m.Ebs?.VolumeId === s.volumeId);
  requireEvidence(
    !out.NextToken &&
      out.Reservations?.length === 1 &&
      reservation?.OwnerId === w.s.account &&
      reservation.Instances?.length === 1 &&
      node?.InstanceId === s.owner &&
      node.Placement?.AvailabilityZone === s.az &&
      tag(node.Tags, 'DeploymentId') === w.s.id &&
      tag(node.Tags, 'Fleet') === 'ingress' &&
      (node.State?.Name === 'stopped' || node.State?.Name === 'terminated') &&
      mappings &&
      (attached
        ? mappings.length === 1 &&
          mappings[0]?.DeviceName === '/dev/sdf' &&
          node.RootDeviceName !== '/dev/sdf' &&
          mappings[0].Ebs?.DeleteOnTermination === false
        : mappings.length === 0),
    'WRITER_NOT_FENCED',
  );
  return [];
}
async function verifiedExit(w: Run, s: WalRecord, p: StartPermit, now: number) {
  return [
    ...(await verifiedWriterExit(w.db, w.s.id, s, p, now)),
    ...(await closedSlots(w, s.owner)),
  ];
}
async function closeCrashSlots(w: Run, s: WalRecord, writer: StartPermit, retired = false) {
  const changes: Change[] = [];
  for (const unit of ['collector', 'forwarder'] as const) {
    const slot = await w.db.get<Slot>(slotKey(w.s.id, s.owner, unit));
    if (retired && unit === 'collector') {
      requireEvidence(!slot.value && writer.state === 'STOPPED', 'ACTIVE_SLOT');
      changes.push(check(slot));
      continue;
    }
    if (!slot.value) {
      requireEvidence(unit === 'forwarder', 'MISSING_WRITER_SLOT');
      changes.push(check(slot));
      continue;
    }
    const start = await required<StartPermit>(w.db, startKey(w.s.id, s.owner, slot.value.startId));
    const p = start.value;
    if (retired) {
      // The writer has already exited. Only retire the forwarder that was
      // registered with this writer on the same boot and queue generation.
      const enrolled = await required<Enrollment>(w.db, enrollKey(w.s.id, s.owner));
      const e = enrolled.value;
      requireEvidence(
        e.phase === 'REGISTERED' &&
          e.role === 'ebs-ingress' &&
          e.instanceId === s.owner &&
          e.bootId === writer.bootId &&
          e.volumeId === s.volumeId &&
          e.revision === s.revision &&
          e.starts?.collector === writer.startId &&
          e.starts.forwarder === p.startId &&
          p.startId !== writer.startId &&
          p.queueGeneration === s.queueGeneration &&
          !p.recoveryGeneration,
        'FOREIGN_FORWARDER',
      );
      changes.push(check(enrolled));
    }
    requireEvidence(
      p.instanceId === s.owner &&
        p.unit === unit &&
        p.bootId === writer.bootId &&
        p.startId === slot.value.startId &&
        p.state === slot.value.state &&
        p.volumeId === s.volumeId &&
        p.revision === s.revision &&
        p.filesystemUuid === s.uuid &&
        slot.value.instanceId === s.owner &&
        slot.value.unit === unit &&
        ['STARTING', 'RUNNING', 'STOPPING', 'REVOKED'].includes(p.state) &&
        (unit !== 'collector' || isDeepStrictEqual(writer, p)),
      'FOREIGN_SLOT',
    );
    changes.push(
      remove(slot),
      put(start, {
        ...p,
        state: 'STOPPED',
        exitEvidence: 'COMPUTE_STOPPED',
        fencedBy: w.ref.operationId,
      }),
    );
  }
  return changes;
}

async function verifyDrain(
  w: Run,
  s: WalRecord,
  input: Exclude<RecoveryInput, { kind: 'recover' }>,
  p: StartPermit,
) {
  requireEvidence(s.protectedBy && !s.snapshotId && !s.lockExpiresAt, 'ALREADY_PROTECTED');
  const receipt = await required<DrainReceipt>(
    w.db,
    drainKey(
      w.s.id,
      s.owner,
      s.protectedBy,
      input.kind === 'replace-standby' ? input.drainWorkId : undefined,
    ),
  );
  const d = receipt.value;
  requireEvidence(
    d.operationId === s.protectedBy &&
      d.instanceId === s.owner &&
      d.role === 'ingress' &&
      d.startId === s.startId &&
      d.volumeId === s.volumeId &&
      d.revision === s.revision &&
      d.disposition === 'PARKED' &&
      d.gateDigest === s.gateDigest &&
      d.journalDigest === s.journalDigest &&
      s.unmountedAt &&
      d.at >= s.unmountedAt,
    'DRAIN_MISMATCH',
  );
  if (input.kind === 'preserve') return [check(receipt), ...(await departed(w, s))];
  const enrolled = await required<Enrollment>(w.db, enrollKey(w.s.id, s.owner));
  const e = enrolled.value;
  requireEvidence(
    s.protectedBy === w.ref.operationId &&
      input.bootId === p.bootId &&
      e.bootId === p.bootId &&
      e.phase === 'REGISTERED' &&
      e.instanceId === s.owner &&
      e.volumeId === s.volumeId &&
      e.role === 'ebs-ingress' &&
      e.starts?.collector === s.startId,
    'DELEGATION_MISMATCH',
  );
  return [check(enrolled), check(receipt), ...(await inStandby(w, input, s.az, s.volumeId)).guards];
}
export async function prepareSource(
  w: Run,
  i: RecoveryInput,
  review?: RecoveryApproval,
  preflightStamp?: string,
): Promise<Protected> {
  requireEvidence(volumeId.safeParse(i.volumeId).success, 'INVALID_VOLUME');
  const crash = review?.writerFence === 'COMPUTE_STOPPED';
  const preservation = review?.preserveOnly === true;
  if (crash || preservation) {
    const owner = await w.read(
      'source-owner',
      async () => (await required<WalRecord>(w.db, walKey(w.s.id, i.volumeId))).value.owner,
    );
    requireEvidence(instanceId.safeParse(owner).success, 'INVALID_OWNER');
    await w.lock('HOST#' + owner, 'stopped-owner');
  }
  if (i.kind === 'replace-standby') {
    requireEvidence(
      w.row.parent &&
        w.row.parentLeases?.length === 2 &&
        w.lease('ROLLOUT') &&
        w.lease('HOST#' + i.instanceId),
      'MISSING_DELEGATION',
    );
    const x = await inspect(w, i.instanceId, 'ingress', 'check-unmounted');
    sealedHost(x, i.bootId, w.at);
    requireEvidence(x.mount === null, 'MOUNT_PRESENT');
  }
  await w.lock('WAL#' + i.volumeId, 'retain-source');
  const proposed = await w.read('source-inventory', async (now) => {
    const s = (await required<Source>(w.db, walKey(w.s.id, i.volumeId))).value;
    requireEvidence(
      s.volumeId === i.volumeId &&
        s.startId &&
        s.uuid &&
        filesystemUuid.test(s.uuid) &&
        !s.purpose &&
        !s.sourceVolumeId &&
        s.mappingGeneration > 0 &&
        s.queueGeneration > 0 &&
        instanceId.safeParse(s.owner).success &&
        (!s.growth ||
          s.growth.phase === 'COMPLETED' ||
          preservation ||
          i.kind === 'preserve' ||
          (i.kind === 'replace-standby' &&
            s.growth.phase === 'EXTENDED' &&
            s.growth.measuredAt !== undefined &&
            s.lastDispositionAt &&
            s.growth.measuredAt <= s.lastDispositionAt) ||
          (i.kind === 'recover' && s.snapshotId && s.preservedChangeAt)) &&
        (i.kind === 'recover'
          ? review && review.revision === s.revision && review.startId === s.startId
          : s.owner === i.instanceId),
      'UNKNOWN_SOURCE',
    );
    if (preservation)
      requireEvidence(
        i.kind === 'recover' &&
          !s.snapshotId &&
          !s.lockExpiresAt &&
          !s.lastRecovery &&
          !s.preservationId &&
          !s.preservationDigest &&
          !s.recoveryStatus,
        'PRESERVATION_CONFLICT',
      );
    requireEvidence(
      (crash && !s.lastRecovery && !s.preservationDigest
        ? (s.disposition === 'OPEN' && !s.protectedBy) ||
          (preservation && s.disposition === 'PARKED' && s.protectedBy)
        : s.disposition === 'PARKED') &&
        (s.lastRecovery
          ? review &&
            s.recoveryStatus === 'PARKED' &&
            s.writerFence === review.writerFence &&
            s.protectedBy === s.lastRecovery &&
            s.lastRecovery !== w.ref.operationId
          : !s.recoveryStatus && !s.recoveredQueues),
      'UNRESOLVED_RECOVERY',
    );
    const [v, release, inventory] = await Promise.all([
      describeVolume(w.s, s.volumeId),
      releaseFor(w.s, w.db, s.revision),
      inventoryOf(w.db, w.s),
    ]);
    const measured = verifySourceVolume(w, s, v);
    const pin = registeredPin(release.walRuntime);
    const readerDigest = release.walRuntime?.reader.sha256;
    const change =
      s.growth && s.growth.phase !== 'COMPLETED'
        ? await interruptedChangeAt(w, s, measured.size, now)
        : undefined;
    requireEvidence(
      inventory.buffer.durability === 'ebs' &&
        inventory.buffer.maxWalGiB === Number(env('MAX_WAL_GIB')) &&
        (!review || review.manifestDigest === release.candidate.sha256) &&
        (!s.releaseDigest || s.releaseDigest === release.candidate.sha256) &&
        (!s.binaryDigest || s.binaryDigest === pin.collector.binarySha256) &&
        (!readerDigest || !review || review.readerDigest === readerDigest) &&
        (!readerDigest || (s.releaseDigest && s.binaryDigest && s.readerDigest === readerDigest)) &&
        (!s.readerDigest || !review || s.readerDigest === review.readerDigest),
      'RELEASE_MISMATCH',
    );
    const attached = v.State === 'in-use';
    const attachment = v.Attachments?.[0];
    requireEvidence(
      (attached &&
        (crash || i.kind === 'replace-standby') &&
        v.Attachments?.length === 1 &&
        attachment?.VolumeId === s.volumeId &&
        attachment.InstanceId === s.owner &&
        attachment.Device === '/dev/sdf' &&
        attachment.DeleteOnTermination === false &&
        attachment.State === 'attached') ||
        (!attached &&
          i.kind !== 'replace-standby' &&
          v.State === 'available' &&
          v.Attachments?.length === 0),
      'UNEXPECTED_ATTACHMENT',
    );
    const source: Source = {
      ...s,
      sourceSize: measured.size,
      ...(change !== undefined ? { preservedChangeAt: change } : {}),
      keyArn: env('WAL_KEY_ARN'),
      performance: performanceFor(
        inventory.buffer,
        v,
        preservation || i.kind === 'preserve' ? 'preserve' : 'allocate',
      ),
      preservationId: s.preservationId ?? w.ref.operationId,
      releaseDigest: release.candidate.sha256,
      binaryDigest: pin.collector.binarySha256,
      writerFence: crash ? 'COMPUTE_STOPPED' : 'ORDERLY',
      ...(review?.preserveOnly
        ? {
            protectedBy: w.ref.operationId,
            disposition: 'PARKED',
            preservationDigest: review.evidenceDigest,
          }
        : review
          ? {
              protectedBy: w.ref.operationId,
              disposition: 'RETAINED',
              recoveryStatus: 'RECOVERING' as const,
            }
          : {}),
    };
    if (crash) delete source.mount;
    return { before: s, source, attached };
  });
  const { source: s, attached, before } = proposed;
  await w.change('claim-original', async (now) => {
    const [row, writer] = await Promise.all([
      required<Source>(w.db, walKey(w.s.id, s.volumeId)),
      required<StartPermit>(w.db, startKey(w.s.id, s.owner, s.startId)),
    ]);
    const p = writer.value;
    if (!isDeepStrictEqual(s, before) && isDeepStrictEqual(row.value, s)) return [];
    requireEvidence(
      (!preflightStamp || row.stamp === preflightStamp) &&
        isDeepStrictEqual(row.value, before) &&
        p.unit === 'collector' &&
        p.startId === s.startId &&
        p.volumeId === s.volumeId &&
        p.instanceId === s.owner &&
        p.revision === s.revision &&
        p.filesystemUuid === s.uuid &&
        p.queueGeneration === s.queueGeneration &&
        (!s.readerDigest ||
          (p.walRuntime?.readerDigest === s.readerDigest &&
            p.walRuntime.binaryDigest === s.binaryDigest &&
            p.walRuntime.releaseDigest === s.releaseDigest)) &&
        p.routes.length &&
        p.routes.includes('main') &&
        !p.recoveryGeneration,
      'SOURCE_FENCED',
    );
    const changes: Change[] = [];
    if (review) changes.push(check(await authorization(w, now, review), now + 60));
    if (s.preservedChangeAt && !s.snapshotId)
      changes.push(...(await preservedGrowth(w, before, false)));
    if (crash || preservation) w.lease('HOST#' + s.owner);
    if (crash && (s.lastRecovery || before.preservationDigest)) {
      requireEvidence(
        preflightStamp &&
          before.writerFence === 'COMPUTE_STOPPED' &&
          p.state === 'STOPPED' &&
          s.snapshotId &&
          s.lockExpiresAt &&
          !attached &&
          !before.mount &&
          (s.lastRecovery ? s.journalDigest : before.preservationDigest) ===
            review?.evidenceDigest &&
          (s.lastRecovery ||
            (before.protectedBy === before.preservationId &&
              before.preservationId !== w.ref.operationId)),
        'UNRESOLVED_RECOVERY',
      );
      changes.push(check(writer));
    } else if (crash) {
      const unmounted =
        preservation &&
        before.disposition === 'PARKED' &&
        !before.mount &&
        before.unmountedAt &&
        before.lastDispositionAt &&
        before.unmountedAt >= before.lastDispositionAt &&
        before.unmountedAt <= now;
      requireEvidence(
        ((before.disposition === 'OPEN' && !before.protectedBy) ||
          (preservation &&
            before.disposition === 'PARKED' &&
            before.protectedBy &&
            p.state === 'STOPPED' &&
            before.parked.length &&
            hex(before.gateDigest) &&
            before.journalDigest === review?.evidenceDigest)) &&
          !before.snapshotId &&
          !before.preservationId &&
          (unmounted ||
            (!before.unmountedAt &&
              before.mount?.volumeId === s.volumeId &&
              before.mount.filesystemUuid === s.uuid &&
              before.mount.bootId === p.bootId)),
        'CRASH_IDENTITY',
      );
      if (preservation && p.state === 'STOPPED') {
        const forwarder = await w.db.get<Slot>(slotKey(w.s.id, s.owner, 'forwarder'));
        if (attached || forwarder.value)
          changes.push(...(await computeStopped(w, s, attached, now)));
        else await isolatedOwner(w, s);
        changes.push(check(writer), ...(await verifiedWriterExit(w.db, w.s.id, before, p, now)));
        if (forwarder.value) {
          requireEvidence(before.disposition === 'OPEN', 'ACTIVE_SLOT');
          changes.push(...(await closeCrashSlots(w, s, p, true)));
        } else changes.push(...(await closedSlots(w, s.owner)));
      } else {
        changes.push(
          ...(await computeStopped(w, s, attached, now)),
          ...(await closeCrashSlots(w, s, p)),
        );
      }
    } else {
      requireEvidence(
        before.disposition === 'PARKED' &&
          before.protectedBy &&
          s.parked.length &&
          before.unmountedAt &&
          before.lastDispositionAt &&
          before.unmountedAt >= before.lastDispositionAt &&
          before.unmountedAt <= now &&
          !before.mount &&
          hex(before.journalDigest) &&
          hex(before.gateDigest) &&
          p.state === 'STOPPED' &&
          p.invocationId &&
          p.processStart,
        'ORDERLY_FENCE',
      );
      changes.push(check(writer));
      if (preservation) {
        requireEvidence(
          !attached && review?.evidenceDigest === before.journalDigest,
          'PRESERVATION_CONFLICT',
        );
        await isolatedOwner(w, s);
        changes.push(...(await verifiedExit(w, before, p, now)));
      } else if (i.kind === 'recover') {
        requireEvidence(
          s.snapshotId &&
            s.lockExpiresAt &&
            before.preservationId &&
            review?.evidenceDigest === before.journalDigest &&
            before.writerFence === 'ORDERLY',
          'PRESERVATION_REQUIRED',
        );
        const exit = await required<{ gateDigest: string; startId: string; digest: string }>(
          w.db,
          deployment(w.s.id, 'EXIT#' + s.owner + '#' + s.startId),
        );
        requireEvidence(
          exit.value.startId === s.startId &&
            exit.value.gateDigest === s.gateDigest &&
            hex(exit.value.digest),
          'EXIT_UNKNOWN',
        );
        changes.push(check(exit));
      } else changes.push(...(await verifyDrain(w, before, i, p)));
    }
    return [...changes, put(row, s)];
  });
  if (attached)
    await detachOriginal(w, s, async (now) => {
      if (i.kind === 'replace-standby') return (await inStandby(w, i, s.az, s.volumeId)).guards;
      await computeStopped(w, s, true, now);
      return [
        check(await authorization(w, now, review), now + 60),
        ...(await closedSlots(w, s.owner)),
      ];
    });
  const result = await preserve(w, s);
  await w.read('retained-baseline', async (now) => {
    await protection(w, result, now);
    return true;
  });
  return result;
}
