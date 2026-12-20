import { z } from 'zod';
import { MAX_MSK_PARTITIONS } from '../lib/msk-groups.js';
import { objectRefSchema } from '../lib/releases/manifest.js';
import type { Slot, StartPermit } from '../scripts/ubuntu/contract.js';
import { clock, env, invokeControl, type Scope } from './aws.js';
import { inventoryOf } from './configureInventory.js';
import { Blocked, deployment, hash, requireEvidence } from './contracts.js';
import {
  binding,
  eventKey,
  groupKey,
  identity,
  ownerKey,
  pendingOwnership,
  reconcileOwnership,
  type BrokerProof,
  type Callback,
  type DispositionContext,
  type GroupRow,
  type Ownership,
  type Position,
  type RecordDisposition,
} from './dispositions.js';
import { groupRequest, kafkaSample, validateOffsets, type KafkaSample } from './kafka.js';
import { provisionedGroups } from './msk-inventory.js';
import { decimalOffset } from './partition.js';
import {
  check,
  closeGrant,
  put,
  required,
  type Change,
  type Present,
  type Store,
} from './store.js';

const evidenceSchema = z.strictObject({
  schemaVersion: z.literal(1),
  partitionKey: z.string().max(160),
  epoch: z.int().positive(),
  offset: decimalOffset,
  eventId: z.string().max(192),
  attemptId: z.string().max(192),
  owner: z.string().regex(/^[a-f0-9]{64}$/),
  verifiedAt: z.int().positive(),
  result: z.enum(['delivered', 'excluded', 'retryable', 'permanent']),
  evidence: objectRefSchema,
});

export function brokerOutcomeKey(p: Position, epoch: number, offset: string, attemptId: string) {
  const key = hash(JSON.stringify([ownerKey(p).pk, epoch, offset, attemptId]));
  return deployment(p.deploymentId, 'BROKER_OUTCOME#' + key);
}

// An assignment mismatch closes access immediately. Only a real revoke or a positive process
// fence can seal the epoch. The original callback receipt must stop granting at the same instant.
async function close(
  db: Store,
  owner: Ownership,
  row: Present<GroupRow>,
  now: number,
  controls: Change[] = [],
) {
  if (owner.status === 'closing' || owner.status === 'revoking' || owner.status === 'sealed')
    return;
  const [current, receipt] = await Promise.all([
    required<Ownership>(db, ownerKey(owner.event)),
    required<Callback>(db, eventKey(owner.event)),
  ]);
  requireEvidence(
    current.value.event.eventId === owner.event.eventId &&
      current.value.epoch === owner.epoch &&
      identity(current.value.caller, current.value.event) === identity(owner.caller, owner.event) &&
      current.value.status === owner.status,
    'EVENT_SUPERSEDED',
  );
  await db.write([
    check(row),
    ...controls,
    current.value.status === 'granted'
      ? closeGrant(current, now)
      : put(current, { ...current.value, status: 'closing', updatedAt: now }),
    put(receipt, {
      fingerprint: receipt.value.fingerprint,
      response: { status: 'hold', epoch: owner.epoch },
    }),
  ]);
}

// A newer observation of the same assignment or a record claim can
// race grant confirmation. Only retry the local writer check. An old
// Kafka sample can never close against a newer group version.
async function recheckGrant(ctx: DispositionContext, owner: Ownership, now: number) {
  for (let attempt = 0; attempt < 3; attempt++) {
    const row = await required<GroupRow>(ctx.db, groupKey(owner.event));
    const observations: Change[] = [];
    try {
      await binding(ctx, owner.event, now, observations);
      return;
    } catch (failure) {
      try {
        await close(
          ctx.db,
          owner,
          row,
          now,
          observations.filter((c) => c.before.key.sk !== row.key.sk),
        );
      } catch (error) {
        if (error instanceof Blocked && error.code === 'CONFLICT' && attempt < 2) continue;
        throw error;
      }
      throw failure;
    }
  }
}

// Only an independently verified, immutable receipt for this exact attempt can settle it.
// Absence of any receipt is ambiguous, even after EC2 termination or reassignment.
async function reconcileLost(db: Store, owner: Ownership, row: Present<GroupRow>, now: number) {
  const { event, caller, epoch } = owner;
  const id = caller.instanceId;
  const [current, receipt, permit, slot] = await Promise.all([
    required<Ownership>(db, ownerKey(event)),
    required<Callback>(db, eventKey(event)),
    required<StartPermit>(db, deployment(event.deploymentId, 'START#' + id + '#' + event.startId)),
    db.get<Slot>(deployment(event.deploymentId, 'SLOT#' + id + '#collector')),
  ]);
  const prior = current.value;
  requireEvidence(
    prior.event.eventId === event.eventId &&
      prior.epoch === epoch &&
      (prior.status === 'closing' || prior.status === 'revoking') &&
      !prior.held,
    'UNFENCED_OWNER',
  );
  const p = permit.value;
  requireEvidence(
    p.state === 'STOPPED' &&
      p.unit === 'collector' &&
      p.instanceId === id &&
      p.startId === event.startId &&
      p.bootId === event.bootId &&
      p.invocationId &&
      p.processStart &&
      p.routeGeneration === event.routeGeneration &&
      slot.value?.startId !== p.startId,
    'NO_EXIT_PROOF',
  );
  const changes: Change[] = [check(row), check(permit), check(slot)];
  const next: Ownership = { ...prior, status: 'sealed', updatedAt: now };
  if (prior.open !== undefined) {
    const offset = prior.open;
    requireEvidence(
      prior.next === offset && decimalOffset.safeParse(offset).success,
      'ATTEMPT_OFFSET',
    );
    const record = await required<RecordDisposition>(db, {
      pk: current.key.pk,
      sk: BigInt(offset),
    });
    const { attemptId } = record.value;
    const independent = await required(
      db,
      brokerOutcomeKey(event, epoch, offset, attemptId),
      'UNKNOWN_BROKER_OUTCOME',
    );
    const parsed = evidenceSchema.safeParse(independent.value);
    requireEvidence(parsed.success, 'UNKNOWN_BROKER_OUTCOME');
    const proof = parsed.data;
    requireEvidence(
      proof.partitionKey === current.key.pk &&
        proof.eventId === event.eventId &&
        proof.offset === offset &&
        proof.epoch === epoch &&
        proof.attemptId === attemptId &&
        proof.verifiedAt <= now &&
        proof.owner === identity(caller, event) &&
        proof.owner === record.value.owner &&
        record.value.state === 'inflight' &&
        record.value.epoch === epoch &&
        (proof.result !== 'excluded' || !event.group.includes('.main.')),
      'OUTCOME_MISMATCH',
    );
    delete next.open;
    if (proof.result === 'permanent') next.held = offset;
    if (proof.result === 'delivered' || proof.result === 'excluded')
      next.next = String(BigInt(offset) + 1n);
    changes.push(
      check(independent),
      put(record, { ...record.value, state: proof.result, evidence: proof.evidence }),
    );
  }
  await db.write([
    ...changes,
    put(current, next),
    put(receipt, {
      fingerprint: receipt.value.fingerprint,
      response: { status: 'sealed', epoch },
    }),
  ]);
  return next.held === undefined;
}

function clearProof(row: GroupRow) {
  const clean = { ...row };
  delete clean.ownerInstanceId;
  delete clean.ownerStartId;
  delete clean.ownerEpoch;
  delete clean.ownerVerifiedAt;
  delete clean.lastSealedEpoch;
  return clean;
}
async function partition(
  s: Scope,
  db: Store,
  row: Present<GroupRow>,
  assignment: Ownership | undefined,
  sample: KafkaSample,
  roleId: string,
  now: number,
) {
  const original = row.value;
  const p = sample.partitions[original.partition]!;
  const owner = await pendingOwnership(db, original);
  requireEvidence(
    (original.observedAt ?? 0) <= sample.observedAt &&
      (original.ownerVerifiedAt ?? 0) <= sample.observedAt &&
      assignment?.event.eventId === owner?.event.eventId &&
      assignment?.status === owner?.status &&
      assignment?.epoch === owner?.epoch,
    'OBSERVATION_SUPERSEDED',
  );
  if (owner)
    requireEvidence(
      owner.caller.roleId === roleId &&
        owner.event.deploymentId === s.id &&
        owner.event.clusterArn === original.clusterArn &&
        owner.event.topicId === original.topicId &&
        owner.event.group === original.group &&
        owner.event.partition === original.partition,
      'OWNER_BINDING',
    );
  requireEvidence(!owner || sample.observedAt >= owner.updatedAt, 'CALLBACK_NOT_OBSERVED');
  let updated: GroupRow;
  try {
    // Validate one position at a time after checking the whole inventory. A bad offset must
    // not prevent another independent partition from settling a valid callback.
    const [verified] = validateOffsets(
      { ...sample, partitions: [{ ...p, partition: 0 }] },
      [{ ...original, partition: 0 }],
      now,
    );
    requireEvidence(
      verified &&
        BigInt(verified.expectedNextOffset) <= BigInt(owner?.next ?? original.expectedNextOffset),
      'UNACCOUNTED_COMMIT',
    );
    updated = { ...clearProof(verified), partition: original.partition };
  } catch (error) {
    if (owner) await close(db, owner, row, now);
    throw error;
  }
  const proof: BrokerProof = {
    deploymentId: s.id,
    clusterArn: sample.clusterArn,
    topicId: sample.topicId,
    group: sample.group,
    topic: sample.topic,
    partition: p.partition,
    logStartOffset: p.logStartOffset,
    logEndOffset: p.logEndOffset,
    ...(p.memberId ? { memberId: p.memberId } : {}),
    committedNextOffset: updated.expectedNextOffset,
    observedAt: sample.observedAt,
    state: sample.state,
  };
  let healthy = p.memberId === undefined;
  if (owner && owner.status !== 'sealed') {
    const ctx = { s, db, caller: owner.caller, clusterArn: sample.clusterArn };
    if (owner.held !== undefined) return false;
    if (owner.status === 'revoking' && owner.open === undefined) {
      await reconcileOwnership(ctx, owner.event, proof, now, row);
    } else if (
      owner.status === 'closing' ||
      owner.status === 'revoking' ||
      p.memberId !== owner.event.memberId
    ) {
      await close(db, owner, row, now);
      requireEvidence(!sample.members.includes(owner.event.memberId), 'MEMBER_STILL_ACTIVE');
      healthy = (await reconcileLost(db, owner, row, now)) && p.memberId === undefined;
    } else {
      // If this sweep grants the callback, a failed confirmation must close
      // the newly committed epoch, never the pending row it replaced.
      let expected = owner;
      try {
        if (owner.status === 'pending') {
          const result = await reconcileOwnership(ctx, owner.event, proof, now, row);
          requireEvidence(
            result.status === 'granted' && result.epoch === owner.epoch + 1,
            'EVENT_SUPERSEDED',
          );
          expected = { ...owner, status: 'granted', epoch: result.epoch };
        }
        const [confirmed, controls] = await Promise.all([
          required<Ownership>(db, ownerKey(owner.event)),
          binding(ctx, owner.event, now),
        ]);
        const latest = confirmed.value;
        requireEvidence(
          latest.status === 'granted' &&
            latest.epoch === expected.epoch &&
            latest.event.eventId === owner.event.eventId &&
            latest.event.memberId === p.memberId &&
            latest.event.startId === owner.event.startId &&
            !latest.held &&
            latest.caller.instanceId === owner.caller.instanceId &&
            latest.caller.roleId === roleId,
          'GRANT_REPLACED',
        );
        const checks = controls.guards.filter((change) => change.before.key.sk !== row.key.sk);
        delete updated.joiningEpoch;
        delete updated.joiningOffset;
        delete updated.closure;
        await db.write([
          ...checks,
          check(confirmed),
          put(row, {
            ...updated,
            hadOwner: true,
            ownerInstanceId: latest.caller.instanceId,
            ownerStartId: latest.event.startId,
            ownerEpoch: latest.epoch,
            ownerVerifiedAt: sample.observedAt,
          }),
        ]);
        return true;
      } catch (error) {
        const code = error instanceof Blocked ? error.code : undefined;
        if (code === 'EVENT_SUPERSEDED' || code === 'OBSERVATION_SUPERSEDED') throw error;
        if (expected.status === 'granted' && code !== 'GRANT_REPLACED')
          await recheckGrant(ctx, expected, now);
        else if (code && code !== 'CONFLICT') await close(db, expected, row, now);
        throw error;
      }
    }
  } else if (owner?.held !== undefined || owner?.open !== undefined) return false;
  if (healthy && sample.state === 'Empty') {
    const sealed = await db.get<Ownership>(ownerKey(original));
    if (sealed.value) {
      requireEvidence(
        sealed.value.status === 'sealed' &&
          sealed.value.epoch === owner?.epoch &&
          Number.isSafeInteger(sealed.value.epoch) &&
          sealed.value.epoch >= 0 &&
          !sealed.value.held &&
          !sealed.value.open,
        'UNSEALED_EPOCH',
      );
    }
    const epoch = sealed.value?.epoch ?? 0;
    if (epoch === 0) {
      requireEvidence(
        !original.hadOwner &&
          !original.ownerEpoch &&
          !original.lastSealedEpoch &&
          !original.memberId &&
          !sealed.value?.next &&
          original.createdBy,
        'NO_INITIALIZATION',
      );
    }
    updated.lastSealedEpoch = epoch;
    updated.hadOwner = epoch > 0;
    await db.write([check(sealed), put(row, updated)]);
  } else await db.write([put(row, updated)]);
  return healthy;
}

export async function reconcileGroup(
  s: Scope,
  db: Store,
  group: string,
  now: number,
  target?: number,
) {
  const request = { schemaVersion: 1, deploymentId: s.id, group };
  requireEvidence(
    s.mode === 'msk' && groupRequest.safeParse(request).success && group.startsWith(s.id + '.'),
    'GROUP_DENIED',
  );
  const installed = await inventoryOf(db, s);
  const cluster = env('CLUSTER_ARN'),
    roleId = env('EGRESS_ROLE_ID');
  requireEvidence(
    installed.buffer.durability === 'msk' &&
      provisionedGroups(installed).some((g) => g.group === group) &&
      installed.clusterArn === cluster &&
      /^AROA[A-Z0-9]{12,28}$/.test(roleId),
    'INVENTORY_SCOPE',
  );
  const count = installed.buffer.partitions;
  requireEvidence(
    Number.isSafeInteger(count) &&
      count > 0 &&
      count <= MAX_MSK_PARTITIONS &&
      (target === undefined || (Number.isSafeInteger(target) && target >= 0 && target < count)),
    'PARTITION_SCOPE',
  );
  // Pin both the group version and the callback identity before sampling Kafka.
  // Wall clock seconds alone cannot order a sweep racing an assignment wakeup.
  const partitions = target === undefined ? Array.from({ length: count }, (_, i) => i) : [target];
  const rows: { row: Present<GroupRow>; assignment: Ownership | undefined }[] = [];
  for (let i = 0; i < partitions.length; i += 8) {
    rows.push(
      ...(await Promise.all(
        partitions.slice(i, i + 8).map(async (partition) => {
          const key = deployment(s.id, 'GROUP#' + group + '#' + partition);
          const row = await required<GroupRow>(db, key);
          const r = row.value;
          requireEvidence(
            r.partition === partition &&
              r.group === group &&
              r.deploymentId === s.id &&
              r.clusterArn === cluster &&
              groupKey(r).sk === key.sk &&
              r.established,
            'GROUP_RECREATED',
          );
          return { row, assignment: await pendingOwnership(db, r) };
        }),
      )),
    );
  }
  const result = kafkaSample.safeParse(await invokeControl(s, 'observeKafka', request));
  requireEvidence(result.success, 'BROKER_UNAVAILABLE');
  const sample = result.data;
  const at = Math.max(now, clock());
  requireEvidence(
    sample.clusterArn === cluster &&
      sample.group === group &&
      sample.deploymentId === s.id &&
      sample.topic === s.id + '.' + group.split('.')[2] &&
      sample.state !== 'Dead' &&
      sample.observedAt <= at &&
      at - sample.observedAt <= 15 &&
      sample.partitions.length === installed.buffer.partitions &&
      sample.partitions.every(
        (p, i) =>
          p.partition === i &&
          (sample.state === 'Empty'
            ? !p.memberId
            : p.memberId && sample.members.includes(p.memberId)),
      ) &&
      new Set(sample.members).size === sample.members.length &&
      sample.members.every((m) => sample.partitions.some((p) => p.memberId === m)),
    'BROKER_INVENTORY',
  );
  requireEvidence(
    rows.every(({ row: { value: r } }) => r.topicId === sample.topicId && r.topic === sample.topic),
    'GROUP_RECREATED',
  );
  let lag = 0n,
    gaps = 0,
    superseded = 0;
  for (let i = 0; i < rows.length; i += 8) {
    const checkedAt = Math.max(now, clock());
    requireEvidence(checkedAt - sample.observedAt <= 15, 'BROKER_STALE');
    await Promise.all(
      rows.slice(i, i + 8).map(async ({ row, assignment }) => {
        const p = sample.partitions[row.value.partition]!;
        let valid = false;
        try {
          valid = await partition(s, db, row, assignment, sample, roleId, checkedAt);
        } catch (error) {
          if (!(error instanceof Blocked)) throw error;
          if (
            ['OBSERVATION_SUPERSEDED', 'EVENT_SUPERSEDED'].includes(error.code) ||
            (await db.get(row.key)).stamp !== row.stamp
          ) {
            superseded++;
            return;
          }
          if (['CONFLICT', 'CALLBACK_NOT_OBSERVED'].includes(error.code)) {
            gaps++;
            return;
          }
        }
        if (
          p.committedNextOffset !== null &&
          BigInt(p.logEndOffset) >= BigInt(p.committedNextOffset)
        )
          lag += BigInt(p.logEndOffset) - BigInt(p.committedNextOffset);
        if (valid) return;
        gaps++;
        if (row.value.ownerVerifiedAt !== undefined || row.value.lastSealedEpoch !== undefined) {
          try {
            await db.write([put(row, clearProof(row.value))]);
          } catch (error) {
            if (!(error instanceof Blocked) || error.code !== 'CONFLICT') throw error;
          }
        }
      }),
    );
  }
  requireEvidence(lag <= BigInt(Number.MAX_SAFE_INTEGER), 'LAG_OVERFLOW');
  return { lag: Number(lag), gaps, ...(superseded ? { superseded } : {}) };
}
