import { z } from 'zod';
import { MAX_MSK_GROUP_MEMBERS, MAX_MSK_PARTITIONS } from '../lib/msk-groups.js';
import { decimalOffset } from './partition.js';
import { identifier, operationSchema, requireEvidence } from './contracts.js';
import type { GroupRow } from './dispositions.js';

export const groupRequest = operationSchema.omit({ operationId: true }).extend({
  group: z.string().regex(/^[a-z][a-z0-9-]{0,30}\.(main|a|b)\.(logs|metrics|traces)$/),
});
export const initialRequest = groupRequest.extend({
  operationId: identifier,
  topicId: z.string().min(1).max(128),
  partitions: z
    .array(
      z.strictObject({
        partition: z.int().nonnegative().lt(MAX_MSK_PARTITIONS),
        start: decimalOffset,
      }),
    )
    .min(1)
    .max(MAX_MSK_PARTITIONS),
});
export const kafkaSample = z.strictObject({
  deploymentId: operationSchema.shape.deploymentId,
  clusterArn: z.string().min(1).max(512),
  topic: z.string().min(1).max(128),
  topicId: z.string().min(1).max(128),
  group: groupRequest.shape.group,
  observedAt: z.int().positive(),
  state: z.enum(['Stable', 'Empty', 'Dead']),
  members: z.array(z.string().min(1).max(192)).max(MAX_MSK_GROUP_MEMBERS),
  partitions: z
    .array(
      z.strictObject({
        partition: z.int().nonnegative().lt(MAX_MSK_PARTITIONS),
        memberId: z.string().min(1).max(192).optional(),
        logStartOffset: decimalOffset,
        logEndOffset: decimalOffset,
        committedNextOffset: decimalOffset.nullable(),
      }),
    )
    .min(1)
    .max(MAX_MSK_PARTITIONS),
});
export type KafkaSample = z.infer<typeof kafkaSample>;
export type Seed = z.infer<typeof initialRequest>;
export function validateOffsets(sample: KafkaSample, rows: GroupRow[], now: number) {
  const { partitions, members, observedAt, state } = sample;
  requireEvidence(
    kafkaSample.safeParse(sample).success &&
      state !== 'Dead' &&
      observedAt <= now &&
      observedAt >= now - 15 &&
      partitions.length === rows.length &&
      new Set(members).size === members.length &&
      (state === 'Empty' ? members.length === 0 : members.length > 0),
    'BROKER_STALE',
  );
  return partitions.map((p, i) => {
    const row = rows.find((r) => r.partition === i);
    requireEvidence(
      row &&
        p.partition === i &&
        row.established &&
        row.deploymentId === sample.deploymentId &&
        row.clusterArn === sample.clusterArn &&
        row.topicId === sample.topicId &&
        row.topic === sample.topic &&
        row.group === sample.group &&
        (state === 'Empty' ? !p.memberId : p.memberId && members.includes(p.memberId)) &&
        p.committedNextOffset !== null &&
        decimalOffset.safeParse(row.expectedNextOffset).success &&
        (!row.observedAt || row.observedAt <= observedAt) &&
        (!row.logEndOffset || BigInt(row.logEndOffset) <= BigInt(p.logEndOffset)),
      'PARTITION_MISMATCH',
    );
    const prior = BigInt(row.expectedNextOffset),
      next = BigInt(p.committedNextOffset);
    requireEvidence(
      BigInt(p.logStartOffset) <= prior &&
        prior <= next &&
        next <= BigInt(p.logEndOffset) &&
        (!row.frozen || (state === 'Empty' && next === prior)),
      'OFFSET_OUT_OF_RANGE',
    );
    const updated: GroupRow = {
      ...row,
      observedAt,
      expectedNextOffset: p.committedNextOffset,
      logStartOffset: p.logStartOffset,
      logEndOffset: p.logEndOffset,
    };
    if (p.memberId) updated.memberId = p.memberId;
    else delete updated.memberId;
    return updated;
  });
}

export function assertWithdrawal(
  first: KafkaSample,
  last: KafkaSample,
  rows: GroupRow[],
  departing: string,
  permitted: ReadonlySet<string>,
  lastDeparture: boolean,
  now: number,
  closing = false,
) {
  requireEvidence(
    last.observedAt - first.observedAt >= 10 &&
      first.state === last.state &&
      (lastDeparture ? first.state === 'Empty' : first.state === 'Stable') &&
      first.members.length === last.members.length &&
      first.members.every((m) => last.members.includes(m) && permitted.has(m) && m !== departing),
    'ASSIGNMENT_UNSTABLE',
  );
  const before = validateOffsets(first, rows, first.observedAt);
  const after = validateOffsets(last, before, now);
  for (const [index, row] of before.entries()) {
    const result = after[index];
    requireEvidence(
      result && result.memberId === row.memberId && row.logEndOffset !== undefined,
      'ASSIGNMENT_CHANGED',
    );
    const progress = BigInt(result.expectedNextOffset) - BigInt(row.expectedNextOffset);
    requireEvidence(
      lastDeparture
        ? progress === 0n
        : closing || row.logEndOffset === row.expectedNextOffset || progress > 0n,
      'NO_HANDOFF_PROGRESS',
    );
  }
  return after;
}
