import { createHash } from 'node:crypto';
import { z } from 'zod';
import { deliveryExclusion, type Recovery } from './contract.js';

const digest = z.string().regex(/^[a-f0-9]{64}$/);
const count = z.int().nonnegative();
const queue = z.strictObject({
  id: z.string().regex(/^exporter_(clickhouse_main|otlp_http_[ab])_(logs|metrics|traces)$/),
  first: count,
  next: count,
  pending: count,
  dispatched: count,
  items: count,
  digest,
  excluded: deliveryExclusion,
});

// Rebuild field order after DynamoDB round trips. Pass no paths or telemetry.
export function reconciliationInput(r: Recovery) {
  const queues = z.array(queue).min(1).max(9).parse(r.reconcile);
  if (
    queues.reduce((n, q) => n + q.excluded.ordinals.length, 0) > 64 ||
    queues.some((q, i) => {
      const remaining = q.items - q.excluded.items;
      const dispatches = q.dispatched - q.excluded.ordinals.length;
      return (
        (i > 0 && q.id <= queues[i - 1]!.id) ||
        !r.queues?.includes(q.id) ||
        q.next - q.first !== q.pending ||
        dispatches < 0 ||
        q.dispatched > q.first ||
        remaining <= 0 ||
        remaining < q.pending + dispatches ||
        q.pending + dispatches === 0 ||
        q.excluded.items < q.excluded.ordinals.length ||
        q.excluded.ordinals.some((n) => n >= q.first || !r.terminalOrdinals?.[q.id]?.includes(n))
      );
    })
  )
    throw new Error('INVALID_CLONE_PLAN');
  return JSON.stringify({ schemaVersion: 1, queues });
}

// Host and controller share this identity across observation handoffs. Short
// leases may renew, but the original review, evidence, worker and disks cannot.
export function reconciliationDigest(r: Recovery) {
  const disks = [r.sourceVolumeId, r.inspectionVolumeId, r.replayVolumeId];
  // A successor must take a fresh lease, but cannot change the physical
  // mount witness that the reconciliation job uses.
  const mounted = r.replayMountGeneration;
  const writer = r.sourceWriter;
  if (
    !r.operationId ||
    !r.instanceId ||
    !writer?.instanceId ||
    writer.instanceId === r.instanceId ||
    !writer.startId ||
    !digest.safeParse(writer.binaryDigest).success ||
    (writer.readerDigest !== undefined && writer.readerDigest !== r.readerDigest) ||
    !r.snapshotId ||
    !mounted ||
    !Number.isSafeInteger(mounted) ||
    mounted < 1 ||
    !r.copyGeneration ||
    !Number.isSafeInteger(r.copyGeneration) ||
    r.copyGeneration < mounted ||
    new Set(disks).size !== 3 ||
    disks.some((id) => !id || !/^vol-[a-f0-9]{17}$/.test(id)) ||
    [r.inspectionDigest, r.deliveryProofDigest, r.readerDigest, r.manifestDigest].some(
      (h) => !digest.safeParse(h).success,
    )
  )
    throw new Error('INVALID_CLONE_SCOPE');
  return createHash('sha256')
    .update(
      JSON.stringify([
        r.operationId,
        r.instanceId,
        r.snapshotId,
        ...disks,
        mounted,
        r.manifestDigest,
        r.readerDigest,
        writer.instanceId,
        writer.startId,
        writer.binaryDigest,
        writer.readerDigest ?? null,
        r.inspectionDigest,
        r.deliveryProofDigest,
        reconciliationInput(r),
      ]),
    )
    .digest('hex');
}
