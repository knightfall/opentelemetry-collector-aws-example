import { queueId } from '../collector/render/routes.js';
import {
  deliveryExclusion,
  type ReaderEvidence,
  type ReconcileQueue,
  type Recovery,
} from '../scripts/ubuntu/contract.js';
import { canonical, hash, requireEvidence } from './contracts.js';
import type { Interval } from './readJournal.js';
import type { Selection } from './recovery-evidence.js';

type Summary = Interval['queues'][number];
type Row = NonNullable<ReaderEvidence['queues']>[number];

export function deliveryProof(
  queues: Interval['queues'],
): Pick<Recovery, 'deliveryProofDigest' | 'terminalOrdinals'> {
  const records = queues
    .flatMap((q) =>
      q.deliveredBatches ? [{ id: queueId(q.route, q.signal), batches: q.deliveredBatches }] : [],
    )
    .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
  if (!records.length) return {};
  return {
    deliveryProofDigest: hash(canonical(records)),
    terminalOrdinals: Object.fromEntries(
      records.map((r) => [r.id, r.batches.map((b) => b.ordinal)]),
    ),
  };
}

type Accounting = {
  items: number;
  itemDigest: string;
  physicalItems?: number;
  physicalItemDigest?: string;
};
export function pendingItems(row: Row, q: Summary): Accounting {
  const { excluded: x, id, items, itemDigest } = row;
  if (!x) return { items, itemDigest };
  requireEvidence(
    q.deliveredBatches &&
      !row.uninitialized &&
      deliveryExclusion.safeParse(x).success &&
      x.ordinals.every((n) => n < row.first) &&
      x.ordinals.length <= row.dispatched &&
      x.items <= items &&
      BigInt(x.items) <= BigInt(q.delivered),
    'UNPROVEN_DELIVERY',
  );
  const matched = q.deliveredBatches.filter((b) => x.ordinals.includes(b.ordinal));
  // bbolt traverses decimal keys as bytes, not in numeric order.
  const signatures = matched.map((b) => b.ordinal + '.' + b.wrapperSha256 + '.' + b.items).sort();
  const remaining = items - x.items;
  const requests = row.pending + row.dispatched - x.ordinals.length;
  requireEvidence(
    matched.length === x.ordinals.length &&
      matched.reduce((n, b) => n + BigInt(b.items), 0n) === BigInt(x.items) &&
      hash([id, ...signatures, ''].join('\0')) === x.batchDigest &&
      remaining >= requests &&
      (requests === 0) === (remaining === 0) &&
      (remaining !== 0 || x.remainingDigest === hash(id + '\0')),
    'UNPROVEN_DELIVERY',
  );
  return {
    items: remaining,
    itemDigest: x.remainingDigest,
    physicalItems: items,
    physicalItemDigest: itemDigest,
  };
}

export function reconciliationFor(selection: Selection): ReconcileQueue[] | undefined {
  const affected = selection.entries.flatMap((row) => {
    if (row.disposition !== 'PENDING' || !row.excluded) return [];
    const { id, first, next, pending, dispatched, digest, physicalItems, excluded } = row;
    requireEvidence(physicalItems && selection.queues.includes(id), 'UNPROVEN_DELIVERY');
    return [{ id, first, next, pending, dispatched, digest, items: physicalItems, excluded }];
  });
  return affected.length ? affected : undefined;
}
