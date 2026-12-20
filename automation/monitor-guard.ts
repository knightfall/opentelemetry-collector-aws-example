import { z } from 'zod';
import type { Pending } from '../scripts/ubuntu/contract.js';
import { Blocked, deployment, hash, requireEvidence, operationSchema } from './contracts.js';
import { check, put, type Change, type Store } from './store.js';

export const sweep = operationSchema
  .pick({ deploymentId: true })
  .extend({ kind: z.literal('sweep') });
export const blockKey = (id: string) => deployment(id, 'BLOCK');
export const observationSeconds = 120;
export type Incident = {
  reasonCode: string;
  at: number;
  instanceId?: string;
  operationId?: string;
};

// A watchdog cannot assert ownership of a worker lease. It can revoke admission independently.
// Keep the first cause on BLOCK and one immutable receipt for each subsequent distinct incident.
export async function fence(
  db: Store,
  id: string,
  incident: Incident,
  guards: readonly Change[] = [],
) {
  const sk =
    'INCIDENT#' +
    hash(JSON.stringify([incident.reasonCode, incident.instanceId, incident.operationId]));
  for (let attempt = 0; attempt < 3; attempt++) {
    const [block, record, pending] = await Promise.all([
      db.get<Incident>(blockKey(id)),
      db.get<Incident>(deployment(id, sk)),
      db.get<Pending>(deployment(id, 'PENDING')),
    ]);
    const changes: Change[] = [...guards];
    if (!block.value) changes.push(put(block, incident));
    if (!record.value) changes.push(put(record, incident));
    if (pending.value?.grantsState === 'OPEN') {
      requireEvidence(Number.isSafeInteger(pending.value.grantGeneration), 'INVALID_GENERATION');
      changes.push(
        put(pending, {
          ...pending.value,
          grantsState: 'BLOCKED',
          phase: 'BLOCKED',
          reasonCode: incident.reasonCode,
          grantGeneration: pending.value.grantGeneration + 1,
        }),
      );
    } else if (changes.length) changes.push(check(pending));
    if (!changes.length) return;
    try {
      await db.write(changes);
      return;
    } catch (error) {
      if (guards.length || !(error instanceof Blocked && error.code === 'CONFLICT')) throw error;
    }
  }
  throw new Blocked('FENCE_CONFLICT');
}

// Finish independent observations even if one host or one destination is unavailable.
// No requests remain in flight when a slice returns or raises.
export async function visit<T>(items: readonly T[], body: (item: T) => Promise<void>, width = 4) {
  let failures = 0;
  for (let i = 0; i < items.length; i += width) {
    const results = await Promise.allSettled(items.slice(i, i + width).map(body));
    failures += results.filter((result) => result.status === 'rejected').length;
  }
  return failures;
}
