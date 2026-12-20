import { expect, it } from 'vitest';
import { deployment, operation, hash, canonical } from '../../automation/contracts.js';
import { authorizeSeed } from '../../automation/initializeOffsets.js';
import { MemoryStore } from './memory.js';
const seed = {
  schemaVersion: 1 as const,
  operationId: 'bootstrap',
  deploymentId: 'example',
  group: 'example.b.logs',
  topicId: 'topic',
  partitions: [{ partition: 0, start: '0' }],
};
const stage = async () => {
  const db = new MemoryStore();
  await db.seed(deployment('example', 'LOCK#ROLLOUT'), {
    owner: 'bootstrap',
    generation: 9,
    expiresAt: 300,
  });
  await db.seed(deployment('example', 'PENDING'), {
    operationId: 'bootstrap',
    strategy: 'bootstrap',
    generation: 9,
    expectedRevision: null,
    overrideEnabled: false,
    grantsState: 'OPEN',
  });
  await db.seed(operation(seed, 'OFFSET_SEED#' + seed.group), {
    proof: 'a'.repeat(64),
    requestDigest: hash(canonical(seed)),
    expiresAt: 175,
  });
  return db;
};
it('ties private offset writes to the current exact bootstrap lease and short-lived reviewed request', async () => {
  const db = await stage();
  await expect(authorizeSeed(db, seed, 100)).resolves.toBeUndefined();
  await expect(
    authorizeSeed(db, { ...seed, partitions: [{ partition: 0, start: '5' }] }, 100),
  ).rejects.toThrow();
  await expect(authorizeSeed(db, seed, 180)).rejects.toThrow();
  await db.seed(deployment('example', 'BLOCK'), { reasonCode: 'RETAINED' });
  await expect(authorizeSeed(db, seed, 100)).rejects.toThrow();
});
