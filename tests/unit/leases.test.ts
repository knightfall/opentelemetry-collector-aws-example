import { expect, it } from 'vitest';
import { MemoryStore } from '../automation/memory.js';
import { deployment, operationKey, workKey } from '../../automation/contracts.js';
import { acquire, renew, release, held, reserve } from '../../automation/leases.js';
import { begin, issue, observe, settle } from '../../automation/intents.js';

export const work = {
  schemaVersion: 1 as const,
  deploymentId: 'example',
  operationId: 'deploy-111',
  workId: 'root',
  attempt: 1,
};
async function setup() {
  const db = new MemoryStore();
  for (const w of [work, { ...work, operationId: 'deploy-222' }]) {
    await db.seed(operationKey(w), { ...w, phase: 'RUNNING', deadline: 900 });
    await db.seed(workKey(w), { ...w, phase: 'RUNNING', deadline: 900 });
  }
  return db;
}
it('requires a single live receipt, never deleting or resetting the generation on release', async () => {
  const db = await setup();
  const fresh = await reserve(db, work, 'ROLLOUT', 'one', 100);
  const first = await acquire(db, fresh, 100);
  expect(await acquire(db, fresh, 101)).toEqual(first);
  expect(first.generation).toBe(1);
  await renew(db, first, 160);
  await renew(db, first, 160);
  await release(db, first, 161);
  await expect(acquire(db, fresh, 162)).rejects.toThrow();
  const second = await acquire(db, await reserve(db, work, 'ROLLOUT', 'two', 163), 163);
  expect(second.generation).toBe(2);
  await release(db, first, 164);
  await expect(renew(db, first, 165)).rejects.toThrow();
  expect((await held(db, second, 170)).value.generation).toBe(2);
});
it('serializes same resource writers, allows independent volumes and never steals on expiry', async () => {
  const db = await setup();
  const other = { ...work, operationId: 'deploy-222' };
  const results = await Promise.allSettled(
    [work, other].map(async (w) => acquire(db, await reserve(db, w, 'WAL#vol-1', 'one', 100), 100)),
  );
  expect(results.filter((r) => r.status === 'fulfilled')).toHaveLength(1);
  await expect(
    acquire(db, await reserve(db, other, 'WAL#vol-2', 'independent', 101), 101),
  ).resolves.toMatchObject({ generation: 1 });
  await expect(reserve(db, other, 'WAL#vol-1', 'later', 300)).rejects.toThrow();
});
it('cannot issue a second mutation or clear an uncertain action after a lost reply', async () => {
  const db = await setup();
  const lease = await acquire(db, await reserve(db, work, 'HOST#i-first', 'host', 100), 100);
  const intent = {
    verb: 'stage',
    deploymentId: 'example',
    operationId: work.operationId,
    actionId: 'stage-1',
    hostGeneration: 1,
    instanceId: 'i-first',
    expectedRevision: 'r0041',
    revision: 'r0042',
  } as const;
  const effect = {
    actionId: intent.actionId,
    verb: 'stage',
    parameters: intent,
    leases: [lease],
    host: intent,
  };
  await begin(db, work, effect, 100);
  expect(await issue(db, work, effect, 101)).toBe(true);
  expect(await issue(db, work, effect, 102)).toBe(false);
  const projection = deployment('example', 'INTENT#i-first#deploy-111#stage-1');
  expect((await db.get(projection)).value).toMatchObject({ phase: 'ISSUING', hostGeneration: 1 });
  await expect(release(db, lease, 103)).rejects.toThrow();
  await observe(db, work, effect, 104, 'cmd-1');
  await expect(
    begin(db, work, { ...effect, parameters: { revision: 'r0043' } }, 105),
  ).rejects.toThrow();
  await settle(db, work, effect, 106, 'VERIFIED', { stage: true });
  expect((await db.get(projection)).value).toBeUndefined();
  await release(db, lease, 110);
});
it('refuses a stale generation after loss of the lock and delayed success', async () => {
  const db = await setup();
  const lease = await acquire(db, await reserve(db, work, 'ROLLOUT', 'parent', 100), 100);
  const effect = { actionId: 'promote', verb: 'promote', parameters: {}, leases: [lease] };
  await begin(db, work, effect, 100);
  await issue(db, work, effect, 101);
  await db.seed(deployment('example', 'LOCK#ROLLOUT'), {
    owner: work.operationId,
    generation: 2,
    expiresAt: 500,
  });
  await expect(settle(db, work, effect, 110, 'VERIFIED', {})).rejects.toThrow();
});
it('replays committed effects without reevaluating stale resource preconditions', async () => {
  const db = await setup();
  const lease = await acquire(db, await reserve(db, work, 'ROLLOUT', 'parent', 100), 100);
  const effect = { actionId: 'advance', verb: 'advance', parameters: {}, leases: [lease] };
  const guard = async () => {
    throw new Error('former resource is no longer present');
  };
  await begin(db, work, effect, 100);
  await begin(db, work, effect, 101, guard);
  expect(await issue(db, work, effect, 102)).toBe(true);
  expect(await issue(db, work, effect, 103, guard)).toBe(false);
  await settle(db, work, effect, 104, 'VERIFIED', { version: 2 });
  expect(await settle(db, work, effect, 105, 'VERIFIED', { version: 2 }, guard)).toBe(false);
  await expect(settle(db, work, effect, 106, 'VERIFIED', { version: 3 }, guard)).rejects.toThrow(
    'VERDICT_CONFLICT',
  );
});
