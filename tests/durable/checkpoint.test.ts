import { afterEach, expect, it, vi } from 'vitest';
import type { Routes } from '../../scripts/ubuntu/contract.js';
import { Blocked, operation, type LeaseRef } from '../../automation/contracts.js';
import { accept, reference } from '../../automation/dispatch.js';
import { finishRollout } from '../../automation/deployment-state.js';
import * as promotion from '../../automation/promotion.js';
import { execute, type Flow } from '../../automation/runtime.js';
import { id, key, s, services } from '../monitoring/fixtures.js';
import { checkpoints } from './checkpoint.js';

afterEach(() => vi.restoreAllMocks());

const request = {
  schemaVersion: 1 as const,
  deploymentId: s.id,
  operationId: 'change',
  revision: 'r0042',
  expectedRevision: 'r0041',
  strategy: 'ssm' as const,
};
const ref = reference(request);
async function scenario(drop: string, flow: Flow) {
  const { db, dispatch } = services();
  const { executionArn } = await accept(
    dispatch,
    request,
    'deployConfiguration',
    { kind: 'deploy', request },
    990,
  );
  const clock = checkpoints(drop);
  return {
    db,
    clock,
    run: () => execute(clock.history(), s, db, ref, 'deployConfiguration', executionArn, flow),
  };
}

it.each(['released', 'successor', 'wrong-receipt', 'lost-outer-lease'] as const)(
  'joins only the exact release after a lost checkpoint (%s)',
  async (fault) => {
    const host = 'HOST#' + id;
    const t = await scenario('release', async (w) => {
      await w.lock('ROLLOUT', 'outer');
      await w.lock(host, 'inner');
      await w.unlock();
      return w.success('COMPLETE');
    });
    await expect(t.run()).rejects.toThrow('CHECKPOINT_LOST');
    const [receipt] = await t.db.list<LeaseRef>(operation(ref, '').pk, 'RELEASE#');
    expect(receipt?.value).toMatchObject({ ...ref, resource: host, generation: 1 });
    const next = { owner: 'successor', generation: 2, expiresAt: 1500 };
    if (fault === 'successor') await t.db.seed(key('LOCK#' + host), next);
    if (fault === 'wrong-receipt')
      await t.db.seed(receipt!.key, { ...receipt!.value, claimId: 'other' });
    if (fault === 'lost-outer-lease') await t.db.seed(key('LOCK#ROLLOUT'), next);
    const before = await t.db.get(key('LOCK#' + host));
    t.clock.advance(45);
    const result = await t.run();
    if (fault === 'lost-outer-lease')
      expect(result).toMatchObject({ status: 'BLOCKED', reasonCode: 'LEASE_LOST' });
    else if (fault === 'wrong-receipt')
      expect(result).toMatchObject({ status: 'BLOCKED', reasonCode: 'RELEASE_CONFLICT' });
    else expect(result).toMatchObject({ status: 'SUCCEEDED' });
    expect(await t.db.get(before.key)).toEqual(before);
  },
);

it('does not repeat atomic rollout completion when the release checkpoint was lost', async () => {
  const policy: Routes = {
    phase: 'OPEN',
    allowed: ['main'],
    ingress: ['main'],
    routeGeneration: 1,
  };
  const pointer = {
    version: 2,
    manifest: {
      revision: request.revision,
      manifestKey: 'releases/r0042/manifest.json',
      versionId: 'v1',
      sha256: 'a'.repeat(64),
    },
  };
  const read = vi.spyOn(promotion, 'readPointer').mockResolvedValue(pointer);
  const t = await scenario('release', async (w) => {
    await w.lock('ROLLOUT', 'deploy');
    await finishRollout(w, policy, pointer, 'b'.repeat(64));
    return w.success('PUBLISHED');
  });
  await t.db.seed(key('ROUTES'), policy);
  await t.db.seed(key('PENDING'), {
    phase: 'PUBLISHED',
    operationId: ref.operationId,
    generation: 1,
    revision: request.revision,
    grantsState: 'OPEN',
    approved: ['main'],
  });
  await expect(t.run()).rejects.toThrow('CHECKPOINT_LOST');
  const completion = await t.db.get(operation(ref, 'COMPLETION'));
  expect(completion.value).toMatchObject({ pointer, digest: 'b'.repeat(64) });
  const successor = { operationId: 'successor', generation: 2 };
  await t.db.seed(key('PENDING'), successor);
  expect(await t.run()).toMatchObject({ status: 'SUCCEEDED' });
  expect(await t.db.get(completion.key)).toEqual(completion);
  expect((await t.db.get(key('PENDING'))).value).toEqual(successor);
  expect(read).toHaveBeenCalledOnce();
});

it.each(['yield', 'retry'])(
  'keeps the final %s wait inside the reserved history',
  async (first) => {
    let final = false,
      yielded = false,
      attempts = 0;
    const h = checkpoints().history(() => {
      if (final && first === 'yield' && !yielded) {
        yielded = true;
        return 1000;
      }
      return 120000;
    });
    for (let i = 0; i < 19968; i++) await h.read('observe', async () => true);
    await expect(h.read('next', async () => true)).rejects.toThrow('HISTORY_LIMIT');
    final = true;
    await expect(
      h.perform(
        'finish',
        async () => {
          if (++attempts === 1 && first === 'retry') throw new Blocked('CONFLICT');
          return true;
        },
        true,
        Infinity,
        true,
      ),
    ).resolves.toBe(true);
    expect(h.usage.operations).toBe(19971);
    while (h.usage.operations < 20000)
      await h.perform('last', async () => true, true, Infinity, true);
    await expect(h.perform('overflow', async () => true, true, Infinity, true)).rejects.toThrow(
      'HISTORY_LIMIT',
    );
    expect(h.usage.operations).toBe(20000);
  },
);
