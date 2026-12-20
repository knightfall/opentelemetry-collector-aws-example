import { expect, it, vi } from 'vitest';
import { operation, workKey, type WorkRow } from '../../automation/contracts.js';
import { accept, createChild, reference } from '../../automation/dispatch.js';
import { acquire, renew, reserve } from '../../automation/leases.js';
import { execute } from '../../automation/runtime.js';
import { type Action } from '../../automation/intents.js';
import { id, key, s, services } from '../monitoring/fixtures.js';
import { checkpoints } from './checkpoint.js';

const request = {
  schemaVersion: 1 as const,
  deploymentId: s.id,
  operationId: 'change',
  revision: 'r0042',
  expectedRevision: 'r0041',
  strategy: 'ssm' as const,
};
const root = reference(request);
const input = { kind: 'deploy' as const, request };
async function delegated() {
  const { db, dispatch } = services();
  await accept(dispatch, request, 'deployConfiguration', input, 900);
  const parent = await db.get<WorkRow>(workKey(root));
  await db.seed(parent.key, { ...parent.value, phase: 'RUNNING' });
  const lease = await acquire(db, await reserve(db, root, 'ROLLOUT', 'root-claim', 950), 950);
  const child = await createChild(
    dispatch,
    root,
    [lease],
    'update',
    'updateCollectors',
    { kind: 'update', request, role: 'ingress', variant: '00', rollback: false },
    990,
  );
  return { db, lease, child };
}

it.each([
  ['ISSUING', 'renew'],
  ['OBSERVING', 'renew'],
  ['ISSUING', 'supersede'],
  ['OBSERVING', 'supersede'],
  ['ISSUING', 'response-lost'],
  ['OBSERVING', 'response-lost'],
  ['ISSUING', 'checkpoint-lost'],
  ['OBSERVING', 'checkpoint-lost'],
] as const)(
  'fences one child mutation at %s when the parent or receipt changes (%s)',
  async (phase, fault) => {
    const { db, lease, child } = await delegated();
    const drop =
      fault === 'checkpoint-lost'
        ? (phase === 'ISSUING' ? 'issue' : 'record') + '-publish-active'
        : undefined;
    const clock = checkpoints(drop);
    const write = db.write.bind(db);
    let injected = false;
    db.write = async (changes) => {
      if (
        !injected &&
        changes.some(
          (c) =>
            String(c.before.key.sk).startsWith('ACTION#') && (c.after as Action)?.phase === phase,
        )
      ) {
        injected = true;
        if (fault === 'renew') await renew(db, lease, clock.now());
        if (fault === 'supersede')
          await db.seed(key('LOCK#ROLLOUT'), { owner: 'next', generation: 2, expiresAt: 1200 });
        if (fault === 'response-lost') {
          await write(changes);
          throw Object.assign(new Error('unknown acknowledgement'), { name: 'TimeoutError' });
        }
      }
      return write(changes);
    };
    const issue = vi.fn(async () => 'accepted');
    const observe = vi.fn(async (serviceId?: string) =>
      issue.mock.calls.length
        ? { state: 'verified' as const, result: { serviceId: serviceId ?? 'found-by-identity' } }
        : { state: 'waiting' as const },
    );
    const guard = vi.fn(async () => []);
    const run = () =>
      execute(
        clock.history(),
        s,
        db,
        child.ref,
        'updateCollectors',
        child.executionArn,
        async (w) => {
          await w.effect({
            id: 'mutate',
            verb: 'publish-active',
            parameters: {},
            seconds: 60,
            interval: 5,
            guard,
            issue,
            observe,
          });
          return w.success('COMPLETE');
        },
      );
    if (drop) await expect(run()).rejects.toThrow('CHECKPOINT_LOST');
    const result = await run();
    const [action] = await db.list<Action>(operation(root, '').pk, 'ACTION#');
    expect(injected).toBe(true);
    expect(issue.mock.calls.length).toBeLessThanOrEqual(1);
    if (fault === 'supersede') {
      expect(result).toMatchObject({ status: 'BLOCKED', reasonCode: 'LEASE_LOST' });
      expect(action?.value.phase).toBe(phase === 'ISSUING' ? 'PREPARED' : 'ISSUING');
      expect(issue).toHaveBeenCalledTimes(phase === 'ISSUING' ? 0 : 1);
      expect((await db.get(key('LOCK#ROLLOUT'))).value).toEqual({
        owner: 'next',
        generation: 2,
        expiresAt: 1200,
      });
    } else if (fault === 'response-lost' && phase === 'ISSUING') {
      // Uncertainty after a committed claim is not proof of absence.
      expect(result).toMatchObject({ status: 'BLOCKED', reasonCode: 'POLL_BUDGET_EXHAUSTED' });
      expect(issue).not.toHaveBeenCalled();
      expect(observe).toHaveBeenCalled();
      expect(action?.value.phase).toBe('BLOCKED');
    } else {
      expect(result.status).toBe('SUCCEEDED');
      expect(action?.value.phase).toBe('VERIFIED');
      expect(issue).toHaveBeenCalledOnce();
      expect(guard).toHaveBeenCalledTimes(phase === 'ISSUING' && fault === 'renew' ? 2 : 1);
      expect(observe).toHaveBeenCalledOnce();
      expect(action?.value.result).toEqual({
        serviceId:
          phase === 'ISSUING' && fault === 'checkpoint-lost' ? 'found-by-identity' : 'accepted',
      });
    }
  },
);

it.each(['prepare', 'issue', 'record', 'observe', 'verify'] as const)(
  'reconciles a lost %s checkpoint after the observation deadline without another mutation',
  async (phase) => {
    const { db, child } = await delegated();
    const clock = checkpoints(phase + '-publish-active');
    const issue = vi.fn(async () => 'accepted');
    const observe = vi.fn(async () => ({ state: 'verified' as const, result: { version: 42 } }));
    const commit = vi.fn(async () => []);
    const run = () =>
      execute(
        clock.history(),
        s,
        db,
        child.ref,
        'updateCollectors',
        child.executionArn,
        async (w) => {
          await w.effect({
            id: 'mutate',
            verb: 'publish-active',
            parameters: {},
            seconds: 60,
            interval: 5,
            issue,
            observe,
            commit,
          });
          return w.success('COMPLETE');
        },
      );
    await expect(run()).rejects.toThrow('CHECKPOINT_LOST');
    clock.advance(61);
    const outcome = await run();
    const [action] = await db.list<Action>(operation(root, '').pk, 'ACTION#');
    expect(issue).toHaveBeenCalledTimes(phase === 'prepare' ? 0 : 1);
    if (phase === 'prepare') {
      expect(outcome).toMatchObject({ status: 'BLOCKED', reasonCode: 'DEADLINE_EXCEEDED' });
      expect(action?.value.phase).toBe('PREPARED');
      expect(commit).not.toHaveBeenCalled();
    } else if (phase === 'verify') {
      expect(outcome.status).toBe('SUCCEEDED');
      expect(action?.value.phase).toBe('VERIFIED');
      expect(observe).toHaveBeenCalledOnce();
      expect(commit).toHaveBeenCalledOnce();
    } else {
      expect(outcome).toMatchObject({ status: 'BLOCKED', reasonCode: 'POLL_BUDGET_EXHAUSTED' });
      expect(action?.value.phase).toBe('BLOCKED');
      expect(observe).toHaveBeenCalledTimes(phase === 'observe' ? 1 : 0);
      expect(commit).not.toHaveBeenCalled();
    }
  },
);

it.each([
  'immediate',
  'latency',
  'read-timeouts',
  'late-result',
  'late-command',
  'lost-authority',
  'changed-projection',
  'outer-limit',
] as const)(
  'closes a timed-out host projection under its original authority (%s)',
  async (fault) => {
    const clock = checkpoints();
    const { dispatch, db } = services();
    const through = fault === 'outer-limit' ? 1075 : undefined;
    const { executionArn } = await accept(
      dispatch,
      request,
      'deployConfiguration',
      input,
      990,
      undefined,
      through,
    );
    const host = key('LOCK#HOST#' + id);
    const issue = vi.fn(async () => {
      if (fault === 'late-command') clock.advance(31);
      return 'accepted';
    });
    const result = await execute(
      clock.history(),
      s,
      db,
      root,
      'deployConfiguration',
      executionArn,
      async (w) => {
        const lease = await w.lock('HOST#' + id, 'host');
        await w.effect({
          id: 'inspect',
          verb: 'ssm-inspect',
          parameters: {},
          seconds: through ? 75 : 30,
          interval: 5,
          host: {
            instanceId: id,
            hostGeneration: lease.generation,
            actionId: w.id('inspect'),
            operationId: root.operationId,
            deploymentId: s.id,
            verb: 'inspect',
          },
          issue,
          observe: async () => {
            if (fault === 'changed-projection') {
              const [projection] = await db.list<object>(key('').pk, 'INTENT#');
              await db.seed(projection!.key, { ...projection!.value, hostGeneration: 2 });
            }
            if (fault === 'lost-authority')
              await db.seed(host, { owner: 'next', generation: 2, expiresAt: 1200 });
            if (fault === 'read-timeouts') {
              clock.advance(5);
              throw Object.assign(new Error('timed out'), { name: 'TimeoutError' });
            }
            if (fault === 'late-result') {
              clock.advance(31);
              return { state: 'verified', result: { valid: true } };
            }
            if (fault !== 'immediate') clock.advance(2);
            return { state: 'waiting' };
          },
        });
        return w.success('UNREACHABLE');
      },
    );
    expect(issue).toHaveBeenCalledOnce();
    const [action] = await db.list<Action>(operation(root, '').pk, 'ACTION#');
    const projections = await db.list(key('').pk, 'INTENT#');
    expect(result.status).toBe('BLOCKED');
    if (fault === 'changed-projection') {
      expect(result.reasonCode).toBe('INTENT_FENCED');
      expect(action?.value.phase).toBe('OBSERVING');
      expect(projections[0]?.value).toMatchObject({ phase: 'OBSERVING', hostGeneration: 2 });
    } else if (fault === 'lost-authority') {
      expect(action?.value.phase).toBe('OBSERVING');
      expect(projections[0]?.value).toMatchObject({ phase: 'OBSERVING', hostGeneration: 1 });
      expect((await db.get(host)).value).toMatchObject({ owner: 'next', generation: 2 });
    } else {
      expect(result.reasonCode).toBe(
        fault === 'read-timeouts' ? 'READ_RETRY_EXHAUSTED' : 'POLL_BUDGET_EXHAUSTED',
      );
      expect(action?.value).toMatchObject({
        phase: 'BLOCKED',
        serviceId: 'accepted',
        result: { code: result.reasonCode },
      });
      expect(projections).toEqual([]);
      expect((await db.get(host)).value).toMatchObject({
        owner: root.operationId,
        generation: 1,
        outstanding: [action!.value.actionId],
      });
      if (through) expect(clock.now()).toBeLessThan(through);
    }
  },
);
