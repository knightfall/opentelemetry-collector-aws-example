import { afterEach, expect, it, vi } from 'vitest';
import * as admission from '../../automation/admission.js';
import * as commands from '../../automation/ssm.js';
import { accept, reference } from '../../automation/dispatch.js';
import { execute } from '../../automation/runtime.js';
import { startUnits, type StartPlan } from '../../automation/start.js';
import { slotKey, startKey } from '../../automation/registry.js';
import type { HostInspection, Slot, StartPermit } from '../../scripts/ubuntu/contract.js';
import { id, key, msk, op, services } from '../monitoring/fixtures.js';
import { checkpoints } from './checkpoint.js';

afterEach(() => vi.restoreAllMocks());

const plan: StartPlan = {
  revision: 'r0041',
  schema: 'a'.repeat(64),
  graphDigest: 'c'.repeat(64),
  routes: ['main'],
};
const initial: HostInspection = {
  bootId: 'boot',
  sampledAt: 1000,
  collector: {
    state: 'STOPPED',
    stagedRevision: plan.revision,
    graphDigest: plan.graphDigest,
    routes: plan.routes,
    challenge: 'd'.repeat(64),
    queuedJob: false,
    slot: null,
    listeners: [],
  },
  forwarder: { state: 'ABSENT', slot: null, queuedJob: false, listeners: [] },
};
const slot = slotKey(msk.id, id, 'collector');
const policy = { phase: 'OPEN', allowed: ['main'], ingress: ['main'], routeGeneration: 1 };

it.each([
  ['exact', 'SUCCEEDED'],
  ['changed-process', 'START_FENCED'],
  ['changed-pid', 'PROCESS_CHANGED'],
  ['changed-slot', 'START_FENCED'],
  ['expired', 'DEADLINE_EXCEEDED'],
  ['route-fenced', 'ROUTE_FENCED'],
  ['blocked', 'RECOVERY_REQUIRED'],
  ['superseded', 'LAUNCH_GATE_CLOSED'],
  ['active-changed', 'ACTIVE_MISMATCH'],
  ['baseline-changed', 'MISSING_BASELINE'],
  ['changed-during-inspect', 'ROUTE_FENCED'],
] as const)(
  'replays a committed start confirmation only under current authority (%s)',
  async (fault, expected) => {
    const clock = checkpoints('confirm-collector');
    const { dispatch, db } = services();
    const ref = reference(op('launch'));
    const { executionArn } = await accept(
      dispatch,
      ref,
      'refreshCollectors',
      { kind: 'launch', instanceId: id, role: 'egress', hookAttempt: ref.operationId },
      990,
    );
    await db.seed(key('ROUTES'), policy);
    await db.seed(key('BROKER_BASELINE'), { routeGeneration: 1, baseline: 'original' });
    let revision = plan.revision;
    vi.spyOn(admission, 'pointer').mockImplementation(async () => ({
      release: { candidate: { revision } } as admission.Release,
      version: 2,
    }));
    const start = vi.spyOn(commands, 'command');
    let pid = 321,
      observations = 0;
    vi.spyOn(commands, 'inspect').mockImplementation((w, _id, _role, label, limit) =>
      w.read(
        label,
        async (now) => {
          observations++;
          if (observations === 2 && fault === 'changed-during-inspect')
            await db.seed(key('ROUTES'), { ...policy, routeGeneration: 2 });
          const current = (await db.get<Slot>(slot)).value!;
          return {
            ...initial,
            sampledAt: now,
            collector: {
              state: 'RUNNING',
              ready: true,
              startId: current.startId,
              slot: current,
              invocationId: 'unit',
              processStart: '100',
              pid,
              runningRevision: plan.revision,
              runningGraphDigest: plan.graphDigest,
              runningRoutes: plan.routes,
            },
          };
        },
        limit,
      ),
    );
    const run = () =>
      execute(clock.history(), msk, db, ref, 'refreshCollectors', executionArn, async (w) => {
        w.hookSettled();
        await w.lock('HOST#' + id, 'host');
        await startUnits(w, id, 'egress', plan, initial, 'launch', 'launch');
        return w.success('CONFIRMED');
      });
    await expect(run()).rejects.toThrow('CHECKPOINT_LOST');
    const confirmed = (await db.get<Slot>(slot)).value!;
    const permit = await db.get<StartPermit>(startKey(msk.id, id, confirmed.startId));
    expect(permit.value).toMatchObject({
      state: 'RUNNING',
      invocationId: 'unit',
      processStart: '100',
    });
    if (fault === 'changed-process')
      await db.seed(permit.key, { ...permit.value, processStart: '200' });
    if (fault === 'changed-pid') pid++;
    if (fault === 'changed-slot') await db.seed(slot, { ...confirmed, startId: 'other' });
    if (fault === 'expired') clock.advance(120);
    if (fault === 'route-fenced') await db.seed(key('ROUTES'), { ...policy, routeGeneration: 2 });
    if (fault === 'blocked') await db.seed(key('BLOCK'), { at: 1000, reasonCode: 'INCIDENT' });
    if (fault === 'superseded') {
      await db.seed(key('PENDING'), { operationId: 'rollout', generation: 2, grantsState: 'OPEN' });
      await db.seed(key('LOCK#ROLLOUT'), { owner: 'rollout', generation: 2, expiresAt: 1180 });
    }
    if (fault === 'active-changed') revision = 'r0042';
    if (fault === 'baseline-changed')
      await db.seed(key('BROKER_BASELINE'), { routeGeneration: 1, baseline: 'other' });
    const before = await db.get(permit.key);
    const result = await run();
    if (fault === 'exact') {
      expect(result.status).toBe('SUCCEEDED');
      expect(permit.value).toMatchObject({ pid });
      expect(observations).toBe(2);
    } else expect(result).toMatchObject({ status: 'BLOCKED', reasonCode: expected });
    expect(await db.get(permit.key)).toEqual(before);
    expect(start).not.toHaveBeenCalled();
  },
);
