import { expect, it } from 'vitest';
import { canonical, hash, type Role } from '../../automation/contracts.js';
import { accept } from '../../automation/dispatch.js';
import { decisionKey, hookKey, initialHook, type Hook } from '../../automation/hooks.js';
import type { FleetView, WatchServices } from '../../automation/monitor-fleet.js';
import { watch } from '../../automation/retention-watchdog.js';
import { complete, disk, id, key, msk, op, s, services } from './fixtures.js';

function snapshot(role: Role = 'ingress'): FleetView {
  return {
    role,
    retention: true,
    refreshing: false,
    suspended: false,
    states: new Map(),
    machines: new Map(),
    members: new Set(),
  };
}
function fixture() {
  const { db, dispatch } = services(),
    ingress = snapshot(),
    egress = snapshot('egress');
  const actions: unknown[] = [],
    suspensions: Role[] = [];
  const aws: WatchServices = {
    async inventory(role) {
      return role === 'ingress' ? ingress : egress;
    },
    async action(req) {
      actions.push(req);
      return { accepted: true };
    },
    async status() {
      return 'RUNNING';
    },
    async detached() {
      return true;
    },
    async suspend(role) {
      suspensions.push(role);
    },
  };
  return { db, dispatch, aws, actions, suspensions, ingress, egress };
}
const selector = {
  deploymentId: s.id,
  instanceId: id,
  transition: 'terminate' as const,
  role: 'ingress' as const,
};
const h = initialHook(selector, 'attempt', 900);
it('delegates an unseen wait to the sealed handler without requesting completion or copying a token', async () => {
  const { db, aws, ingress } = fixture();
  ingress.states.set(id, 'Terminating:Wait');
  const seen: unknown[] = [];
  aws.action = async (req) => {
    seen.push(req);
    await db.seed(hookKey(h), h);
    return { accepted: true };
  };
  const report = await watch(s, db, aws, 920);
  expect(report.HookIncidents).toBe(0);
  expect(seen).toEqual([{ ...selector, kind: 'discover' }]);
});
it('requests a due heartbeat for a live worker and raises an incident beyond the accepted gap', async () => {
  const { db, dispatch, aws, ingress, actions, suspensions } = fixture();
  ingress.states.set(id, 'Terminating:Wait');
  ingress.refreshing = true;
  await db.seed(hookKey(h), h);
  await accept(
    dispatch,
    op('attempt'),
    'drainCollector',
    { kind: 'drain', instanceId: id, role: 'ingress', parked: [], hookAttempt: 'attempt' },
    900,
  );
  expect(await watch(s, db, aws, 930)).toMatchObject({ HookIncidents: 0, HeartbeatAgeSeconds: 30 });
  expect(actions).toEqual([{ kind: 'heartbeat', attemptId: 'attempt', deploymentId: s.id }]);
  expect(await watch(s, db, aws, 961)).toMatchObject({ HookIncidents: 1, HeartbeatAgeSeconds: 61 });
  expect(suspensions).toEqual(['ingress']);
  expect(actions).toHaveLength(1);
  expect((await db.get(hookKey(h))).value).toEqual(h);
});
it('fences a retained member outside desired capacity after a native refresh reported success', async () => {
  const { db, aws, ingress, suspensions } = fixture();
  ingress.states.set(id, 'Terminating:Retained');
  ingress.machines.set(id, 'running');
  await db.seed(key('PENDING'), { grantGeneration: 11, grantsState: 'OPEN' });
  expect(await watch(s, db, aws, 1000)).toMatchObject({ RetainedHosts: 1, HookIncidents: 1 });
  expect((await db.get(key('PENDING'))).value).toMatchObject({
    grantGeneration: 12,
    grantsState: 'BLOCKED',
  });
  expect(suspensions).toHaveLength(0);
  ingress.states.clear();
  ingress.machines.clear();
  ingress.refreshing = true;
  await watch(s, db, aws, 1060);
  expect(suspensions).toEqual(['ingress']);
  expect((await db.get(key('BLOCK'))).value).toMatchObject({ reasonCode: 'RETAINED_INSTANCE' });
});
it('does not clear a prior block or claim success when suspension readback fails', async () => {
  const { db, aws, ingress } = fixture();
  ingress.refreshing = true;
  ingress.retention = false;
  aws.suspend = async () => {
    throw new Error('unknown');
  };
  await expect(watch(s, db, aws, 1000)).rejects.toThrow('RETENTION_CHECK_FAILED');
  expect((await db.get(key('BLOCK'))).value).toMatchObject({
    reasonCode: 'INVALID_RETENTION_POLICY',
  });
});
it('detects a member lost between sweeps even if ASG has no retained count or action event', async () => {
  const { db, aws, ingress } = fixture();
  ingress.states.set(id, 'InService');
  await watch(s, db, aws, 1000);
  ingress.states.clear();
  expect((await watch(s, db, aws, 1060)).HookIncidents).toBe(1);
  expect((await db.get(key('BLOCK'))).value).toMatchObject({ reasonCode: 'UNACCOUNTED_DEPARTURE' });
});

async function departed(mode: 'ebs' | 'msk' = 'ebs') {
  const state = fixture(),
    { db, dispatch, ingress, egress, aws } = state;
  const role = mode === 'msk' ? 'egress' : 'ingress';
  const hook: Hook = {
    ...h,
    role,
    phase: 'ACKNOWLEDGED',
    decision: 'CONTINUE',
    lastHeartbeat: 970,
    completedAt: 993,
  };
  const view = mode === 'msk' ? egress : ingress;
  view.machines.set(id, 'terminated');
  const gateDigest = 'a'.repeat(64),
    journalDigest = 'b'.repeat(64);
  const result =
    mode === 'ebs'
      ? { disposition: 'PARKED', volumeId: disk, gateDigest, journalDigest, parked: ['a'] }
      : { disposition: 'WITHDRAWN', gateDigest, handoffDigest: 'b'.repeat(64) };
  await db.seed(hookKey(hook), hook);
  await db.seed(decisionKey(s, 'attempt'), {
    attemptId: 'attempt',
    instanceId: id,
    decision: 'CONTINUE',
    gate: 'DRAINED',
    digest: hash(canonical(result)),
    at: 992,
  });
  await db.seed(key('START#' + id + '#writer'), {
    instanceId: id,
    startId: 'writer',
    state: 'STOPPED',
    unit: 'collector',
    revision: 'r0001',
    ...(mode === 'ebs' ? { volumeId: disk } : {}),
  });
  await db.seed(key('EXIT#' + id + '#writer'), {
    startId: 'writer',
    operationId: 'attempt',
    at: 981,
    gateDigest,
    digest: 'c'.repeat(64),
  });
  await db.seed(key('DRAIN#' + id + '#attempt'), {
    ...result,
    instanceId: id,
    role,
    operationId: 'attempt',
    at: 991,
    startId: 'writer',
    revision: 'r0001',
  });
  await db.seed(key('WAL#' + disk), {
    ...result,
    az: 'zone-a',
    owner: id,
    startId: 'writer',
    revision: 'r0001',
    lastDispositionAt: 987,
    unmountedAt: 990,
    protectedBy: 'attempt',
  });
  await accept(
    dispatch,
    op('attempt'),
    'drainCollector',
    { kind: 'drain', instanceId: id, role, parked: [], hookAttempt: 'attempt' },
    900,
  );
  await complete(db, 'attempt');
  aws.status = async () => 'SUCCEEDED';
  return { ...state, hook };
}
it.each([30, 31, 45, 60, 61])(
  'separates a fresh completion from an earlier %i second heartbeat gap',
  async (maxGap) => {
    const { db, aws, ingress } = fixture();
    ingress.states.set(id, 'Terminating:Wait');
    await db.seed(hookKey(h), {
      ...h,
      lastHeartbeat: 999,
      phase: 'COMPLETING',
      decision: 'CONTINUE',
      maxGap,
      completingAt: 999,
    });
    const report = await watch(s, db, aws, 1000);
    expect(report.HookIncidents).toBe(maxGap > 60 ? 1 : 0);
    expect(report.HeartbeatAgeSeconds).toBe(maxGap);
  },
);
it.each([undefined, 969, 1001])(
  'fences an expired or uncertain completion at %s',
  async (completingAt) => {
    const { db, aws, ingress } = fixture();
    ingress.states.set(id, 'Terminating:Wait');
    await db.seed(hookKey(h), {
      ...h,
      lastHeartbeat: 999,
      phase: 'COMPLETING',
      decision: 'CONTINUE',
      completingAt,
    });
    expect((await watch(s, db, aws, 1000)).HookIncidents).toBe(1);
    expect((await db.get(key('BLOCK'))).value).toMatchObject({
      reasonCode: 'HOOK_COMPLETION_UNKNOWN',
    });
  },
);
it('withholds credit while the right WAL detaches, then verifies without a persistent incident', async () => {
  const { db, aws, hook } = await departed();
  aws.detached = async (volume, owner, az) => {
    expect([volume, owner, az]).toEqual([disk, id, 'zone-a']);
    return 'detaching';
  };
  expect((await watch(s, db, aws, 1000)).HookIncidents).toBe(0);
  expect((await db.get<Hook>(hookKey(hook))).value?.verified).not.toBe(true);
  aws.detached = async () => true;
  expect((await watch(s, db, aws, 1015)).HookIncidents).toBe(0);
  expect((await db.get<Hook>(hookKey(hook))).value?.verified).toBe(true);
  expect((await db.get(key('BLOCK'))).value).toBeUndefined();
});
it.each(['expired', 'wrong', 'deadline'] as const)('blocks a %s WAL detachment', async (fault) => {
  const { db, aws, hook } = await departed();
  aws.detached = async () => (fault === 'wrong' ? false : 'detaching');
  if (fault === 'deadline') await db.seed(hookKey(hook), { ...hook, deadline: 1000 });
  const report = await watch(s, db, aws, fault === 'expired' ? 1173 : 1000);
  expect(report.HookIncidents).toBe(1);
  expect((await db.get(key('BLOCK'))).value).toMatchObject({ reasonCode: 'UNRESOLVED_WAL' });
  expect((await db.get<Hook>(hookKey(hook))).value?.verified).not.toBe(true);
});

it.each(['ebs', 'msk'] as const)(
  'marks a %s departure verified only after complete receipts and service readback',
  async (mode) => {
    const { db, aws, hook, actions } = await departed(mode);
    const scope = mode === 'ebs' ? s : msk;
    expect((await watch(scope, db, aws, 1000)).HookIncidents).toBe(0);
    expect((await db.get(hookKey(hook))).value).toMatchObject({ verified: true });
    expect(actions).toHaveLength(0);
  },
);
it.each([
  'unmounted',
  'digest',
  'worker',
  'retention',
  'attachment',
  'start',
  'state',
  'abandon',
  'completion',
] as const)('refuses %s ambiguity without acknowledging an action', async (fault) => {
  const { aws, db, ingress, actions, hook } = await departed();
  const wal = key('WAL#' + disk),
    drain = key('DRAIN#' + id + '#attempt');
  if (fault === 'unmounted')
    await db.seed(wal, { ...(await db.get<object>(wal)).value, unmountedAt: 0 });
  if (fault === 'digest')
    await db.seed(drain, { ...(await db.get<object>(drain)).value, gateDigest: 'e'.repeat(64) });
  if (fault === 'worker') aws.status = async () => 'TIMED_OUT';
  if (fault === 'retention') ingress.states.set(id, 'Terminating:Retained');
  if (fault === 'attachment') aws.detached = async () => false;
  if (fault === 'start') await db.seed(key('SLOT#' + id + '#collector'), { state: 'RUNNING' });
  if (fault === 'state') ingress.machines.delete(id);
  if (fault === 'abandon') await db.seed(hookKey(hook), { ...hook, phase: 'ABANDONED' });
  if (fault === 'completion') await db.seed(hookKey(hook), { ...hook, phase: 'COMPLETING' });
  const report = await watch(s, db, aws, 1200);
  expect(report.HookIncidents).toBeGreaterThan(0);
  expect((await db.get<Hook>(hookKey(hook))).value?.verified).not.toBe(true);
  expect(actions).toHaveLength(0);
});

it('does not accept a stale exit receipt even if a later drain summary looks complete', async () => {
  const { db, aws, hook } = await departed();
  await db.seed(key('EXIT#' + id + '#writer'), {
    startId: 'other',
    operationId: 'previous',
    at: 940,
  });
  expect((await watch(s, db, aws, 1000)).HookIncidents).toBeGreaterThan(0);
  expect((await db.get<Hook>(hookKey(hook))).value?.verified).not.toBe(true);
});
it('suspends a second fleet already refreshing when the other fleet is retained', async () => {
  const { db, aws, ingress, egress, suspensions } = fixture();
  ingress.states.set(id, 'Terminating:Retained');
  egress.refreshing = true;
  await watch(msk, db, aws, 1000);
  expect(suspensions).toEqual(['egress']);
});

it('does not let a successful heartbeat mask a failed drain execution', async () => {
  const { aws, db, ingress, dispatch } = fixture();
  ingress.states.set(id, 'Terminating:Wait');
  await db.seed(hookKey(h), h);
  await accept(
    dispatch,
    op('attempt'),
    'drainCollector',
    { kind: 'drain', instanceId: id, role: 'ingress', parked: [], hookAttempt: 'attempt' },
    900,
  );
  aws.action = async () => {
    await db.seed(hookKey(h), { ...h, lastHeartbeat: 930 });
    return { accepted: true };
  };
  aws.status = async () => 'FAILED';
  expect((await watch(s, db, aws, 930)).HookIncidents).toBe(1);
  expect((await db.get(key('BLOCK'))).value).toMatchObject({
    reasonCode: 'UNVERIFIED_HOOK_RESULT',
  });
});

it.each([
  'Terminating:Wait',
  'Terminating:Proceed',
  'Warmed:Terminating:Retained',
  'missing',
  'bad-policy',
])('does not retire a waiting hook without positive retention (%s)', async (state) => {
  const { db, ingress, aws, actions, dispatch } = fixture();
  await db.seed(hookKey(h), h);
  await accept(
    dispatch,
    op(h.attemptId),
    'drainCollector',
    { kind: 'drain', instanceId: id, role: 'ingress', parked: [], hookAttempt: h.attemptId },
    h.startedAt,
  );
  await complete(db, h.attemptId, 'BLOCKED');
  ingress.retention = state !== 'bad-policy';
  if (state !== 'missing')
    ingress.states.set(id, state === 'bad-policy' ? 'Terminating:Retained' : state);
  await watch(s, db, aws, h.deadline + 1);
  expect((await db.get(hookKey(h))).value).toEqual(h);
  expect(actions).toHaveLength(0);
});
