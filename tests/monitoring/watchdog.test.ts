import { expect, it } from 'vitest';
import { canonical, hash, workKey, type Role, type WorkRow } from '../../automation/contracts.js';
import { accept, reference, type Target } from '../../automation/dispatch.js';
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
    async lookup() {
      return undefined;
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
it('retains positive termination evidence across EC2 inventory expiry, never inferring it from absence', async () => {
  const { db, aws, ingress } = fixture();
  const terminated = key('TERMINATED#' + id);
  await db.seed(key('WATCH#ingress'), { ids: [id], observedAt: 905 });
  await watch(s, db, aws, 910);
  expect((await db.get(terminated)).value).toBeUndefined();
  ingress.machines.set(id, 'terminated');
  await watch(s, db, aws, 920);
  ingress.machines.clear();
  await watch(s, db, aws, 1200);
  expect((await db.get(terminated)).value).toEqual({
    deploymentId: s.id,
    account: s.account,
    region: s.region,
    instanceId: id,
    role: 'ingress',
    state: 'terminated',
    observedAt: 920,
  });
});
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
const throttle = async () => {
  throw Object.assign(new Error('synthetic'), { name: 'TooManyRequestsException' });
};
async function launched(deadline?: number) {
  const state = fixture();
  const { ingress, db, dispatch } = state;
  ingress.states.set(id, 'InService');
  ingress.machines.set(id, 'running');
  ingress.members.add(id);
  ingress.refreshing = true;
  const hook: Hook = {
    ...initialHook({ ...selector, transition: 'launch' }, 'attempt', 900),
    phase: 'ACKNOWLEDGED',
    decision: 'CONTINUE',
    lastHeartbeat: 970,
    completedAt: 993,
  };
  await db.seed(hookKey(hook), hook);
  await db.seed(decisionKey(s, hook.attemptId), {
    instanceId: id,
    attemptId: hook.attemptId,
    decision: 'CONTINUE',
    gate: 'LOCAL_READY',
    digest: hash('local'),
    at: 992,
  });
  await db.seed(key('PENDING'), { grantGeneration: 4, grantsState: 'OPEN' });
  const ref = reference(op(hook.attemptId));
  await accept(
    dispatch,
    ref,
    'refreshCollectors',
    { kind: 'launch', instanceId: id, role: 'ingress', hookAttempt: hook.attemptId },
    900,
    undefined,
    deadline,
  );
  await complete(db, hook.attemptId);
  return { ...state, hook, worker: await db.get<WorkRow>(workKey(ref)) };
}

it('keeps a completed launch unverified through one status throttle without fencing admission', async () => {
  const { db, aws, hook, worker, suspensions } = await launched();
  aws.status = throttle;
  const missed = await watch(s, db, aws, 1000);
  expect(missed.HookIncidents).toBe(0);
  expect(missed).toMatchObject({ RetentionCheckSuccess: 0 });
  expect((await db.get(hookKey(hook))).value).toEqual(hook);
  expect(await db.get(worker.key)).toEqual(worker);
  aws.status = async () => 'SUCCEEDED';
  expect(await watch(s, db, aws, 1060)).toMatchObject({
    HookIncidents: 0,
    RetentionCheckSuccess: 1,
  });
  expect((await db.get(hookKey(hook))).value).toMatchObject({ verified: true });
  expect((await db.get(key('BLOCK'))).value).toBeUndefined();
  expect((await db.get(key('PENDING'))).value).toEqual({ grantGeneration: 4, grantsState: 'OPEN' });
  expect(suspensions).toEqual([]);
});

it.each(['serving', 'pending', 'stale'] as const)(
  'uses a fresh worker status window after delayed launch verification (%s)',
  async (state) => {
    const { db, aws, hook, worker, ingress, suspensions } = await launched();
    const opKey = key('OP#' + hook.attemptId);
    const completed = (await db.get<object>(opKey)).value!;
    const { outcome: _outcome, ...running } = worker.value!;
    const progress = state === 'stale' ? 1019 : 1188;
    await db.seed(worker.key, { ...running, phase: 'RUNNING', updatedAt: progress });
    await db.seed(opKey, { ...completed, phase: 'RUNNING', updatedAt: progress });
    expect((await watch(s, db, aws, 1189)).HookIncidents).toBe(0);
    if (state === 'pending') ingress.states.set(id, 'Pending:Proceed');
    const updatedAt = state === 'stale' ? 1019 : 1198;
    await db.seed(worker.key, { ...worker.value, updatedAt });
    await db.seed(opKey, { ...completed, updatedAt });
    aws.status = throttle;
    expect((await watch(s, db, aws, 1199)).HookIncidents).toBe(state === 'serving' ? 0 : 1);
    if (state !== 'serving') {
      expect((await db.get(key('BLOCK'))).value).toMatchObject({
        reasonCode: 'HOOK_OBSERVATION_UNKNOWN',
      });
      return;
    }
    aws.status = async () => 'SUCCEEDED';
    expect((await watch(s, db, aws, 1214)).HookIncidents).toBe(0);
    expect((await db.get(hookKey(hook))).value).toMatchObject({ verified: true });
    expect((await db.get(key('BLOCK'))).value).toBeUndefined();
    expect((await db.get(key('PENDING'))).value).toEqual({
      grantGeneration: 4,
      grantsState: 'OPEN',
    });
    expect(suspensions).toEqual([]);
  },
);

it.each(['window', 'work', 'hook'] as const)(
  'bounds missed hook status reads by the original %s without extending worker progress',
  async (limit) => {
    const { db, aws, hook, worker, suspensions } = await launched(
      limit === 'work' ? 1010 : undefined,
    );
    if (limit === 'hook') await db.seed(hookKey(hook), { ...hook, deadline: 1010 });
    const end = limit === 'window' ? 1120 : 1010;
    aws.status = throttle;
    for (const at of [1000, end - 1, end]) {
      expect((await watch(s, db, aws, at)).HookIncidents).toBe(at === end ? 1 : 0);
      expect(await db.get(worker.key)).toEqual(worker);
    }
    expect((await db.get(key('BLOCK'))).value).toMatchObject({
      reasonCode: 'HOOK_OBSERVATION_UNKNOWN',
      at: end,
    });
    expect((await db.get(key('PENDING'))).value).toMatchObject({
      grantGeneration: 5,
      grantsState: 'BLOCKED',
    });
    expect(suspensions).toEqual(['ingress']);
    expect((await db.get<Hook>(hookKey(hook))).value?.verified).toBeUndefined();
  },
);
it('ends the hook status streak on a positive read and discards a late throttle after verification', async () => {
  const { db, aws, hook } = await launched();
  aws.status = throttle;
  await watch(s, db, aws, 1000);
  aws.status = async () => 'RUNNING';
  await watch(s, db, aws, 1060);
  aws.status = throttle;
  await watch(s, db, aws, 1121);
  expect((await db.get(key('BLOCK'))).value).toBeUndefined();
  aws.status = async () => {
    await watch(s, db, { ...aws, status: async () => 'SUCCEEDED' }, 1241);
    return throttle();
  };
  expect((await watch(s, db, aws, 1241)).HookIncidents).toBe(0);
  expect((await db.get(hookKey(hook))).value).toMatchObject({ verified: true });
  expect((await db.get(key('BLOCK'))).value).toBeUndefined();
});

it.each(['identity', 'failure', 'denied', 'blocked-worker', 'decision'] as const)(
  'immediately fences a confirmed %s during a pending hook status read',
  async (fault) => {
    const { db, aws, hook, worker } = await launched();
    aws.status = throttle;
    expect((await watch(s, db, aws, 1000)).HookIncidents).toBe(0);
    if (fault === 'identity')
      await db.seed(worker.key, {
        ...worker.value,
        executionArn: worker.value!.executionArn + '-other',
      });
    if (fault === 'failure') aws.status = async () => 'FAILED';
    if (fault === 'denied')
      aws.status = async () => {
        throw Object.assign(new Error('synthetic'), { name: 'AccessDeniedException' });
      };
    if (fault === 'blocked-worker') await complete(db, hook.attemptId, 'BLOCKED');
    if (fault === 'decision')
      await db.seed(decisionKey(s, hook.attemptId), {
        attemptId: 'wrong',
        instanceId: id,
        decision: 'CONTINUE',
      });
    expect((await watch(s, db, aws, 1001)).HookIncidents).toBe(1);
    expect((await db.get(key('PENDING'))).value).toMatchObject({ grantsState: 'BLOCKED' });
  },
);

it('keeps due heartbeats independent of a transient execution read and fences a missed heartbeat', async () => {
  const { db, dispatch, aws, ingress, actions } = fixture();
  ingress.states.set(id, 'Terminating:Wait');
  await db.seed(hookKey(h), h);
  await accept(
    dispatch,
    op('attempt'),
    'drainCollector',
    { kind: 'drain', instanceId: id, role: 'ingress', parked: [], hookAttempt: 'attempt' },
    900,
  );
  aws.status = throttle;
  expect((await watch(s, db, aws, 930)).HookIncidents).toBe(0);
  expect(actions).toEqual([{ kind: 'heartbeat', attemptId: 'attempt', deploymentId: s.id }]);
  expect((await watch(s, db, aws, 961)).HookIncidents).toBe(1);
  expect((await db.get(key('BLOCK'))).value).toMatchObject({ reasonCode: 'HOOK_UNSAFE' });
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

for (const transition of ['launch', 'terminate'] as const) {
  it.each([
    'in-flight',
    'lost',
    'conflict',
    'stale-target',
    'raced',
    'missing',
    'different-arn',
    'raced-write',
  ] as const)(
    'keeps the original ' + transition + ' wait while reconciling a named dispatch (%s)',
    async (fault) => {
      const { db, dispatch, aws, ingress, actions } = fixture();
      const record = initialHook({ ...selector, transition }, 'attempt', 870);
      await db.seed(hookKey(record), record);
      ingress.states.set(id, transition === 'launch' ? 'Pending:Wait' : 'Terminating:Wait');
      const ref = reference(op('attempt'));
      const request = { instanceId: id, role: 'ingress' as const, hookAttempt: 'attempt' };
      let reads = 0;
      const send = async (target: Target) => {
        const arn = await dispatch.start(target);
        const row = await db.get<WorkRow>(workKey(ref));
        if (fault === 'stale-target')
          await db.seed(row.key, { ...row.value, executionName: 'wrong' });
        aws.lookup = async (dispatched) => {
          expect(dispatched.executionName).toBe(target.executionName);
          const acknowledged = { ...row.value, executionArn: arn, phase: 'DISPATCHED' };
          if (fault === 'raced' || fault === 'different-arn') await db.seed(row.key, acknowledged);
          if (fault === 'different-arn') return arn + '-other';
          if (fault === 'raced-write') {
            const write = db.write.bind(db);
            db.write = async (changes) => {
              if (changes.some((c) => c.before.key.sk === 'BLOCK')) {
                db.write = write;
                await db.seed(row.key, acknowledged);
              }
              await write(changes);
            };
          }
          if (fault === 'conflict') return arn.replace('otel-example-', 'otel-other-');
          return fault === 'lost' ? arn : undefined;
        };
        aws.status = async (observed) => {
          expect(observed).toBe(arn);
          reads++;
          return 'RUNNING';
        };
        const early = fault === 'in-flight' || fault === 'stale-target';
        const report = await watch(s, db, aws, early ? 901 : 916);
        const blocked = ['conflict', 'missing', 'stale-target', 'different-arn'].includes(fault);
        expect(report.HookIncidents).toBe(blocked ? 1 : 0);
        expect((await db.get(key('BLOCK'))).value !== undefined).toBe(blocked);
        expect(actions).toEqual([{ kind: 'heartbeat', deploymentId: s.id, attemptId: 'attempt' }]);
        expect(reads).toBe(fault === 'lost' || fault === 'raced' ? 1 : 0);
        expect((await db.get<Hook>(hookKey(record))).value?.verified).toBeUndefined();
        if (fault === 'stale-target') await db.seed(row.key, row.value!);
        return arn;
      };
      await accept(
        { ...dispatch, start: send },
        ref,
        transition === 'launch' ? 'refreshCollectors' : 'drainCollector',
        transition === 'launch'
          ? { ...request, kind: 'launch' }
          : { ...request, kind: 'drain', parked: [] },
        900,
      );
    },
  );
}
