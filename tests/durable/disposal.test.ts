import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import {
  AutoScalingClient,
  CompleteLifecycleActionCommand,
  DescribeAutoScalingInstancesCommand,
  DescribeLifecycleHooksCommand,
  DescribeInstanceRefreshesCommand,
  RecordLifecycleActionHeartbeatCommand,
  TerminateInstanceInAutoScalingGroupCommand,
} from '@aws-sdk/client-auto-scaling';
import { KMSClient, EncryptCommand } from '@aws-sdk/client-kms';
import { SSMClient } from '@aws-sdk/client-ssm';
import { afterEach, beforeAll, afterAll, expect, it, vi } from 'vitest';
import * as aws from '../../automation/aws.js';
import * as admission from '../../automation/admission.js';
import * as compute from '../../automation/compute.js';
import * as scaling from '../../automation/fleet-state.js';
import * as listeners from '../../automation/drain.js';
import * as storage from '../../automation/recovery-storage.js';
import {
  canonical,
  workKey,
  type WorkRow,
  hash,
  operation,
  operationKey,
} from '../../automation/contracts.js';
import { disposalApprovalKey, disposalInput } from '../../automation/disposal-approval.js';
import { accept, reference } from '../../automation/dispatch.js';
import { drain } from '../../automation/drainCollector.js';
import { handler as hook } from '../../automation/hook.js';
import { decisionKey, hookKey, hookNames, initialHook } from '../../automation/hooks.js';
import { watchServices } from '../../automation/monitor-fleet.js';
import { watch } from '../../automation/retention-watchdog.js';
import { fence, incidentKey } from '../../automation/monitor-guard.js';
import { reconcileWork } from '../../automation/monitor-work.js';
import { required, type Store } from '../../automation/store.js';
import { groupIds } from '../../automation/withdrawal.js';
import { promiseCommands } from '../fixtures/commands.js';
import { complete, disk, id, key, msk, s, services } from '../monitoring/fixtures.js';
import { harness } from './harness.js';

beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});
const priorAttemptId = 'failed-drain',
  operationId = 'dispose-retained',
  startId = 'stopped-writer';
const first = '00000000-0000-4000-8000-000000000001',
  second = '00000000-0000-4000-8000-000000000002';
const digest = '1'.repeat(64);
const template = { LaunchTemplateId: 'lt-12345678', Version: '1' };
const members = ['a', 'b', 'c'].map((zone, i) => ({
  InstanceId: 'i-0000000000000000' + i,
  LifecycleState: 'InService',
  HealthStatus: 'Healthy',
  AvailabilityZone: zone,
  LaunchTemplate: template,
  ProtectedFromScaleIn: false,
}));

async function setup(fault = '', mode: 'ebs' | 'msk' = 'ebs') {
  const scope = mode === 'ebs' ? s : msk,
    role = mode === 'ebs' ? 'ingress' : 'egress';
  const { db, dispatch, work } = services();
  const request = {
    schemaVersion: 1 as const,
    kind: 'dispose' as const,
    deploymentId: s.id,
    instanceId: id,
    role: role as 'ingress' | 'egress',
    operationId,
    priorAttemptId,
    approvalId: 'approved',
  };
  const t = await harness('drainCollector', disposalInput(request), drain, scope, db, operationId);
  const now = t.now();
  const selector = {
    deploymentId: s.id,
    role: request.role,
    transition: 'terminate' as const,
    instanceId: id,
  };
  const names = hookNames(s.id, role, 'terminate'),
    groupArn =
      'arn:aws:autoscaling:ap-southeast-2:111122223333:autoScalingGroup:11111111-1111-4111-8111-111111111111:autoScalingGroupName/' +
      names.AutoScalingGroupName;
  const prior = {
    ...initialHook(selector, priorAttemptId, now - 1500),
    phase: 'ABANDONED',
    decision: 'ABANDON',
    completedAt: now - 1300,
  };
  await db.seed(hookKey(selector), prior);
  await db.seed(
    { pk: 'HOOKTOKEN#' + s.id, sk: 'ATTEMPT#' + priorAttemptId },
    { ...selector, attemptId: priorAttemptId, retiredAt: now - 1300, fingerprint: hash(first) },
  );
  await accept(
    dispatch,
    { deploymentId: s.id, operationId: priorAttemptId },
    'drainCollector',
    { kind: 'drain', hookAttempt: priorAttemptId, instanceId: id, role, parked: [] },
    now - 1500,
  );
  await complete(db, priorAttemptId, 'BLOCKED');
  if (fault === 'work-first' || fault === 'global-only') {
    const ref = reference({ deploymentId: s.id, operationId: priorAttemptId });
    const task = await required<WorkRow>(db, workKey(ref));
    await reconcileWork(
      s,
      { ...work, now: () => now - 1250, status: async () => 'SUCCEEDED' },
      { arn: task.value.executionArn!, name: task.value.executionName },
    );
    expect((await db.get(key('BLOCK'))).value).toEqual({
      operationId: priorAttemptId,
      reasonCode: 'WORK_BLOCKED',
      at: now - 1250,
    });
  }
  if (fault !== 'incident' && fault !== 'global-only')
    await fence(db, s.id, { instanceId: id, reasonCode: 'RETAINED_INSTANCE', at: now - 1200 });
  await t.seed('LOCK#HOST#' + id, {
    owner: priorAttemptId,
    workId: 'root',
    attempt: 1,
    claimId: 'original-lock',
    generation: 2,
    expiresAt: now - 1000,
    outstanding: fault === 'command' ? ['unresolved'] : [],
  });
  const writer = {
    startId,
    instanceId: id,
    state: 'STOPPED',
    unit: 'collector',
    revision: 'r0001',
    routes: ['main'],
    bootId: 'boot',
    invocationId: 'process',
    processStart: '99',
    ...(mode === 'ebs' ? { volumeId: disk, filesystemUuid: 'wal-uuid', queueGeneration: 1 } : {}),
  };
  await t.seed('START#' + id + '#' + startId, writer);
  if (fault === 'slot') await t.seed('SLOT#' + id + '#collector', writer);
  const exit = { startId, operationId: priorAttemptId, gateDigest: digest, at: now - 1350, digest };
  await t.seed('STOP#' + id + '#' + startId, {
    ...writer,
    ...exit,
    phase: 'STOP_ALLOWED',
    at: now - 1360,
  });
  await t.seed('EXIT#' + id + '#' + startId, exit);
  const audit = {
    sourceVolumeId: disk,
    snapshotId: 'snap-1234567890abcdef0',
    result: 'PARKED',
    baselineDigest: digest,
    completedAt: now - 900,
    unknown: 0,
    permanent: 0,
    parked: ['a'],
  };
  const receipt = {
    operationId: priorAttemptId,
    instanceId: id,
    startId,
    role,
    gateDigest: digest,
    disposition: 'WITHDRAWN',
    handoffDigest: digest,
    revision: writer.revision,
    at: now - 1320,
  };
  if (mode === 'ebs') {
    await t.seed('WAL#' + disk, {
      volumeId: disk,
      owner: fault === 'volume' ? 'wrong' : id,
      startId,
      revision: writer.revision,
      az: 'a',
      uuid: writer.filesystemUuid,
      queueGeneration: 1,
      disposition: 'PARKED',
      parked: ['a'],
      snapshotId: audit.snapshotId,
      lockExpiresAt: now + 90000,
      protectedBy: 'recovery',
      lastRecovery: 'recovery',
      recoveryStatus: 'PARKED',
      writerFence: 'ORDERLY',
      journalDigest: digest,
      preservationId: 'recovery',
      gateDigest: digest,
    });
    const recovery = { deploymentId: s.id, operationId: 'recovery' };
    await db.seed(operation(recovery, 'DISPOSITION'), audit);
    await db.seed(operationKey(recovery), {
      ...recovery,
      phase: 'SUCCEEDED',
      request: { kind: 'recover', volumeId: disk },
      outcome: { status: 'SUCCEEDED', phase: 'PARKED' },
    });
    vi.spyOn(storage, 'protectedRecord').mockImplementation(async (w, source) => {
      t.effects.push('snapshot');
      if (fault === 'unsafe-after' && t.effects.includes('terminate'))
        throw new Error('Protection expired');
      return required(w.db, key('WAL#' + source.volumeId));
    });
  } else {
    await t.seed('DRAIN#' + id + '#' + priorAttemptId, receipt);
    await t.seed('ROUTES', { phase: 'OPEN', allowed: ['main'], routeGeneration: 1 });
    const peer = { ...writer, instanceId: members[0]!.InstanceId, state: 'RUNNING' };
    await t.seed('SLOT#' + peer.instanceId + '#collector', peer);
    await t.seed('START#' + peer.instanceId + '#' + startId, peer);
    for (const { group } of groupIds(s.id, ['main']))
      await t.seed('GROUP#' + group + '#0', {
        deploymentId: s.id,
        group,
        clusterArn: 'cluster',
        topicId: 'topic-id',
        topic: 'topic',
        partition: 0,
        established: true,
        expectedNextOffset: '5',
        ownerVerifiedAt: now,
        ownerInstanceId: peer.instanceId,
        ownerStartId: startId,
        memberId: 'active',
        ownerEpoch: 2,
      });
  }
  const review = {
    ...request,
    account: s.account,
    region: s.region,
    mode,
    groupArn,
    desiredCapacity: 3,
    startId,
    ...(mode === 'ebs' ? { volumeId: disk } : {}),
    evidenceDigest: hash(canonical(mode === 'ebs' ? audit : receipt)),
    issuedAt: now - 500,
    expiresAt: now + 2400,
    document: { key: 'approvals/disposal/approved.json', versionId: 'version-one', sha256: digest },
  };
  await db.seed(disposalApprovalKey(s.id, review.approvalId), review);
  let state = 'Terminating:Retained';
  const host = () => ({
    ...members[0]!,
    InstanceId: id,
    AutoScalingGroupName: names.AutoScalingGroupName,
    LifecycleState: state,
  });
  vi.spyOn(aws, 'clock').mockImplementation(t.now);
  vi.spyOn(aws, 'scope').mockReturnValue(scope);
  vi.spyOn(aws, 'serviceStatus').mockResolvedValue(fault === 'worker' ? 'RUNNING' : 'SUCCEEDED');
  const provider: { ledger(s: aws.Scope): Store } = aws;
  vi.spyOn(provider, 'ledger').mockReturnValue(db);
  vi.stubEnv('HOOK_KEY_ARN', 'fixture-key');
  vi.stubEnv('INGRESS_ASG', 'otel-example-ingress');
  vi.stubEnv('EGRESS_ASG', 'otel-example-egress');
  vi.spyOn(admission, 'group').mockImplementation(
    async () =>
      ({
        AutoScalingGroupName: names.AutoScalingGroupName,
        AutoScalingGroupARN: fault === 'group' ? 'foreign' : groupArn,
        MinSize: 3,
        DesiredCapacity: fault === 'capacity' || (!state && fault === 'changed') ? 4 : 3,
        MaxSize: 6,
        AvailabilityZones: ['a', 'b', 'c'],
        LaunchTemplate: template,
        Instances: [...members, ...(state ? [host()] : [])],
        InstanceLifecyclePolicy: { RetentionTriggers: { TerminateHookAbandon: 'retain' } },
      }) as unknown as Awaited<ReturnType<typeof admission.group>>,
  );
  vi.spyOn(listeners, 'targets').mockImplementation(async (_s, member, ready) =>
    member === id ? !ready && fault !== 'serving' : ready && fault !== 'peer',
  );
  vi.spyOn(compute, 'inspectInstance').mockResolvedValue({
    id,
    fleet: role,
    az: 'a',
    state: 'running',
    root: 'root',
    subnet: 'subnet',
    templateId: 'lt-12345678',
    templateVersion: 1,
    amiId: 'ami-fixture',
    launchedAt: now - 5000,
  });
  vi.spyOn(compute, 'confirmedMachine').mockImplementation(
    async (_s, hostId, actor, target) =>
      hostId === id &&
      actor === role &&
      target === 'terminated' &&
      !state &&
      fault !== 'missing-compute',
  );
  vi.spyOn(scaling, 'activities').mockImplementation(async () =>
    t.effects.includes('terminate')
      ? [
          {
            id: 'activity-one',
            at: now,
            kind: 'terminate',
            instance: id,
            state: state ? 'MidLifecycleAction' : 'Successful',
          },
        ]
      : [],
  );
  promiseCommands(SSMClient.prototype).mockResolvedValue({
    Commands: fault === 'pending-command' ? [{ Status: 'Pending' }] : [],
  });
  promiseCommands(KMSClient.prototype).mockImplementation(async (cmd) =>
    cmd instanceof EncryptCommand
      ? { CiphertextBlob: Buffer.from('secret'), KeyId: 'fixture-key' }
      : { Plaintext: Buffer.from(second), KeyId: 'fixture-key' },
  );
  const context = { invokedFunctionArn: 'fixture' };
  const deliver = (token: string) =>
    hook(
      {
        source: 'aws.autoscaling',
        account: s.account,
        region: s.region,
        time: new Date(now * 1000).toISOString(),
        'detail-type': 'EC2 Instance-terminate Lifecycle Action',
        detail: {
          AutoScalingGroupName: names.AutoScalingGroupName,
          LifecycleHookName: names.LifecycleHookName,
          EC2InstanceId: id,
          LifecycleTransition: names.LifecycleTransition,
          LifecycleActionToken: token,
        },
      },
      context,
    );
  vi.spyOn(aws, 'invokeControl').mockImplementation(async (_s, name, request) => {
    if (name === 'hook') return hook(request, context);
    if (name === 'observeKafka' && 'group' in request) {
      t.effects.push('broker');
      return {
        deploymentId: s.id,
        group: request.group,
        clusterArn: 'cluster',
        topicId: 'topic-id',
        topic: 'topic',
        observedAt: now,
        state: 'Stable',
        members: ['active'],
        partitions: [
          {
            partition: 0,
            memberId: 'active',
            logStartOffset: '0',
            logEndOffset: '7',
            committedNextOffset: fault === 'offset' ? '4' : '5',
          },
        ],
      };
    }
    throw new Error('Unexpected control request');
  });
  const mutations: unknown[] = [];
  promiseCommands(AutoScalingClient.prototype).mockImplementation(async (cmd) => {
    if (cmd instanceof DescribeAutoScalingInstancesCommand)
      return { AutoScalingInstances: state ? [host()] : [] };
    if (cmd instanceof DescribeLifecycleHooksCommand)
      return { LifecycleHooks: [{ ...names, DefaultResult: 'ABANDON', HeartbeatTimeout: 300 }] };
    if (cmd instanceof DescribeInstanceRefreshesCommand) return { InstanceRefreshes: [] };
    if (cmd instanceof RecordLifecycleActionHeartbeatCommand) {
      if (cmd.input.LifecycleActionToken !== second) throw new Error('Replayed token');
      t.effects.push('beat');
      return {};
    }
    if (cmd instanceof TerminateInstanceInAutoScalingGroupCommand) {
      mutations.push(cmd.input);
      t.effects.push('terminate');
      if (fault === 'early') throw new Error('Lost request');
      state = 'Terminating:Wait';
      try {
        await deliver(first);
      } catch {
        t.effects.push('rejected-replay');
      }
      if (fault !== 'replay') {
        await deliver(second);
        await deliver(second);
      }
      if (fault === 'lost') throw new Error('Lost service response');
      return { Activity: { ActivityId: 'activity-one' } };
    }
    if (cmd instanceof CompleteLifecycleActionCommand) {
      if (cmd.input.LifecycleActionToken !== second) throw new Error('Wrong token');
      t.effects.push(cmd.input.LifecycleActionResult!);
      if (cmd.input.LifecycleActionResult === 'CONTINUE') state = '';
      if (fault === 'lost-completion') throw new Error('Lost completion');
      return {};
    }
    throw new Error('Unexpected ASG request');
  });
  return { ...t, selector, mutations, prior, deliver };
}
it.each(['normal', 'lost', 'lost-completion', 'broker'])(
  'uses a fresh token and verifies disposal after %s',
  async (fault) => {
    const t = await setup(fault, fault === 'broker' ? 'msk' : 'ebs');
    expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'DISPOSED' });
    expect(compute.inspectInstance).toHaveBeenCalledWith(
      expect.anything(),
      id,
      expect.anything(),
      'detached',
    );
    expect(t.mutations).toEqual([{ InstanceId: id, ShouldDecrementDesiredCapacity: false }]);
    expect(t.effects.filter((x) => x === 'CONTINUE')).toHaveLength(1);
    expect(t.effects).toContain('rejected-replay');
    expect(
      t.effects.filter((x) => x === (fault === 'broker' ? 'broker' : 'snapshot')).length,
    ).toBeGreaterThanOrEqual(fault === 'broker' ? 6 : 2);
    expect((await t.db.get(key('ARCHIVED_HOOK#' + priorAttemptId))).value).toEqual(t.prior);
    expect((await t.db.get(key('OP#' + priorAttemptId))).value).toMatchObject({ phase: 'BLOCKED' });
    expect((await t.db.get(key('BLOCK'))).value).toMatchObject({ reasonCode: 'RETAINED_INSTANCE' });
    expect((await t.db.get(key('DISPOSAL#' + id))).value).toMatchObject({
      phase: 'DISPOSED',
      activityId: 'activity-one',
      desiredCapacity: 3,
    });
    expect((await t.db.get(hookKey(t.selector))).value).toMatchObject({
      attemptId: operationId,
      disposalOf: priorAttemptId,
      phase: 'ACKNOWLEDGED',
    });
    expect(JSON.stringify([...t.db.rows.values()])).not.toContain(second);
  },
);
it.each([
  'incident',
  'global-only',
  'worker',
  'command',
  'pending-command',
  'slot',
  'group',
  'capacity',
  'peer',
  'serving',
  'volume',
  'offset',
])('rejects %s before the ASG mutation', async (fault) => {
  const t = await setup(fault, fault === 'offset' ? 'msk' : 'ebs');
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
  expect(t.mutations).toEqual([]);
  expect(t.effects).not.toContain('CONTINUE');
});
it.each(['early', 'replay', 'unsafe-after', 'changed', 'missing-compute'])(
  'never repeats an uncertain disposal after %s',
  async (fault) => {
    const t = await setup(fault);
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.mutations).toHaveLength(1);
    if (!['changed', 'missing-compute'].includes(fault))
      expect(t.effects).not.toContain('CONTINUE');
    expect((await t.db.get(key('BLOCK'))).value).toBeDefined();
  },
);

async function retainedAfterLostReply(t: Awaited<ReturnType<typeof setup>>) {
  // The drain wrote its receipt and CONTINUE, but the completion invocation
  // never reached the sealed handler. The service retained the old instance.
  const now = t.now();
  const h = {
    ...initialHook(t.selector, priorAttemptId, now - 2400),
    lastHeartbeat: now - 1320,
    firstHeartbeat: now - 2400,
  };
  await t.db.seed(hookKey(h), h);
  await t.db.seed(
    { pk: 'HOOKTOKEN#' + s.id, sk: 'ATTEMPT#' + priorAttemptId },
    { ...t.selector, attemptId: priorAttemptId, encrypted: 'old-seal', fingerprint: hash(first) },
  );
  const result = {
    gateDigest: digest,
    journalDigest: digest,
    volumeId: disk,
    disposition: 'PARKED',
  };
  const receipt = {
    ...result,
    instanceId: id,
    role: 'ingress',
    revision: 'r0001',
    operationId: priorAttemptId,
    startId,
    at: now - 1320,
  };
  await t.seed('DRAIN#' + id + '#' + priorAttemptId, receipt);
  const verdict = decisionKey(s, priorAttemptId);
  await t.db.seed(verdict, {
    instanceId: id,
    attemptId: priorAttemptId,
    decision: 'CONTINUE',
    gate: 'DRAINED',
    digest: hash(canonical(result)),
    at: receipt.at,
  });
  const decision = await required(t.db, verdict);
  const api = watchServices(s);
  api.inventory = async (role) => ({
    role,
    retention: true,
    refreshing: false,
    suspended: false,
    states: new Map([[id, 'Terminating:Retained']]),
    machines: new Map([[id, 'running']]),
    members: new Set(),
  });
  api.action = async () => {
    throw new Error('Unexpected completion or heartbeat');
  };
  expect(await watch(s, t.db, api, h.deadline - 1)).toMatchObject({ RetainedHosts: 1 });
  expect((await required(t.db, hookKey(h))).value).toEqual(h);
  expect(await watch(s, t.db, api, h.deadline)).toMatchObject({ RetainedHosts: 1 });
  const missed = { ...h, phase: 'MISSED' };
  expect((await required(t.db, hookKey(h))).value).toEqual(missed);
  return { decision, missed, receipt };
}

it.each([
  'verified',
  'work-first',
  'expired-wait',
  'wrong-receipt',
  'changed',
  'wrong-disk',
  'prior-success',
])('independently checks the new disposal receipt (%s)', async (fault) => {
  const t = await setup(
    fault === 'expired-wait' ? 'global-only' : fault === 'work-first' ? fault : '',
  );
  const originalBlock = await required(t.db, key('BLOCK'));
  const previous = fault === 'expired-wait' ? await retainedAfterLostReply(t) : undefined;
  expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED' });
  if (previous) {
    expect(await required(t.db, previous.decision.key)).toEqual(previous.decision);
    expect((await required(t.db, key('DRAIN#' + id + '#' + priorAttemptId))).value).toEqual(
      previous.receipt,
    );
    expect((await required(t.db, key('ARCHIVED_HOOK#' + priorAttemptId))).value).toEqual(
      previous.missed,
    );
    expect((await required(t.db, key('OP#' + priorAttemptId))).value).toMatchObject({
      phase: 'BLOCKED',
    });
    expect((await required(t.db, decisionKey(s, operationId))).value).toMatchObject({
      gate: 'DISPOSAL',
      decision: 'CONTINUE',
    });
    expect(t.effects.filter((x) => x === 'CONTINUE')).toHaveLength(1);
    expect(t.effects).toContain('rejected-replay');
  }
  const row = await required<WorkRow>(t.db, workKey(t.ref));
  const w = row.value;
  await t.db.seed(row.key, {
    ...w,
    executionArn:
      w.functionArn.replace(/:live$/, ':7') + '/durable-execution/' + w.executionName + '/receipt',
  });
  if (fault === 'prior-success') await t.seed('OP#' + priorAttemptId, { phase: 'SUCCEEDED' });
  if (fault === 'wrong-receipt')
    await t.db.seed(incidentKey(s.id, { instanceId: id, reasonCode: 'RETAINED_INSTANCE' }), {
      instanceId: members[0]!.InstanceId,
      reasonCode: 'RETAINED_INSTANCE',
      at: t.now() - 1200,
    });
  const api = watchServices(s);
  api.inventory = async (role) => ({
    role,
    retention: true,
    refreshing: false,
    suspended: false,
    desired: fault === 'changed' ? 4 : 3,
    members: new Set(members.map((m) => m.InstanceId)),
    states: new Map(members.map((m) => [m.InstanceId, 'InService'])),
    machines: new Map([[id, 'terminated']]),
  });
  api.status = async () => 'SUCCEEDED';
  api.detached = async (volume, owner, az) =>
    fault !== 'wrong-disk' && volume === disk && owner === id && az === 'a';
  const report = await watch(s, t.db, api, t.now() + 20);
  const verified = fault === 'verified' || fault === 'work-first' || fault === 'expired-wait';
  expect(report.HookIncidents).toBe(verified ? 0 : 1);
  const h = await required<{ verified?: boolean }>(t.db, hookKey(t.selector));
  expect(!!h.value.verified).toBe(verified);
  expect(await required(t.db, key('BLOCK'))).toEqual(originalBlock);
});
