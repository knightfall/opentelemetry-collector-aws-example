import { afterEach, expect, it, vi } from 'vitest';
import {
  AutoScalingClient,
  DescribeAutoScalingInstancesCommand,
  DescribeLifecycleHooksCommand,
  RecordLifecycleActionHeartbeatCommand,
} from '@aws-sdk/client-auto-scaling';
import { KMSClient } from '@aws-sdk/client-kms';
import * as admission from '../../automation/admission.js';
import * as aws from '../../automation/aws.js';
import { handler as hook } from '../../automation/hook.js';
import { hookKey, hookNames, type Hook } from '../../automation/hooks.js';
import type { Store } from '../../automation/store.js';
import { promiseCommands } from '../fixtures/commands.js';
import { id as instanceId, key, s, services } from '../monitoring/fixtures.js';

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});

const now = 1767225600;
function setup() {
  const { db, dispatch, calls } = services();
  const selector = {
    deploymentId: s.id,
    instanceId,
    role: 'ingress' as const,
    transition: 'terminate' as const,
  };
  const names = hookNames(s.id, selector.role, selector.transition);
  const live = {
    InstanceId: instanceId,
    LifecycleState: names.state,
    AutoScalingGroupName: names.AutoScalingGroupName,
  };
  vi.spyOn(aws, 'scope').mockReturnValue(s);
  vi.spyOn(aws, 'clock').mockReturnValue(now);
  vi.spyOn(aws, 'dispatcher').mockReturnValue(dispatch);
  const provider: { ledger(s: aws.Scope): Store } = aws;
  vi.spyOn(provider, 'ledger').mockReturnValue(db);
  vi.stubEnv('HOOK_KEY_ARN', 'synthetic-hook-key');
  promiseCommands(KMSClient.prototype).mockResolvedValue({
    CiphertextBlob: Buffer.from('synthetic-only'),
    KeyId: 'synthetic-hook-key',
  });
  vi.spyOn(admission, 'group').mockResolvedValue({
    AutoScalingGroupName: names.AutoScalingGroupName,
    AvailabilityZones: ['zone-a', 'zone-b', 'zone-c'],
    MinSize: 3,
    MaxSize: 6,
    DesiredCapacity: 3,
    CreatedTime: new Date((now - 1200) * 1000),
    DefaultCooldown: 300,
    HealthCheckType: 'EC2',
    InstanceLifecyclePolicy: { RetentionTriggers: { TerminateHookAbandon: 'retain' } },
    Instances: [
      {
        ...live,
        AvailabilityZone: 'zone-a',
        HealthStatus: 'Healthy',
        ProtectedFromScaleIn: false,
        LifecycleState: 'Terminating:Wait',
      },
    ],
  });
  let beats = 0;
  promiseCommands(AutoScalingClient.prototype).mockImplementation(async (cmd) => {
    if (cmd instanceof DescribeAutoScalingInstancesCommand) return { AutoScalingInstances: [live] };
    if (cmd instanceof DescribeLifecycleHooksCommand)
      return { LifecycleHooks: [{ ...names, DefaultResult: 'ABANDON', HeartbeatTimeout: 300 }] };
    if (cmd instanceof RecordLifecycleActionHeartbeatCommand) {
      beats++;
      return {};
    }
    throw new Error('Unexpected service request');
  });
  const ctx = { invokedFunctionArn: 'fixture' };
  const deliver = (origin: number) =>
    hook(
      {
        source: 'aws.autoscaling',
        account: s.account,
        region: s.region,
        time: new Date(origin * 1000).toISOString(),
        'detail-type': 'EC2 Instance-terminate Lifecycle Action',
        detail: {
          AutoScalingGroupName: names.AutoScalingGroupName,
          LifecycleHookName: names.LifecycleHookName,
          EC2InstanceId: instanceId,
          LifecycleTransition: names.LifecycleTransition,
          LifecycleActionToken: '00000000-0000-4000-8000-000000000042',
        },
      },
      ctx,
    );
  return {
    db,
    deliver,
    calls,
    beats: () => beats,
    discover: () => hook({ ...selector, kind: 'discover' }, ctx),
    status: async () => (await db.get<Hook>(hookKey(selector))).value,
  };
}
it.each([60, 61, 90, 300])(
  'never restarts the clock after a %i second initial delay',
  async (lag) => {
    const t = setup(),
      origin = now - lag;
    const first = await t.deliver(origin);
    expect(first.accepted).toBe(lag <= 60);
    expect(await t.status()).toMatchObject({
      startedAt: origin,
      maxGap: lag,
      deadline: origin + 1500,
      phase: lag > 60 ? 'MISSED' : 'WAITING',
    });
    expect(await t.discover()).toMatchObject({ accepted: lag <= 60, attemptId: first.attemptId });
    expect(await t.status()).toMatchObject({
      startedAt: origin,
      maxGap: lag,
      deadline: origin + 1500,
    });
    expect(t.calls).toHaveLength(lag <= 60 ? 1 : 0);
    if (lag > 60) {
      expect((await t.db.get(key('BLOCK'))).value).toMatchObject({
        instanceId,
        operationId: first.attemptId,
        reasonCode: 'HEARTBEAT_LOST',
      });
      expect(await t.db.list(key('').pk, 'INCIDENT#')).toHaveLength(1);
    } else expect(t.beats()).toBe(2);
  },
);
it('blocks discovery without a known earlier non-waiting observation', async () => {
  const t = setup();
  await expect(t.discover()).rejects.toThrow('HOOK_START_UNKNOWN');
  expect(t.beats()).toBe(0);
  expect(t.calls).toHaveLength(0);
});
it.each([45, 90])(
  'reconciles a delayed event with the original discovery heartbeat after %i seconds',
  async (lag) => {
    const t = setup();
    await t.db.seed(key('WATCH#ingress'), {
      ids: [instanceId],
      states: { [instanceId]: 'InService' },
      observedAt: now - 10,
    });
    const found = await t.discover();
    expect(found.accepted).toBe(true);
    vi.mocked(aws.clock).mockReturnValue(now + 20);
    const late = await t.deliver(now - lag);
    expect(late).toMatchObject({ attemptId: found.attemptId, accepted: lag <= 60 });
    expect(await t.status()).toMatchObject({
      startedAt: now - lag,
      firstHeartbeat: now,
      maxGap: lag,
      deadline: now - lag + 1500,
      phase: lag > 60 ? 'MISSED' : 'WAITING',
    });
    expect(t.calls).toHaveLength(1);
  },
);
