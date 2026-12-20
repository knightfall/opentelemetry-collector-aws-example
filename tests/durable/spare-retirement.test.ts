import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import {
  AutoScalingClient,
  CompleteLifecycleActionCommand,
  DescribeAutoScalingInstancesCommand,
  DescribeLifecycleHooksCommand,
  RecordLifecycleActionHeartbeatCommand,
  ResumeProcessesCommand,
} from '@aws-sdk/client-auto-scaling';
import { afterAll, beforeAll, it, expect, vi } from 'vitest';
import * as admission from '../../automation/admission.js';
import * as aws from '../../automation/aws.js';
import * as listener from '../../automation/drain.js';
import * as commands from '../../automation/ssm.js';
import * as health from '../../automation/release-health.js';
import * as scaling from '../../automation/fleet-state.js';
import * as standby from '../../automation/standby.js';
import { Blocked, hash } from '../../automation/contracts.js';
import { reference } from '../../automation/dispatch.js';
import { drain } from '../../automation/drainCollector.js';
import { handler as hook } from '../../automation/hook.js';
import { hookKey, hookNames, type Hook } from '../../automation/hooks.js';
import { execute } from '../../automation/runtime.js';
import { retireSpares } from '../../automation/updateCollectors.js';
import { planRevision } from '../../lib/releases/promote.js';
import type { HostInspection, StartPermit } from '../../scripts/ubuntu/contract.js';
import { promiseCommands } from '../fixtures/commands.js';
import { example, harness } from './harness.js';

beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());

it('retires untouched SSM spares through the termination hook after reverting an A canary', async () => {
  const zones = ['az1', 'az2', 'az3'],
    template = { id: 'lt-0123456789abcdef0', version: 1 };
  const hosts = (n: number) =>
    zones.map((zone, i) => ({
      id: 'i-' + String(n + i).padStart(17, '0'),
      zone,
      template: template.id,
      version: 1,
      state: 'InService',
      healthy: true,
    }));
  const base: scaling.FleetState = {
    role: 'ingress',
    name: 'otel-example-ingress',
    min: 3,
    max: 6,
    desired: 3,
    zones,
    template,
    members: hosts(1),
    suspended: [],
  };
  const spares = hosts(4),
    activities = ['s1', 's2', 's3'];
  let live = {
    ...base,
    desired: 6,
    members: [...base.members, ...spares],
    suspended: ['AZRebalance'],
  };
  const undo = planRevision('ebs', planRevision('ebs', null, ['main', 'a']).final, ['main']);
  const t = await harness(
    'deployConfiguration',
    {
      kind: 'deploy',
      request: {
        schemaVersion: 1,
        strategy: 'ssm',
        deploymentId: example.id,
        operationId: 'rollout',
        revision: 'r0042',
        expectedRevision: 'r0041',
      },
    },
    async (w) => {
      await w.lock('ROLLOUT', 'reserve');
      await retireSpares(
        w,
        {
          base,
          spares,
          activities,
          previous: 'r0042',
          revision: 'r0041',
          changed: [base.members[0]!.id],
          capacity: 6,
          reservedAt: 1700000000,
          suspendedByUs: true,
        },
        await scaling.stableFleet(w, 'ingress'),
      );
      return w.success('RESTORED');
    },
  );
  await t.seed('INVENTORY', { ...example, policy: { drainTimeoutSeconds: 900 } });
  await t.seed('PENDING', {
    operationId: t.ref.operationId,
    role: 'ingress',
    generation: 1,
    grantsState: 'OPEN',
    grantGeneration: 3,
    overrideEnabled: true,
    rollback: true,
    revision: 'r0041',
    disabled: undo.disabled,
    approved: undo.final.allowed,
  });
  const bootId = '12345678-0123-4567-89ab-cdef01234567';
  const names = hookNames(example.id, 'ingress', 'terminate');
  const context = { invokedFunctionArn: 'fixture' };
  let retiring = '',
    stopped = false,
    unmounted = false;
  const identity = () => ({
    InstanceId: retiring,
    LifecycleState: names.state,
    AutoScalingGroupName: names.AutoScalingGroupName,
  });
  vi.spyOn(aws, 'scope').mockReturnValue(example);
  vi.spyOn(aws, 'ledger').mockReturnValue(t.db);
  vi.spyOn(aws, 'clock').mockImplementation(t.now);
  vi.spyOn(aws, 'dispatcher').mockReturnValue({
    ...example,
    db: t.db,
    start: async () => 'drain-attempt',
  });
  vi.spyOn(admission, 'group').mockImplementation(
    async () =>
      ({
        AutoScalingGroupName: names.AutoScalingGroupName,
        InstanceLifecyclePolicy: { RetentionTriggers: { TerminateHookAbandon: 'retain' } },
        Instances: [identity()],
      }) as unknown as Awaited<ReturnType<typeof admission.group>>,
  );
  vi.spyOn(listener, 'targets').mockResolvedValue(true);
  vi.spyOn(health, 'releaseHealth').mockResolvedValue();
  vi.spyOn(scaling, 'stableFleet').mockImplementation((w) =>
    w.read('asg-members', async () => live),
  );
  vi.spyOn(scaling, 'liveFleet').mockImplementation(async () => live);
  vi.spyOn(scaling, 'activities').mockImplementation(async () =>
    spares.map((m, i) => ({
      instance: m.id,
      id: activities[i]!,
      at: 1700000000,
      state: 'Successful',
      kind: 'launch',
    })),
  );
  promiseCommands(AutoScalingClient.prototype).mockImplementation(async (cmd) => {
    if (cmd instanceof DescribeLifecycleHooksCommand)
      return { LifecycleHooks: [{ ...names, DefaultResult: 'ABANDON', HeartbeatTimeout: 300 }] };
    if (cmd instanceof DescribeAutoScalingInstancesCommand)
      return { AutoScalingInstances: [identity()] };
    if (cmd instanceof RecordLifecycleActionHeartbeatCommand) return {};
    if (cmd instanceof CompleteLifecycleActionCommand) {
      t.effects.push(cmd.input.LifecycleActionResult!);
      return {};
    }
    if (cmd instanceof ResumeProcessesCommand) {
      live = { ...live, suspended: [] };
      t.effects.push('resume');
      return {};
    }
    throw new Error('Unexpected ASG call');
  });
  const signals = ['logs', 'metrics', 'traces'] as const;
  vi.spyOn(aws, 'invokeControl').mockImplementation(async (_s, name, input) => {
    if (name === 'hook') return hook(input, context);
    if (name !== 'readJournal' || 'kind' in input) throw new Error('Unexpected journal request');
    return {
      ...input,
      writerFenced: true,
      complete: true,
      gaps: 0,
      unknown: 0,
      permanent: 0,
      from: '1',
      through: '6',
      digest: hash('journal'),
      queues: signals.map((signal) => ({
        route: 'main',
        signal,
        admitted: '1',
        delivered: '1',
        pending: '0',
        itemDigest: hash(signal),
      })),
    };
  });
  const offline = { state: 'STOPPED' as const, queuedJob: false, listeners: [], slot: null };
  const disk = (id: string) => ({
    volumeId: 'vol-' + id.slice(2),
    filesystemUuid: bootId,
    serial: 'vol' + id.slice(2),
    device: '/dev/nvme1n1',
    bootId,
    volumeGeneration: 1,
    mountId: 1,
    majorMinor: '259:1',
    writable: true,
    uid: 981,
    gid: 981,
    mode: 448,
  });
  vi.spyOn(commands, 'inspect').mockImplementation((w, id) =>
    w.read('inspect-spare', async (): Promise<HostInspection> => {
      t.advance(11);
      return {
        bootId,
        sampledAt: t.now(),
        mount: unmounted ? null : disk(id),
        forwarder: offline,
        collector: stopped
          ? { ...offline, lastStoppedRevision: 'r0041', cleanExit: true }
          : {
              state: 'RUNNING',
              runningRevision: 'r0041',
              invocationId: 'writer',
              startId: 'old',
              processStart: '1',
              graphDigest: 'graph',
              routes: ['main'],
            },
        drain: {
          uptime: t.now(),
          accepted: 10,
          refused: 0,
          activeConnections: 0,
          queues: signals.map((signal) => ({
            destination: 'main',
            signal,
            inFlight: 0,
            pendingBytes: 0,
            capacityBytes: 1000,
            failures: 0,
          })),
        },
      };
    }),
  );
  vi.spyOn(commands, 'command').mockImplementation((w, id, _r, label, args) =>
    w.read('spare-' + args.verb, async () => {
      if (args.verb === 'stop') stopped = true;
      if (args.verb === 'unmount-wal') unmounted = true;
      return { schemaVersion: 1, instanceId: id, actionId: label, status: 'OK', hostGeneration: 1 };
    }),
  );
  vi.spyOn(standby, 'removeSpare').mockImplementation(async (w, before, m, remaining) => {
    const instanceId = m.id,
      volumeId = disk(m.id).volumeId;
    const selector = {
      deploymentId: example.id,
      instanceId,
      role: 'ingress' as const,
      transition: 'terminate' as const,
    };
    const attempt = await w.read('discover-spare', async () => {
      retiring = instanceId;
      stopped = false;
      unmounted = false;
      const writer: StartPermit = {
        unit: 'collector',
        state: 'RUNNING',
        instanceId,
        volumeId,
        startId: 'old',
        revision: 'r0041',
        routes: ['main'],
        graphDigest: 'graph',
        bootId,
        invocationId: 'writer',
        processStart: '1',
        hostGeneration: 1,
        routeGeneration: 1,
        queueGeneration: 1,
        filesystemUuid: bootId,
        challenge: 'used',
        expiresAt: 123,
        operationId: 'startup',
      };
      await t.seed('SLOT#' + instanceId + '#collector', writer);
      await t.seed('START#' + instanceId + '#old', writer);
      await t.seed('WAL#' + volumeId, {
        volumeId,
        owner: instanceId,
        uuid: bootId,
        startId: 'old',
        queueGeneration: 1,
        revision: 'r0041',
        mount: disk(instanceId),
        parked: [],
        disposition: 'OPEN',
      });
      await t.seed('WATCH#ingress', {
        ids: [instanceId],
        states: { [instanceId]: 'InService' },
        observedAt: t.now() - 1,
      });
      const receipt = await hook({ kind: 'discover', ...selector }, context);
      return receipt.attemptId;
    });
    const parent = w.h.before!;
    try {
      const result = await execute(
        w.h,
        w.s,
        w.db,
        reference({ deploymentId: w.s.id, operationId: attempt }),
        'drainCollector',
        'drain-attempt',
        drain,
      );
      if (result.status !== 'SUCCEEDED') throw new Blocked(result.reasonCode ?? 'DRAIN_UNKNOWN');
    } finally {
      w.h.before = parent;
    }
    return w.read('verify-retired-spare', async () => {
      const h = (await t.db.get<Hook>(hookKey(selector))).value!;
      expect(h.phase).toBe('ACKNOWLEDGED');
      await t.db.seed(hookKey(selector), { ...h, verified: true });
      live = { ...before, desired: before.desired - 1, members: remaining };
      return { activityId: instanceId, digest: hash(instanceId) };
    });
  });
  try {
    const result = await t.invoke();
    expect(result, JSON.stringify(result)).toMatchObject({
      status: 'SUCCEEDED',
      phase: 'RESTORED',
    });
    expect(live).toEqual(base);
    expect(t.effects).toEqual(['CONTINUE', 'CONTINUE', 'CONTINUE', 'resume']);
    expect(listener.targets).toHaveBeenCalledWith(example, base.members[0]!.id, true);
  } finally {
    vi.restoreAllMocks();
  }
}, 30000);
