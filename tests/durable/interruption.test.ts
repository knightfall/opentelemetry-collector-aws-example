import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { afterAll, afterEach, beforeAll, expect, it, vi } from 'vitest';
import {
  SSMClient,
  DescribeDocumentCommand,
  GetDocumentCommand,
  DescribeInstanceInformationCommand,
  GetCommandInvocationCommand,
  ListCommandsCommand,
  SendCommandCommand,
  type Command,
} from '@aws-sdk/client-ssm';
import {
  AutoScalingClient,
  CompleteLifecycleActionCommand,
  DescribeAutoScalingInstancesCommand,
  DescribeLifecycleHooksCommand,
  DescribeInstanceRefreshesCommand,
  StartInstanceRefreshCommand,
  type InstanceRefresh,
} from '@aws-sdk/client-auto-scaling';
import { EC2Client } from '@aws-sdk/client-ec2';
import { documents } from '../../scripts/ssm/documents.js';
import * as admission from '../../automation/admission.js';
import * as aws from '../../automation/aws.js';
import * as compute from '../../automation/compute.js';
import * as fleets from '../../automation/fleet-state.js';
import { command } from '../../automation/ssm.js';
import { refreshRequest, startRefresh } from '../../automation/refresh-native.js';
import { handler as hook } from '../../automation/hook.js';
import {
  completeHook,
  decisionKey,
  hookKey,
  hookNames,
  initialHook,
} from '../../automation/hooks.js';
import { effectKinds } from '../../automation/effect-kinds.js';
import { deployment, operationKey, workKey } from '../../automation/contracts.js';
import { actionKey } from '../../automation/intents.js';
import type { Store } from '../../automation/store.js';
import { MemoryStore } from '../automation/memory.js';
import { promiseCommands } from '../fixtures/commands.js';
import { example, harness } from './harness.js';

beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});
const request = {
  schemaVersion: 1 as const,
  deploymentId: 'example',
  operationId: 'o'.repeat(96),
  revision: 'r0042',
  expectedRevision: 'r0041',
  strategy: 'ssm' as const,
};
const input = { kind: 'deploy' as const, request };
const instanceId = 'i-0123456789abcdef0';
const lost = () =>
  Object.assign(new Error('fixture-only-sensitive-detail'), { name: 'TimeoutError' });

// These are shared protocol tests. Actual SDK request matching is tested
// independently below and in the storage, promotion and growth suites.
for (const point of ['before', 'after'] as const) {
  it.each(effectKinds)(
    point + ' the service applies %s, settle only by observed result',
    async (verb) => {
      let changes = 0;
      let issued = 0;
      let reads = 0;
      let id = '';
      const t = await harness('deployConfiguration', input, async (w) => {
        await w.lock('ROLLOUT', 'reserve');
        const label = 'attempt-' + verb;
        id = w.id(label);
        const act = () =>
          w.effect({
            id: label,
            verb,
            parameters: { resource: 'synthetic', generation: 1 },
            interval: 1,
            seconds: 3,
            issue: async () => {
              issued++;
              // This is the final durable fence before the only external call.
              const { value } = await w.db.get<{ phase: string }>(actionKey(w.ref, id));
              if (value?.phase !== 'ISSUING') throw new Error('UNFENCED');
              if (point === 'after') changes++;
              throw lost();
            },
            observe: async () => {
              reads++;
              return changes && reads > 1
                ? { state: 'verified', result: { version: 1 } }
                : { state: 'waiting' };
            },
          });
        const first = await act();
        const second = await act();
        if (first.version !== second.version) throw new Error('LOST_RECEIPT');
        return w.success('OBSERVED');
      });
      expect(await t.invoke()).toMatchObject(
        point === 'after'
          ? { status: 'SUCCEEDED', phase: 'OBSERVED' }
          : { status: 'BLOCKED', reasonCode: 'POLL_BUDGET_EXHAUSTED' },
      );
      expect({ issued, changes, reads }).toEqual({
        issued: 1,
        changes: point === 'after' ? 1 : 0,
        reads: point === 'after' ? 2 : 3,
      });
      const verified = point === 'after';
      expect((await t.db.get(actionKey(t.ref, id))).value).toMatchObject({
        verb,
        phase: verified ? 'VERIFIED' : 'BLOCKED',
      });
      expect((await t.db.get(workKey(t.ref))).value).toMatchObject({
        phase: verified ? 'SUCCEEDED' : 'BLOCKED',
      });
      const lease = await t.db.get(deployment(example.id, 'LOCK#ROLLOUT'));
      if (verified) expect(lease.value).toEqual({ generation: 1 });
      else
        expect(lease.value).toMatchObject({
          generation: 1,
          owner: request.operationId,
          outstanding: [id],
        });
      expect(JSON.stringify([...t.db.rows.values()])).not.toContain(
        'fixture-only-sensitive-detail',
      );
    },
  );
}

it.each(['matched', 'conflict', 'duplicate', 'late-receipt'] as const)(
  'reconciles a lost SendCommand without another delivery (%s)',
  async (condition) => {
    const doc = documents(example.id).stage;
    vi.stubEnv('SSM_DOCUMENTS', JSON.stringify({ stage: { name: doc.name, sha256: doc.sha256 } }));
    vi.spyOn(compute, 'inspectInstance').mockResolvedValue({
      id: instanceId,
      fleet: 'ingress',
      az: 'zone-a',
      subnet: 'subnet',
      templateId: 'template',
      templateVersion: 1,
      root: '/dev/sda1',
      state: 'running',
      amiId: 'fixture',
      launchedAt: 1699990000,
    });
    const submitted: Command[] = [];
    let invoked = 0;
    let history = 0;
    const t = await harness('deployConfiguration', input, async (w) => {
      await w.lock('HOST#' + instanceId, 'reserve');
      await command(w, instanceId, 'ingress', 'stage-rollout', {
        verb: 'stage',
        expectedRevision: 'r0041',
        revision: 'r0042',
      });
      return w.success('STAGED');
    });
    promiseCommands(SSMClient.prototype).mockImplementation(async (cmd) => {
      if (cmd instanceof DescribeDocumentCommand)
        return {
          Document: {
            Name: doc.name,
            Owner: example.account,
            Status: 'Active',
            DocumentType: 'Command',
            DocumentVersion: '1',
            DefaultVersion: '1',
            LatestVersion: '1',
            HashType: 'Sha256',
            Hash: doc.sha256,
          },
        };
      if (cmd instanceof GetDocumentCommand) return { Content: JSON.stringify(doc.content) };
      if (cmd instanceof DescribeInstanceInformationCommand)
        return {
          InstanceInformationList: [
            { InstanceId: instanceId, PlatformType: 'Linux', PingStatus: 'Online' },
          ],
        };
      if (cmd instanceof SendCommandCommand) {
        submitted.push({
          CommandId: 'unique',
          Comment: cmd.input.Comment!,
          DocumentName: doc.name,
          DocumentVersion: '1',
          Parameters: cmd.input.Parameters!,
          InstanceIds: [instanceId],
        });
        throw lost();
      }
      if (cmd instanceof ListCommandsCommand) {
        history++;
        if (history === 1) return { Commands: [] };
        const first = submitted[0]!;
        return {
          Commands:
            condition === 'duplicate'
              ? [first, { ...first, CommandId: 'extra' }]
              : condition === 'conflict'
                ? [{ ...first, Parameters: {} }]
                : submitted,
        };
      }
      if (cmd instanceof GetCommandInvocationCommand) {
        invoked++;
        if (invoked === 1)
          throw Object.assign(new Error('not visible yet'), { name: 'InvocationDoesNotExist' });
        return {
          CommandId: 'unique',
          InstanceId: instanceId,
          PluginName: 'control',
          DocumentName: doc.name,
          DocumentVersion: '1',
          Status: 'Success',
          ResponseCode: 0,
          StandardOutputContent: JSON.stringify({
            schemaVersion: 1,
            instanceId,
            actionId: submitted[0]!.Parameters!.ActionId![0],
            hostGeneration: condition === 'late-receipt' ? 2 : 1,
            status: 'OK',
            stagedRevision: 'r0042',
            observedRevision: 'r0041',
          }),
        };
      }
      throw new Error('UNEXPECTED_SSM_REQUEST');
    });
    expect(await t.invoke()).toMatchObject({
      status: condition === 'matched' ? 'SUCCEEDED' : 'BLOCKED',
    });
    expect(submitted).toHaveLength(1);
    expect(submitted[0]?.Comment).toMatch(/^otel-[a-f0-9]{64}$/);
    expect(submitted[0]?.Parameters?.OperationId).toEqual([request.operationId]);
    expect(invoked).toBe(condition === 'duplicate' || condition === 'conflict' ? 0 : 2);
    const receipts = await t.db.list('HOST#example#' + instanceId, 'RECEIPT#');
    expect(receipts).toHaveLength(condition === 'matched' ? 1 : 0);
  },
);

it.each(['applied', 'ambiguous', 'different-template'] as const)(
  'adopts an interrupted native refresh only with exact and unique evidence (%s)',
  async (condition) => {
    const template = { id: 'lt-0123456789abcdef0', version: 11 };
    const zones = ['zone-a', 'zone-b', 'zone-c'];
    const base: fleets.FleetState = {
      name: 'otel-example-ingress',
      role: 'ingress',
      min: 3,
      max: 6,
      desired: 3,
      zones,
      suspended: [],
      template,
      members: zones.map((zone, n) => ({
        zone,
        id: 'i-' + String(n + 1).padStart(17, '0'),
        healthy: true,
        state: 'InService',
        template: template.id,
        version: 11,
      })),
    };
    const options = refreshRequest(base, { ...template, version: 12 });
    vi.spyOn(fleets, 'liveFleet').mockResolvedValue(base);
    const records: InstanceRefresh[] = [];
    const t = await harness(
      'deployConfiguration',
      { ...input, request: { ...request, strategy: 'instance-refresh' } },
      async (w) => {
        await w.lock('ROLLOUT', 'reserve');
        await startRefresh(w, base, options);
        return w.success('START_OBSERVED');
      },
    );
    await t.seed('PENDING', {
      role: 'ingress',
      operationId: request.operationId,
      generation: 1,
      grantsState: 'OPEN',
      overrideEnabled: true,
    });
    let issued = 0;
    promiseCommands(AutoScalingClient.prototype).mockImplementation(async (cmd) => {
      if (cmd instanceof DescribeInstanceRefreshesCommand) return { InstanceRefreshes: records };
      if (cmd instanceof StartInstanceRefreshCommand) {
        issued++;
        const issuedOptions = structuredClone(cmd.input);
        if (condition === 'different-template')
          issuedOptions.DesiredConfiguration!.LaunchTemplate!.Version = '13';
        records.push({
          ...issuedOptions,
          InstanceRefreshId: 'refresh-one',
          Status: 'Pending',
          StartTime: new Date(t.now() * 1000),
        });
        if (condition === 'ambiguous')
          records.push({ ...records[0]!, InstanceRefreshId: 'refresh-two' });
        throw lost();
      }
      throw new Error('UNEXPECTED_SCALING_REQUEST');
    });
    expect(await t.invoke()).toMatchObject({
      status: condition === 'applied' ? 'SUCCEEDED' : 'BLOCKED',
    });
    expect(issued).toBe(1);
    expect((await t.db.get(deployment(example.id, 'LOCK#ROLLOUT'))).value).toMatchObject(
      condition === 'applied' ? { generation: 1 } : { outstanding: [expect.any(String)] },
    );
  },
);

it.each(['early', 'applied'] as const)(
  'does not complete an ambiguous lifecycle action again (%s)',
  async (point) => {
    const selector = {
      deploymentId: example.id,
      instanceId,
      role: 'ingress' as const,
      transition: 'terminate' as const,
    };
    const names = hookNames(example.id, selector.role, selector.transition);
    const now = aws.clock(),
      attemptId = 'termination-attempt';
    const db = new MemoryStore();
    const live = {
      InstanceId: instanceId,
      LifecycleState: names.state,
      AutoScalingGroupName: names.AutoScalingGroupName,
    };
    await db.seed(
      { pk: 'HOOKTOKEN#example', sk: 'ATTEMPT#' + attemptId },
      { ...selector, attemptId },
    );
    await db.seed(hookKey(selector), initialHook(selector, attemptId, now));
    await db.seed(decisionKey(example, attemptId), {
      attemptId,
      instanceId,
      decision: 'CONTINUE',
      gate: 'DRAINED',
      digest: 'a'.repeat(64),
      at: now,
    });
    await db.seed(operationKey({ deploymentId: example.id, operationId: attemptId }), {
      phase: 'RUNNING',
      deadline: now + 900,
    });
    vi.spyOn(aws, 'scope').mockReturnValue(example);
    const provider: { ledger(s: aws.Scope): Store } = aws;
    vi.spyOn(provider, 'ledger').mockReturnValue(db);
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
    let issued = 0,
      applied = 0;
    promiseCommands(AutoScalingClient.prototype).mockImplementation(async (cmd) => {
      if (cmd instanceof DescribeAutoScalingInstancesCommand)
        return { AutoScalingInstances: [live] };
      if (cmd instanceof DescribeLifecycleHooksCommand)
        return { LifecycleHooks: [{ ...names, DefaultResult: 'ABANDON', HeartbeatTimeout: 300 }] };
      if (cmd instanceof CompleteLifecycleActionCommand) {
        issued++;
        if (point === 'applied') applied++;
        throw lost();
      }
      throw new Error('UNEXPECTED_HOOK_REQUEST');
    });
    const submit = () =>
      hook(
        { deploymentId: example.id, kind: 'complete', attemptId },
        { invokedFunctionArn: 'fixture' },
      );
    await expect(submit()).rejects.toThrow('CONTROL_FAILED');
    await expect(submit()).rejects.toThrow('HOOK_ALREADY_CLAIMED');
    expect(issued).toBe(1);
    expect(applied).toBe(point === 'applied' ? 1 : 0);
    expect((await db.get(hookKey(selector))).value).toMatchObject({
      phase: 'COMPLETING',
      completingAt: expect.any(Number),
      decision: 'CONTINUE',
    });
    const reconcile = () =>
      hook(
        { deploymentId: example.id, kind: 'reconcile', attemptId },
        { invokedFunctionArn: 'fixture' },
      );
    expect(await reconcile()).toMatchObject({ accepted: false });
    if (point === 'applied') {
      const g = await admission.group(example, selector.role);
      vi.mocked(admission.group).mockResolvedValue({ ...g, Instances: [] });
      promiseCommands(AutoScalingClient.prototype).mockResolvedValue({ AutoScalingInstances: [] });
      const machine = (state: string) => ({
        Reservations: [
          {
            OwnerId: example.account,
            Instances: [
              {
                InstanceId: instanceId,
                State: { Name: state },
                Tags: [
                  { Key: 'DeploymentId', Value: example.id },
                  { Key: 'Fleet', Value: selector.role },
                ],
              },
            ],
          },
        ],
      });
      promiseCommands(EC2Client.prototype)
        .mockResolvedValueOnce(machine('running'))
        .mockResolvedValueOnce(machine('terminated'));
      expect(await reconcile()).toMatchObject({ accepted: false });
      expect(await reconcile()).toMatchObject({ accepted: true });
      expect((await db.get(hookKey(selector))).value).toMatchObject({
        phase: 'ACKNOWLEDGED',
        decision: 'CONTINUE',
      });
    }
    expect(issued).toBe(1);
  },
);

it.each(['before', 'accepted'] as const)(
  'reconciles a launch decision without reissuing it (%s)',
  async (point) => {
    const hookAttempt = 'test-operation';
    const t = await harness(
      'refreshCollectors',
      { kind: 'launch', instanceId, role: 'ingress', hookAttempt },
      async (w) => {
        await completeHook(w, 'LOCAL_READY', 'a'.repeat(64));
        return w.success('COMPLETED');
      },
    );
    const selector = {
      deploymentId: example.id,
      instanceId,
      role: 'ingress' as const,
      transition: 'launch' as const,
    };
    const h = initialHook(selector, hookAttempt, t.now());
    await t.db.seed(hookKey(selector), h);
    let calls = 0;
    vi.spyOn(aws, 'invokeControl').mockImplementation(async (_s, name, request) => {
      if (name === 'hook' && 'kind' in request && request.kind === 'complete') {
        calls++;
        if (point === 'accepted')
          await t.db.seed(hookKey(selector), {
            ...h,
            decision: 'CONTINUE',
            phase: 'ACKNOWLEDGED',
            completingAt: t.now(),
            completedAt: t.now(),
          });
        throw lost();
      }
      return { accepted: true };
    });
    expect(await t.invoke()).toMatchObject(
      point === 'accepted'
        ? { status: 'SUCCEEDED' }
        : { status: 'BLOCKED', reasonCode: 'MUTATION_UNCERTAIN' },
    );
    expect(calls).toBe(1);
  },
);
