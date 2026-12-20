import {
  DescribeDocumentCommand,
  DescribeInstanceInformationCommand,
  GetCommandInvocationCommand,
  GetDocumentCommand,
  ListCommandsCommand,
  SendCommandCommand,
  SSMClient,
  type SendCommandCommandInput,
} from '@aws-sdk/client-ssm';
import * as compute from '../../../automation/compute.js';
import { documents } from '../../../scripts/ssm/documents.js';
import { promiseCommands } from '../commands.js';
import { vi } from 'vitest';
import * as aws from '../../../automation/aws.js';
import * as admission from '../../../automation/admission.js';
import * as commands from '../../../automation/ssm.js';
import * as health from '../../../automation/drain.js';
import {
  Blocked,
  deployment,
  operation,
  type WorkflowInput,
} from '../../../automation/contracts.js';
import { createChild } from '../../../automation/dispatch.js';
import { drain, drainKey } from '../../../automation/drainCollector.js';
import { decisionKey, heartbeat, hookKey, initialHook } from '../../../automation/hooks.js';
import { renew } from '../../../automation/leases.js';
import { watch } from '../../../automation/retention-watchdog.js';
import { execute, type Run } from '../../../automation/runtime.js';
import type { HostInspection, StartPermit } from '../../../scripts/ubuntu/contract.js';
import { harness } from '../../durable/harness.js';

const id = 'i-00000000000000001',
  volumeId = 'vol-11111111111111111',
  op = 'test-operation';
const work: Extract<WorkflowInput, { kind: 'drain' }> = {
  kind: 'drain',
  instanceId: id,
  role: 'ingress',
  parked: [],
};
const update: Extract<WorkflowInput, { kind: 'update' | 'refresh' }> = {
  kind: 'update',
  role: 'ingress',
  variant: '00',
  rollback: false,
  request: {
    schemaVersion: 1,
    operationId: op,
    deploymentId: 'example',
    strategy: 'ssm',
    expectedRevision: 'r0041',
    revision: 'r0042',
  },
};

// Run the actual Standby drain child with its inherited leases. The fixture supplies
// the parent's clock and lease renewals while the local SDK replays a child's waits.
async function parent(w: Run) {
  await w.lock('ROLLOUT', 'maintenance');
  await w.lock('HOST#' + id, 'standby');
  const child = await w.read('schedule-standby-drain', (now) =>
    createChild(
      { ...w.s, db: w.db, start: async () => 'child' },
      w.ref,
      [...w.leases],
      'standby',
      'drainCollector',
      { ...work, targetRevision: 'r0042' },
      now,
    ),
  );
  const guard = w.h.before;
  try {
    const result = await execute(w.h, w.s, w.db, child.ref, 'drainCollector', 'child', drain);
    if (result.status !== 'SUCCEEDED') throw new Blocked(result.reasonCode ?? 'DRAIN_BLOCKED');
    return w.success('UNEXPECTED_SUCCESS');
  } finally {
    w.h.before = guard!;
  }
}

export async function failedDrain(strategy: 'instance-refresh' | 'ssm') {
  const native = strategy === 'instance-refresh';
  const t = native
    ? await harness('drainCollector', { ...work, hookAttempt: op }, drain)
    : await harness('updateCollectors', update, parent);
  const start = t.now();
  const permit: StartPermit = {
    instanceId: id,
    state: 'RUNNING',
    unit: 'collector',
    revision: 'r0041',
    startId: 'start',
    bootId: 'boot',
    invocationId: 'process',
    processStart: '100',
    graphDigest: 'graph',
    routes: ['main'],
    operationId: 'launch',
    hostGeneration: 1,
    routeGeneration: 1,
    expiresAt: start + 1500,
    challenge: 'used',
    volumeId,
    queueGeneration: 1,
  };
  const key = (sk: string) => deployment(t.s.id, sk);
  const slot = 'SLOT#' + id + '#collector';
  await t.seed('INVENTORY', { ...t.s, policy: { drainTimeoutSeconds: 900 } });
  await t.seed('PENDING', {
    operationId: op,
    revision: 'r0042',
    grantGeneration: 1,
    grantsState: 'OPEN',
    approved: ['main'],
    disabled: [],
  });
  await t.seed('WAL#' + volumeId, { volumeId, owner: id, startId: 'start', disposition: 'OPEN' });
  await t.seed(slot, permit);
  await t.seed('START#' + id + '#start', permit);
  let hook = initialHook(
    { deploymentId: t.s.id, instanceId: id, role: 'ingress', transition: 'terminate' },
    op,
    start,
  );
  if (native) await t.db.seed(hookKey(hook), hook);
  const state = native ? 'Terminating:Wait' : 'Standby';
  vi.spyOn(admission, 'group').mockResolvedValue({
    Instances: [{ InstanceId: id, LifecycleState: state }],
  } as Awaited<ReturnType<typeof admission.group>>);
  vi.spyOn(health, 'targets').mockResolvedValue(true);
  const posted = vi
    .spyOn(commands, 'command')
    .mockRejectedValue(new Error('Unexpected host mutation'));
  const beats: number[] = [],
    sampled: number[] = [];
  vi.spyOn(aws, 'invokeControl').mockImplementation(async (_s, name, request) => {
    if (!native || name !== 'hook' || !('kind' in request)) throw new Error('Unexpected service');
    if (request.kind === 'heartbeat') {
      beats.push(t.now());
      hook = heartbeat(hook, t.now());
      await t.db.seed(hookKey(hook), hook);
    } else if (request.kind !== 'complete') throw new Error('Unexpected hook');
    return { accepted: true };
  });
  vi.spyOn(commands, 'inspect').mockImplementation((w, _id, _role, label, limit) =>
    w.read(
      'sample-' + label,
      async () => {
        t.advance(10);
        sampled.push(t.now());
        for (const lease of w.row.parentLeases ?? []) await renew(w.db, lease, t.now());
        const x: HostInspection = {
          bootId: 'boot',
          sampledAt: t.now(),
          collector: {
            state: 'RUNNING',
            startId: 'start',
            runningRevision: 'r0041',
            invocationId: 'process',
            processStart: '100',
            runningGraphDigest: 'graph',
            runningRoutes: ['main'],
          },
          forwarder: { state: 'ABSENT' },
          drain: {
            accepted: 4,
            refused: 0,
            uptime: t.now(),
            activeConnections: 0,
            queues: (['traces', 'logs', 'metrics'] as const).map((signal) => ({
              signal,
              destination: 'main',
              pendingBytes: signal === 'logs' ? 256 : 0,
              capacityBytes: 1024,
              inFlight: signal === 'logs' ? 1 : 0,
              failures: 0,
            })),
          },
        };
        return x;
      },
      limit,
    ),
  );
  const status = await t.invoke();
  const workId = native ? 'root' : 'standby';
  const window = (await t.db.get(operation(t.ref, 'DRAIN_WINDOW#' + workId))).value;
  const pending = (await t.db.get(key('PENDING'))).value;
  const suspensions: string[] = [];
  const report = native
    ? await watch(
        t.s,
        t.db,
        {
          async inventory(role) {
            return {
              role,
              retention: true,
              refreshing: true,
              suspended: false,
              states: new Map([[id, 'Terminating:Retained']]),
              machines: new Map([[id, 'running']]),
              members: new Set(),
            };
          },
          async action() {
            throw new Error('Unexpected lifecycle action');
          },
          async status() {
            return 'FAILED';
          },
          async lookup() {
            throw new Error('Unexpected dispatch lookup');
          },
          async detached() {
            return false;
          },
          async suspend(role) {
            suspensions.push(role);
          },
        },
        start + 900,
      )
    : undefined;
  return {
    status,
    start,
    pending,
    sampled,
    window,
    beats,
    state,
    suspensions,
    report,
    posted: posted.mock.calls.length,
    writer: (await t.db.get(key(slot))).value,
    wal: (await t.db.get(key('WAL#' + volumeId))).value,
    receipt: (await t.db.get(drainKey(t.s.id, id, op, native ? undefined : workId))).value,
    decision: (await t.db.get(decisionKey(t.s, op))).value,
  };
}

type Fault =
  | 'no-agent'
  | 'offline'
  | 'corrupt-document'
  | 'aggregate-only'
  | 'wrong-target'
  | 'failed-invocation'
  | 'wrong-revision'
  | 'lost-ack';
export async function stageAttempt(fault: Fault) {
  const doc = documents('example').stage;
  vi.stubEnv('SSM_DOCUMENTS', JSON.stringify({ stage: { name: doc.name, sha256: doc.sha256 } }));
  const t = await harness('updateCollectors', update, async (w) => {
    await w.lock('HOST#' + id, 'stage');
    const receipt = await commands.command(
      w,
      id,
      'ingress',
      'candidate-stage',
      { verb: 'stage', expectedRevision: 'r0041', revision: 'r0042' },
      w.at + 10,
    );
    if (receipt.observedRevision !== 'r0041' || receipt.stagedRevision !== 'r0042')
      throw new Blocked('STAGE_MISMATCH');
    return w.success('STAGED');
  });
  vi.spyOn(compute, 'inspectInstance').mockResolvedValue({
    id,
    fleet: 'ingress',
    az: 'az1',
    subnet: 'subnet-1',
    templateId: 'lt-0123456789abcdef0',
    templateVersion: 1,
    amiId: 'ami-11111111',
    root: 'vol-22222222222222222',
    wal: volumeId,
    state: 'running',
    launchedAt: t.now() - 60,
  });
  let issued = 0,
    sent: SendCommandCommandInput | undefined;
  const aggregate = {
    Status: 'Success',
    CommandId: 'command',
    TargetCount: fault === 'aggregate-only' ? 0 : 1,
  };
  promiseCommands(SSMClient.prototype).mockImplementation(async (command) => {
    if (command instanceof DescribeInstanceInformationCommand)
      return {
        InstanceInformationList:
          fault === 'no-agent'
            ? []
            : [
                {
                  InstanceId: id,
                  PingStatus: fault === 'offline' ? 'ConnectionLost' : 'Online',
                  PlatformType: 'Linux',
                },
              ],
      };
    if (command instanceof DescribeDocumentCommand)
      return {
        Document: {
          Owner: t.s.account,
          Name: doc.name,
          Status: 'Active',
          DocumentType: 'Command',
          DocumentVersion: '1',
          LatestVersion: '1',
          DefaultVersion: '1',
          HashType: 'Sha256',
          Hash: doc.sha256,
        },
      };
    if (command instanceof GetDocumentCommand)
      return { Content: JSON.stringify(fault === 'corrupt-document' ? {} : doc.content) };
    if (command instanceof SendCommandCommand) {
      issued++;
      sent = command.input;
      if (fault === 'lost-ack') throw new Error('Lost response');
      return { Command: aggregate };
    }
    if (command instanceof ListCommandsCommand) return { Commands: [{ ...sent, ...aggregate }] };
    if (command instanceof GetCommandInvocationCommand) {
      if (fault === 'aggregate-only')
        throw Object.assign(new Error('Missing node'), { name: 'InvocationDoesNotExist' });
      const receipt = {
        schemaVersion: 1,
        instanceId: id,
        hostGeneration: 1,
        actionId: sent?.Parameters?.ActionId?.[0],
        status: 'OK',
        stagedRevision: fault === 'wrong-revision' ? 'r0051' : 'r0042',
        observedRevision: 'r0041',
      };
      return {
        Status: fault === 'failed-invocation' ? 'Failed' : 'Success',
        ResponseCode: fault === 'failed-invocation' ? 1 : 0,
        PluginName: 'control',
        DocumentVersion: '1',
        CommandId: aggregate.CommandId,
        DocumentName: doc.name,
        InstanceId: fault === 'wrong-target' ? 'i-00000000000000002' : id,
        StandardOutputContent: JSON.stringify(receipt),
      };
    }
    throw new Error('Unexpected Systems Manager command');
  });
  const result = await t.invoke();
  const receipts = await t.db.list('HOST#' + t.s.id + '#' + id, 'RECEIPT#');
  return { result, receipts, issued };
}
