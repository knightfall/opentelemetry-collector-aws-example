import { setTimeout as pause } from 'node:timers/promises';
import { afterEach, expect, it, vi } from 'vitest';
import { deployment } from '../../automation/contracts.js';
import { groupKey, reconcileOwnership, submitEvent } from '../../automation/dispositions.js';
import { PartitionDelivery } from '../../collector/render/partition-delivery.js';
import { activity } from '../../scripts/ubuntu/activity.js';
import type { HostCloud } from '../../scripts/ubuntu/cloud.js';
import type { StartPermit, UnitInspection } from '../../scripts/ubuntu/contract.js';
import { DispositionGuard } from '../../scripts/ubuntu/delivery.js';
import * as firewall from '../../scripts/ubuntu/isolation.js';
import * as metrics from '../../scripts/ubuntu/monitor.js';
import * as service from '../../scripts/ubuntu/process.js';
import * as records from '../../scripts/ubuntu/records.js';
import { SenderJournal } from '../../scripts/ubuntu/sender.js';
import * as channels from '../../scripts/ubuntu/sockets.js';
import * as storage from '../../scripts/ubuntu/storage.js';
import { inspect, supervise } from '../../scripts/ubuntu/supervisor.js';
import * as system from '../../scripts/ubuntu/system.js';
import * as telemetry from '../../scripts/ubuntu/telemetry.js';
import { MemoryStore } from '../automation/memory.js';

// Run real supervision and SSM inspection with local service doubles. Advance
// the supervisor exactly one sample by rejecting its final pause.
vi.mock('node:timers/promises', async (original) => ({
  ...(await original<typeof import('node:timers/promises')>()),
  setTimeout: vi.fn(),
}));
afterEach(() => {
  vi.restoreAllMocks();
  vi.mocked(pause).mockReset();
});

const s = {
  id: 'example',
  mode: 'msk' as const,
  region: 'ap-southeast-2',
  account: '111122223333',
  partition: 'aws',
};
const caller = { instanceId: 'i-0123456789abcdef0', roleId: 'AROA000000000000' };
const clusterArn = 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/otel-example/00001';
const e = {
  deploymentId: s.id,
  clusterArn,
  group: 'example.main.logs',
  topic: 'example.logs',
  topicId: 'topic',
  partition: 0,
  operation: 'assign' as const,
  eventId: 'first',
  sequence: 1,
  memberId: 'member',
  startId: 'start',
  bootId: 'boot',
  routeGeneration: 1,
};

async function fixture() {
  const db = new MemoryStore();
  const ctx = { s, caller, db, clusterArn };
  const state = new Map<string, unknown>();
  let at = 100,
    count = 0,
    paths = activity();
  const generation = {
    deploymentId: s.id,
    role: 'msk-egress' as const,
    revision: 'r0042',
    bootId: e.bootId,
    startId: e.startId,
    invocationId: 'invocation',
    routes: ['main'] as const,
    baselineRef: 'broker-baseline',
  };
  const sender = new SenderJournal(generation, (journal) => {
    paths = journal.paths;
  });
  const guard = new DispositionGuard({ ...generation, routeGeneration: 1 }, async (input) => {
    expect(input).toEqual(e);
    return submitEvent(ctx, e, at);
  });
  const resume = vi.fn();
  const gate = new PartitionDelivery({
    pause: vi.fn(),
    resume,
    journal: vi.fn(),
    submit: (event) => guard.submit(event),
    decode: vi.fn(),
    deliver: vi.fn(),
    mark: vi.fn(),
  });
  gate.callback(e);
  sender.arm();
  const emit = (event: object) =>
    sender.accept({ ...event, startId: e.startId, sequence: sender.evidence(at).sequence + 1 }, at);
  emit({ kind: 'HELLO' });
  const permit: StartPermit = {
    ...generation,
    unit: 'collector',
    instanceId: caller.instanceId,
    operationId: 'deploy',
    state: 'STARTING',
    hostGeneration: 1,
    routeGeneration: 1,
    challenge: 'challenge',
    graphDigest: 'digest',
    expiresAt: 200,
  };
  const collector: UnitInspection = {
    state: 'RUNNING',
    slot: permit,
    ready: true,
    startId: e.startId,
    invocationId: generation.invocationId,
    runningRevision: generation.revision,
    runningGraphDigest: permit.graphDigest,
    runningRoutes: permit.routes,
    pid: 23,
    processStart: '12345',
  };
  const installed = {
    ...permit,
    consumed: true,
    schemaDigest: 'schema',
    files: {},
    manifestDigest: 'manifest',
  };
  const cloud = {
    cfg: { role: generation.role, deploymentId: s.id },
    host: { instanceId: caller.instanceId },
    permit: async () => permit,
    report: async () => {},
  } as unknown as HostCloud;
  const save = async () => {
    await db.seed(deployment(s.id, 'SLOT#' + caller.instanceId + '#collector'), permit);
    await db.seed(deployment(s.id, 'START#' + caller.instanceId + '#start'), permit);
  };
  await save();
  await db.seed(deployment(s.id, 'ROUTES'), {
    phase: 'OPEN',
    routeGeneration: 1,
    allowed: ['main'],
  });
  await db.seed(groupKey(e), { ...e, established: true, expectedNextOffset: '0' });
  vi.spyOn(system, 'bootId').mockReturnValue(e.bootId);
  vi.spyOn(system, 'now').mockImplementation(() => at);
  vi.spyOn(system, 'native').mockReturnValue({ ready() {}, lock() {}, peer: vi.fn() });
  vi.spyOn(system, 'readState').mockImplementation((path) => structuredClone(state.get(path)));
  vi.spyOn(system, 'writeState').mockImplementation((path, data) => {
    state.set(path, structuredClone(data));
  });
  vi.spyOn(metrics, 'countConnections').mockReturnValue(0);
  vi.spyOn(storage, 'mounted').mockReturnValue(false);
  vi.spyOn(records, 'record').mockReturnValue({ installed });
  vi.spyOn(service, 'inspectUnit').mockImplementation(async (_, unit) =>
    unit === 'collector'
      ? structuredClone(collector)
      : { state: 'ABSENT', listeners: [], slot: null },
  );
  vi.spyOn(service, 'localGet').mockImplementation(
    async () =>
      'otelcol_process_uptime ' +
      (at - 99) +
      (count ? '\notelcol_receiver_accepted_log_records{receiver="kafka/main_logs"} ' + count : ''),
  );
  vi.spyOn(firewall, 'assertIsolated').mockImplementation(() => {});
  vi.spyOn(firewall, 'allow').mockImplementation(() => {});
  vi.spyOn(firewall, 'isolate').mockImplementation(() => {});
  vi.spyOn(telemetry, 'event').mockImplementation(() => {});
  vi.spyOn(channels, 'senderFacts').mockImplementation(() => sender.evidence(at));
  vi.spyOn(channels, 'senderSample').mockImplementation(() => ({
    evidence: sender.evidence(at),
    paths,
  }));
  vi.spyOn(channels, 'writerConnected').mockReturnValue({
    startId: e.startId,
    invocationId: generation.invocationId,
    connected: true,
    gap: false,
    service: 'helper',
  });
  const inspectHost = () => inspect(cloud);
  const deliver = () => {
    const dispatchId = 'dispatch';
    emit({ kind: 'BEGIN', dispatchId, route: 'main', signal: 'logs', identity: 'batch' });
    emit({ kind: 'ATTEMPT', dispatchId, attemptId: 'attempt-3' });
    emit({ kind: 'RETURN', dispatchId, attemptId: 'attempt-3', outcome: 'success' });
    emit({ kind: 'END', dispatchId, outcome: 'success' });
    count = 7; // One broker record containing seven telemetry items.
  };
  const confirm = async () => {
    expect((await inspectHost()).collector.ready).toBe(true);
    permit.state = 'RUNNING';
    permit.processStart = collector.processStart!;
    await save();
    expect(await gate.reconcile('0')).toBe('pending');
    expect(resume).not.toHaveBeenCalled();
    expect(
      await reconcileOwnership(
        ctx,
        e,
        {
          ...e,
          state: 'Stable',
          observedAt: at,
          logStartOffset: '0',
          logEndOffset: '1',
          committedNextOffset: '0',
        },
        at,
      ),
    ).toEqual({ status: 'granted', epoch: 1 });
    expect(await gate.reconcile('0')).toBe('granted');
    expect(resume).toHaveBeenCalledExactlyOnceWith();
  };
  const sample = async (after?: () => Promise<void>) => {
    if (after)
      vi.mocked(pause).mockImplementationOnce(async () => {
        await after();
        at += 2;
      });
    vi.mocked(pause).mockRejectedValue(new Error('stop test'));
    await expect(supervise(cloud)).rejects.toThrow('stop test');
    return inspectHost();
  };
  return {
    gate,
    resume,
    collector,
    inspectHost,
    deliver,
    confirm,
    sample,
    sender,
    advance: () => {
      at += 6;
    },
    unexplained: () => {
      count = 1;
    },
  };
}

it('keeps startup closed until the idle scrape, then observes an immediate backlog delivery', async () => {
  const t = await fixture();
  expect((await t.inspectHost()).collector.ready).toBe(false);
  await expect(t.gate.reconcile('0')).rejects.toThrow('blocked');
  expect(t.resume).not.toHaveBeenCalled();
  const result = await t.sample(async () => {
    await t.confirm();
    t.deliver();
  });
  expect(result.collector.ready).toBe(true);
  expect(result.drain).toMatchObject({
    accepted: 7,
    refused: 0,
    sender: { admitted: 1, acknowledged: 1, gap: false },
  });
});

it('requires a fresh idle baseline for each exact service invocation', async () => {
  const t = await fixture();
  const result = await t.sample();
  expect(result.collector.ready).toBe(true);
  expect(result.drain).toMatchObject({ accepted: 0, refused: 0 });
  t.collector.processStart = 'later';
  expect((await t.inspectHost()).collector.ready).toBe(false);
  t.collector.processStart = '12345';
  vi.mocked(channels.writerConnected).mockReturnValueOnce(undefined);
  expect((await t.inspectHost()).collector.ready).toBe(false);
  expect((await t.inspectHost()).collector.ready).toBe(true);
  t.advance();
  expect((await t.inspectHost()).collector.ready).toBe(false);
});

it.each(['unexplained', 'early-dispatch', 'missing-sender', 'lost-channel', 'missing-forwarder'])(
  'never confirms startup with %s',
  async (fault) => {
    const t = await fixture();
    if (fault === 'unexplained') t.unexplained();
    if (fault === 'early-dispatch') t.deliver();
    if (fault === 'missing-sender') t.sender.disconnect();
    if (fault === 'lost-channel') vi.mocked(channels.writerConnected).mockReturnValue(undefined);
    if (fault === 'missing-forwarder')
      vi.spyOn(service, 'requireForwarder').mockImplementation(() => {
        throw new Error('unknown');
      });
    expect((await t.sample()).collector.ready).toBe(false);
    await expect(t.gate.reconcile('0')).rejects.toThrow('blocked');
    expect(t.resume).not.toHaveBeenCalled();
  },
);
