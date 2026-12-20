import { writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { setTimeout as wait } from 'node:timers/promises';
import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { afterAll, beforeAll, afterEach, describe, expect, it, vi } from 'vitest';
import { hash } from '../../automation/contracts.js';
import { ingressWindow, targetsProven, type Health } from '../../automation/drain.js';
import { capacityPlan, checkAbsence, type FleetState } from '../../automation/fleet-state.js';
import { initialHook, decisionAllowed } from '../../automation/hooks.js';
import { refreshRequest, replacementInventory } from '../../automation/refresh-native.js';
import { classifyStandby } from '../../automation/standby.js';
import { handoff, staged } from '../../automation/updateCollectors.js';
import type { HostInspection } from '../../scripts/ubuntu/contract.js';
import { LocalRun, eventually, portAvailable } from '../fixtures/local.js';
import { RecordingPair, forward } from '../fixtures/recorders.js';
import { Traffic, requestData } from '../fixtures/traffic.js';
import {
  fixtureGraph,
  nextId,
  now,
  Observer,
  startCollector,
  warm,
} from '../fixtures/rollout/collector.js';
import { TrafficRouter } from '../fixtures/rollout/listener.js';
import { failedDrain, stageAttempt } from '../fixtures/rollout/deadline.js';

it('rejects a revoked rollback credential until an explicit repaired binding passes a new probe', async () => {
  await using run = new LocalRun();
  const pair = await RecordingPair.start(run);
  const trusted = pair.targets.b!;
  const expired = nextId();
  run.watch(expired);
  const probe = (id: string) =>
    forward('b', 'logs', requestData(id, 'logs', 'http-protobuf', Date.now()));
  const prior = nextId(),
    blocked = nextId(),
    repaired = nextId();
  await pair.activate('01');
  expect((await probe(prior)).status).toBe(200);
  pair.targets.b = {
    ...trusted,
    headers: { ...trusted.headers, authorization: 'Bearer ' + expired },
  };
  await pair.activate('01');
  expect((await probe(blocked)).status).toBe(401);
  expect(pair.b.authFailures).toBe(1);
  expect(pair.b.accepted.map((x) => x.id)).toEqual([prior]);
  pair.targets.b = trusted;
  await pair.activate('01');
  expect((await probe(repaired)).status).toBe(200);
  expect(pair.b.accepted.map((x) => x.id)).toEqual([prior, repaired]);
}, 25000);

it('observes both live TLS transports, a half-closed connection and an unsettled export', async () => {
  await using run = new LocalRun();
  const pair = await RecordingPair.start(run);
  await pair.activate('10');
  const old = await startCollector(run, 'a', 'r0041', 'old');
  const router = await TrafficRouter.listen(run, old);
  const traffic = new Traffic(run, router);
  const observer = new Observer(old, router, pair.a);
  await observer.sample();
  await warm(traffic);
  await eventually(() => pair.a.accepted.length === 6, 10000, 'idle fixture');
  const first = await observer.sample();
  expect(first.drain).toMatchObject({ activeConnections: 2, refused: 0 });
  expect(first.drain!.accepted).toBeGreaterThan(0);
  expect(
    first.drain!.queues.every((q) => q.pendingBytes === 0 && q.failures === 0 && q.inFlight === 0),
  ).toBe(true);
  await router.halfClose();
  expect(router.count(old)).toBe(3);
  expect(router.halfClosed()).toBe(1);
  pair.a.reply = 'delay';
  const id = nextId();
  expect(await traffic.send('logs', id, 'http-protobuf')).toBe('accepted');
  await eventually(() => pair.a.attempts.some((e) => e.id === id), 8000, 'held exporter request');
  router.cutoff(old);
  expect(router.count(old)).toBe(0);
  const pending = await observer.sample();
  expect(pending.drain!.queues.find((q) => q.signal === 'logs')!.inFlight).not.toBe(0);
  pair.a.reply = 'success';
  pair.a.release();
  await eventually(() => pair.a.accepted.some((x) => x.id === id));
  const raw = await old.metrics();
  const withoutGauge = raw
    .split('\n')
    .filter((line) => !line.startsWith('otelcol_exporter_queue_size{'))
    .join('\n');
  expect(withoutGauge.length).toBeLessThan(raw.length);
  const scrape = vi.spyOn(old, 'metrics').mockResolvedValueOnce(withoutGauge);
  try {
    await expect(observer.sample()).rejects.toThrow('SCRAPE_GAP');
    await expect(observer.sample()).rejects.toThrow('Monitoring gap');
  } finally {
    scrape.mockRestore();
  }
}, 35000);

const template = { id: 'lt-0123456789abcdef0', version: 1 };
const zones = ['az1', 'az2', 'az3'];
const members = Array.from({ length: 6 }, (_, i) => ({
  id: 'i-' + String(i + 1).padStart(17, '0'),
  zone: zones[i % 3]!,
  state: 'InService',
  healthy: true,
  version: 1,
  template: template.id,
}));
const before: FleetState = {
  name: 'otel-example-ingress',
  role: 'ingress',
  min: 3,
  desired: 3,
  max: 6,
  zones,
  suspended: [],
  members: members.slice(0, 3),
  template,
};
const surge: FleetState = { ...before, members, suspended: ['AZRebalance'], desired: 6 };
const isolated: FleetState = {
  ...surge,
  desired: 5,
  members: members.map((m, i) => (i === 0 ? { ...m, state: 'Standby' } : m)),
};
const healthy = (id: string): Health[] =>
  [4317, 4318].map((port) => ({ id, port, state: 'healthy' }));
const absent = (id: string): Health[] =>
  [4317, 4318].map((port) => ({ id, port, state: 'unused', reason: 'Target.NotRegistered' }));

it.each(['instance-refresh', 'ssm'] as const)(
  'keeps long-lived OTLP traffic moving through a real 180-second %s withdrawal',
  async (strategy) => {
    const native = strategy === 'instance-refresh';
    await using run = new LocalRun();
    const pair = await RecordingPair.start(run);
    await pair.activate('11');
    const old = await startCollector(run, 'a', 'r0041', 'old');
    const id = old.p.instanceId,
      peerId = members[3]!.id;
    const router = await TrafficRouter.listen(run, old);
    const client = new Traffic(run, router);
    const observer = new Observer(old, router, pair.a);
    const events: object[] = [];
    const trace = (event: string, detail: object = {}) =>
      events.push({ at: Date.now(), event, ...detail });
    const sent: string[] = [];
    const send = async (transport: 'grpc' | 'http-protobuf', fresh = false, fail = false) => {
      const probe = nextId();
      sent.push(probe);
      if (fail) router.dropNext.add(transport === 'grpc' ? 'grpc' : 'http');
      const start = Date.now();
      const result = await client.send('logs', probe, transport, { fresh, timeout: 3000 });
      if (fail) expect(result).toBe('unknown');
      if (result === 'unknown') {
        await wait(100);
        trace('client-retry', { transport, probe, ms: Date.now() - start });
        expect(await client.send('logs', probe, transport, { fresh: true })).toBe('accepted');
      } else expect(result).toBe('accepted');
      return probe;
    };
    const load = () => Promise.all([send('grpc'), send('http-protobuf')]);
    const connected = async () => {
      expect(await portAvailable(old.grpc)).toBe(true);
      expect(await portAvailable(old.http)).toBe(true);
      return old.process.alive();
    };
    await observer.sample();
    await warm(client);
    await eventually(() => pair.a.accepted.length === 6, 10000, 'baseline receipts');
    const initial = await observer.sample();
    expect(initial.drain!.activeConnections).toBe(2);
    const originalGrpc = router.history.find((x) => x.port === 'grpc')!;
    const originalHttp = router.history.find((x) => x.port === 'http')!;
    expect([originalGrpc.tls, originalHttp.tls]).toEqual([true, true]);
    trace('prior-serving', { revision: old.p.revision });
    const revision = native ? 'r0042' : 'r0041';
    const candidate = { ...template, version: 2 };
    const peerMember = { ...members[3]!, version: native ? 2 : 1 };
    if (native) {
      const request = refreshRequest(before, candidate);
      expect(request.DesiredConfiguration!.LaunchTemplate!.Version).toBe('2');
      expect(request.Preferences!.CheckpointPercentages).toEqual([33, 100]);
    } else {
      expect(capacityPlan(before)).toBe(6);
      expect(() =>
        checkAbsence(
          { ...before, desired: 4, members: members.slice(0, 4), suspended: ['AZRebalance'] },
          members[1]!.id,
        ),
      ).toThrow();
      checkAbsence(surge, id);
      const target = {
        revision: 'r0042',
        schema: 'ch-v1',
        routes: ['main' as const],
        graphDigest: hash(fixtureGraph('a', 'r0042')),
      };
      const candidateReport = {
        ...initial,
        collector: {
          ...initial.collector,
          stagedRevision: target.revision,
          graphDigest: target.graphDigest,
          challenge: hash('fresh'),
          routes: target.routes,
        },
      };
      expect(() =>
        staged(candidateReport, old.p, { ...target, graphDigest: hash('corrupt') }, now()),
      ).toThrow('STAGE_NOT_VERIFIED');
      staged(candidateReport, old.p, target, now());
      trace('candidate-staged');
    }
    trace('launch-request', { revision });
    const [peer] = await Promise.all([startCollector(run, 'b', revision, 'peer', peerId), load()]);
    expect(peer.process.alive()).toBe(true);
    trace('launch-local-ready', { revision: peer.p.revision });
    if (native) {
      const added = replacementInventory(
        before,
        { ...before, members: [...before.members, peerMember] },
        candidate,
        [],
        [],
      );
      expect(added.added).toEqual([peerMember]);
      expect(added.missing).toEqual([]);
    }
    expect(targetsProven(healthy(peerId), peerId, true)).toBe(true);
    trace('peer-registered');
    router.target = peer;
    const start = Date.now();
    trace('withdraw-both');
    await Promise.all([send('grpc', true, true), send('http-protobuf', true, true)]);
    await eventually(() => pair.b.accepted.length >= 2, 5000, 'retry to new endpoint');
    const pending = absent(id);
    expect(targetsProven([pending[0]!, healthy(id)[1]!], id, false)).toBe(false);
    let retired = false;
    while (Date.now() - start < 177000) {
      await load();
      const progress = await observer.sample();
      expect(progress.drain!.activeConnections).toBeGreaterThan(0);
      if (originalGrpc.closed && !retired) {
        retired = true;
        trace('grpc-retired', { lifetime: originalGrpc.closed - originalGrpc.started });
      }
      await wait(750);
    }
    expect(originalGrpc.closed).toBeDefined();
    expect(originalGrpc.closed! - originalGrpc.started).toBeGreaterThan(90000);
    expect(originalHttp.closed).toBeUndefined();
    expect(router.count(old)).toBe(1);
    expect(router.count(peer)).toBeGreaterThan(0);
    pair.a.reply = 'delay';
    const slow = await send('http-protobuf');
    await eventually(() => pair.a.attempts.some((x) => x.id === slow), 4000, 'delayed old export');
    expect(pair.a.accepted.some((x) => x.id === slow)).toBe(false);
    trace('sink-held');
    while (Date.now() - start < 180000) {
      await send('grpc');
      await wait(250);
    }
    expect(await connected()).toBe(true);
    router.cutoff(old);
    expect(targetsProven(pending, id, false)).toBe(true);
    expect(router.count(old)).toBe(0);
    if (!native) expect(classifyStandby(surge, isolated, id, true)).toBe('confirmed');
    const hook = native
      ? initialHook(
          { deploymentId: 'example', instanceId: id, role: 'ingress', transition: 'terminate' },
          'rollout',
          now(),
        )
      : undefined;
    trace(native ? 'termination-wait' : 'standby', { withdrawalMs: Date.now() - start });
    const held = await observer.sample();
    expect(held.drain!.queues.find((q) => q.signal === 'logs')!.inFlight).toBeGreaterThan(0);
    expect(() => ingressWindow('ebs', old.p, [held, held, held], [], now())).toThrow(
      'QUEUE_UNOBSERVED',
    );
    pair.a.reply = 'success';
    pair.a.release();
    await eventually(() => pair.a.accepted.some((x) => x.id === slow), 4000, 'sink resumes');
    trace('sink-resumed');
    await wait(1000);
    const window: HostInspection[] = [];
    while (window.length < 3) {
      await load();
      const x = await observer.sample();
      if (!window.length || x.sampledAt - window.at(-1)!.sampledAt >= 10) {
        window.push(x);
        trace('drain-sample', { sample: x.sampledAt, ...x.drain });
      }
      if (window.length < 3) await wait(750);
    }
    const gate = ingressWindow('ebs', old.p, window, [], now());
    expect(gate.times[2]! - gate.times[0]!).toBeGreaterThanOrEqual(20);
    expect(targetsProven(pending, id, false)).toBe(true);
    expect(router.count(old)).toBe(0);
    trace('drain-verified', { digest: gate.gateDigest });
    await old.process.stop();
    expect(old.process.terminated()).toBe(true);
    expect(await portAvailable(old.grpc)).toBe(false);
    expect(await portAvailable(old.http)).toBe(false);
    trace('prior-stopped');
    if (hook) {
      decisionAllowed(
        hook,
        {
          attemptId: 'rollout',
          instanceId: id,
          decision: 'CONTINUE',
          gate: 'DRAINED',
          digest: gate.gateDigest,
          at: now(),
        },
        now(),
      );
      const live = { ...before, members: [...before.members.slice(1), peerMember] };
      expect(replacementInventory(before, live, candidate, [peerId], [id]).missing).toEqual([
        members[0],
      ]);
      trace('termination-approved');
    } else {
      const receipt = {
        instanceId: id,
        operationId: 'rollout',
        role: 'ingress' as const,
        revision: old.p.revision,
        startId: old.p.startId,
        disposition: 'CLEAN_EMPTY' as const,
        volumeId: old.p.volumeId!,
        at: now(),
        gateDigest: gate.gateDigest,
        journalDigest: hash(JSON.stringify(pair.a.accepted)),
      };
      expect(handoff(receipt, old.p, 'rollout', 'ingress', held.sampledAt)).toBe('CLEAN_EMPTY');
      const [next] = await Promise.all([
        startCollector(run, 'a', 'r0042', 'restarted', id),
        load(),
      ]);
      expect(next.p.instanceId).toBe(id);
      expect(next.p.graphDigest).toBe(hash(fixtureGraph('a', 'r0042')));
      expect(next.process.alive()).toBe(true);
      trace('activated', { revision: next.p.revision });
      expect(classifyStandby(isolated, surge, id, false)).toBe('confirmed');
      expect(targetsProven(healthy(id), id, true)).toBe(true);
      router.target = next;
      trace('reentered');
    }
    const last = await Promise.all([send('grpc', true), send('http-protobuf', true)]);
    const final = native ? pair.b : pair.a;
    await eventually(
      () =>
        last.every((probe) => final.accepted.some((e) => e.id === probe)) &&
        pair.a.accepted.length + pair.b.accepted.length >= sent.length + 6,
      10000,
      'post-change delivery',
    );
    const receipts = [...pair.a.accepted, ...pair.b.accepted].map((x) => x.id);
    expect(receipts.filter((x) => sent.includes(x)).sort()).toEqual([...sent].sort());
    expect(receipts).toHaveLength(sent.length + 6);
    trace('reconciled', { requests: sent.length, warmup: 6, receipts: receipts.length });
    const data = JSON.stringify({ strategy, events, connections: router.history }, null, 2);
    run.assertNoLeaks(data);
    writeFileSync(join(dirname(run.dir), 'rollout-' + strategy + '.json'), data + '\n', {
      mode: 0o600,
    });
  },
  285000,
);

describe('simulated deadline and command results', () => {
  beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
  afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
  });
  it.each([
    ['no-agent', 'MANAGED_INSTANCE_UNAVAILABLE', 0],
    ['offline', 'MANAGED_INSTANCE_UNAVAILABLE', 0],
    ['corrupt-document', 'UNREVIEWED_DOCUMENT', 0],
    ['aggregate-only', 'POLL_BUDGET_EXHAUSTED', 1],
    ['wrong-target', 'COMMAND_UNVERIFIED', 1],
    ['failed-invocation', 'COMMAND_UNVERIFIED', 1],
    ['wrong-revision', 'HOST_RESULT', 1],
  ] as const)('blocks SSM staging for %s', async (fault, reasonCode, issued) => {
    const t = await stageAttempt(fault);
    expect(t.result).toMatchObject({ status: 'BLOCKED', reasonCode });
    expect(t.issued).toBe(issued);
    expect(t.receipts).toHaveLength(0);
  });
  it('recovers a lost staging reply from an exact per-instance receipt with a single dispatch', async () => {
    const t = await stageAttempt('lost-ack');
    expect(t.result).toMatchObject({ status: 'SUCCEEDED', phase: 'STAGED' });
    expect(t.issued).toBe(1);
    expect(t.receipts).toHaveLength(1);
  });
  it.each(['instance-refresh', 'ssm'] as const)(
    'blocks %s on a 900-second drain budget with no idle evidence',
    async (strategy) => {
      const t = await failedDrain(strategy);
      expect(t.status).toMatchObject({ status: 'BLOCKED', reasonCode: 'DRAIN_TIMEOUT' });
      expect(t.pending).toMatchObject({ grantsState: 'BLOCKED', reasonCode: 'DRAIN_TIMEOUT' });
      expect(t.window).toMatchObject({ openedAt: t.start, deadline: t.start + 900 });
      expect(t.sampled).toHaveLength(89);
      expect(t.sampled.at(-1)).toBe(t.start + 890);
      expect(t.posted).toBe(0);
      expect(t.writer).toMatchObject({ state: 'RUNNING', revision: 'r0041' });
      expect(t.wal).toMatchObject({ disposition: 'OPEN' });
      expect(t.receipt).toBeUndefined();
      if (strategy === 'instance-refresh') {
        expect(t.decision).toMatchObject({ decision: 'ABANDON', gate: 'PRESERVE' });
        expect(t.beats[0]).toBe(t.start);
        expect(t.beats.at(-1)).toBeGreaterThanOrEqual(t.start + 840);
        expect(t.beats.slice(1).every((at, i) => at - t.beats[i]! <= 60)).toBe(true);
        expect(t.report?.RetainedHosts).toBe(1);
        expect(t.suspensions).toEqual(['ingress']);
      } else {
        expect(t.beats).toEqual([]);
        expect(t.decision).toBeUndefined();
        expect(t.suspensions).toEqual([]);
        expect(t.state).toBe('Standby');
      }
    },
    60000,
  );
});
