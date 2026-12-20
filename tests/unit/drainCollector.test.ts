import { expect, it } from 'vitest';
import type { Destination, HostInspection, StartPermit } from '../../scripts/ubuntu/contract.js';
import { journalDisposition } from '../../automation/shutdown.js';
import { ingressWindow, exited, targetsProven } from '../../automation/drain.js';
const id = 'i-0123456789abcdef0';
const permit: StartPermit = {
  instanceId: id,
  unit: 'collector',
  startId: 'one',
  state: 'RUNNING',
  operationId: 'release',
  hostGeneration: 1,
  routeGeneration: 1,
  bootId: 'boot',
  challenge: 'challenge',
  revision: 'r0001',
  graphDigest: 'graph',
  invocationId: 'invocation',
  processStart: '1234',
  routes: ['main', 'a'],
  expiresAt: 20,
};
function sample(time: number, parked = false): HostInspection {
  const queue = (destination: Destination) =>
    (['logs', 'traces', 'metrics'] as const).map((signal) => ({
      signal,
      destination,
      capacityBytes: 100,
      pendingBytes: destination === 'a' && parked ? 12 : 0,
      inFlight: 0,
      failures: 0,
    }));
  return {
    bootId: 'boot',
    sampledAt: time,
    collector: {
      state: 'RUNNING',
      runningRevision: 'r0001',
      invocationId: 'invocation',
      processStart: '1234',
      startId: 'one',
      graphDigest: 'graph',
      routes: ['main', 'a'],
    },
    forwarder: { state: 'ABSENT' },
    drain: {
      activeConnections: 0,
      uptime: time,
      accepted: 4,
      refused: 0,
      queues: [...queue('main'), ...queue('a')],
    },
  };
}
it('requires three separated fresh samples covering all routes and signal queues', () => {
  expect(
    ingressWindow('ebs', permit, [sample(100), sample(110), sample(120)], [], 125).parked,
  ).toEqual([]);
  expect(() =>
    ingressWindow('ebs', permit, [sample(100), sample(109), sample(120)], [], 125),
  ).toThrow();
  for (const patch of [
    { activeConnections: 1 },
    { accepted: 6 },
    { refused: null },
    { uptime: 1 },
    { queues: [] },
  ]) {
    const changed = sample(120);
    Object.assign(changed.drain!, patch);
    expect(() =>
      ingressWindow('ebs', permit, [sample(100), sample(110), changed], [], 125),
    ).toThrow();
  }
  for (const patch of [
    { invocationId: 'next' },
    { startId: 'different' },
    { runningRevision: 'r1111' },
  ]) {
    const changed = sample(120);
    Object.assign(changed.collector, patch);
    expect(() =>
      ingressWindow('ebs', permit, [sample(100), sample(110), changed], [], 125),
    ).toThrow();
  }
});
it('keeps disabled work parked and refuses to report delivery to a live route with backlog', () => {
  const samples = [sample(100, true), sample(110, true), sample(120, true)];
  expect(() => ingressWindow('ebs', permit, samples, [], 120)).toThrow();
  expect(ingressWindow('ebs', permit, samples, ['a'], 120).parked).toEqual(['a']);
  expect(() => ingressWindow('ebs', permit, samples, ['main'], 120)).toThrow();
});
it('requires observed death, clean exit and a sealed sender for producer or consumer workers', () => {
  const done = sample(120);
  done.collector = {
    state: 'STOPPED',
    listeners: [],
    queuedJob: false,
    lastStoppedRevision: 'r0001',
    cleanExit: true,
  };
  expect(() => exited(done, permit, false)).not.toThrow();
  expect(() => exited(done, permit, true)).toThrow();
  done.drain!.sender = {
    generation: 'invocation',
    startId: 'one',
    handshake: true,
    sequence: 5,
    gap: false,
    sealed: true,
    admitted: 1,
    refused: 0,
    acknowledged: 1,
    rejected: 0,
    unknown: 0,
    outstanding: 0,
    oldestUnsettledSeconds: 0,
  };
  expect(() => exited(done, permit, true)).not.toThrow();
  done.drain!.sender.unknown = 1;
  expect(() => exited(done, permit, true)).toThrow();
  done.collector.cleanExit = false;
  expect(() => exited(done, permit, false)).toThrow();
});
it('requires both exact OTLP targets to confirm NotRegistered, never merely unhealthy', () => {
  const targets = [4317, 4318].map((port) => ({
    id,
    port,
    state: 'unused',
    reason: 'Target.NotRegistered',
  }));
  expect(targetsProven(targets, id, false)).toBe(true);
  expect(targetsProven(targets.slice(0, 1), id, false)).toBe(false);
  expect(
    targetsProven([targets[0]!, { ...targets[1]!, reason: 'Target.NotInUse' }], id, false),
  ).toBe(false);
  expect(
    targetsProven(
      targets.map((t) => ({ ...t, state: 'unhealthy' })),
      id,
      false,
    ),
  ).toBe(false);
});

it('lets a permitted parked queue finish before or during shutdown', () => {
  const window = ingressWindow(
    'ebs',
    permit,
    [sample(100, true), sample(110), sample(120)],
    ['a'],
    120,
  );
  expect(window.parked).toEqual([]);
  const final = permit.routes.flatMap((route) =>
    (['logs', 'traces', 'metrics'] as const).map((signal) => ({
      route,
      signal,
      admitted: '1',
      delivered: '1',
      pending: '0',
      itemDigest: 'a'.repeat(64),
    })),
  );
  expect(journalDisposition(permit, final, ['a'])).toEqual({
    parked: [],
    disposition: 'CLEAN_EMPTY',
  });
  const waiting = final.map((item) =>
    item.route === 'a' ? { ...item, delivered: '0', pending: '1' } : item,
  );
  expect(() => journalDisposition(permit, waiting, window.parked)).toThrow('DELIVERY_INCOMPLETE');
  expect(journalDisposition(permit, waiting, ['a'])).toEqual({
    parked: ['a'],
    disposition: 'PARKED',
  });
});
