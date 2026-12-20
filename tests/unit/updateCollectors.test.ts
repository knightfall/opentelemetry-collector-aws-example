import { expect, it } from 'vitest';
import {
  capacityPlan,
  checkAbsence,
  confirmMembership,
  startedActivity,
  type FleetState,
  type Member,
} from '../../automation/fleet-state.js';
import { classifyStandby } from '../../automation/standby.js';
const zones = ['zone-a', 'zone-b', 'zone-c'];
function host(i: number, zone: string): Member {
  return {
    id: 'i-' + String(i).padStart(17, '0'),
    zone,
    state: 'InService',
    healthy: true,
    template: 'lt-original',
    version: 1,
  };
}
const members = zones.map((az, index) => host(index + 1, az)),
  spares = zones.map((az, i) => host(i + 4, az));
const base: FleetState = {
  name: 'group',
  role: 'ingress',
  min: 3,
  desired: 3,
  max: 6,
  zones,
  suspended: [],
  template: { id: 'lt-original', version: 1 },
  members,
};
const surge = { ...base, desired: 6, suspended: ['AZRebalance'], members: [...members, ...spares] };
const target = members[0]!;
it('requires planned zonal and aggregate headroom for every original host absence', () => {
  expect(capacityPlan(base)).toBe(6);
  expect(() => capacityPlan({ ...base, max: 5 })).toThrow();
  expect(() => checkAbsence(surge, target.id)).not.toThrow();
  const wrong = {
    ...surge,
    members: [...members, ...spares.map((s) => ({ ...s, zone: 'zone-a' }))],
  };
  expect(() => checkAbsence(wrong, members[1]!.id)).toThrow();
  expect(() => checkAbsence({ ...base, suspended: ['AZRebalance'] }, target.id)).toThrow();
  expect(capacityPlan({ ...surge, min: 3 })).toBe(6);
});
it('detects independent scaling changes, identity drift and unauthorized excess', () => {
  expect(() => confirmMembership(surge, members, spares)).not.toThrow();
  for (const patch of [
    { desired: 5 },
    { members: [...spares, ...spares] },
    { members: [...members, ...spares.slice(1), host(7, 'zone-a')] },
    { members: [...members, ...spares.map((p) => ({ ...p, zone: 'zone-a' }))] },
  ])
    expect(() => confirmMembership({ ...surge, ...patch }, members, spares)).toThrow();
});
it('reconciles a lost EnterStandby acknowledgement by process state and the exact desired adjustment', () => {
  const isolated = {
    ...surge,
    desired: 5,
    members: surge.members.map((m) => (m.id === target.id ? { ...m, state: 'Standby' } : m)),
  };
  expect(classifyStandby(surge, surge, target.id, true)).toBe('waiting');
  expect(classifyStandby(surge, isolated, target.id, true)).toBe('confirmed');
  expect(classifyStandby(isolated, surge, target.id, false)).toBe('confirmed');
  expect(() => classifyStandby(surge, { ...isolated, desired: 4 }, target.id, true)).toThrow();
  expect(() =>
    classifyStandby(surge, { ...isolated, members: isolated.members.slice(1) }, target.id, true),
  ).toThrow();
});
it('correlates a spare with one successful owned launch activity, refusing an unrelated response', () => {
  const activity = {
    id: 'activity',
    instance: spares[0]!.id,
    at: 110,
    state: 'Successful',
    kind: 'launch',
  };
  expect(startedActivity([activity], spares[0]!.id, 'launch', 100)).toBe('activity');
  expect(() => startedActivity([activity, activity], spares[0]!.id, 'launch', 100)).toThrow();
  expect(startedActivity([activity], target.id, 'launch', 100)).toBeNull();
  expect(startedActivity([activity], spares[0]!.id, 'launch', 300)).toBeNull();
});
import { checkReservation, newMembers, launchReceipts } from '../../automation/capacity.js';
import { sourceDisk, staged, handoff } from '../../automation/updateCollectors.js';
import type { HostInspection, StartPermit } from '../../scripts/ubuntu/contract.js';
const reservation = {
  base,
  spares,
  previous: 'r0041',
  capacity: 6,
  activities: ['a', 'b', 'c'],
  suspendedByUs: true,
  reservedAt: 100,
  revision: 'r0042',
};
it('verifies the exact zonal surge, ownership and the existing process state before any host changes', () => {
  expect(newMembers({ ...base, suspended: ['AZRebalance'] }, surge, 6)).toEqual(spares);
  expect(() => checkReservation(reservation, surge)).not.toThrow();
  for (const change of [
    { capacity: 5 },
    { suspendedByUs: false },
    { activities: ['a', 'a', 'b'] },
    { spares: spares.slice(1) },
  ])
    expect(() => checkReservation({ ...reservation, ...change }, surge)).toThrow();
  const events = spares.map((m, i) => ({
    instance: m.id,
    id: reservation.activities[i]!,
    kind: 'launch',
    state: 'Successful',
    at: 110,
  }));
  expect(launchReceipts(spares, events, 100)).toEqual(reservation.activities);
  expect(launchReceipts(spares, events.slice(1), 100)).toBeNull();
  expect(() =>
    launchReceipts(spares, [...events, { ...events[0]!, kind: 'terminate' }], 100),
  ).toThrow();
});
const old = {
  instanceId: target.id,
  unit: 'collector',
  bootId: 'boot',
  startId: 'start',
  invocationId: 'invocation',
  processStart: '1234',
  hostGeneration: 1,
  operationId: 'prior',
  state: 'RUNNING',
  expiresAt: 110,
  routeGeneration: 1,
  volumeId: 'vol-old',
  filesystemUuid: 'uuid',
  revision: 'r0041',
  graphDigest: 'old',
  routes: ['main', 'a'],
  challenge: 'used',
} as const satisfies StartPermit;
const candidate = {
  revision: 'r0042',
  routes: ['main' as const],
  graphDigest: 'new',
  schema: 'schema',
};
const running: HostInspection = {
  bootId: old.bootId,
  sampledAt: 199,
  admission: true,
  forwarder: { state: 'ABSENT' },
  collector: {
    state: 'RUNNING',
    startId: old.startId,
    invocationId: old.invocationId,
    processStart: old.processStart,
    runningRevision: old.revision,
    installedRevision: old.revision,
    runningGraphDigest: old.graphDigest,
    runningRoutes: old.routes,
    ready: true,
    stagedRevision: candidate.revision,
    graphDigest: candidate.graphDigest,
    challenge: 'd'.repeat(64),
    routes: candidate.routes,
  },
};
it('proves staging left the predecessor running while pinning the candidate digest, routes and challenge', () => {
  expect(() => staged(running, old, candidate, 200)).not.toThrow();
  for (const patch of [
    { processStart: 'changed' },
    { installedRevision: 'other' },
    { runningGraphDigest: 'new' },
    { routes: ['a' as const] },
    { challenge: '' },
    { graphDigest: 'other' },
  ])
    expect(() =>
      staged({ ...running, collector: { ...running.collector, ...patch } }, old, candidate, 200),
    ).toThrow();
  expect(() => staged(running, old, candidate, 300)).toThrow();
});
it('binds each drain to the actual start and requires a new boot, volume and filesystem after parking', () => {
  const proof = {
    instanceId: target.id,
    operationId: 'test',
    startId: old.startId,
    revision: old.revision,
    role: 'ingress' as const,
    disposition: 'PARKED' as const,
    journalDigest: 'journal',
    volumeId: old.volumeId,
    at: 199,
    gateDigest: 'p',
  };
  expect(handoff(proof, old, 'test', 'ingress', 190)).toBe('PARKED');
  for (const patch of [
    { startId: 'other' },
    { at: 100 },
    { volumeId: 'vol-other' },
    { journalDigest: '' },
  ])
    expect(() => handoff({ ...proof, ...patch }, old, 'test', 'ingress', 190)).toThrow();
  const fresh = {
    ...running,
    bootId: 'next',
    admission: false,
    mount: {
      volumeId: 'vol-new',
      filesystemUuid: 'new',
      bootId: 'next',
      writable: true,
      creation: 'COMPLETE',
    },
  } as HostInspection;
  expect(() => sourceDisk(old, fresh, true)).not.toThrow();
  expect(() => sourceDisk(old, fresh, false)).toThrow();
  for (const patch of [
    { volumeId: old.volumeId },
    { filesystemUuid: old.filesystemUuid },
    { bootId: old.bootId },
    { writable: false },
  ])
    expect(() =>
      sourceDisk(old, { ...fresh, mount: { ...fresh.mount!, ...patch } }, true),
    ).toThrow();
});
import { reverseOrder } from '../../automation/updateCollectors.js';
it('reverses only a contiguous, fully evidenced prefix of the original host batch', () => {
  const subset = members.slice(0, 2);
  expect(reverseOrder({ ...reservation, changed: subset.map((m) => m.id) })).toEqual(
    [...subset].reverse(),
  );
  expect(reverseOrder({ ...reservation, changed: [] })).toEqual([]);
  expect(() => reverseOrder({ ...reservation, changed: [members[2]!.id] })).toThrow();
  expect(() =>
    reverseOrder({ ...reservation, changed: [members[0]!.id, members[0]!.id] }),
  ).toThrow();
});
