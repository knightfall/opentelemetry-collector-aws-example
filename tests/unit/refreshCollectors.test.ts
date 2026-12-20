import { expect, it } from 'vitest';
import {
  adoptRefresh,
  previousRefreshes,
  preferences,
  refreshRequest,
  replacementInventory,
} from '../../automation/refresh-native.js';
import type { FleetState, Member } from '../../automation/fleet-state.js';
const zones = ['az1', 'az2', 'az3'];
const template = { id: 'lt-0123456789abcdef0', version: 11 },
  next = { ...template, version: 12 };
const original: Member[] = zones.map((zone, i) => ({
  zone,
  id: 'i-' + String(i + 1).padStart(17, '0'),
  state: 'InService',
  healthy: true,
  template: template.id,
  version: 11,
}));
const base: FleetState = {
  name: 'otel-example-ingress',
  role: 'ingress',
  min: 3,
  desired: 3,
  max: 6,
  zones,
  suspended: [],
  template,
  members: original,
};
const request = refreshRequest(base, next);
const current = {
  ...request,
  InstanceRefreshId: 'new',
  Status: 'InProgress' as const,
  StartTime: new Date(101000),
};
const last = {
  ...current,
  InstanceRefreshId: 'last',
  Status: 'Successful' as const,
  StartTime: new Date(50000),
  EndTime: new Date(80000),
};
it('pins a numbered launch-first replacement, including a one-host canary and no unapproved rollback', () => {
  expect(request).toMatchObject({
    Strategy: 'Rolling',
    DesiredConfiguration: { LaunchTemplate: { LaunchTemplateId: template.id, Version: '12' } },
    Preferences: {
      MinHealthyPercentage: 100,
      MaxHealthyPercentage: 100,
      InstanceWarmup: 180,
      CheckpointDelay: 300,
      CheckpointPercentages: [33, 100],
      SkipMatching: true,
      AutoRollback: false,
    },
  });
  expect(preferences(9).CheckpointPercentages).toEqual([11, 100]);
  for (const n of [0, 1, 2, 101]) expect(() => preferences(n)).toThrow();
  expect(() => refreshRequest(base, template)).toThrow();
  expect(() => refreshRequest({ ...base, max: base.desired }, next)).toThrow();
});
it('adopts only the exact single new refresh after a lost reply', () => {
  const previous = previousRefreshes([last], base.name);
  expect(() => previousRefreshes([current], base.name)).toThrow();
  expect(adoptRefresh([last], request, previous, 100)).toBeNull();
  expect(adoptRefresh([current, last], request, previous, 100)).toMatchObject({ id: 'new' });
  expect(() => adoptRefresh([current, last], request, previous, 100, 'unexpected')).toThrow();
  expect(() =>
    adoptRefresh([current, { ...current, InstanceRefreshId: 'another' }], request, previous, 100),
  ).toThrow();
  for (const patch of [
    { Status: 'Cancelled' as const },
    { StartTime: new Date(20000) },
    {
      DesiredConfiguration: {
        LaunchTemplate: { LaunchTemplateId: template.id, Version: '$Latest' },
      },
    },
    { Preferences: { ...request.Preferences, AutoRollback: true } },
    { Preferences: { ...request.Preferences, MaxHealthyPercentage: 150 } },
  ]) {
    expect(() => adoptRefresh([{ ...current, ...patch }], request, previous, 100)).toThrow();
  }
});
it('blocks a skipped checkpoint until the previous replacement, retirement and surviving zones are verified', () => {
  const first = { ...original[0]!, id: 'first', version: 12 },
    second = { ...original[1]!, id: 'second', version: 12 };
  const arrival = { ...base, members: [...original, { ...first, state: 'Pending:Wait' }] };
  expect(replacementInventory(base, arrival, next, [], []).added).toHaveLength(1);
  const view = { ...base, members: [first, ...original.slice(1), second] };
  expect(() => replacementInventory(base, view, next, [], [])).toThrow();
  expect(replacementInventory(base, view, next, [first.id], []).missing).toEqual([original[0]]);
  expect(() => replacementInventory(base, view, next, ['unseen'], [])).toThrow();
  expect(() =>
    replacementInventory(
      base,
      { ...base, members: [{ ...first, zone: 'az2' }, ...original.slice(1)] },
      next,
      [],
      [],
    ),
  ).toThrow();
  expect(() => replacementInventory(base, arrival, next, [], [original[0]!.id])).toThrow();
});
