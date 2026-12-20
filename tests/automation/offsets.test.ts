import { it, expect, vi } from 'vitest';
import { validateGroup } from '../../automation/broker.js';
import {
  verifyProvenance,
  requireInitial,
  confirmSeed,
  advanced,
} from '../../automation/offsets.js';
import type { Installed } from '../../automation/configureInventory.js';
import type { KafkaSample } from '../../automation/kafka.js';
import { groupIds } from '../../automation/withdrawal.js';
const clusterArn = 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/otel-example/abcd';
const scope = {
  id: 'example',
  region: 'ap-southeast-2',
  account: '111122223333',
  mode: 'msk',
  clusterArn,
  mskDestinations: { main: 'primary', a: 'tenant-a', b: 'tenant-b' },
  buffer: { durability: 'msk', partitions: 2 },
} as Installed;
const groups = groupIds('example', ['main', 'a', 'b']).map((g) => ({
  group: g.group,
  topicId: g.signal,
  partitions: [
    { partition: 0, start: '0' },
    { partition: 1, start: '5' },
  ],
}));
const evidence = {
  schemaVersion: 1,
  deploymentId: 'example',
  region: scope.region,
  account: scope.account,
  clusterArn,
  revision: 'r0001',
  expiresAt: 505,
  groups,
};
const seed = groups[0]!;
it.each([
  { main: 'primary' },
  { main: 'primary', a: 'tenant-a' },
  { main: 'primary', b: 'tenant-b' },
  { main: 'primary', a: 'tenant-a', b: 'tenant-b' },
])(
  'binds every provisioned route and no absent destination to first-use approval %j',
  (mskDestinations) => {
    const s = { ...scope, mskDestinations };
    const desired = groups.filter((g) => Object.hasOwn(mskDestinations, g.group.split('.')[1]!));
    const verify = (items: typeof groups) =>
      verifyProvenance(s, 'r0001', { ...evidence, groups: items }, 100);
    expect(verify(desired.toReversed())).toEqual(desired);
    const extra = groups.find((g) => !desired.includes(g)) ?? seed;
    expect(() => verify(desired.slice(0, -1))).toThrow();
    expect(() => verify([...desired, extra])).toThrow();
    expect(() => verify([...desired.slice(0, -1), extra])).toThrow();
    expect(() => verify([...desired.slice(0, -1), seed])).toThrow();
    vi.stubEnv('MSK_DESTINATIONS', JSON.stringify(mskDestinations));
    try {
      for (const { group } of groups) {
        const read = () => validateGroup(s, { schemaVersion: 1, deploymentId: s.id, group });
        if (desired.some((g) => g.group === group)) expect(read()).toBe(group);
        else expect(read).toThrow('GROUP_DENIED');
      }
    } finally {
      vi.unstubAllEnvs();
    }
  },
);
it('refuses ambiguous or unbound provisioned destinations', () => {
  for (const mskDestinations of [
    undefined,
    {},
    { a: 'tenant-a' },
    { main: 'primary', a: 'primary', b: 'tenant-b' },
    { ...scope.mskDestinations, unknown: 'x' },
  ]) {
    expect(() =>
      verifyProvenance({ ...scope, mskDestinations } as Installed, 'r0001', evidence, 100),
    ).toThrow();
  }
});
const sample: KafkaSample = {
  deploymentId: 'example',
  clusterArn,
  topic: 'example.metrics',
  topicId: 'metrics',
  group: seed.group,
  observedAt: 90,
  state: 'Dead',
  members: [],
  partitions: seed.partitions.map(({ partition, start }) => ({
    partition,
    logStartOffset: start,
    logEndOffset: start,
    committedNextOffset: null,
  })),
};
it('requires all nine exact groups and every partition including disabled destinations and idle offsets', () => {
  expect(verifyProvenance(scope, 'r0001', evidence, 100)).toHaveLength(9);
  for (const patch of [
    { groups: groups.slice(1) },
    { groups: [seed, ...groups.slice(0, 8)] },
    { revision: 'r0041' },
    { expiresAt: 100 },
    { groups: [{ ...seed, partitions: seed.partitions.slice(0, 1) }, ...groups.slice(1)] },
    { clusterArn: 'changed' },
    { groups: [{ ...seed, topicId: 'other' }, ...groups.slice(1)] },
  ])
    expect(() => verifyProvenance(scope, 'r0001', { ...evidence, ...patch }, 100)).toThrow();
});
it('requires proved first use then independent readback of each initialized position', () => {
  expect(() => requireInitial(scope, seed, sample, 100)).not.toThrow();
  const proof = {
    ...sample,
    state: 'Empty' as const,
    partitions: sample.partitions.map((p) => ({ ...p, committedNextOffset: p.logStartOffset })),
  };
  expect(() => requireInitial(scope, seed, proof, 100)).toThrow();
  expect(confirmSeed(scope, seed, proof, 100)).toEqual([]);
  expect(
    confirmSeed(
      scope,
      seed,
      { ...proof, partitions: [proof.partitions[0]!, sample.partitions[1]!] },
      100,
    ),
  ).toEqual([1]);
  expect(() => confirmSeed(scope, seed, { ...proof, topicId: 'different' }, 100)).toThrow();
  expect(() => confirmSeed(scope, seed, { ...proof, observedAt: 1 }, 100)).toThrow();
  expect(() => confirmSeed(scope, seed, { ...proof, members: ['unknown'] }, 100)).toThrow();
});
it('requires progress only on busy active partitions, even above Number.MAX_SAFE_INTEGER', () => {
  const x = {
    at: 80,
    identity: 'v',
    positions: [['9007199254740993', '9007199254740994'] as const, ['10', '10'] as const],
  };
  const y = {
    ...x,
    at: 91,
    positions: [['9007199254740994', '9007199254740995'] as const, ['10', '10'] as const],
  };
  expect(advanced(x, y, 100)).toBe(true);
  for (const patch of [
    { at: 82 },
    { identity: 'new' },
    { positions: x.positions },
    { positions: [y.positions[0]!] },
  ])
    expect(advanced(x, { ...y, ...patch }, 100)).toBe(false);
});
