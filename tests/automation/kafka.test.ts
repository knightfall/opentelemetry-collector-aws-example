import { expect, it } from 'vitest';
import { eligibleInitialOffsets, initialize } from '../../automation/initializeOffsets.js';
import { assertWithdrawal, validateOffsets, type KafkaSample } from '../../automation/kafka.js';
import type { GroupRow } from '../../automation/dispositions.js';

const key = {
  deploymentId: 'example',
  topic: 'example.traces',
  topicId: 'topicid',
  clusterArn: 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/otel-example/abcd',
  group: 'example.a.traces',
};
const base: KafkaSample = {
  ...key,
  observedAt: 100,
  state: 'Empty',
  members: [],
  partitions: [{ partition: 0, logStartOffset: '0', logEndOffset: '0', committedNextOffset: '0' }],
};
const row: GroupRow = {
  ...key,
  routeGeneration: 1,
  partition: 0,
  established: true,
  expectedNextOffset: '0',
};
const seed = {
  schemaVersion: 1 as const,
  deploymentId: 'example',
  group: key.group,
  topicId: key.topicId,
  operationId: 'op',
  partitions: [{ partition: 0, start: '0' }],
};
const absent: KafkaSample = {
  ...base,
  state: 'Dead',
  partitions: [{ ...base.partitions[0]!, committedNextOffset: null }],
};
it('distinguishes an authorized empty first offset from expired historical state', () => {
  expect(eligibleInitialOffsets(absent, seed)).toEqual([{ partition: 0, offset: 0n }]);
  expect(eligibleInitialOffsets(base, seed)).toEqual([]);
  expect(() => validateOffsets(absent, [row], 101)).toThrow();
  expect(() => eligibleInitialOffsets({ ...absent, members: ['live'] }, seed)).toThrow();
  expect(() => eligibleInitialOffsets({ ...base, topicId: 'other' }, seed)).toThrow();
  expect(() =>
    eligibleInitialOffsets(absent, { ...seed, partitions: [{ partition: 0, start: '1' }] }),
  ).toThrow();
});
it('adopts successful partitions after a lost write and never repeats them', async () => {
  const snapshot = {
    ...base,
    partitions: [...base.partitions, { ...absent.partitions[0]!, partition: 1 }],
  };
  const request = { ...seed, partitions: [...seed.partitions, { partition: 1, start: '0' }] };
  const calls: unknown[] = [];
  const initial = await initialize(snapshot, request, async (command) => {
    calls.push(command);
  });
  expect(initial.submitted).toEqual([1]);
  expect(calls).toHaveLength(1);
  const complete = {
    ...base,
    partitions: [...base.partitions, { ...base.partitions[0]!, partition: 1 }],
  };
  expect(
    (
      await initialize(complete, request, async () => {
        throw new Error();
      })
    ).submitted,
  ).toEqual([]);
});
it('refuses truncation, topic replacement, missed partitions and offsets past the end', () => {
  expect(validateOffsets(base, [row], 101)[0]).toMatchObject({ expectedNextOffset: '0' });
  for (const partition of [
    { logStartOffset: '1' },
    { committedNextOffset: '1' },
    { committedNextOffset: null },
    { partition: 1 },
  ]) {
    expect(() =>
      validateOffsets(
        { ...base, partitions: [{ ...base.partitions[0]!, ...partition }] },
        [row],
        101,
      ),
    ).toThrow();
  }
  expect(() => validateOffsets({ ...base, topicId: 'other' }, [row], 101)).toThrow();
  expect(() => validateOffsets(base, [row], 116)).toThrow();
  const huge = '9007199254740994';
  expect(() =>
    validateOffsets(
      {
        ...base,
        partitions: [
          {
            partition: 0,
            logStartOffset: '9007199254740993',
            logEndOffset: huge,
            committedNextOffset: huge,
          },
        ],
      },
      [{ ...row, expectedNextOffset: '9007199254740992' }],
      101,
    ),
  ).toThrow();
});
it('requires two direct stable observations before closing or accepting a handoff', () => {
  const later = { ...base, observedAt: 110 };
  expect(() => assertWithdrawal(base, later, [row], 'old', new Set(), true, 111)).not.toThrow();
  expect(() => assertWithdrawal(base, later, [row], 'old', new Set(), false, 111)).toThrow();
  expect(() =>
    assertWithdrawal(base, { ...later, observedAt: 109 }, [row], 'old', new Set(), true, 111),
  ).toThrow();
  const active: KafkaSample = {
    ...base,
    state: 'Stable',
    members: ['peer'],
    partitions: [{ ...base.partitions[0]!, logEndOffset: '4', memberId: 'peer' }],
  };
  expect(() =>
    assertWithdrawal(
      active,
      { ...active, observedAt: 110 },
      [row],
      'old',
      new Set(['peer']),
      false,
      111,
    ),
  ).toThrow();
  const progressed = {
    ...active,
    observedAt: 110,
    partitions: [{ ...active.partitions[0]!, committedNextOffset: '1' }],
  };
  expect(() =>
    assertWithdrawal(active, progressed, [row], 'old', new Set(['peer']), false, 111),
  ).not.toThrow();
  expect(() =>
    assertWithdrawal(active, progressed, [row], 'peer', new Set(['peer']), false, 111),
  ).toThrow();
});
