import { expect, it } from 'vitest';
import { journalDisposition, approvedParks } from '../../automation/shutdown.js';
import { boundMembers } from '../../automation/withdrawal.js';
import type { Interval } from '../../automation/readJournal.js';
import type { StartPermit } from '../../scripts/ubuntu/contract.js';
import type { GroupRow } from '../../automation/dispositions.js';
const permit = {
  revision: 'r0001',
  startId: 'start',
  instanceId: 'host',
  unit: 'collector',
  state: 'RUNNING',
  routes: ['main', 'a'],
  bootId: 'boot',
  routeGeneration: 1,
  processStart: '1',
  invocationId: 'invocation',
  challenge: 'challenge',
  graphDigest: 'graph',
  operationId: 'op',
  hostGeneration: 1,
  expiresAt: 1,
} satisfies StartPermit;
const queues: Interval['queues'] = (['main', 'a'] as const).flatMap((route) =>
  (['logs', 'metrics', 'traces'] as const).map((signal) => ({
    route,
    signal,
    admitted: '7',
    delivered: route === 'main' ? '7' : '5',
    pending: route === 'main' ? '0' : '2',
    itemDigest: '1'.repeat(64),
  })),
);
it('does not certify a writer disk for reuse while the journal reports a possible residual delivery', () => {
  const deliveredBatches = [{ ordinal: 0, items: 1, wrapperSha256: 'a'.repeat(64) }];
  const settled = queues.map((q) => ({
    ...q,
    delivered: '7',
    pending: '0',
    ...(q.route === 'a' && q.signal === 'logs' ? { deliveredBatches } : {}),
  }));
  expect(() => journalDisposition(permit, settled, ['a'])).toThrow('DELIVERY_REQUIRES_INSPECTION');
  expect(() => journalDisposition(permit, settled, [])).toThrow('DELIVERY_REQUIRES_INSPECTION');
});
it('matches every journaled queue including disabled work before permitting a disk disposition', () => {
  expect(journalDisposition(permit, queues, ['a'])).toEqual({
    parked: ['a'],
    disposition: 'PARKED',
  });
  expect(
    journalDisposition(
      permit,
      queues.map((q) => ({ ...q, delivered: '7', pending: '0' })),
      [],
    ),
  ).toEqual({ parked: [], disposition: 'CLEAN_EMPTY' });
  expect(() => journalDisposition(permit, queues.slice(1), ['a'])).toThrow();
  expect(() => journalDisposition(permit, queues, [])).toThrow();
  expect(() => journalDisposition(permit, [queues[1]!, ...queues.slice(1)], ['a'])).toThrow();
  expect(() =>
    journalDisposition(
      permit,
      queues.map((q) => ({ ...q, pending: '2' })),
      ['main', 'a'],
    ),
  ).toThrow('JOURNAL_MISMATCH');
});
it('never parks a balanced ClickHouse backlog even if main was mistakenly authorized', () => {
  expect(() =>
    journalDisposition(
      permit,
      queues.map((q) => ({ ...q, delivered: '5', pending: '2' })),
      ['main', 'a'],
    ),
  ).toThrow('DELIVERY_INCOMPLETE');
});
it('accepts only an explicit disable applying to an old writer', () => {
  const fence = {
    grantsState: 'OPEN' as const,
    revision: 'r0002',
    disabled: ['a' as const],
    approved: ['main' as const],
  };
  expect(approvedParks(permit, fence, ['a'], 'r0002')).toEqual(['a']);
  expect(approvedParks(permit, undefined, [], undefined)).toEqual([]);
  for (const patch of [
    { disabled: [] },
    { approved: ['main' as const, 'a' as const] },
    { grantsState: 'BLOCKED' as const },
  ]) {
    expect(() => approvedParks(permit, { ...fence, ...patch }, ['a'], 'r0002')).toThrow();
  }
  expect(() => approvedParks(permit, fence, ['main'], 'r0002')).toThrow();
  expect(() => approvedParks(permit, fence, ['a'], 'r0003')).toThrow();
});
it('binds every broker member to a recent independently proven start and rejects a replaced owner', () => {
  const row = {
    partition: 0,
    memberId: 'm',
    ownerInstanceId: 'host',
    ownerStartId: 'start',
    ownerEpoch: 1,
    ownerVerifiedAt: 96,
  } as GroupRow;
  const observed = [{ partition: 0, memberId: 'm' }];
  expect([...boundMembers([row], observed, ['m'], [permit], 'main', 100)]).toEqual([['m', 'host']]);
  for (const patch of [
    { ownerStartId: 'other' },
    { ownerVerifiedAt: 1 },
    { memberId: 'other' },
    { ownerEpoch: 0 },
  ])
    expect(() =>
      boundMembers([{ ...row, ...patch }], observed, ['m'], [permit], 'main', 100),
    ).toThrow();
  expect(() => boundMembers([row], observed, ['m', 'extra'], [permit], 'main', 100)).toThrow();
  expect(() => boundMembers([row], observed, ['m'], [permit], 'b', 100)).toThrow();
  expect(() =>
    boundMembers([row], observed, ['m'], [{ ...permit, state: 'STOPPING' }], 'main', 100),
  ).toThrow();
});
