import { it, expect } from 'vitest';
import { validateInterval, journalRequest } from '../../automation/readJournal.js';
const query = {
  schemaVersion: 1 as const,
  deploymentId: 'example',
  operationId: 'release',
  sourceVolumeId: 'vol-1234567890abcdef0',
  volumeId: 'vol-1234567890abcdef0',
  startId: 'startup',
  queueGeneration: 3,
};
const response = {
  ...query,
  writerFenced: true,
  from: '1',
  through: '6',
  complete: true,
  gaps: 0,
  unknown: 0,
  permanent: 0,
  digest: 'a'.repeat(64),
  queues: [
    {
      route: 'main',
      signal: 'logs',
      admitted: '12',
      delivered: '7',
      pending: '5',
      itemDigest: 'b'.repeat(64),
    },
  ],
};
it('bounds independently confirmed whole dispatched batches on the original writer only', () => {
  const batch = { ordinal: 1, items: 4, wrapperSha256: '9'.repeat(64) };
  const sample = (deliveredBatches: object[]) => ({
    ...response,
    queues: [{ ...response.queues[0], deliveredBatches }],
  });
  expect(validateInterval(query, sample([batch])).queues[0]?.deliveredBatches).toEqual([batch]);
  for (const bad of [
    [],
    [batch, batch],
    [batch, { ...batch, ordinal: 0, items: 1 }],
    [{ ...batch, items: 8 }],
    [{ ...batch, items: 0 }],
    [{ ...batch, wrapperSha256: 'bad' }],
    [{ ...batch, ordinal: 1.5 }],
    Array.from({ length: 65 }, (_, ordinal) => ({ ...batch, ordinal, items: 1 })),
  ])
    expect(() => validateInterval(query, sample(bad))).toThrow();
  const replay = { ...query, volumeId: 'vol-2234567890abcdef0' };
  expect(() => validateInterval(replay, { ...sample([batch]), ...replay })).toThrow();
});
it('requires an independently complete interval, matching lineage and a balanced count', () => {
  expect(validateInterval(query, response).queues[0]?.pending).toBe('5');
  for (const change of [
    { writerFenced: false },
    { volumeId: 'vol-00000000000000000' },
    { unknown: 1 },
    { complete: false },
    { gaps: 1 },
    { through: '0' },
    { queues: [...response.queues, ...response.queues] },
    { queues: [{ ...response.queues[0], delivered: '14' }] },
    { queues: [{ ...response.queues[0], neverWritten: true }] },
  ]) {
    expect(() => validateInterval(query, { ...response, ...change })).toThrow();
  }
  expect(journalRequest.safeParse({ ...query, url: 'https://evil.invalid' }).success).toBe(false);
});
