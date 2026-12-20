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
