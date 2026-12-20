import { expect, it } from 'vitest';
import { classify, runProbes } from './probes.js';
import { withEmulator } from './server.js';
import { readFile } from 'node:fs/promises';

it('never counts an unsupported response or a missing state change as coverage', async () => {
  expect(await classify(() => Promise.reject({ $metadata: { httpStatusCode: 501 } }))).toBe(
    'unsupported',
  );
  expect(await classify(async () => false)).toBe('missing-effect');
  await expect(runProbes('https://s3.us-east-1.amazonaws.com')).rejects.toThrow(
    'LOCAL_ENDPOINT_REQUIRED',
  );
});

for (const engine of ['aws', 'ministack'] as const) {
  it(
    'checks ' + engine + ' against the versioned matrix with disposable local state',
    async () => {
      const expected = JSON.parse(
        await readFile('tests/fixtures/capabilities.json', 'utf8'),
      ) as Record<string, unknown>;
      const actual = await withEmulator(engine, runProbes);
      expect(actual).toEqual(expected[engine]);
    },
    90_000,
  );
}
