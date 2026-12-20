import { gzipSync } from 'node:zlib';
import { expect, it } from 'vitest';
import { syntheticProbe } from '../../collector/schema/probe.js';
import { parseBase, readUrl } from '../../collector/forwarder/url.js';
import { relay, type UpstreamResponse } from '../../collector/forwarder/relay.js';
import { countItems, safeSuccess } from '../../collector/forwarder/protobuf.js';

const policy = { allowedHost: 'url.example.invalid', port: 443, destinationId: 'a-tenant-1' };
const target = parseBase(
  'https://name:p%40ss@url.example.invalid/t%2Fnant/?key=fake&key=again',
  policy,
  'a',
);
const fixture = syntheticProbe('a'.repeat(32), Date.now());

it('reads only the approved SecureString selector and preserves escapes and query ordering', async () => {
  expect(target.path('logs')).toBe('/t%2Fnant/v1/logs?key=fake&key=again');
  expect(target.headers.authorization).toBe('Basic ' + Buffer.from('name:p@ss').toString('base64'));
  const name = '/otel/example/otlp-url';
  const read = async (input: { Name: string; WithDecryption: true }) => {
    expect(input).toEqual({ Name: name + ':7', WithDecryption: true });
    return {
      Name: name,
      Version: 7,
      Type: 'SecureString',
      Value: 'https://url.example.invalid/tenant?key=fake',
    };
  };
  const base = await readUrl({ parameterName: name, parameterVersion: 7 }, policy, read);
  expect(base.path('logs')).toBe('/tenant/v1/logs?key=fake');
  await expect(
    readUrl({ parameterName: name, parameterVersion: 7 }, policy, async () => ({
      ...(await read({ Name: name + ':7', WithDecryption: true })),
      Version: 8,
    })),
  ).rejects.toThrow();
});

it.each([
  'http://url.example.invalid/tenant',
  'https://url.example.invalid/v1/logs',
  'https://url.example.invalid/tenant#fragment',
  'https://url.example.invalid:8443/tenant',
  'https://url.example.invalid/tenant/../new',
  'https://url.example.invalid/tenant%0d%0a',
  'https://url.example.invalid/tenant?x=%GG',
  'https://url.example.invalid',
  'https://name:secure@bad@url.example.invalid/',
  'https://url.example.invalid\\@wrong.invalid/x',
  'https://url.example.invalid.evil.invalid/secret',
  'https://url.example.invalid/tenant/v1%2Fmetrics',
])('denies an ambiguous protected base %#', (url) => {
  expect(() => parseBase(url, policy, 'a')).toThrow('Invalid destination URL');
});

it('counts actual submitted OTLP records and rebuilds a bounded partial success', () => {
  expect(countItems('logs', fixture.logs)).toBe(1);
  expect(countItems('metrics', fixture.metrics)).toBe(5);
  expect(countItems('traces', fixture.traces)).toBe(1);
  const bytes = Buffer.from([10, 8, 8, 1, 18, 4, ...Buffer.from('fake')]);
  const safe = safeSuccess(bytes, 1);
  expect(safe.rejected).toBe(1);
  expect(safe.body.toString()).not.toContain('fake');
  expect(() => safeSuccess(bytes, 0)).toThrow();
  expect(() => safeSuccess(Buffer.from([10, 8]), 4)).toThrow();
});

it('maps upstream timeout without following redirects, retains retry guidance and scrubs replies', async () => {
  for (const code of [408, 429, 302, 400, 503, 401, 500]) {
    let calls = 0;
    const result = await relay(target, 'logs', gzipSync(fixture.logs), 'gzip', async (request) => {
      calls++;
      expect(request.path).toBe('/t%2Fnant/v1/logs?key=fake&key=again');
      return {
        status: code,
        body: Buffer.from('fake'),
        headers: {
          location: 'https://hostile.invalid',
          'retry-after': '10',
          'set-cookie': ['fake'],
        },
      };
    });
    expect(calls).toBe(1);
    expect(result.status).toBe(code === 408 ? 503 : code);
    expect(result.upstreamStatus).toBe(code);
    expect(result.headers.location).toBeUndefined();
    expect(result.body.toString()).not.toContain('fake');
    if (code === 408) expect(result.headers['retry-after']).toBe('10');
  }
});

it('returns a warning and an unknown result when 2xx details cannot be verified', async () => {
  const headers = { 'content-type': 'application/x-protobuf' };
  for (const upstream of [
    { status: 200, body: Buffer.from('bad'), headers },
    { status: 200, body: Buffer.from([10, 2, 8, 9]), headers },
    { status: 200, body: Buffer.from([10, 1]), headers: {} },
    { status: 202, body: Buffer.alloc(0), headers },
    { status: 200, body: Buffer.alloc(0), headers, incomplete: true },
  ] satisfies UpstreamResponse[]) {
    const result = await relay(
      target,
      'metrics',
      fixture.metrics,
      'identity',
      async () => upstream,
    );
    expect(result).toMatchObject({ status: 200, outcome: 'unknown', rejected: 0 });
    expect(result.body.length).toBeGreaterThan(2);
  }
  const compressed = await relay(target, 'metrics', fixture.metrics, 'identity', async () => ({
    status: 200,
    headers: { ...headers, 'content-encoding': 'gzip' },
    body: gzipSync(Buffer.from([10, 2, 8, 2])),
  }));
  expect(compressed).toMatchObject({ outcome: 'partial', rejected: 2, status: 200 });
  const failure = await relay(target, 'traces', fixture.traces, 'identity', async () => {
    throw new Error('fake');
  });
  expect(failure).toMatchObject({ status: 503, outcome: 'network' });
});
