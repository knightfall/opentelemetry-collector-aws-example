import { expect, it } from 'vitest';
import { headersTarget, parseHeaders, readHeaders } from '../../collector/forwarder/headers.js';
import { loadTargets } from '../../collector/forwarder/server.js';

const policy = { allowedHost: 'headers.example.invalid', port: 443, destinationId: 'b-tenant-1' };
const base = 'https://headers.example.invalid/tenant';
const headersJson = '{"Authorization":"SYNTHETIC B","X-Service-Key":"B-only"}';
const secretArn = 'arn:aws:secretsmanager:ap-southeast-2:111122223333:secret:example/b-AbCdEf';
const versionId = 'b'.repeat(32);

it.each([
  '{}',
  '[]',
  '{"x":3}',
  '{"a":"   "}',
  '{"bad key":"a"}',
  '{"Authorization":"a","authorization":"b"}',
  '{"x":"a","x":"b"}',
  '{"\\u0078":"a","x":"b"}',
  '{"x":"a\\r\\nb"}',
  '{"x":"a\\u0000b"}',
  '{"x":null}',
  '{"__proto__":"x"}',
  '{"Content-Type":"text/plain"}',
  '{"host":"hostile"}',
  '{"Content-Length":"1"}',
  '{"Content-Encoding":"identity"}',
  '{"connection":"upgrade"}',
  '{"X-Forwarded-Host":"test"}',
  '{"Transfer-Encoding":"chunked"}',
  '{"Proxy-Authorization":"fake"}',
  '{"Via":"evil"}',
])('rejects hostile header maps before forwarding %#', (value) => {
  expect(() => parseHeaders(value)).toThrow('Invalid destination headers');
});
it('binds B credentials to the exact approved version and nonsecret endpoint', async () => {
  const target = await readHeaders(
    { secretArn, versionId, endpoint: base },
    policy,
    async (selection) => {
      expect(selection).toEqual({ SecretId: secretArn, VersionId: versionId });
      return { ARN: secretArn, VersionId: versionId, SecretString: headersJson };
    },
  );
  expect(target.headers).toEqual({ authorization: 'SYNTHETIC B', 'x-service-key': 'B-only' });
  expect(target.path('logs')).toBe('/tenant/v1/logs');
  for (const invalid of [
    base + '?token=secret',
    base.replace('https://', 'https://user:secret@'),
  ]) {
    expect(() => headersTarget(invalid, policy, headersJson)).toThrow();
  }
  await expect(
    readHeaders({ secretArn, versionId, endpoint: base }, policy, async () => ({
      ARN: secretArn,
      VersionId: 'a'.repeat(32),
      SecretString: headersJson,
    })),
  ).rejects.toThrow(/binding/);
  await expect(
    readHeaders({ secretArn, versionId, endpoint: base }, policy, async () => ({
      ARN: secretArn,
      VersionId: versionId,
      VersionStages: ['AWSPREVIOUS', 'operator-rEvOkEd'],
      SecretString: headersJson,
    })),
  ).rejects.toThrow(/binding/);
});
it('loads only enabled routes and never shares header data with A', () => {
  const a = {
    destinationId: 'a-tenant-1',
    allowedHost: 'url.example.invalid',
    port: 443,
    url: 'https://url.example.invalid/?k=A-only',
  };
  const b = { ...policy, endpoint: base, headersJson };
  const routes = loadTargets({ schemaVersion: 1, a, b });
  expect(routes.a?.headers).toEqual({});
  expect(routes.b?.path('logs')).not.toContain('A-only');
  expect(routes.b?.headers.authorization).toBe('SYNTHETIC B');
  expect(loadTargets({ schemaVersion: 1, b })).not.toHaveProperty('a');
  expect(() => loadTargets({ schemaVersion: 1, a, b: { ...b, headersJson: '{}' } })).toThrow();
  expect(() => loadTargets({ schemaVersion: 1, a, b: { ...b, port: 8443 } })).toThrow();
  expect(() => loadTargets({ schemaVersion: 1 })).toThrow();
});
