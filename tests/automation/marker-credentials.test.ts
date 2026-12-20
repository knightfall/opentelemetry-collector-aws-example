import { afterEach, expect, it, vi } from 'vitest';
import { handler } from '../../automation/verifyMarkers.js';
import { markers } from '../../collector/schema/ddl.js';

const fake = vi.hoisted(() => ({ secret: vi.fn(), connect: vi.fn(), destroy: vi.fn() }));
vi.mock('@aws-sdk/client-secrets-manager', async (original) => ({
  ...(await original<typeof import('@aws-sdk/client-secrets-manager')>()),
  SecretsManagerClient: class {
    send = fake.secret;
    destroy = fake.destroy;
  },
}));
vi.mock('@clickhouse/client', () => ({
  createClient: fake.connect,
  ClickHouseLogLevel: { OFF: 0 },
}));

const request = {
  schemaVersion: 1,
  deploymentId: 'example',
  instanceId: 'i-0123456789abcdef0',
  bootId: '0'.repeat(32),
  startId: 'start-0042',
  invocationId: '1'.repeat(32),
  processStart: '12345',
  revision: 'r0042',
  schema: 'ch-v1',
  probeId: 'a'.repeat(32),
};
const ARN = 'arn:aws:secretsmanager:ap-southeast-2:111122223333:secret:example/verifier-AbCdEf';
const VersionId = 'a'.repeat(32);
const env = {
  DEPLOYMENT_ID: 'example',
  MODE: 'ebs',
  MARKER_SECRET_ARN: ARN,
  MARKER_SECRET_VERSION: VersionId,
  MARKER_VIEWS: 'ch-v1-marker-views',
  CLICKHOUSE_HOST: 'clickhouse.example.invalid',
  CLICKHOUSE_DATABASE: 'otel',
  CLICKHOUSE_PORT: '8443',
};
const SecretString = JSON.stringify({ username: 'verifier', password: 'synthetic-only' });
afterEach(() => {
  vi.unstubAllEnvs();
  vi.resetAllMocks();
});

it('rejects an explicitly revoked version before connecting to the marker views', async () => {
  for (const [k, v] of Object.entries(env)) vi.stubEnv(k, v);
  for (const k of [
    'NODE_EXTRA_CA_CERTS',
    'SSL_CERT_FILE',
    'SSL_CERT_DIR',
    'NODE_TLS_REJECT_UNAUTHORIZED',
  ])
    vi.stubEnv(k, undefined);
  const grants = markers.map((id) => 'GRANT SELECT ON otel.otel_marker_' + id + ' TO verifier');
  const observations = markers.map((signal) =>
    JSON.stringify({ signal, probe: request.probeId, ok: 1 }),
  );
  fake.connect.mockImplementation(() => ({
    exec: async ({ query }: { query: string }) => ({
      stream: [Buffer.from((query.startsWith('SHOW GRANTS') ? grants : observations).join('\n'))],
    }),
    close: async () => {},
  }));
  fake.secret.mockResolvedValueOnce({
    ARN,
    VersionId,
    SecretString,
    VersionStages: ['AWSPREVIOUS'],
  });
  expect(await handler(request)).toEqual({ ...request, verdict: 'PASS', reason: 'MATCH' });
  expect(fake.connect).toHaveBeenCalledTimes(1);
  for (const labels of [['REVOKED'], ['AWSPREVIOUS', 'operator-Revoked-2026']]) {
    fake.secret.mockResolvedValueOnce({ ARN, VersionId, SecretString, VersionStages: labels });
    expect(await handler(request)).toEqual({
      ...request,
      verdict: 'BLOCKED',
      reason: 'UNVERIFIED',
    });
  }
  expect(fake.secret).toHaveBeenCalledTimes(3);
  for (const [command] of fake.secret.mock.calls)
    expect(command.input).toEqual({ SecretId: ARN, VersionId });
  expect(fake.destroy).toHaveBeenCalledTimes(3);
  expect(fake.connect).toHaveBeenCalledTimes(1);
});
