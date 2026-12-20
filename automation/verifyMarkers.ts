import { GetSecretValueCommand, SecretsManagerClient } from '@aws-sdk/client-secrets-manager';
import { ClickHouseLogLevel, createClient } from '@clickhouse/client';
import { z } from 'zod';
import { databaseName, markers } from '../collector/schema/ddl.js';
import { checkGrants } from '../collector/schema/guard.js';
import {
  deploymentId,
  hostname,
  identifier,
  secretArn,
  secretVersion,
  validate,
} from '../lib/configuration/schema.js';
import { revisionSchema, strictJson } from '../lib/releases/manifest.js';

const identitySchema = z.strictObject({
  schemaVersion: z.literal(1),
  deploymentId,
  instanceId: z.string().regex(/^i-[a-f0-9]{17}$/),
  bootId: z
    .string()
    .regex(/^(?:[a-f0-9]{32}|[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12})$/),
  startId: identifier,
  invocationId: z.string().regex(/^[a-f0-9]{32}$/),
  processStart: z.string().regex(/^[1-9][0-9]{0,19}$/),
  revision: revisionSchema,
  schema: z.literal('ch-v1'),
  probeId: z.string().regex(/^(?!0{32})[a-f0-9]{32}$/),
});
export type MarkerRequest = z.infer<typeof identitySchema>;
const markerRows = z
  .array(z.strictObject({ signal: z.enum(markers), probe: z.string(), ok: z.literal(1) }))
  .max(markers.length);

export function markerQuery(database: string) {
  const db = databaseName(database);
  const parts = markers.map(
    (signal) =>
      `SELECT '${signal}' AS signal, probe, ok FROM \`${db}\`.otel_marker_${signal} WHERE probe = {probeId:String}`,
  );
  return (
    'SELECT signal, probe, ok FROM (' + parts.join(' UNION ALL ') + ') LIMIT 8 FORMAT JSONEachRow'
  );
}

export async function verifyMarkers(
  event: unknown,
  id: string,
  read: (probeId: string) => Promise<unknown>,
) {
  const input = validate(identitySchema, event, 'marker request');
  if (input.deploymentId !== id) throw new Error('Wrong marker deployment');
  try {
    const rows = markerRows.safeParse(await read(input.probeId));
    if (
      rows.success &&
      rows.data.every((r) => r.probe === input.probeId) &&
      new Set(rows.data.map((r) => r.signal)).size === rows.data.length
    ) {
      if (rows.data.length < markers.length)
        return { ...input, verdict: 'BLOCKED' as const, reason: 'INCOMPLETE' };
      return { ...input, verdict: 'PASS' as const, reason: 'MATCH' };
    }
    return { ...input, verdict: 'BLOCKED' as const, reason: 'MISMATCH' };
  } catch {
    return { ...input, verdict: 'BLOCKED' as const, reason: 'UNVERIFIED' };
  }
}

const envSchema = z.object({
  DEPLOYMENT_ID: deploymentId,
  MODE: z.literal('ebs'),
  MARKER_SECRET_ARN: secretArn,
  MARKER_SECRET_VERSION: secretVersion,
  MARKER_VIEWS: z.literal('ch-v1-marker-views'),
  CLICKHOUSE_HOST: hostname,
  CLICKHOUSE_DATABASE: z.string(),
  CLICKHOUSE_PORT: z.literal('8443'),
});
const account = z.strictObject({ username: z.string().min(1), password: z.string().min(1) });

async function readMarkers(env: z.infer<typeof envSchema>, probeId: string) {
  if (
    process.env.NODE_EXTRA_CA_CERTS ||
    process.env.SSL_CERT_FILE ||
    process.env.SSL_CERT_DIR ||
    process.env.NODE_TLS_REJECT_UNAUTHORIZED === '0'
  )
    throw new Error('Invalid trust roots');
  const database = databaseName(env.CLICKHOUSE_DATABASE);
  const secret = new SecretsManagerClient({});
  const timeout = AbortSignal.timeout(12000);
  const selected = await secret
    .send(
      new GetSecretValueCommand({
        SecretId: env.MARKER_SECRET_ARN,
        VersionId: env.MARKER_SECRET_VERSION,
      }),
      { abortSignal: timeout },
    )
    .finally(() => secret.destroy());
  if (
    selected.ARN !== env.MARKER_SECRET_ARN ||
    selected.VersionId !== env.MARKER_SECRET_VERSION ||
    selected.VersionStages?.some((name) => /revoked/i.test(name)) ||
    !selected.SecretString
  ) {
    throw new Error('Invalid verifier binding');
  }
  const user = validate(
    account,
    strictJson(Buffer.from(selected.SecretString), 16384),
    'verifier credentials',
  );
  const client = createClient({
    url: `https://${env.CLICKHOUSE_HOST}:8443`,
    database,
    ...user,
    log: { level: ClickHouseLogLevel.OFF },
    request_timeout: 4000,
    max_open_connections: 1,
    keep_alive: { enabled: false },
    max_response_headers_size: 8192,
    clickhouse_settings: {
      max_execution_time: 3,
      max_result_rows: '16',
      max_result_bytes: '8192',
      result_overflow_mode: 'throw',
    },
  });
  try {
    const bounded = async (query: string, query_params: Record<string, string>) => {
      const { stream } = await client.exec({ query, query_params, abort_signal: timeout });
      const chunks: Buffer[] = [];
      let length = 0;
      for await (const part of stream) {
        const bytes = Buffer.from(part);
        length += bytes.length;
        if (length > 8192) throw new Error('Verifier size limit');
        chunks.push(bytes);
      }
      const body = Buffer.concat(chunks).toString('utf8').trimEnd();
      return body ? body.split('\n') : [];
    };
    checkGrants(
      await bounded('SHOW GRANTS FORMAT TabSeparatedRaw', {}),
      database,
      user.username,
      'verifier',
    );
    const rows = await bounded(markerQuery(database), { probeId });
    return rows.map((row) => strictJson(Buffer.from(row), 1024));
  } finally {
    await client.close();
  }
}

export async function handler(event: unknown) {
  const env = validate(envSchema, process.env, 'verifier');
  return verifyMarkers(event, env.DEPLOYMENT_ID, (id) => readMarkers(env, id));
}
