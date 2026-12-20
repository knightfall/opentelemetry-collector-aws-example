import { execFile } from 'node:child_process';
import { isDeepStrictEqual } from 'node:util';
import { z } from 'zod';
import { hostname, validate, type Settings } from '../../lib/configuration/schema.js';
import { COLLECTOR_LOCK } from '../../lib/releases/collector-lock.js';
import { sha256, strictJson } from '../../lib/releases/manifest.js';
import { databaseName, markers, schemaSql, tables } from './ddl.js';

const proofSchema = z.strictObject({
  tables: z.record(z.string(), z.record(z.string(), z.string())),
  asyncInsert: z.literal(false),
  grants: z.array(z.string().max(4096)).min(1).max(64),
});
export function checkGrants(
  grants: string[],
  database: string,
  username: string,
  kind: 'writer' | 'verifier',
) {
  const db = databaseName(database);
  if (!/^[a-zA-Z_][a-zA-Z0-9_-]{0,126}$/.test(username)) throw new Error('Invalid principal');
  const expected = new Set<string>();
  if (kind === 'writer') {
    for (const name of Object.keys(tables))
      for (const grant of ['INSERT', 'SHOW COLUMNS']) expected.add(name + ':' + grant);
  } else for (const marker of markers) expected.add('otel_marker_' + marker + ':SELECT');
  for (const grant of grants) {
    const match = /^GRANT ([A-Z, ]+) ON ([a-zA-Z_0-9]+)\.([a-zA-Z_0-9]+) TO ([a-zA-Z_0-9-]+)$/.exec(
      grant.replaceAll('`', ''),
    );
    if (!match || match[2] !== db || match[4] !== username)
      throw new Error('Unexpected database privileges');
    for (const field of match[1]!.split(', ')) {
      if (!expected.delete(match[3] + ':' + field))
        throw new Error('Unexpected database privileges');
    }
  }
  if (expected.size) throw new Error('Incomplete database privileges');
}

export function verifyDiscovery(result: unknown, database: string, username: string) {
  const proof = validate(proofSchema, result, 'discovery');
  if (!isDeepStrictEqual(proof.tables, tables)) throw new Error('ClickHouse schema mismatch');
  checkGrants(proof.grants, database, username, 'writer');
}

export function verifyInsert(
  approvedDatabase: string,
  database: string,
  table: string,
  columns: readonly string[],
) {
  if (
    database !== approvedDatabase ||
    !Object.hasOwn(tables, table) ||
    !isDeepStrictEqual(columns, Object.keys(tables[table as keyof typeof tables]))
  ) {
    throw new Error('Unknown or reduced INSERT rejected');
  }
}

export async function verifyWriter(input: {
  schema: Uint8Array;
  host: string;
  port: number;
  username: string;
  password: string;
}): Promise<void> {
  const { schema, host, port, username, password } = input;
  const database = /^-- ch-v1 ([A-Za-z_][a-zA-Z_0-9]{0,62})\n/.exec(
    Buffer.from(schema).toString('utf8'),
  )?.[1];
  if (
    !database ||
    !Buffer.from(schema).equals(Buffer.from(schemaSql(database))) ||
    port !== 9440 ||
    !hostname.safeParse(host).success ||
    !username.trim() ||
    !password.trim() ||
    process.env.SSL_CERT_DIR ||
    process.env.SSL_CERT_FILE
  ) {
    throw new Error('Invalid writer schema or endpoint');
  }
  const payload = Buffer.from(JSON.stringify({ host, port, database, username, password }));
  if (payload.length > 16384) throw new Error('Invalid writer credentials');
  try {
    const result = await new Promise<Buffer>((resolve, reject) => {
      const fail = () => reject(new Error('Writer preflight failed'));
      const child = execFile(
        '/usr/local/bin/otel-writer-check',
        [],
        {
          encoding: 'buffer',
          timeout: 15000,
          maxBuffer: 256 * 1024,
          env: { PATH: '/usr/bin:/bin' },
        },
        (error, stdout) => (error ? fail() : resolve(stdout)),
      );
      child.stdin?.on('error', fail);
      child.stdin?.end(payload);
    });
    verifyDiscovery(strictJson(result), database, username);
  } finally {
    payload.fill(0);
  }
}

export type WriterProtection = {
  ref: string;
  endpoint: string;
  database: string;
  schemaSha256: string;
  binarySha256: string;
  driver: string;
  expiresAt: number;
  kind: 'native-gateway' | 'qualified-exporter';
  bypassDenied: boolean;
  rejectedIncompleteDiscovery: boolean;
  verifiedPreparedInserts: boolean;
};
// This validates independent release evidence. The stock build alone cannot prevent a reduced insert.
export function requireProtectedWriter(
  s: Settings,
  proof: WriterProtection | undefined,
  now: number,
) {
  const main = s.exporters.clickhouse;
  if (
    !proof ||
    !Number.isFinite(now) ||
    !Number.isFinite(proof.expiresAt) ||
    proof.expiresAt <= now ||
    proof.ref !== main.schemaGuardRef ||
    proof.endpoint !== main.endpoint ||
    proof.database !== main.database ||
    proof.schemaSha256 !== sha256(Buffer.from(schemaSql(main.database))) ||
    proof.binarySha256 !== COLLECTOR_LOCK.binarySha256 ||
    proof.driver !== 'clickhouse-go/v2@v2.47.0' ||
    !proof.bypassDenied ||
    !proof.rejectedIncompleteDiscovery ||
    !proof.verifiedPreparedInserts ||
    proof.kind !== 'native-gateway'
  ) {
    throw new Error('No qualified first-insert protection');
  }
}
