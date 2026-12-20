import { execFileSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { checkDigest, COLLECTOR_LOCK } from '../lib/releases/collector-lock.js';

export function validateGraphs(graphs: Readonly<Record<string, string>>) {
  if (!Object.keys(graphs).length) throw new Error('No graphs');
  const binary = resolve(process.env.OTELCOL_BINARY ?? '.local/bin/otelcol-contrib');
  checkDigest(readFileSync(binary), COLLECTOR_LOCK.binarySha256);
  const dir = mkdtempSync(join(tmpdir(), 'collector-validation-'));
  try {
    const wal = join(dir, 'wal');
    mkdirSync(wal, { mode: 0o700 });
    const crt = join(dir, 'leaf.crt');
    const key = join(dir, 'leaf.key');
    execFileSync(
      'openssl',
      [
        'req',
        '-x509',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-days',
        '1',
        '-subj',
        '/CN=localhost',
        '-addext',
        'subjectAltName=DNS:localhost,IP:127.0.0.1',
        '-keyout',
        key,
        '-out',
        crt,
      ],
      { stdio: 'ignore' },
    );
    for (const [name, yaml] of Object.entries(graphs)) {
      if (!/^[a-z0-9-]+$/.test(name)) throw new Error('Invalid graph role');
      const path = join(dir, name + '.yaml');
      writeFileSync(path, yaml, { mode: 0o600 });
      execFileSync(binary, ['validate', '--config=' + path], {
        env: {
          PATH: '/usr/bin:/bin',
          AWS_EC2_METADATA_DISABLED: 'true',
          OTEL_PRIVATE_IP: '127.0.0.1',
          OTEL_TLS_CERT_FILE: crt,
          OTEL_TLS_KEY_FILE: key,
          CLICKHOUSE_USERNAME: 'synthetic',
          CLICKHOUSE_PASSWORD: 'synthetic',
          OTEL_WAL_DIRECTORY: wal,
        },
        stdio: 'ignore',
        timeout: 15000,
      });
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
