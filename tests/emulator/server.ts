import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { createReadStream } from 'node:fs';
import { get } from 'node:https';
import { readFile, mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as pause } from 'node:timers/promises';
import { promisify } from 'node:util';

type Engine = 'aws' | 'ministack';
const versions = { aws: '1.0.1332', ministack: '1.6.3' };
const execute = promisify(execFile);

async function freePort() {
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  server.close();
  if (!address || typeof address === 'string') throw new Error('Port allocation failed');
  return address.port;
}

export async function withEmulator<T>(
  engine: Engine,
  run: (endpoint: string, ca?: Buffer) => Promise<T>,
) {
  const base = resolve(process.env.OTEL_EMULATOR_ROOT ?? '.local/emulators');
  const directory = await mkdtemp(join(tmpdir(), 'otel-api-'));
  const binary = join(
    base,
    engine === 'aws'
      ? 'emulator/aws/opt/aws-emulator/bin/aws-emulator'
      : 'ministack-venv/bin/python',
  );
  const port = await freePort();
  const endpoint = (engine === 'aws' ? 'https' : 'http') + '://127.0.0.1:' + port;
  const env = {
    PATH: '/usr/bin:/bin',
    HOME: directory,
    TMPDIR: directory,
    AWS_EC2_METADATA_DISABLED: 'true',
    EMULATOR_TELEMETRY: 'off',
    IOT_MTLS_ENABLED: '0',
    BIND_HOST: '127.0.0.1',
    GATEWAY_PORT: String(port),
    SERVICES: 's3,ssm,secretsmanager,dynamodb,cloudwatch,ec2',
    DATA_DIR: directory,
    S3_DATA_DIR: join(directory, 's3'),
    AWS_SHARED_CREDENTIALS_FILE: '/dev/null',
    AWS_CONFIG_FILE: '/dev/null',
  };
  const options = { cwd: directory, env };
  try {
    if (engine === 'aws') {
      const hash = createHash('sha256');
      for await (const chunk of createReadStream(binary)) hash.update(chunk);
      if (hash.digest('hex') !== 'e9b4e5b86fb989a4c6a27e8067bd722669ef4d35573d12d927207a72b05ec667')
        throw new Error('Unexpected Linux amd64 AWS Emulator binary');
    }
    const version = await execute(
      binary,
      engine === 'aws'
        ? ['--version']
        : ['-I', '-c', 'from importlib.metadata import version; print(version("ministack"))'],
      options,
    );
    if (version.stdout.trim().split('\n')[0]?.replace('Version: ', '') !== versions[engine])
      throw new Error('Unexpected emulator version');
    const child = spawn(
      binary,
      engine === 'aws'
        ? ['-a', 'off', '-b', '127.0.0.1', '-p', String(port), '--idle-timeout', '120']
        : ['-I', '-m', 'ministack'],
      { ...options, stdio: 'ignore' },
    );
    const closed = once(child, 'exit');
    try {
      for (let i = 0; i < 150; i++) {
        if (child.exitCode !== null) throw new Error(engine + ' failed to start');
        const ca =
          engine === 'aws'
            ? await readFile(join(directory, '.aws/emulator', String(port), 'ca.pem')).catch(
                () => undefined,
              )
            : undefined;
        const ready =
          engine === 'aws'
            ? ca &&
              (await new Promise<boolean>((resolve) => {
                get(
                  endpoint + '/__admin/health',
                  { ca, signal: AbortSignal.timeout(1000) },
                  (response) => {
                    response.resume();
                    resolve(response.statusCode === 200);
                  },
                ).on('error', () => resolve(false));
              }))
            : await fetch(endpoint + '/_localstack/health', {
                redirect: 'error',
                signal: AbortSignal.timeout(1000),
              })
                .then(async (response) => {
                  await response.body?.cancel();
                  return response.ok;
                })
                .catch(() => false);
        if (ready) return { version: versions[engine], operations: await run(endpoint, ca) };
        await pause(100);
      }
      throw new Error(engine + ' did not become ready');
    } finally {
      child.kill('SIGTERM');
      const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
      try {
        await closed;
      } finally {
        clearTimeout(timer);
      }
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}
