import { createServer, connect, type Socket } from 'node:net';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import { renderLoopback, type LocalEndpoints } from '../../collector/render/testing.js';
import { mskEvidence, ebsEvidence } from '../../examples/capacity.js';
import { calculateCapacity } from '../../lib/configuration/capacity.js';
import { resolveConfig } from '../../lib/configuration/resolve.js';
import type { Variant } from '../../lib/releases/manifest.js';
import { eventually, freePort, LocalRun, localhost, validatedBinary } from './local.js';

export function settingsFor(mode: 'ebs' | 'msk', code: Variant) {
  const source = readFileSync('examples/' + mode + '.yaml', 'utf8');
  const settings = resolveConfig(source, {
    context: {
      otlpUrlEnabled: String(code[0] === '1'),
      otlpHeadersEnabled: String(code[1] === '1'),
    },
  });
  const { buffer } = calculateCapacity(settings, mode === 'ebs' ? ebsEvidence : mskEvidence);
  return { settings, buffer };
}

export async function nativeObserver(run: LocalRun, destination: number) {
  const negotiated: boolean[] = [];
  const sessions = new Set<Socket>();
  const server = createServer((client) => {
    const upstream = connect({ host: localhost, port: destination });
    for (const stream of [client, upstream]) {
      sessions.add(stream);
      stream.on('error', () => {
        client.destroy();
        upstream.destroy();
      });
      stream.on('close', () => sessions.delete(stream));
    }
    client.once('data', (chunk) => {
      const tls = chunk.length >= 6 && chunk[0] === 0x16 && chunk[1] === 0x03 && chunk[5] === 0x01;
      negotiated.push(tls);
      if (!tls) {
        client.destroy();
        upstream.destroy();
        return;
      }
      upstream.write(chunk);
      client.pipe(upstream).pipe(client);
    });
  });
  server.listen(0, localhost);
  await once(server, 'listening');
  const addr = server.address();
  if (!addr || typeof addr === 'string') throw new Error();
  run.defer(async () => {
    for (const socket of sessions) socket.destroy();
    server.close();
    await once(server, 'close');
  });
  return { port: addr.port, negotiated };
}

export async function serve(
  run: LocalRun,
  yaml: string,
  params: Pick<LocalEndpoints, 'clickhouse' | 'brokers' | 'tlsServerName'> & {
    wal?: string;
    trusted?: boolean;
    user?: string;
  } = {},
) {
  const { clickhouse, brokers, tlsServerName } = params;
  const endpoints = {
    grpc: await freePort(),
    http: await freePort(),
    health: await freePort(),
    metrics: await freePort(),
    clickhouse,
    brokers,
    tlsServerName,
    ...(params.trusted === false ? {} : { caFile: run.ca }),
  };
  const config = run.file(
    'collector-' + randomBytes(4).toString('hex') + '.yaml',
    renderLoopback(yaml, endpoints),
  );
  const actor = run.launch('Collector', validatedBinary(), ['--config=' + config], {
    OTEL_PRIVATE_IP: localhost,
    OTEL_TLS_CERT_FILE: run.cert,
    OTEL_TLS_KEY_FILE: run.key,
    OTEL_WAL_DIRECTORY: params.wal ?? run.folder('wal'),
    ...(clickhouse && {
      CLICKHOUSE_USERNAME: params.user ?? 'otel_writer',
      CLICKHOUSE_PASSWORD: run.password,
    }),
    ...(brokers && {
      LOCAL_KAFKA_USER: clickhouse ? 'consumer' : 'producer',
      LOCAL_KAFKA_PASSWORD: run.kafkaPassword(clickhouse ? 'consumer' : 'producer'),
    }),
  });
  await eventually(
    async () => {
      actor.alive();
      try {
        return (
          await fetch(`http://${localhost}:${endpoints.health}/healthz`, {
            signal: AbortSignal.timeout(1000),
          })
        ).ok;
      } catch {
        return false;
      }
    },
    15000,
    'Collector liveness',
  );
  return {
    ...endpoints,
    process: actor,
    async metrics() {
      const res = await fetch(`http://${localhost}:${endpoints.metrics}/metrics`, {
        signal: AbortSignal.timeout(2000),
      });
      if (!res.ok) throw new Error('Unavailable Collector metrics');
      return res.text();
    },
  };
}
