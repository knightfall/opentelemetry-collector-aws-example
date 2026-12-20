import { expect, it } from 'vitest';
import { setTimeout as wait } from 'node:timers/promises';
import { renderCollector } from '../../collector/render/index.js';
import { signals } from '../../lib/configuration/schema.js';
import { LocalRun, eventually } from '../fixtures/local.js';
import { ClickHouse } from '../fixtures/clickhouse.js';
import { RecordingPair } from '../fixtures/recorders.js';
import { LocalKafka } from '../fixtures/kafka.js';
import { BrokerGroups, syntheticBrokers, total } from '../fixtures/groups.js';
import { serve, settingsFor } from '../fixtures/services.js';
import { Traffic } from '../fixtures/traffic.js';
import { deterministicId } from '../fixtures/ledger.js';

for (const mode of ['ebs', 'msk'] as const)
  it(
    'preserves ' +
      mode +
      ' retryable failures and reports partial rejections without automatically resending',
    async () => {
      await using run = new LocalRun();
      const { settings, buffer } = settingsFor(mode, '11');
      const db = await ClickHouse.start(run);
      await db.install();
      const pair = await RecordingPair.start(run);
      await pair.activate('11');
      const sinks = [pair.a, pair.b];
      const kafka = mode === 'msk' ? await LocalKafka.start(run) : undefined;
      const groups = kafka ? new BrokerGroups(kafka) : undefined;
      if (kafka && groups) {
        await kafka.createTopics();
        await groups.seed();
        const graph = renderCollector(settings, {
          role: 'egress',
          buffer,
          brokers: syntheticBrokers,
        });
        await serve(run, graph, { brokers: kafka.ports, clickhouse: db.nativePort });
        await groups.settled(['main', 'a', 'b']);
      }
      const intake = await serve(
        run,
        renderCollector(settings, {
          role: 'ingress',
          buffer,
          ...(kafka && { brokers: syntheticBrokers }),
        }),
        kafka ? { brokers: kafka.ports } : { clickhouse: db.nativePort },
      );
      const sender = new Traffic(run, intake);
      expect(
        await sender.send('logs', deterministicId('malformed'), 'http-protobuf', {
          override: Buffer.from([0xff]),
        }),
      ).not.toBe('accepted');
      expect(
        await sender.send('logs', deterministicId('unsupported'), 'http-json', {
          type: 'text/plain',
        }),
      ).toBe('refused');
      const metrics = async () => {
        const text = await (
          await fetch('http://127.0.0.1:8889/metrics', { signal: AbortSignal.timeout(1500) })
        ).text();
        run.assertNoLeaks(text);
        return text;
      };
      for (const sink of sinks) sink.reply = 'timeout';
      for (const signal of signals)
        expect(
          await sender.send(signal, deterministicId('timeout' + signal), 'http-protobuf'),
        ).toBe('accepted');
      await eventually(
        () =>
          sinks.every((sink) =>
            signals.every((signal) => sink.attempts.some((e) => e.signal === signal)),
          ),
        11000,
        '408 errors',
      );
      await wait(1200);
      const first = await metrics();
      for (const sink of sinks) {
        expect(sink.accepted).toHaveLength(0);
        for (const signal of signals) {
          expect(first).toContain(
            'destination="' +
              sink.role +
              '",signal="' +
              signal +
              '",outcome="retryable",status="408"',
          );
          if (groups) expect(total(await groups.read(sink.role, signal))).toBe(0n);
        }
      }
      for (const sink of sinks) sink.reply = 'success';
      await eventually(
        () => sinks.every((sink) => sink.accepted.length === 3),
        16000,
        'automatic retry',
      );
      if (groups) await groups.settled(['main', 'a', 'b']);
      for (const sink of sinks) sink.reply = 'partial';
      for (const signal of signals)
        expect(await sender.send(signal, deterministicId('partial' + signal), 'grpc')).toBe(
          'accepted',
        );
      await eventually(
        () =>
          sinks.every((sink) =>
            signals.every((signal) =>
              sink.attempts.some((e) => e.id === deterministicId('partial' + signal)),
            ),
          ),
        11000,
        'partial success',
      );
      await wait(2400);
      const counts = await metrics();
      for (const sink of sinks)
        for (const signal of signals) {
          expect(
            sink.attempts.filter((e) => e.id === deterministicId('partial' + signal)),
          ).toHaveLength(1);
          expect(counts).toContain(
            'otel_forwarder_rejected_items_total{destination="' +
              sink.role +
              '",signal="' +
              signal +
              '"} 1',
          );
        }
      const held = deterministicId('held');
      pair.a.reply = 'reject';
      pair.b.reply = 'success';
      expect(await sender.send('logs', held, 'http-json')).toBe('accepted');
      await eventually(
        () => pair.a.rejected.length === 1 && pair.b.accepted.some((e) => e.id === held),
        12000,
        'permanent rejection',
      );
      await wait(1500);
      expect(pair.a.rejected).toHaveLength(1);
      if (groups) {
        expect(total(await groups.read('a', 'logs'))).toBe(2n);
        expect(total(await groups.read('b', 'logs'))).toBe(3n);
      }
      run.assertNoLeaks(await metrics(), await intake.metrics());
    },
    110000,
  );

import { readFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { once } from 'node:events';
import { forward } from '../fixtures/recorders.js';
import { syntheticProbe } from '../../collector/schema/probe.js';
it.each(['unknown-root', 'wrong-host', 'plaintext', 'unauthorized'] as const)(
  'refuses %s independently for A and B',
  async (failure) => {
    await using run = new LocalRun(failure === 'wrong-host' ? 'wrong.invalid' : 'localhost');
    await using other = new LocalRun();
    const pair = await RecordingPair.start(run);
    const records = syntheticProbe(deterministicId(failure), Date.now());
    const firstBytes: number[] = [];
    const plain = createServer((socket) => {
      socket.on('error', () => socket.destroy());
      socket.once('data', (data: Buffer) => {
        firstBytes.push(data[0]!);
        run.assertNoLeaks(data.toString('utf8'));
        socket.end('HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n');
      });
    });
    plain.listen(0, '127.0.0.1');
    await once(plain, 'listening');
    run.defer(async () => {
      plain.close();
      await once(plain, 'close');
    });
    const addr = plain.address();
    if (!addr || typeof addr === 'string') throw new Error('Missing test listener');
    for (const role of ['a', 'b'] as const) {
      const target = pair.targets[role]!;
      if (failure === 'plaintext') target.port = addr.port;
      if (failure === 'unknown-root') target.caPem = readFileSync(other.ca, 'utf8');
      if (failure === 'unauthorized') target.headers = { authorization: 'invalid' };
    }
    await pair.activate('11');
    for (const role of ['a', 'b'] as const) {
      const response = await forward(role, 'logs', records.logs);
      expect(response.status).toBe(failure === 'unauthorized' ? 401 : 503);
      expect(pair[role].accepted).toHaveLength(0);
      expect(pair[role].authFailures).toBe(failure === 'unauthorized' ? 1 : 0);
      run.assertNoLeaks(response.body.toString('utf8'));
    }
    if (failure === 'plaintext') expect(firstBytes).toEqual([22, 22]);
  },
  20000,
);
