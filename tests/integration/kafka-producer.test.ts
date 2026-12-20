import { expect, it } from 'vitest';
import { setTimeout as wait } from 'node:timers/promises';
import { renderMskIngress } from '../../collector/render/kafka-producer.js';
import { signals } from '../../lib/configuration/schema.js';
import { eventually, LocalRun } from '../fixtures/local.js';
import { api } from '../fixtures/kafka-faults.js';
import { LocalKafka } from '../fixtures/kafka.js';
import { serve, settingsFor } from '../fixtures/services.js';
import { paddedLog, Traffic } from '../fixtures/traffic.js';
import { readIds } from '../fixtures/recorders.js';

it('observes r0042 static broker flags, exact size limit and appends across missing producer replies', async () => {
  await using run = new LocalRun();
  const kafka = await LocalKafka.start(run, true);
  await kafka.createTopics();
  const unauthorized = kafka
    .client('observer')
    .producer({ allowAutoTopicCreation: false, retry: { retries: 0 } });
  await unauthorized.connect();
  try {
    await expect(
      unauthorized.send({ topic: 'example.logs', messages: [{ value: 'forbidden' }] }),
    ).rejects.toThrow();
  } finally {
    await unauthorized.disconnect();
  }
  const reader = kafka.client('consumer').consumer({
    groupId: 'synthetic-audit',
    allowAutoTopicCreation: false,
    maxBytesPerPartition: 8388608,
  });
  // End the group while all brokers are still alive, including on assertion failures.
  await using audit = new AsyncDisposableStack();
  audit.defer(() => reader.disconnect());
  await reader.connect();
  await reader.subscribe({
    topics: signals.map((signal) => 'example.' + signal),
    fromBeginning: true,
  });
  const seen = new Map<string, { topic: string; headers: Record<string, string> }>();
  const readFromBeginning = () =>
    reader.run({
      autoCommit: false,
      eachMessage: async ({ message, topic }) => {
        const headers = Object.fromEntries(
          Object.entries(message.headers ?? {}).map(([k, v]) => [
            k,
            Array.isArray(v) ? 'invalid' : (v?.toString() ?? ''),
          ]),
        );
        for (const id of readIds(message.value!)) seen.set(id, { topic, headers });
      },
    });
  await readFromBeginning();
  const { settings } = settingsFor('msk', '01');
  const ingress = await serve(run, renderMskIngress(settings, ['b-1.example.invalid:9098']), {
    brokers: kafka.testPorts,
  });
  const traffic = new Traffic(run, ingress);
  for (const [i, signal] of signals.entries()) {
    const id = String(i + 1).repeat(32);
    const result = await traffic.send(signal, id, 'http-protobuf', { spoof: true });
    expect(result, ingress.process.diagnostics()).toBe('accepted');
    await eventually(() => seen.has(id), 10000, 'static broker flags');
    expect(seen.get(id)).toEqual({
      topic: 'example.' + signal,
      headers: { 'otelcol.route.a': '0', 'otelcol.route.b': '1' },
    });
  }
  const maximum = '4'.repeat(32);
  expect(
    await traffic.send('logs', maximum, 'http-protobuf', { override: paddedLog(maximum, 4194304) }),
  ).toBe('accepted');
  await eventually(() => seen.has(maximum), 10000, 'maximum request append');
  for (const transport of ['http-protobuf', 'grpc'] as const) {
    const tooLarge = '5'.repeat(32);
    expect(
      await traffic.send('logs', tooLarge, transport, { override: paddedLog(tooLarge, 4194305) }),
    ).not.toBe('accepted');
    expect(seen.has(tooLarge)).toBe(false);
  }
  const before = kafka.faults.replies(api.produce);
  const held = '6'.repeat(32);
  kafka.faults.mode(api.produce, 'hold');
  const answer = traffic.send('logs', held, 'http-protobuf', { timeout: 1200 });
  await eventually(
    () => seen.has(held) && kafka.faults.replies(api.produce) > before,
    3000,
    'withheld Produce reply',
  );
  expect(await answer).toBe('unknown');
  await wait(5200);
  kafka.faults.mode(api.produce, 'pass');
  expect(ingress.process.alive()).toBe(true);
  const disconnect = '7'.repeat(32);
  kafka.faults.mode(api.produce, 'disconnect');
  const aborted = traffic.send('logs', disconnect, 'http-protobuf', { timeout: 1500 });
  await eventually(() => seen.has(disconnect), 5000, 'broker write after disconnect');
  expect(await aborted).toBe('unknown');
  kafka.faults.mode(api.produce, 'pass');
  expect(await traffic.send('logs', '8'.repeat(32), 'grpc')).toBe('accepted');
  expect(seen.has('5'.repeat(32))).toBe(false);
  // The producer must survive the outage on its own. Avoid a consumer group
  // rebalance during the fault and verify the retained log after recovery.
  await reader.disconnect();
  seen.clear();
  await kafka.stopBroker(3);
  await kafka.waitForReplicas('example.logs', 2);
  const quorum = '9'.repeat(32);
  expect(await traffic.send('logs', quorum, 'http-protobuf', { timeout: 10000 })).toBe('accepted');
  await kafka.stopBroker(2);
  await kafka.waitForReplicas('example.logs', 1);
  const lost = 'a'.repeat(32);
  expect(await traffic.send('logs', lost, 'http-protobuf', { timeout: 2500 })).not.toBe('accepted');
  await Promise.all([kafka.restartBroker(2), kafka.restartBroker(3)]);
  await kafka.waitForReplicas('example.logs', 3);
  await reader.connect();
  await readFromBeginning();
  expect(await traffic.send('logs', lost, 'http-protobuf', { timeout: 15000 })).toBe('accepted');
  await eventually(
    () => seen.has(quorum) && seen.has(lost),
    20000,
    'consumption after broker recovery',
  );
  expect(seen.has('5'.repeat(32))).toBe(false);
}, 150000);
