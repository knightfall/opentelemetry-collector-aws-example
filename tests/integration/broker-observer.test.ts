import { readFileSync } from 'node:fs';
import { Admin } from '@platformatic/kafka';
import { expect, it } from 'vitest';
import { readGroup } from '../../automation/broker.js';
import { initialize } from '../../automation/initializeOffsets.js';
import { LocalKafka } from '../fixtures/kafka.js';
import { LocalRun, localhost } from '../fixtures/local.js';

it('verifies topic IDs and all initial offsets including idle partitions against three real brokers', async () => {
  await using run = new LocalRun();
  const kafka = await LocalKafka.start(run);
  await kafka.createTopics(2);
  const admin = (username: 'observer' | 'initializer') => {
    const client = new Admin({
      clientId: 'local-' + username,
      bootstrapBrokers: kafka.ports.map((port) => localhost + ':' + port),
      tls: { ca: readFileSync(run.ca), rejectUnauthorized: true, minVersion: 'TLSv1.2' },
      tlsServerName: 'localhost',
      sasl: { mechanism: 'PLAIN', username, password: kafka.password(username) },
      timeout: 4500,
      requestTimeout: 2500,
      retries: 0,
      autocreateTopics: false,
    });
    run.defer(() => client.close());
    return client;
  };
  const observer = admin('observer');
  const initializer = admin('initializer');
  const group = 'example.main.logs';
  const ready = kafka.client('observer').admin();
  await ready.connect();
  run.defer(() => ready.disconnect());
  await ready.describeGroups([group]);
  const read = () =>
    readGroup(
      observer,
      'example',
      'arn:aws:kafka:ap-southeast-2:111122223333:cluster/otel-example/abcd',
      group,
    );
  const before = await read();
  expect(before.partitions.map((p) => p.committedNextOffset)).toEqual([null, null]);
  expect(before.topicId).toBeTruthy();
  const request = {
    schemaVersion: 1 as const,
    deploymentId: 'example',
    group,
    topicId: before.topicId,
    operationId: 'bootstrap',
    partitions: [
      { partition: 0, start: '0' },
      { partition: 1, start: '0' },
    ],
  };
  await initialize(before, request, (input) => initializer.alterConsumerGroupOffsets(input));
  const after = await read();
  expect(after.state).toBe('Empty');
  expect(after.topicId).toBe(before.topicId);
  expect(after.partitions.map((p) => p.committedNextOffset)).toEqual(['0', '0']);
  await initialize(after, request, async () => {
    throw new Error('Duplicate commit');
  });
}, 100000);
