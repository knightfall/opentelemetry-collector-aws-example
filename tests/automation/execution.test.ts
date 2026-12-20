import { promiseCommands } from '../fixtures/commands.js';
import { LambdaClient } from '@aws-sdk/client-lambda';
import { afterEach, it, expect, vi } from 'vitest';
import { kafkaSample } from '../../automation/kafka.js';
import { invokeControl, matchesExecution, serviceStatus } from '../../automation/aws.js';
const s = {
  id: 'example',
  mode: 'ebs' as const,
  partition: 'aws',
  region: 'ap-southeast-2',
  account: '111122223333',
};
const fn = 'arn:aws:lambda:ap-southeast-2:111122223333:function:otel-example-updateCollectors:';
const target = { functionArn: fn + 'live', executionName: 'named-operation', payload: '{}' };
const arn = fn + '3/durable-execution/opaque-a/opaque-b';
afterEach(() => vi.restoreAllMocks());
it('accepts a full MSK observation without increasing other control response limits', async () => {
  const members = Array.from({ length: 128 }, (_, i) => String(i).padStart(192, 'a'));
  const offset = '9223372036854775807';
  const data = {
    deploymentId: s.id,
    clusterArn: 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/otel-example/abcd',
    group: 'example.main.traces',
    state: 'Stable',
    observedAt: 100,
    topic: 'traces',
    topicId: 'topic-id',
    members,
    partitions: Array.from({ length: 256 }, (_, partition) => ({
      partition,
      memberId: members[partition % members.length],
      logStartOffset: offset,
      logEndOffset: offset,
      committedNextOffset: offset,
    })),
  };
  const payload = Buffer.from(JSON.stringify(data));
  expect(payload.byteLength).toBeGreaterThan(96000);
  const mock = promiseCommands(LambdaClient.prototype).mockImplementation(async () => ({
    StatusCode: 200,
    Payload: payload,
  }));
  const scope = { ...s, mode: 'msk' as const };
  const reply = await invokeControl(scope, 'observeKafka', { group: data.group });
  expect(kafkaSample.parse(reply)).toEqual(data);
  await expect(invokeControl(scope, 'initializeOffsets', {})).rejects.toThrow();
  mock.mockImplementation(async () => ({
    StatusCode: 200,
    Payload: Buffer.from(JSON.stringify('a'.repeat(512 * 1024))),
  }));
  await expect(invokeControl(scope, 'observeKafka', {})).rejects.toThrow();
});

it('treats service ids as opaque, and verifies the actual durable execution name and qualified function', async () => {
  expect(matchesExecution(target, arn)).toBe(true);
  expect(matchesExecution(target, arn.replace('updateCollectors', 'drainCollector'))).toBe(false);
  expect(matchesExecution(target, arn.replace(':3/', ':$LATEST/'))).toBe(false);
  expect(matchesExecution(target, arn.replace('opaque-a', ''))).toBe(false);
  const answer = {
    Status: 'RUNNING',
    DurableExecutionArn: arn,
    FunctionArn: fn + '3',
    DurableExecutionName: target.executionName,
  };
  const client = promiseCommands(LambdaClient.prototype).mockImplementation(async () => answer);
  await expect(serviceStatus(s, arn, target)).resolves.toEqual('RUNNING');
  for (const patch of [
    { DurableExecutionName: 'wrong' },
    { FunctionArn: fn + '4' },
    { DurableExecutionArn: 'other' },
  ]) {
    client.mockImplementation(async () => ({ ...answer, ...patch }));
    await expect(serviceStatus(s, arn, target)).rejects.toThrow();
  }
});
