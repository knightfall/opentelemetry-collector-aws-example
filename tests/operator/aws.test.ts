import { afterEach, describe, expect, it, vi } from 'vitest';
import { STSClient } from '@aws-sdk/client-sts';
import { CloudWatchClient } from '@aws-sdk/client-cloudwatch';
import { LambdaClient, InvokeCommand, GetDurableExecutionCommand } from '@aws-sdk/client-lambda';
import { SSMClient } from '@aws-sdk/client-ssm';
import { DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { parse } from '../../tools/operator/args.js';
import { execute } from '../../tools/operator/run.js';
import { plan } from '../../tools/operator/changes.js';
import { readOnly } from '../../tools/operator/aws.js';

const temporary = () => ({
  accessKeyId: 'synthetic-id',
  secretAccessKey: 'synthetic-secret',
  sessionToken: 'synthetic-session',
  expiration: new Date(Date.now() + 900000),
});
const session = vi.fn(async () => temporary());
vi.mock('@aws-sdk/credential-providers', () => ({ fromNodeProviderChain: () => session }));

const scope = { account: '111122223333', region: 'ap-southeast-2', deploymentId: 'example' };
const caller = {
  Account: scope.account,
  Arn: 'arn:aws:sts::111122223333:assumed-role/otel-example-inspector/incident',
};
const request = {
  schemaVersion: 1,
  deploymentId: 'example',
  operationId: 'deploy-r0043-1',
  strategy: 'ssm',
  expectedRevision: 'r0042',
  revision: 'r0043',
};
const cmd = {
  command: 'submit' as const,
  scope,
  request: 'test.json',
  sha256: plan(scope, request).sha256,
};
afterEach(() => {
  session.mockClear();
  vi.restoreAllMocks();
});

// AWS clients also expose a callback overload. This CLI calls only the
// Promise form, so constrain the spy to that form.
function sendSpy(client: object) {
  return vi.spyOn(client as { send(command: { input: object }): Promise<unknown> }, 'send');
}

describe('operator cloud boundary without credentials', () => {
  it('never constructs a cloud call for help, a local drill, a local plan or checksum drift', async () => {
    const sts = sendSpy(STSClient.prototype).mockRejectedValue(new Error('private'));
    await execute(parse([]));
    await execute(parse(['drill', '--incident', 'tests/operator/fixtures/growth.json']));
    await execute({ command: 'plan', scope, request: 'path' }, () => request);
    await expect(execute({ ...cmd, sha256: 'a'.repeat(64) }, () => request)).rejects.toThrow();
    expect(session).not.toHaveBeenCalled();
    expect(sts).not.toHaveBeenCalled();
  });
  it('rejects a missing session token or expired credentials before any cloud request', async () => {
    const sts = sendSpy(STSClient.prototype).mockResolvedValue(caller);
    for (const invalid of [{ sessionToken: '' }, { expiration: new Date(0) }]) {
      session.mockResolvedValueOnce({ ...temporary(), ...invalid });
      await expect(readOnly(scope, async () => ({}))).rejects.toThrow('TEMPORARY_SESSION');
    }
    expect(sts).not.toHaveBeenCalled();
  });
  it('checks the target account and partition before any mutation', async () => {
    const invoke = sendSpy(LambdaClient.prototype).mockRejectedValue(new Error('private'));
    const sts = sendSpy(STSClient.prototype).mockResolvedValue({
      ...caller,
      Account: '999900001111',
    });
    await expect(execute(cmd, () => request)).rejects.toThrow();
    sts.mockResolvedValue({ ...caller, Arn: caller.Arn.replace('arn:aws:', 'arn:aws-cn:') });
    await expect(execute(cmd, () => request)).rejects.toThrow();
    sts.mockResolvedValue(caller);
    await expect(execute(cmd, () => request)).rejects.toThrow('UNVERIFIED_CALLER');
    expect(invoke).not.toHaveBeenCalled();
  });
  it('scopes a synchronous request only to the reviewed control alias and never retries an unknown result', async () => {
    sendSpy(STSClient.prototype).mockResolvedValue({
      ...caller,
      Arn: caller.Arn.replace('inspector', 'deployer'),
    });
    const invoke = sendSpy(LambdaClient.prototype).mockRejectedValue(new Error('private'));
    await expect(execute(cmd, () => request)).rejects.toThrow('SUBMISSION_UNKNOWN');
    expect(session).toHaveBeenCalledTimes(1);
    expect(invoke).toHaveBeenCalledTimes(1);
    const call = invoke.mock.calls[0]![0] as InvokeCommand;
    expect(call).toBeInstanceOf(InvokeCommand);
    expect(call.input.FunctionName).toBe(plan(scope, request).alias);
    expect(call.input.InvocationType).toBe('RequestResponse');
    expect(call.input.Payload).toBeInstanceOf(Uint8Array);
    expect(JSON.parse(Buffer.from(call.input.Payload as Uint8Array).toString())).toEqual(request);
  });
  it('keeps diagnostic queries strongly consistent and omits durable input and output', async () => {
    sendSpy(STSClient.prototype).mockResolvedValue(caller);
    const db = sendSpy(DynamoDBDocumentClient.prototype).mockResolvedValue({});
    const cw = sendSpy(CloudWatchClient.prototype)
      .mockResolvedValueOnce({
        MetricAlarms: [{ AlarmName: 'otel-example-test' }],
        NextToken: 'next',
      })
      .mockResolvedValueOnce({ MetricAlarms: [{ AlarmName: 'otel-example-other' }] });
    const lambda = sendSpy(LambdaClient.prototype).mockResolvedValue({
      DurableExecutionArn: 'test',
      DurableExecutionName: 'execution',
      FunctionArn: 'function:live',
      Status: 'RUNNING',
    });
    const ssm = sendSpy(SSMClient.prototype).mockResolvedValue({
      Parameter: { Name: '/otel/example/active', Type: 'String', Value: '{}' },
    });
    await readOnly(scope, async (api) => {
      await api.active();
      await api.db.list('DEPLOY#example', 'SLOT#');
      const target = { functionArn: 'function:live', executionName: 'execution' };
      await expect(api.execution('test', target)).resolves.toBe('RUNNING');
      for (const drift of [{ functionArn: 'wrong' }, { executionName: 'wrong' }])
        await expect(api.execution('test', { ...target, ...drift })).rejects.toThrow(
          'UNVERIFIED_EXECUTION',
        );
      expect(await api.alarms()).toHaveLength(2);
    });
    expect(session).toHaveBeenCalledTimes(1);
    expect(db.mock.calls[0]?.[0].input).toMatchObject({
      TableName: 'otel-example-control',
      ConsistentRead: true,
    });
    expect(ssm.mock.calls[0]?.[0].input).toMatchObject({
      Name: '/otel/example/active',
      WithDecryption: false,
    });
    expect(lambda.mock.calls[0]?.[0]).toBeInstanceOf(GetDurableExecutionCommand);
    expect(cw.mock.calls[1]?.[0].input).toMatchObject({
      AlarmNamePrefix: 'otel-example-',
      NextToken: 'next',
    });
    expect(lambda.mock.calls[0]?.[0].input).toMatchObject({
      DurableExecutionArn: 'test',
      IncludeExecutionData: false,
    });
  });
});
