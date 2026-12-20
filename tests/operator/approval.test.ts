import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { S3Client, GetObjectCommand } from '@aws-sdk/client-s3';
import { STSClient } from '@aws-sdk/client-sts';
import { LambdaClient, InvokeCommand } from '@aws-sdk/client-lambda';
import { DynamoDBDocumentClient, GetCommand } from '@aws-sdk/lib-dynamodb';
import { handler } from '../../automation/approveRelease.js';
import { hash, canonical } from '../../automation/contracts.js';
import { parse } from '../../tools/operator/args.js';
import { execute } from '../../tools/operator/run.js';

vi.mock('@aws-sdk/credential-providers', () => ({
  fromNodeProviderChain: () => async () => ({
    accessKeyId: 'synthetic-id',
    secretAccessKey: 'synthetic-secret',
    sessionToken: 'synthetic-session',
  }),
}));

const now = 1800000000;
const context = {
  invokedFunctionArn:
    'arn:aws:lambda:ap-southeast-2:111122223333:function:otel-example-approveRelease:live',
};
const proof = {
  schemaVersion: 1,
  deploymentId: 'example',
  account: '111122223333',
  region: 'ap-southeast-2',
  operationId: 'replay-1',
  approvalId: 'review-1',
  issuedAt: now - 45,
  expiresAt: now + 3600,
  volumeId: 'vol-1234567890abcdef0',
  startId: 'writer',
  revision: 'r0001',
  manifestDigest: 'a'.repeat(64),
  authorizationRevision: 'r0002',
  authorizationDigest: 'b'.repeat(64),
  routeGeneration: 8,
  routes: ['a'],
  readerDigest: 'c'.repeat(64),
  evidenceDigest: 'd'.repeat(64),
  writerFence: 'ORDERLY',
};
const bytes = Buffer.from(JSON.stringify(proof));
const document = {
  key: 'approvals/recovery/review-1.json',
  versionId: 'synthetic-version',
  sha256: hash(bytes),
};
const request = {
  kind: 'recover',
  deploymentId: 'example',
  schemaVersion: 1,
  approvalId: proof.approvalId,
  document,
};
const query = { ...request, kind: 'inspectRecoveryApproval' };
const key = { pk: 'APPROVAL#example', sk: 'RECOVERY#review-1' };
const row = { ...proof, ...key, document, _stamp: 'synthetic' };
const receipt = {
  approvalId: proof.approvalId,
  operationId: proof.operationId,
  expiresAt: proof.expiresAt,
  binding: hash(canonical(query)),
};
const command = [
  'approval',
  '--deployment',
  'example',
  '--region',
  proof.region,
  '--account',
  proof.account,
  '--request',
  'review.json',
];

function spy(client: object) {
  return vi.spyOn(client as { send(command: { input: object }): Promise<unknown> }, 'send');
}
function readers() {
  const object = spy(S3Client.prototype).mockResolvedValue({
    Body: { transformToByteArray: async () => bytes },
    VersionId: document.versionId,
    ContentLength: bytes.length,
    ServerSideEncryption: 'aws:kms',
  });
  const ledger = spy(DynamoDBDocumentClient.prototype).mockResolvedValue({ Item: row });
  return { object, ledger };
}
beforeEach(() => {
  vi.spyOn(Date, 'now').mockReturnValue(now * 1000);
  for (const [name, value] of Object.entries({
    MODE: 'ebs',
    DEPLOYMENT_ID: 'example',
    AWS_REGION: proof.region,
    CONTROL_TABLE: 'otel-example-control',
    ARTIFACT_BUCKET: 'otel-example-111122223333-ap-southeast-2',
  }))
    vi.stubEnv(name, value);
});
afterEach(() => {
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});

it('rechecks the sealed document and the sole matching approval row without writing', async () => {
  const { object, ledger } = readers();
  await expect(handler(query, context)).resolves.toEqual(receipt);
  expect(object).toHaveBeenCalledTimes(1);
  expect(object.mock.calls[0]?.[0]).toBeInstanceOf(GetObjectCommand);
  expect(object.mock.calls[0]?.[0].input).toMatchObject({
    Key: document.key,
    VersionId: document.versionId,
    ExpectedBucketOwner: proof.account,
  });
  expect(ledger).toHaveBeenCalledTimes(1);
  expect(ledger.mock.calls[0]?.[0]).toBeInstanceOf(GetCommand);
  expect(ledger.mock.calls[0]?.[0].input).toEqual({
    TableName: 'otel-example-control',
    Key: key,
    ConsistentRead: true,
  });
});
it('does not create an absent approval, accept drift or reveal recovery evidence', async () => {
  const { object, ledger } = readers();
  for (const input of [
    {},
    { ...query, approvalId: 'other' },
    { ...query, extra: 'private' },
    { ...query, deploymentId: 'other' },
    { ...query, document: { ...document, key: 'releases/foreign' } },
    { ...query, document: { ...document, versionId: 'wrong' } },
    { ...query, document: { ...document, sha256: 'a'.repeat(64) } },
  ])
    await expect(handler(input, context)).rejects.toThrow();
  expect(ledger).not.toHaveBeenCalled();
  for (const Item of [
    undefined,
    { ...row, pk: 'APPROVAL#other' },
    { ...row, sk: 'RECOVERY#other' },
    { ...row, routes: ['b'] },
    { ...row, operationId: 'other' },
    { ...row, document: { ...document, versionId: 'other' } },
    { ...row, approvalId: 'other' },
  ]) {
    ledger.mockResolvedValueOnce({ Item });
    await expect(handler(query, context)).rejects.toThrow('APPROVAL_UNVERIFIED');
  }
  vi.mocked(Date.now).mockReturnValue(proof.expiresAt * 1000);
  await expect(handler(query, context)).rejects.toThrow('RECOVERY_EXPIRED');
  expect(ledger.mock.calls.every(([m]) => m instanceof GetCommand)).toBe(true);
  expect(object.mock.calls.every(([m]) => m instanceof GetObjectCommand)).toBe(true);
});
it('restricts lookup to the original reviewer and refuses stale or mismatched receipts', async () => {
  const caller = {
    Account: proof.account,
    Arn: 'arn:aws:sts::111122223333:assumed-role/otel-example-inspector/session',
  };
  const sts = spy(STSClient.prototype).mockResolvedValue(caller);
  const invoke = spy(LambdaClient.prototype);
  const args = parse(command);
  await expect(execute(args, () => request)).rejects.toThrow('UNVERIFIED_CALLER');
  expect(invoke).not.toHaveBeenCalled();
  sts.mockResolvedValue({ ...caller, Arn: caller.Arn.replace('inspector', 'reviewer') });
  const send = (value: object) =>
    invoke.mockResolvedValueOnce({ StatusCode: 200, Payload: Buffer.from(JSON.stringify(value)) });
  send(receipt);
  await expect(execute(args, () => request)).resolves.toEqual(receipt);
  const call = invoke.mock.calls[0]?.[0] as InvokeCommand;
  expect(call).toBeInstanceOf(InvokeCommand);
  expect(call.input.FunctionName).toBe(context.invokedFunctionArn);
  expect(JSON.parse(Buffer.from(call.input.Payload as Uint8Array).toString())).toEqual(query);
  for (const problem of [
    { binding: 'b'.repeat(64) },
    { approvalId: 'other' },
    { expiresAt: now },
    { body: 'private' },
  ]) {
    send({ ...receipt, ...problem });
    await expect(execute(args, () => request)).rejects.toThrow();
  }
  expect(invoke).toHaveBeenCalledTimes(5);
  await expect(execute(args, () => query)).rejects.toThrow();
  expect(invoke).toHaveBeenCalledTimes(5);
});
it('can verify a lost disposal review reply without writing or authorizing recovery', async () => {
  const evidence = {
    schemaVersion: 1,
    kind: 'dispose',
    deploymentId: 'example',
    account: proof.account,
    region: proof.region,
    mode: 'ebs',
    approvalId: 'review-disposal',
    operationId: 'disposal-one',
    priorAttemptId: 'failed-one',
    role: 'ingress',
    instanceId: 'i-0123456789abcdef0',
    startId: proof.startId,
    volumeId: proof.volumeId,
    issuedAt: now - 120,
    expiresAt: now + 900,
    desiredCapacity: 3,
    groupArn:
      'arn:aws:autoscaling:ap-southeast-2:111122223333:autoScalingGroup:11111111-1111-4111-8111-111111111111:autoScalingGroupName/otel-example-ingress',
    evidenceDigest: 'a'.repeat(64),
  };
  const body = Buffer.from(JSON.stringify(evidence));
  const pinned = {
    key: 'approvals/disposal/review-disposal.json',
    versionId: 'synthetic-version',
    sha256: hash(body),
  };
  const change = { ...request, kind: 'dispose', approvalId: evidence.approvalId, document: pinned };
  const check = { ...change, kind: 'inspectDisposalApproval' };
  spy(S3Client.prototype).mockResolvedValue({
    Body: { transformToByteArray: async () => body },
    VersionId: pinned.versionId,
    ContentLength: body.length,
    ServerSideEncryption: 'aws:kms',
  });
  const item = {
    ...evidence,
    document: pinned,
    pk: 'APPROVAL#example',
    sk: 'DISPOSAL#review-disposal',
    _stamp: 'synthetic',
  };
  const db = spy(DynamoDBDocumentClient.prototype).mockResolvedValue({ Item: item });
  const result = await handler(check, context);
  expect(result).toEqual({
    approvalId: evidence.approvalId,
    operationId: evidence.operationId,
    expiresAt: evidence.expiresAt,
    binding: hash(canonical(check)),
  });
  expect(db.mock.calls.every(([m]) => m instanceof GetCommand)).toBe(true);
  db.mockResolvedValueOnce({ Item: { ...item, operationId: 'different' } });
  await expect(handler(check, context)).rejects.toThrow('APPROVAL_UNVERIFIED');
  const { lookupApproval } = await import('../../tools/operator/changes.js');
  const invoke = vi.fn(async () => result);
  await expect(
    lookupApproval(
      { account: evidence.account, region: evidence.region, deploymentId: evidence.deploymentId },
      change,
      invoke,
    ),
  ).resolves.toEqual(result);
  expect(invoke).toHaveBeenCalledExactlyOnceWith(context.invokedFunctionArn, check);
});
