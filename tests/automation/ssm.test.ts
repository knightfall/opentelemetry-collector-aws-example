import { expect, it } from 'vitest';
import { commandParameters, documents } from '../../scripts/ssm/documents.js';
import { adopt, parseResult, verifyDocument } from '../../automation/ssm.js';

const id = 'i-0123456789abcdef0';
const target = {
  deploymentId: 'example',
  actionId: 'stage-001',
  operationId: 'change',
  instanceId: id,
  hostGeneration: 5,
  verb: 'stage' as const,
  expectedRevision: 'r0001',
  revision: 'r0002',
};
const document = documents('example').stage;
const request = {
  DocumentName: document.name,
  DocumentVersion: '1',
  InstanceIds: [id],
  Comment: 'change/stage-001',
  Parameters: commandParameters(target),
};
const result = {
  schemaVersion: 1,
  instanceId: id,
  actionId: 'stage-001',
  hostGeneration: 5,
  status: 'OK',
  stagedRevision: 'r0002',
  observedRevision: 'r0001',
};
it('only adopts a unique command matching exact parameters, document and instance', () => {
  const command = { ...request, CommandId: 'id-one' };
  expect(adopt(request, [command])).toBe('id-one');
  expect(adopt(request, [{ ...command, Comment: 'different' }])).toBeUndefined();
  for (const diff of [{ DocumentVersion: '2' }, { InstanceIds: [] }, { Parameters: {} }]) {
    expect(() => adopt(request, [{ ...command, ...diff }])).toThrow();
  }
  expect(() => adopt(request, [command, { ...command, CommandId: 'id-two' }])).toThrow();
});
it('requires a version-one document controlled by the expected account and matching both digests', () => {
  const meta = {
    Name: document.name,
    Owner: '111122223333',
    Status: 'Active' as const,
    DocumentType: 'Command' as const,
    DocumentVersion: '1',
    DefaultVersion: '1',
    LatestVersion: '1',
    HashType: 'Sha256' as const,
    Hash: document.sha256,
  };
  const test = (m: typeof meta, d: unknown = document.content) =>
    verifyDocument('111122223333', document, m, JSON.stringify(d));
  expect(() => test(meta)).not.toThrow();
  expect(() => test({ ...meta, LatestVersion: '2' })).toThrow();
  expect(() => test({ ...meta, Hash: 'a'.repeat(64) })).toThrow();
  expect(() => test({ ...meta, Owner: 'Amazon' })).toThrow();
  expect(() => test(meta, { ...document.content, mainSteps: [] })).toThrow();
});
it('drops raw command responses and rejects mismatched identity and unreviewed fields', () => {
  expect(parseResult(target, JSON.stringify(result))).toEqual(result);
  for (const diff of [
    { instanceId: 'i-00000000000000000' },
    { hostGeneration: 6 },
    { credentials: 'private' },
    { status: 'BLOCKED' },
    { stagedRevision: 'r1111' },
  ])
    expect(() => parseResult(target, JSON.stringify({ ...result, ...diff }))).toThrow(
      'HOST_RESULT',
    );
  expect(() => parseResult(target, 'malformed response')).toThrow('HOST_RESULT');
});
