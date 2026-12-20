import { describe, expect, it, vi } from 'vitest';
import { mkdtempDisposableSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { nameFor } from '../../automation/contracts.js';
import { reference } from '../../automation/dispatch.js';
import { plan, submit } from '../../tools/operator/changes.js';
import { parse, readRequest } from '../../tools/operator/args.js';

const scope = { account: '111122223333', region: 'ap-southeast-2', deploymentId: 'example' };
const base = { schemaVersion: 1, deploymentId: scope.deploymentId };
const deploy = {
  ...base,
  operationId: 'deploy-43',
  expectedRevision: 'r0042',
  revision: 'r0043',
  strategy: 'ssm',
};
const recovery = {
  ...base,
  kind: 'recover',
  operationId: 'recover-1',
  volumeId: 'vol-0123456789abcdef0',
  approvalId: 'review-1',
};
const approval = {
  ...base,
  kind: 'recover',
  approvalId: 'review-1',
  document: {
    key: 'approvals/recovery/review-1.json',
    versionId: 'version1',
    sha256: 'f'.repeat(64),
  },
};
const prefix = 'arn:aws:lambda:ap-southeast-2:111122223333:function:otel-example-';
function receipt(request: typeof deploy | typeof recovery) {
  const workflow = 'strategy' in request ? 'deployConfiguration' : 'recoverWalVolume';
  const name = nameFor(scope, workflow, reference(request));
  return {
    operationId: request.operationId,
    disposition: 'JOINED',
    executionArn: prefix + workflow + ':7/durable-execution/' + name + '/run1',
  };
}

describe('change review', () => {
  it('constructs a deterministic target and digest only from strict, supported requests', () => {
    const review = plan(scope, deploy);
    expect(review.alias).toBe(prefix + 'dispatchDeployment:live');
    expect(plan(scope, Object.fromEntries(Object.entries(deploy).reverse()))).toEqual(review);
    expect(plan({ ...scope, region: 'us-west-2' }, deploy).sha256).not.toBe(review.sha256);
    expect(plan(scope, { ...deploy, revision: 'r0044' }).sha256).not.toBe(review.sha256);
    expect(plan(scope, approval).alias).toBe(prefix + 'approveRelease:live');
    expect(plan(scope, recovery).alias).toBe(prefix + 'reconciler:live');
    for (const bad of [
      { ...deploy, expectedRevision: null },
      { ...deploy, roleArn: 'arbitrary' },
      { ...deploy, deploymentId: 'other' },
      { ...approval, approvalId: 'other' },
      { ...recovery, force: true },
      { ...recovery, kind: 'reset' },
      { ...recovery, kind: 'recover', volumeId: '*' },
      { ...base, kind: 'recover' },
    ])
      expect(() => plan(scope, bad)).toThrow();
  });
  it('makes at most one approved call, validates the exact durable binding and reports no false success', async () => {
    for (const request of [deploy, recovery]) {
      const review = plan(scope, request);
      const ok = receipt(request);
      const invoke = vi.fn(async () => ok);
      await expect(submit(scope, request, '0'.repeat(64), invoke)).rejects.toThrow();
      expect(invoke).not.toHaveBeenCalled();
      await expect(submit(scope, request, review.sha256, invoke)).resolves.toEqual(ok);
      expect(invoke).toHaveBeenCalledExactlyOnceWith(review.alias, request);
      for (const reply of [
        { ...ok, executionArn: ok.executionArn.replace('example', 'other') },
        { ...ok, executionArn: ok.executionArn.replace('/run1', '/../run2') },
        { ...ok, operationId: 'wrong' },
        { ...ok, details: 'private' },
      ])
        await expect(submit(scope, request, review.sha256, async () => reply)).rejects.toThrow();
      const timeout = vi.fn(async () => {
        throw new Error('private');
      });
      await expect(submit(scope, request, review.sha256, timeout)).rejects.toThrow(
        'SUBMISSION_UNKNOWN',
      );
      expect(timeout).toHaveBeenCalledTimes(1);
    }
  });
  it('keeps recovery approval independent of dispatch', async () => {
    const review = plan(scope, approval);
    const reply = {
      operationId: 'recover-1',
      approvalId: 'review-1',
      expiresAt: Math.floor(Date.now() / 1000) + 300,
    };
    await expect(submit(scope, approval, review.sha256, async () => reply)).resolves.toEqual(reply);
    await expect(
      submit(scope, approval, review.sha256, async () => ({ ...reply, approvalId: 'other' })),
    ).rejects.toThrow();
    await expect(
      submit(scope, approval, review.sha256, async () => ({ ...reply, expiresAt: 1 })),
    ).rejects.toThrow('SUBMISSION_UNKNOWN');
  });
});
describe('operator arguments', () => {
  it('reads one bounded UTF-8 JSON file and refuses symlinks, duplicate keys and invalid bytes', () => {
    using dir = mkdtempDisposableSync(join(tmpdir(), 'operator-input-'));
    const path = join(dir.path, 'request.json');
    const link = join(dir.path, 'alias.json');
    writeFileSync(path, JSON.stringify(deploy));
    symlinkSync(path, link);
    expect(readRequest(path)).toEqual(deploy);
    for (const invalid of [link, dir.path]) expect(() => readRequest(invalid)).toThrow();
    for (const data of ['', '{"id":1,"id":2}', Buffer.from([34, 255, 34]), ' '.repeat(262145)]) {
      writeFileSync(path, data);
      expect(() => readRequest(path)).toThrow();
    }
  });
  const flags = ['--deployment', 'example', '--account', scope.account, '--region', scope.region];
  it('defaults only to help and rejects mixed modes, duplicate flags, bodies and unreviewed changes', () => {
    expect(parse([])).toEqual({ command: 'help' });
    expect(parse(['status', ...flags])).toEqual({ command: 'status', scope });
    for (const argv of [
      ['submit', ...flags, '--request', 'path'],
      ['status', ...flags, '--region', 'us-west-2'],
      ['inspect', ...flags],
      ['status', ...flags, '--operation', 'other'],
      ['status', ...flags, '--force'],
      ['drill', '--incident', 'file', ...flags],
      ['plan', ...flags, '--request', '{"x":1}'],
      ['workflow', ...flags],
      ['submit', ...flags, '--request', 'file', '--sha256', 'zzz'],
    ])
      expect(() => parse(argv)).toThrow();
  });
});
it('reviews and dispatches retained disposal through separate aliases with no policy override', async () => {
  const review = {
    ...approval,
    kind: 'dispose',
    document: { ...approval.document, key: 'approvals/disposal/review-1.json' },
  };
  const request = {
    ...base,
    kind: 'dispose',
    operationId: 'dispose-one',
    priorAttemptId: 'old-one',
    role: 'ingress',
    approvalId: review.approvalId,
    instanceId: 'i-0123456789abcdef0',
  };
  expect(plan(scope, review).alias).toBe(prefix + 'approveRelease:live');
  expect(() => plan(scope, { ...review, document: approval.document })).toThrow();
  expect(() => plan(scope, { ...request, force: true })).toThrow();
  const proposal = plan(scope, request);
  expect(proposal.alias).toBe(prefix + 'reconciler:live');
  const name = nameFor(scope, 'drainCollector', reference(request));
  const reply = {
    operationId: request.operationId,
    executionArn: prefix + 'drainCollector:7/durable-execution/' + name + '/run1',
    disposition: 'ACCEPTED',
  };
  await expect(submit(scope, request, proposal.sha256, async () => reply)).resolves.toEqual(reply);
  await expect(
    submit(scope, request, proposal.sha256, async () => ({
      ...reply,
      executionArn: reply.executionArn.replace('drainCollector', 'recoverWalVolume'),
    })),
  ).rejects.toThrow('SUBMISSION_UNKNOWN');
});
