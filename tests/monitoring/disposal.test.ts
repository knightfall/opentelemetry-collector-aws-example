import { expect, it } from 'vitest';
import {
  disposalApprovalKey,
  requestDisposal,
  validateDisposal,
  recordDisposal,
} from '../../automation/disposal-approval.js';
import { parseTrigger } from '../../automation/reconciler.js';
import { id, s, services, msk, disk } from './fixtures.js';

const request = {
  schemaVersion: 1 as const,
  kind: 'dispose' as const,
  deploymentId: s.id,
  operationId: 'dispose-one',
  approvalId: 'review-one',
  priorAttemptId: 'failed-one',
  role: 'ingress' as const,
  instanceId: id,
};
const review = {
  ...request,
  account: s.account,
  region: s.region,
  mode: s.mode,
  volumeId: disk,
  startId: 'stopped',
  groupArn:
    'arn:aws:autoscaling:ap-southeast-2:111122223333:autoScalingGroup:11111111-1111-4111-8111-111111111111:autoScalingGroupName/otel-example-ingress',
  desiredCapacity: 3,
  evidenceDigest: 'a'.repeat(64),
  issuedAt: 1000,
  expiresAt: 2000,
};
const document = {
  key: 'approvals/disposal/review-one.json',
  versionId: 'version-one',
  sha256: 'b'.repeat(64),
};
const approve = {
  kind: 'dispose',
  schemaVersion: 1,
  deploymentId: s.id,
  approvalId: 'review-one',
  document,
};
it('separates operator dispatch from immutable document review', async () => {
  const { dispatch, db, calls } = services();
  expect(parseTrigger(s, request, 1010)).toEqual(request);
  await expect(requestDisposal(s, dispatch, request, () => 1010)).rejects.toThrow(
    'DISPOSAL_NOT_APPROVED',
  );
  const approved = validateDisposal(s, approve, review, 1010);
  await recordDisposal(db, approved);
  await recordDisposal(db, approved);
  expect((await db.get(disposalApprovalKey(s.id, request.approvalId))).value).toEqual(approved);
  await expect(recordDisposal(db, { ...approved, desiredCapacity: 5 })).rejects.toThrow(
    'APPROVAL_CONFLICT',
  );
  for (const patch of [
    { operationId: 'other' },
    { priorAttemptId: 'other' },
    { instanceId: 'i-99999999999999999' },
    { role: 'egress' },
    { force: true },
  ])
    await expect(
      requestDisposal(s, dispatch, { ...request, ...patch }, () => 1010),
    ).rejects.toThrow();
  expect(calls).toHaveLength(0);
  await expect(requestDisposal(s, dispatch, request, () => 1010)).resolves.toMatchObject({
    disposition: 'ACCEPTED',
  });
  await expect(requestDisposal(s, dispatch, request, () => 1011)).resolves.toMatchObject({
    disposition: 'JOINED',
  });
  await expect(requestDisposal(s, dispatch, request, () => 2000)).rejects.toThrow();
  expect(calls).toHaveLength(1);
});
it.each([
  { account: '000011112222' },
  { region: 'us-east-1' },
  { groupArn: 'foreign' },
  { role: 'egress' },
  { operationId: 'failed-one' },
  { mode: 'msk' },
  { desiredCapacity: 2 },
  { expiresAt: 1000 },
  { issuedAt: 1011 },
  { expiresAt: 7200 },
  { volumeId: undefined },
  { decrement: true },
])('rejects unsafe disposal authorization %o', (change) => {
  expect(() => validateDisposal(s, approve, { ...review, ...change }, 1010)).toThrow();
});
it('requires an exact MSK approval without a source volume', () => {
  const { volumeId, ...candidate } = review;
  expect(volumeId).toBe(disk);
  expect(validateDisposal(msk, approve, { ...candidate, mode: 'msk' }, 1010)).toMatchObject({
    mode: 'msk',
  });
  expect(() => validateDisposal(msk, approve, { ...review, mode: 'msk' }, 1010)).toThrow();
});
