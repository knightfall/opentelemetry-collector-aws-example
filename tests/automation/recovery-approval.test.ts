import { it, expect } from 'vitest';
import { validateRecovery, recordApproval } from '../../automation/recovery-approval.js';
import { MemoryStore } from './memory.js';
const scope = {
  partition: 'aws',
  id: 'example',
  region: 'ap-southeast-2',
  account: '111122223333',
  mode: 'ebs' as const,
};
const request = {
  schemaVersion: 1 as const,
  deploymentId: 'example',
  approvalId: 'approval',
  kind: 'recover' as const,
  document: { key: 'approvals/recovery/approval.json', versionId: 'v1', sha256: '0'.repeat(64) },
};
const proof = {
  schemaVersion: 1,
  deploymentId: 'example',
  account: scope.account,
  region: scope.region,
  operationId: 'replay',
  approvalId: 'approval',
  issuedAt: 990,
  expiresAt: 3600,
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
it('does not accept a delivery exclusion on an approval that only preserves a crash source', () => {
  const preserve = { ...proof, writerFence: 'COMPUTE_STOPPED', preserveOnly: true };
  const deliveryProofDigest = 'e'.repeat(64);
  expect(validateRecovery(scope, request, preserve, 1000)).toMatchObject({ preserveOnly: true });
  expect(validateRecovery(scope, request, { ...proof, deliveryProofDigest }, 1000)).toMatchObject({
    deliveryProofDigest,
  });
  expect(() =>
    validateRecovery(scope, request, { ...preserve, deliveryProofDigest }, 1000),
  ).toThrow('RECOVERY_DOCUMENT');
});
it('binds replay approval to account, deployment, expiry, historical writer and one eligible destination set', async () => {
  const db = new MemoryStore();
  const review = validateRecovery(scope, request, proof, 1000);
  expect(review.routes).toEqual(['a']);
  for (const patch of [
    { region: 'wrong' },
    { issuedAt: 1100 },
    { expiresAt: 1000 },
    { expiresAt: proof.issuedAt + 72 * 3600 + 1 },
    { routes: [] },
    { routes: ['b', 'b'] },
    { approvalId: 'other' },
    { volumeId: 'unchecked' },
    { override: true },
    { authorizationDigest: 'wrong' },
  ])
    expect(() => validateRecovery(scope, request, { ...proof, ...patch }, 1000)).toThrow();
  expect(() =>
    validateRecovery(
      scope,
      { ...request, document: { ...request.document, key: 'releases/approval.json' } },
      proof,
      1000,
    ),
  ).toThrow();
  await recordApproval(db, review);
  await recordApproval(db, review);
  await expect(recordApproval(db, { ...review, operationId: 'other' })).rejects.toThrow();
});
