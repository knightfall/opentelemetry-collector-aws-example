import { isDeepStrictEqual } from 'node:util';
import { S3Client } from '@aws-sdk/client-s3';
import { z } from 'zod';
import { s3Objects } from '../lib/releases/aws.js';
import { objectRefSchema, strictJson, verifyObject } from '../lib/releases/manifest.js';
import {
  type LambdaIdentity,
  type Scope,
  clock,
  config,
  env,
  ledger,
  sanitized,
  scope,
} from './aws.js';
import {
  canonical,
  hash,
  identifier,
  operationSchema,
  requireEvidence,
  revision,
  volumeId,
} from './contracts.js';
import { put, type Store } from './store.js';

const approval = operationSchema.omit({ operationId: true }).extend({
  kind: z.literal('recover'),
  approvalId: identifier,
  document: objectRefSchema,
});
const inspection = approval.extend({ kind: z.literal('inspectRecoveryApproval') });
const digest = z.string().regex(/^[0-9a-f]{64}$/);
export const recoveryDocument = operationSchema
  .extend({
    approvalId: identifier,
    volumeId,
    account: z.string().regex(/^[0-9]{12}$/),
    region: z.string(),
    startId: identifier,
    revision,
    manifestDigest: digest,
    readerDigest: digest,
    evidenceDigest: digest,
    deliveryProofDigest: digest.optional(),
    authorizationRevision: revision,
    authorizationDigest: digest,
    routeGeneration: z.int().positive(),
    routes: z
      .array(z.enum(['main', 'a', 'b']))
      .min(1)
      .max(3)
      .refine((r) => r.length === new Set(r).size),
    writerFence: z.enum(['ORDERLY', 'COMPUTE_STOPPED']),
    // A narrower, separately approved operation. It can never launch a worker.
    preserveOnly: z.literal(true).optional(),
    issuedAt: z.int().positive(),
    expiresAt: z.int().positive(),
  })
  .refine((r) => !r.preserveOnly || r.deliveryProofDigest === undefined);
export type RecoveryApproval = z.infer<typeof recoveryDocument> &
  Pick<z.infer<typeof approval>, 'document'>;
export const recoveryApprovalKey = (id: string, ref: string) => ({
  pk: 'APPROVAL#' + id,
  sk: 'RECOVERY#' + ref,
});
function checkRequest(s: Scope, event: unknown) {
  const req = approval.safeParse(event);
  requireEvidence(
    s.mode === 'ebs' &&
      req.success &&
      req.data.deploymentId === s.id &&
      req.data.document.key === 'approvals/recovery/' + req.data.approvalId + '.json',
    'UNTRUSTED_RECOVERY',
  );
  return req.data;
}
export function validateRecovery(
  s: Scope,
  event: unknown,
  value: unknown,
  now: number,
): RecoveryApproval {
  const req = checkRequest(s, event);
  const parsed = recoveryDocument.safeParse(value);
  requireEvidence(parsed.success, 'RECOVERY_DOCUMENT');
  const p = parsed.data;
  requireEvidence(
    p.deploymentId === s.id &&
      p.region === s.region &&
      p.account === s.account &&
      p.approvalId === req.approvalId &&
      p.issuedAt <= now &&
      p.expiresAt > now &&
      p.expiresAt - p.issuedAt <= 72 * 3600,
    'RECOVERY_EXPIRED',
  );
  return { ...p, document: req.document };
}
export async function recordApproval(db: Store, review: RecoveryApproval) {
  const key = recoveryApprovalKey(review.deploymentId, review.approvalId);
  const prior = await db.get<RecoveryApproval>(key);
  if (prior.value) requireEvidence(isDeepStrictEqual(prior.value, review), 'APPROVAL_CONFLICT');
  else await db.write([put(prior, review)]);
  return {
    operationId: review.operationId,
    approvalId: review.approvalId,
    expiresAt: review.expiresAt,
  };
}
async function reviewedDocument(s: Scope, event: unknown) {
  const request = checkRequest(s, event);
  const client = new S3Client(config(s));
  try {
    const bytes = await s3Objects(env('ARTIFACT_BUCKET'), client, s.account).get(request.document);
    verifyObject(request.document, bytes);
    return validateRecovery(s, event, strictJson(bytes, 16384), clock());
  } finally {
    client.destroy();
  }
}

// A reviewer who lost the invoke receipt can prove the exact committed
// approval without resubmission. Never create, renew, or replace a row here.
export function inspectRecoveryApproval(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'approveRelease');
    const parsed = inspection.safeParse(event);
    requireEvidence(parsed.success, 'INVALID_APPROVAL_LOOKUP');
    const proof = await reviewedDocument(s, { ...parsed.data, kind: 'recover' });
    const key = recoveryApprovalKey(s.id, proof.approvalId);
    const row = await ledger(s).get<RecoveryApproval>(key);
    requireEvidence(
      isDeepStrictEqual(row.key, key) &&
        isDeepStrictEqual(row.value, proof) &&
        proof.expiresAt > clock(),
      'APPROVAL_UNVERIFIED',
    );
    return {
      approvalId: proof.approvalId,
      operationId: proof.operationId,
      expiresAt: proof.expiresAt,
      binding: hash(canonical(parsed.data)),
    };
  });
}
export function approveRecovery(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'approveRelease');
    return recordApproval(ledger(s), await reviewedDocument(s, event));
  });
}
