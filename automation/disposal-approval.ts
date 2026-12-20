import { isDeepStrictEqual } from 'node:util';
import { S3Client } from '@aws-sdk/client-s3';
import { z } from 'zod';
import { s3Objects } from '../lib/releases/aws.js';
import { objectRefSchema, strictJson, verifyObject } from '../lib/releases/manifest.js';
import {
  clock,
  config,
  env,
  ledger,
  sanitized,
  scope,
  type LambdaIdentity,
  type Scope,
} from './aws.js';
import {
  canonical,
  hash,
  identifier,
  instanceId,
  operationSchema,
  requireEvidence,
  volumeId,
  type WorkflowInput,
} from './contracts.js';
import { accept, type Dispatch } from './dispatch.js';
import { put, required, type Store } from './store.js';

export const disposalRequest = operationSchema.extend({
  kind: z.literal('dispose'),
  approvalId: identifier,
  priorAttemptId: identifier,
  instanceId,
  role: z.enum(['ingress', 'egress']),
});
const requestReview = disposalRequest
  .pick({ schemaVersion: true, deploymentId: true, kind: true, approvalId: true })
  .extend({ document: objectRefSchema });
const documentSchema = disposalRequest.extend({
  account: z.string(),
  region: z.string(),
  mode: z.enum(['ebs', 'msk']),
  groupArn: z.string(),
  desiredCapacity: z.int().min(3),
  startId: identifier,
  volumeId: volumeId.optional(),
  evidenceDigest: z.string().regex(/^[a-f0-9]{64}$/),
  issuedAt: z.int().positive(),
  expiresAt: z.int().positive(),
});
type Request = z.infer<typeof disposalRequest>;
export type DisposalReview = z.infer<typeof documentSchema> &
  Pick<z.infer<typeof requestReview>, 'document'>;
export const disposalApprovalKey = (id: string, approvalId: string) => ({
  pk: 'APPROVAL#' + id,
  sk: 'DISPOSAL#' + approvalId,
});

function reviewRequest(s: Scope, event: unknown) {
  const req = requestReview.safeParse(event);
  requireEvidence(
    req.success &&
      req.data.deploymentId === s.id &&
      req.data.document.key === 'approvals/disposal/' + req.data.approvalId + '.json',
    'UNTRUSTED_DISPOSAL',
  );
  return req.data;
}
export function validateDisposal(
  s: Scope,
  event: unknown,
  value: unknown,
  now: number,
): DisposalReview {
  const req = reviewRequest(s, event);
  const parsed = documentSchema.safeParse(value);
  requireEvidence(parsed.success, 'DISPOSAL_DOCUMENT');
  const p = parsed.data;
  const prefix = [
    'arn',
    s.partition,
    'autoscaling',
    s.region,
    s.account,
    'autoScalingGroup',
    '',
  ].join(':');
  const suffix = ':autoScalingGroupName/otel-' + s.id + '-' + p.role;
  requireEvidence(
    p.account === s.account &&
      p.region === s.region &&
      p.deploymentId === s.id &&
      p.mode === s.mode &&
      (s.mode === 'ebs' ? p.role === 'ingress' && p.volumeId : !p.volumeId) &&
      p.groupArn.startsWith(prefix) &&
      p.groupArn.endsWith(suffix) &&
      /^[a-f0-9-]{36}$/.test(p.groupArn.slice(prefix.length, -suffix.length)) &&
      p.operationId !== p.priorAttemptId &&
      p.approvalId === req.approvalId &&
      p.issuedAt <= now &&
      p.expiresAt > now &&
      p.expiresAt - p.issuedAt <= 3600,
    'DISPOSAL_NOT_APPROVED',
  );
  return { ...p, document: req.document };
}
export async function recordDisposal(db: Store, review: DisposalReview) {
  const row = await db.get<DisposalReview>(
    disposalApprovalKey(review.deploymentId, review.approvalId),
  );
  if (row.value) requireEvidence(isDeepStrictEqual(row.value, review), 'APPROVAL_CONFLICT');
  else await db.write([put(row, review)]);
  return {
    approvalId: review.approvalId,
    operationId: review.operationId,
    expiresAt: review.expiresAt,
  };
}
async function reviewedDisposal(s: Scope, event: unknown) {
  const req = reviewRequest(s, event);
  const client = new S3Client(config(s));
  try {
    const bytes = await s3Objects(env('ARTIFACT_BUCKET'), client, s.account).get(req.document);
    verifyObject(req.document, bytes);
    return validateDisposal(s, event, strictJson(bytes, 16384), clock());
  } finally {
    client.destroy();
  }
}
export function approveDisposal(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'approveRelease');
    return recordDisposal(ledger(s), await reviewedDisposal(s, event));
  });
}
export function inspectDisposalApproval(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'approveRelease');
    const query = requestReview
      .extend({ kind: z.literal('inspectDisposalApproval') })
      .safeParse(event);
    requireEvidence(query.success, 'INVALID_APPROVAL_LOOKUP');
    const proof = await reviewedDisposal(s, { ...query.data, kind: 'dispose' });
    const key = disposalApprovalKey(s.id, proof.approvalId);
    const row = await ledger(s).get<DisposalReview>(key);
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
      binding: hash(canonical(query.data)),
    };
  });
}
export function disposalInput(req: Request) {
  return {
    kind: 'drain' as const,
    instanceId: req.instanceId,
    role: req.role,
    hookAttempt: req.operationId,
    parked: [],
    disposal: { approvalId: req.approvalId, priorAttemptId: req.priorAttemptId },
  };
}
export async function approvedDisposal(
  s: Scope,
  db: Store,
  operationId: string,
  input: WorkflowInput,
  now: number,
) {
  requireEvidence(input.kind === 'drain' && input.disposal, 'DISPOSAL_NOT_APPROVED');
  const approvalId = input.disposal.approvalId;
  const row = await required<DisposalReview>(
    db,
    disposalApprovalKey(s.id, approvalId),
    'DISPOSAL_NOT_APPROVED',
  );
  const { document, ...proof } = row.value;
  validateDisposal(
    s,
    { schemaVersion: 1, deploymentId: s.id, kind: 'dispose', approvalId, document },
    proof,
    now,
  );
  requireEvidence(
    operationId === proof.operationId && isDeepStrictEqual(input, disposalInput(proof)),
    'DISPOSAL_NOT_APPROVED',
  );
  return row;
}
export async function requestDisposal(s: Scope, d: Dispatch, raw: unknown, now: () => number) {
  const parsed = disposalRequest.safeParse(raw);
  requireEvidence(parsed.success && parsed.data.deploymentId === s.id, 'INVALID_DISPOSAL');
  const request = parsed.data,
    input = disposalInput(request);
  const authorize = () => approvedDisposal(s, d.db, request.operationId, input, now());
  const { value: approval } = await authorize();
  return accept(
    d,
    request,
    'drainCollector',
    input,
    now(),
    async () => {
      await authorize();
    },
    approval.expiresAt,
  );
}
