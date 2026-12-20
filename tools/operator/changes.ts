import { RegionInfo } from 'aws-cdk-lib/region-info';
import { z } from 'zod';
import { matchesExecution } from '../../automation/aws.js';
import {
  canonical,
  hash,
  identifier,
  nameFor,
  operationSchema,
  parseDeployment,
  requireEvidence,
} from '../../automation/contracts.js';
import { functionArn, reference } from '../../automation/dispatch.js';
import { disposalRequest } from '../../automation/disposal-approval.js';
import { recoveryRequest } from '../../automation/monitor-recovery.js';
import { objectRefSchema } from '../../lib/releases/manifest.js';
import { target, type Target } from './drill.js';

export function resolved(scope: Target) {
  const verified = target.parse(scope);
  const partition = RegionInfo.get(verified.region).partition;
  requireEvidence(
    partition && ['aws', 'aws-cn', 'aws-us-gov'].includes(partition),
    'UNKNOWN_REGION',
  );
  return { ...verified, partition };
}

const approval = operationSchema.omit({ operationId: true }).extend({
  kind: z.enum(['recover', 'dispose']),
  approvalId: identifier,
  document: objectRefSchema,
});
const approvalReceipt = z.strictObject({
  operationId: identifier,
  approvalId: identifier,
  expiresAt: z.int().positive(),
});
const submissionReceipt = z.strictObject({
  operationId: identifier,
  executionArn: z.string().max(2048),
  disposition: z.enum(['ACCEPTED', 'JOINED']),
});

function change(scope: Target, input: unknown) {
  const { deploymentId: id } = scope;
  const a = approval.safeParse(input);
  if (a.success) {
    requireEvidence(
      a.data.deploymentId === id &&
        a.data.document.key ===
          (a.data.kind === 'dispose' ? 'approvals/disposal/' : 'approvals/recovery/') +
            a.data.approvalId +
            '.json',
      'APPROVAL_SCOPE',
    );
    return { handler: 'approveRelease', request: a.data } as const;
  }
  const r = z.union([recoveryRequest, disposalRequest]).safeParse(input);
  if (r.success) {
    requireEvidence(r.data.deploymentId === id, 'RECOVERY_SCOPE');
    return { handler: 'reconciler', request: r.data } as const;
  }
  return { handler: 'dispatchDeployment', request: parseDeployment(input, id) } as const;
}

export function plan(scope: Target, input: unknown) {
  const env = resolved(scope);
  const proposal = change(env, input);
  const alias = functionArn(env, scope.deploymentId, proposal.handler);
  const sha256 = hash(canonical({ schemaVersion: 1, alias, request: proposal.request }));
  return { ...proposal, alias, sha256 };
}

type Invoke = (alias: string, request: object) => Promise<unknown>;
export async function lookupApproval(scope: Target, input: unknown, invoke: Invoke) {
  const reviewed = plan(scope, input);
  requireEvidence(reviewed.handler === 'approveRelease', 'REVIEW_REQUIRED');
  const query = {
    ...reviewed.request,
    kind:
      reviewed.request.kind === 'dispose' ? 'inspectDisposalApproval' : 'inspectRecoveryApproval',
  };
  const binding = hash(canonical(query));
  const receipt = approvalReceipt
    .extend({ binding: z.literal(binding) })
    .parse(await invoke(reviewed.alias, query));
  requireEvidence(
    receipt.approvalId === reviewed.request.approvalId &&
      receipt.expiresAt > Math.floor(Date.now() / 1000),
    'APPROVAL_UNVERIFIED',
  );
  return receipt;
}

export async function submit(scope: Target, input: unknown, approved: string, invoke: Invoke) {
  const p = plan(scope, input);
  requireEvidence(approved === p.sha256, 'PLAN_CHANGED');
  try {
    const response = await invoke(p.alias, p.request);
    if (p.handler === 'approveRelease') {
      const result = approvalReceipt.parse(response);
      requireEvidence(
        result.approvalId === p.request.approvalId &&
          result.expiresAt > Math.floor(Date.now() / 1000),
        'APPROVAL_MISMATCH',
      );
      return result;
    }
    const result = submissionReceipt.parse(response);
    const workflow =
      p.handler === 'reconciler'
        ? p.request.kind === 'dispose'
          ? 'drainCollector'
          : 'recoverWalVolume'
        : 'deployConfiguration';
    const command = {
      functionArn: functionArn(resolved(scope), scope.deploymentId, workflow),
      executionName: nameFor(scope, workflow, reference(p.request)),
      payload: '',
    };
    requireEvidence(
      result.operationId === p.request.operationId &&
        matchesExecution(command, result.executionArn),
      'SUBMISSION_MISMATCH',
    );
    return result;
  } catch {
    // The alias may have durably committed even if no receipt arrived.
    throw new Error('SUBMISSION_UNKNOWN');
  }
}
