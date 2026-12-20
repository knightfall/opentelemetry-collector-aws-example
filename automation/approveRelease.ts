import { approveDisposal, inspectDisposalApproval } from './disposal-approval.js';
import type { LambdaIdentity } from './aws.js';
import { approveRecovery, inspectRecoveryApproval } from './recovery-approval.js';
import { releaseRuntime } from '../lib/releases/aws.js';

// Only the reviewer can invoke this alias. This role can write APPROVAL, never RELEASE or DEPLOY.
export async function handler(event: unknown, context: LambdaIdentity) {
  if (
    event &&
    typeof event === 'object' &&
    'kind' in event &&
    event.kind === 'inspectDisposalApproval'
  )
    return inspectDisposalApproval(event, context);
  if (event && typeof event === 'object' && 'kind' in event && event.kind === 'dispose')
    return approveDisposal(event, context);
  if (
    event &&
    typeof event === 'object' &&
    'kind' in event &&
    event.kind === 'inspectRecoveryApproval'
  )
    return inspectRecoveryApproval(event, context);
  if (event && typeof event === 'object' && 'kind' in event && event.kind === 'recover')
    return approveRecovery(event, context);
  try {
    return await releaseRuntime(process.env).approve(event);
  } catch {
    throw new Error('Approval refused. Verify deployment, revision, version and expiry.');
  }
}
