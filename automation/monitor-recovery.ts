import { z } from 'zod';
import type { Recovery } from '../scripts/ubuntu/contract.js';
import {
  deployment,
  identifier,
  instanceId,
  operationSchema,
  requireEvidence,
  volumeId,
} from './contracts.js';
import type { Scope } from './aws.js';
import {
  validateRecovery,
  recoveryApprovalKey,
  type RecoveryApproval,
} from './recovery-approval.js';
import { accept, type Dispatch } from './dispatch.js';
import { required, type Store } from './store.js';

export const recoveryRequest = operationSchema.extend({
  kind: z.literal('recover'),
  volumeId,
  approvalId: identifier,
});
export type RecoveryRequest = z.infer<typeof recoveryRequest>;

export async function approval(s: Scope, db: Store, req: RecoveryRequest, now: number) {
  const { value: a } = await required<RecoveryApproval>(
    db,
    recoveryApprovalKey(req.deploymentId, req.approvalId),
    'RECOVERY_NOT_APPROVED',
  );
  const { document, ...proof } = a;
  validateRecovery(
    s,
    { kind: 'recover', deploymentId: s.id, schemaVersion: 1, approvalId: req.approvalId, document },
    proof,
    now,
  );
  requireEvidence(
    a.approvalId === req.approvalId &&
      a.operationId === req.operationId &&
      a.volumeId === req.volumeId &&
      Number.isSafeInteger(a.expiresAt) &&
      a.expiresAt > now,
    'RECOVERY_NOT_APPROVED',
  );
  return a.expiresAt;
}

export async function requestRecovery(s: Scope, d: Dispatch, input: unknown, now: () => number) {
  const parsed = recoveryRequest.safeParse(input);
  requireEvidence(
    s.mode === 'ebs' && parsed.success && parsed.data.deploymentId === s.id,
    'INVALID_RECOVERY',
  );
  const request = parsed.data;
  const authorize = () => approval(s, d.db, request, now());
  const through = await authorize();
  return accept(
    d,
    request,
    'recoverWalVolume',
    {
      kind: 'recover',
      volumeId: request.volumeId,
      approvalId: request.approvalId,
    },
    now(),
    async () => {
      await authorize();
    },
    through,
  );
}

type Worker = Recovery & {
  result?: string;
  heldAt?: number;
  billable?: boolean;
  cleanupRequired?: boolean;
};
export async function recoveryInventory(s: Scope, db: Store, now: number) {
  const rows = await db.list<Worker>(deployment(s.id, '').pk, 'RECOVERY#', 1024);
  let held = 0,
    unresolved = 0;
  for (const { key, value: w } of rows) {
    const identified =
      instanceId.safeParse(w.instanceId).success && key.sk === 'RECOVERY#' + w.instanceId;
    if (w.phase === 'HELD') {
      held++;
      if (
        !identified ||
        w.authorized !== false ||
        !w.billable ||
        !w.cleanupRequired ||
        !w.heldAt ||
        w.heldAt > now ||
        (w.result !== 'PARKED' && w.result !== 'CLEARED')
      )
        unresolved++;
    } else if (
      !identified ||
      !w.authorized ||
      !Number.isSafeInteger(w.expiresAt) ||
      w.expiresAt <= now ||
      ![
        'PREPARING',
        'INSPECTING',
        'INSPECTED',
        'PREPARE_MOUNT',
        'REPLAY_MOUNTED',
        'REPLAY_READY',
        'OPEN',
        'STOPPED',
      ].includes(w.phase)
    )
      unresolved++;
  }
  return { HeldRecoveryHosts: held, UnresolvedRecoveryHosts: unresolved };
}
