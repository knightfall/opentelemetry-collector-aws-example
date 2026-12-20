import type { WorkerIdentity } from './recovery-state.js';

// Accounting starts before RunInstances. No phase in this record is a grant
// to mount storage, send a host command or dispose of an instance.
export type RecoveryLaunch = WorkerIdentity & {
  deploymentId: string;
  operationId: string;
  actionId: string;
  workId: string;
  attempt: number;
  approvalId: string;
  az: string;
  owner: string;
  sourceVolumeId: string;
  snapshotId: string;
  issuedAt: number;
  phase: 'ISSUING' | 'OBSERVED' | 'REGISTERED';
  instanceId?: string;
};

export function workerTags(deploymentId: string, operationId: string, generation: number) {
  return {
    DeploymentId: deploymentId,
    Fleet: 'replay',
    HostRole: 'wal-replay',
    TemplateGeneration: String(generation),
    OperationId: operationId,
    Purpose: 'RECOVERY',
  };
}
