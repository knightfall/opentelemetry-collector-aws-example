import type { Recovery } from '../scripts/ubuntu/contract.js';
import type { WalRecord } from './growth.js';

// Durable facts shared by enrollment, replay workers and the independent start gate.
export type Performance = { size: number; iops: number; throughput: number };
export type Source = WalRecord & {
  uuid: string;
  startId: string;
  protectedBy: string;
  preservationId: string;
  preservationDigest?: string;
  preservedChangeAt?: number;
  releaseDigest: string;
  binaryDigest: string;
  sourceSize: number;
  performance: Performance;
  keyArn: string;
  writerFence: 'ORDERLY' | 'COMPUTE_STOPPED';
  recoveryStatus?: 'RECOVERING' | 'QUARANTINED' | 'PARKED' | 'CLEARED';
  lastRecovery?: string;
  recoveredQueues?: Record<
    string,
    { operationId: string; itemDigest: string; items: number; receiptDigest: string }
  >;
};
export type Purpose = 'INSPECT' | 'REPLAY';
export type Copy = WalRecord & {
  purpose: Purpose;
  token: string;
  protectedBy: string;
  mountPhase?: 'MOUNTING' | 'MOUNTED' | 'READY';
};
export type WorkerIdentity = {
  templateId: string;
  templateVersion: number;
  generation: number;
  ami: string;
  group: string;
  subnet: string;
  profile: string;
  launchToken: string;
};
export type Worker = Recovery &
  WorkerIdentity & {
    approvalId: string;
    authorizationRevision?: string;
    authorizationDigest?: string;
    mountPhase?: 'MOUNTING' | 'MOUNTED' | 'DETACHED';
    result?: 'CLEARED' | 'PARKED' | 'QUARANTINED';
    heldAt?: number;
    billable?: boolean;
    cleanupRequired?: boolean;
    reasonCode?: string;
  };
