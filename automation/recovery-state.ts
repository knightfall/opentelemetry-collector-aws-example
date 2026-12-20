import { isDeepStrictEqual } from 'node:util';
import type { ReleaseRow } from '../lib/releases/register.js';
import { canonical, hash } from './contracts.js';
import type { RecoveryApproval } from './recovery-approval.js';
import type { Recovery, StartPermit } from '../scripts/ubuntu/contract.js';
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
// Bind exact object versions as well as content hashes. Registration rows
// are put-if-absent, and the independent baseline survives worker handoffs.
export function writerBindingDigest(
  row: Pick<ReleaseRow, 'candidate' | 'walRuntime'>,
  graphDigest: string,
) {
  return hash(
    canonical({ candidate: row.candidate, walRuntime: row.walRuntime ?? null, graphDigest }),
  );
}

export function matchesOriginalWriter(
  s: Source,
  permit: StartPermit,
  pinned: boolean,
  identity: NonNullable<StartPermit['walRuntime']>,
) {
  if (
    permit.instanceId !== s.owner ||
    permit.startId !== s.startId ||
    permit.unit !== 'collector' ||
    permit.volumeId !== s.volumeId ||
    permit.filesystemUuid !== s.uuid ||
    permit.queueGeneration !== s.queueGeneration ||
    permit.revision !== s.revision ||
    permit.recoveryGeneration !== undefined
  )
    return false;
  // Only original registrations without either newer receipt can omit the reader.
  if (!pinned && s.readerDigest === undefined && permit.walRuntime === undefined)
    return (
      (s.releaseDigest === undefined || s.releaseDigest === identity.releaseDigest) &&
      (s.binaryDigest === undefined || s.binaryDigest === identity.binaryDigest)
    );
  return (
    s.releaseDigest === identity.releaseDigest &&
    s.binaryDigest === identity.binaryDigest &&
    s.readerDigest === identity.readerDigest &&
    isDeepStrictEqual(permit.walRuntime, identity)
  );
}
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
// Include the complete records. A copied queue or journal digest alone cannot
// authenticate the reviewed interval, disabled streams or historical versions.
export function recoveryEvidenceDigest(approval: RecoveryApproval, baseline: unknown) {
  return hash(canonical({ approval, baseline }));
}

export type Worker = Recovery &
  WorkerIdentity & {
    approvalId: string;
    evidenceBinding: string;
    inspectionBinding?: string;
    authorizationRevision?: string;
    authorizationDigest?: string;
    mountPhase?: 'MOUNTING' | 'MOUNTED' | 'DETACHED';
    result?: 'CLEARED' | 'PARKED' | 'QUARANTINED';
    heldAt?: number;
    billable?: boolean;
    cleanupRequired?: boolean;
    reasonCode?: string;
  };
