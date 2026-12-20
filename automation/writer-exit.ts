import type { StartPermit } from '../scripts/ubuntu/contract.js';
import { deployment, requireEvidence } from './contracts.js';
import type { WalRecord } from './growth.js';
import { check, required, type Store } from './store.js';

const hex = (value: string) => /^[a-f0-9]{64}$/.test(value);

// EXIT and STOP are written on opposite sides of the actual process exit.
// Check both when the slot has already been retired but settlement was interrupted.
export async function verifiedWriterExit(
  db: Store,
  deploymentId: string,
  s: WalRecord,
  p: StartPermit,
  now: number,
) {
  const [stop, exit] = await Promise.all([
    required<{
      phase: string;
      unit: string;
      startId: string;
      bootId: string;
      operationId: string;
      invocationId: string;
      revision: string;
      queueGeneration: number;
      volumeId: string;
      at: number;
      gateDigest: string;
    }>(db, deployment(deploymentId, 'STOP#' + s.owner + '#' + p.startId)),
    required<{
      operationId: string;
      startId: string;
      gateDigest: string;
      digest: string;
      at: number;
    }>(db, deployment(deploymentId, 'EXIT#' + s.owner + '#' + p.startId)),
  ]);
  const a = stop.value,
    b = exit.value;
  requireEvidence(
    p.state === 'STOPPED' &&
      p.invocationId &&
      p.processStart &&
      a.phase === 'STOP_ALLOWED' &&
      a.unit === 'collector' &&
      a.bootId === p.bootId &&
      a.invocationId === p.invocationId &&
      a.revision === p.revision &&
      a.volumeId === s.volumeId &&
      a.queueGeneration === s.queueGeneration &&
      a.startId === p.startId &&
      (p.stopRequestedAt === undefined || a.at === p.stopRequestedAt) &&
      b.startId === p.startId &&
      a.operationId &&
      b.operationId === a.operationId &&
      hex(b.digest) &&
      hex(a.gateDigest) &&
      a.gateDigest === b.gateDigest &&
      s.attachedAt <= a.at &&
      a.at <= b.at &&
      b.at <= now &&
      (s.disposition === 'OPEN' ||
        (s.protectedBy === b.operationId &&
          s.gateDigest === b.gateDigest &&
          s.lastDispositionAt &&
          b.at <= s.lastDispositionAt)),
    'EXIT_UNKNOWN',
  );
  return [check(stop), check(exit)];
}
