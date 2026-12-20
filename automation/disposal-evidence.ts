import { isDeepStrictEqual } from 'node:util';
import { ListCommandsCommand } from '@aws-sdk/client-ssm';
import type { StartPermit } from '../scripts/ubuntu/contract.js';
import { bounded, serviceStatus } from './aws.js';
import {
  canonical,
  deployment,
  hash,
  nameFor,
  operation,
  operationKey,
  requireEvidence,
  workKey,
  type OperationRow,
  type WorkRow,
} from './contracts.js';
import { approvedDisposal, type DisposalReview } from './disposal-approval.js';
import { functionArn, reference } from './dispatch.js';
import type { DrainReceipt } from './drainCollector.js';
import { hookKey, type Hook } from './hooks.js';
import type { Lock } from './leases.js';
import { blockKey, incidentKey, type Incident } from './monitor-guard.js';
import { protectedRecord, type Protected } from './recovery-storage.js';
import { pendingKey, slotKey, startKey, type Rollout } from './registry.js';
import type { Run } from './runtime.js';
import { systems } from './ssm.js';
import { check, put, required, type Change } from './store.js';
import { verifyRetainedOffsets } from './withdrawal.js';

const hex = (v?: string) => /^[0-9a-f]{64}$/.test(v ?? '');
export function priorKey(a: DisposalReview) {
  return hookKey({ ...a, transition: 'terminate' });
}

// A terminal execution alone says nothing about commands already accepted by
// SSM. Verify both the host projection and the service before fencing an owner.
export async function settledCommands(w: Run, id: string) {
  const pending = await w.db.list(deployment(w.s.id, '').pk, 'INTENT#' + id + '#');
  requireEvidence(!pending.length, 'COMMAND_UNRESOLVED');
  // SSM does not allow combining a Pending status filter with an instance
  // filter. Check pending targets separately and reject ambiguous selectors.
  for (const pendingOnly of [true, false]) {
    let NextToken: string | undefined;
    for (let page = 0; page < 20; page++) {
      const out = await systems(w.s).send(
        new ListCommandsCommand({
          ...(pendingOnly
            ? { Filters: [{ key: 'Status' as const, value: 'Pending' }] }
            : { InstanceId: id }),
          MaxResults: 50,
          NextToken,
        }),
        bounded(),
      );
      requireEvidence(
        out.Commands?.every((c) =>
          pendingOnly
            ? c.InstanceIds?.length && !c.InstanceIds.includes(id) && !c.Targets?.length
            : ['Success', 'Failed', 'TimedOut', 'Cancelled'].includes(c.Status ?? ''),
        ),
        'COMMAND_UNRESOLVED',
      );
      NextToken = out.NextToken;
      if (!NextToken) break;
    }
    requireEvidence(!NextToken, 'COMMAND_HISTORY_LIMIT');
  }
}
export async function priorEvidence(w: Run, a: DisposalReview, now: number, archived: boolean) {
  const { instanceId: id, priorAttemptId: prior } = a;
  const ref = reference({ deploymentId: w.s.id, operationId: prior });
  const [review, block, incident, gate, h, op, worker, ...slots] = await Promise.all([
    approvedDisposal(w.s, w.db, w.ref.operationId, w.input, now),
    required<Incident>(w.db, blockKey(w.s.id), 'ADMISSION_NOT_FENCED'),
    required<Incident>(
      w.db,
      incidentKey(w.s.id, { reasonCode: 'RETAINED_INSTANCE', instanceId: id }),
      'NO_RETENTION_INCIDENT',
    ),
    w.db.get<Rollout>(pendingKey(w.s.id)),
    required<Hook>(w.db, archived ? deployment(w.s.id, 'ARCHIVED_HOOK#' + prior) : priorKey(a)),
    required<OperationRow>(w.db, operationKey(ref)),
    required<WorkRow>(w.db, workKey(ref)),
    w.db.get(slotKey(w.s.id, id, 'collector')),
    w.db.get(slotKey(w.s.id, id, 'forwarder')),
  ]);
  const old = h.value,
    o = op.value,
    task = worker.value;
  requireEvidence(
    isDeepStrictEqual(review.value, a) &&
      a.expiresAt > now + 60 &&
      block.value.instanceId === id &&
      (!gate.value || gate.value.grantsState === 'BLOCKED') &&
      incident.value.instanceId === id &&
      incident.value.reasonCode === 'RETAINED_INSTANCE' &&
      incident.value.at >= old.startedAt &&
      incident.value.at <= a.issuedAt &&
      old.deploymentId === w.s.id &&
      old.instanceId === id &&
      old.role === a.role &&
      old.transition === 'terminate' &&
      old.attemptId === prior &&
      !old.verified &&
      !old.disposalOf &&
      ((old.phase === 'ABANDONED' && old.decision === 'ABANDON') ||
        old.phase === 'MISSED' ||
        (old.phase === 'COMPLETING' && old.deadline <= a.issuedAt)),
    'PRIOR_INCIDENT_MISMATCH',
  );
  requireEvidence(
    o.operationId === prior &&
      o.deploymentId === w.s.id &&
      o.attempt === 1 &&
      (o.phase === 'BLOCKED' || o.phase === 'FAILED') &&
      task.phase === o.phase &&
      task.outcome?.status === o.phase &&
      task.operationId === prior &&
      task.workId === 'root' &&
      task.attempt === 1 &&
      !task.parent &&
      task.workflow === 'drainCollector' &&
      task.executionName === nameFor(w.s, task.workflow, ref) &&
      task.functionArn === functionArn(w.s, w.s.id, task.workflow) &&
      task.payload === JSON.stringify(ref) &&
      task.input.kind === 'drain' &&
      !task.input.disposal &&
      task.input.instanceId === id &&
      task.input.hookAttempt === prior &&
      task.input.role === a.role &&
      isDeepStrictEqual(task.input, o.request) &&
      task.executionArn &&
      ['SUCCEEDED', 'FAILED', 'STOPPED', 'TIMED_OUT'].includes(
        await serviceStatus(w.s, task.executionArn, task),
      ),
    'PRIOR_EXECUTION_UNKNOWN',
  );
  requireEvidence(
    slots.every((row) => !row.value),
    'ACTIVE_SLOT',
  );
  await settledCommands(w, id);
  return [
    check(review, now + 60),
    check(block),
    check(incident),
    check(gate),
    check(h),
    check(op),
    check(worker),
    ...slots.map((row) => check(row)),
  ];
}

// Only a reviewed disposal may certify an expired lease of this exact failed
// drain. Never clear outstanding effects or replace a prior fencing receipt.
export async function priorFences(w: Run, a: DisposalReview, now: number) {
  const guards = await priorEvidence(w, a, now, false);
  for (const resource of ['HOST#' + a.instanceId, ...(a.volumeId ? ['WAL#' + a.volumeId] : [])]) {
    const lock = await w.db.get<Lock>(deployment(w.s.id, 'LOCK#' + resource));
    const l = lock.value;
    requireEvidence(!l?.outstanding?.length, 'OUTSTANDING_ACTION');
    if (!l?.owner) continue;
    requireEvidence(
      l.owner === a.priorAttemptId &&
        l.workId === 'root' &&
        l.attempt === 1 &&
        l.claimId &&
        l.generation > 0 &&
        l.expiresAt &&
        l.expiresAt <= now,
      'UNSETTLED_OWNER',
    );
    const proof = await w.db.get(deployment(w.s.id, 'FENCE#' + resource + '#' + l.generation));
    if (proof.value) continue;
    guards.push(
      check(lock),
      put(proof, {
        resource,
        prior: l,
        observedAt: now,
        executionStopped: true,
        commandsSettled: true,
        effectsVerified: true,
        proofDigest: hash(canonical([resource, l, a.operationId, a.approvalId, a.evidenceDigest])),
      }),
    );
  }
  return guards;
}

type Exit = {
  operationId: string;
  startId: string;
  at: number;
  digest: string;
  gateDigest: string;
};
type Stop = Pick<
  StartPermit,
  'unit' | 'bootId' | 'revision' | 'invocationId' | 'startId' | 'operationId'
> & { phase: string; gateDigest: string; at: number };
type Audit = {
  sourceVolumeId: string;
  snapshotId: string;
  result: string;
  baselineDigest: string;
  completedAt: number;
  unknown: number;
  permanent: number;
  parked: string[];
};

export async function offlineEvidence(
  w: Run,
  a: DisposalReview,
  now: number,
  state: string,
  az: string,
) {
  const { instanceId: id, startId } = a;
  const start = await required<StartPermit & { exitEvidence?: string; fencedBy?: string }>(
    w.db,
    startKey(w.s.id, id, startId),
  );
  const p = start.value;
  const guards: Change[] = [check(start)];
  requireEvidence(
    p.instanceId === id &&
      p.unit === 'collector' &&
      p.startId === startId &&
      p.state === 'STOPPED' &&
      p.volumeId === a.volumeId,
    'UNPROVEN_EXIT',
  );
  let gateDigest: string | undefined;
  if (p.exitEvidence === 'COMPUTE_STOPPED') {
    requireEvidence(a.volumeId && state === 'stopped' && p.fencedBy, 'WRITER_NOT_FENCED');
  } else {
    const [stop, exit] = await Promise.all([
      required<Stop>(w.db, deployment(w.s.id, 'STOP#' + id + '#' + startId)),
      required<Exit>(w.db, deployment(w.s.id, 'EXIT#' + id + '#' + startId)),
    ]);
    const v = stop.value,
      x = exit.value;
    requireEvidence(
      v.phase === 'STOP_ALLOWED' &&
        v.unit === 'collector' &&
        p.invocationId &&
        p.processStart &&
        v.bootId === p.bootId &&
        v.revision === p.revision &&
        v.invocationId === p.invocationId &&
        v.startId === startId &&
        x.startId === startId &&
        v.operationId === a.priorAttemptId &&
        x.operationId === a.priorAttemptId &&
        hex(v.gateDigest) &&
        v.gateDigest === x.gateDigest &&
        hex(x.digest) &&
        v.at <= x.at &&
        x.at <= a.issuedAt,
      'UNPROVEN_EXIT',
    );
    gateDigest = x.gateDigest;
    guards.push(check(stop), check(exit));
  }
  if (a.volumeId) {
    const source = await required<Protected>(w.db, deployment(w.s.id, 'WAL#' + a.volumeId));
    const v = source.value;
    requireEvidence(
      v.volumeId === a.volumeId &&
        v.owner === id &&
        v.az === az &&
        v.startId === startId &&
        v.revision === p.revision &&
        v.uuid &&
        v.uuid === p.filesystemUuid &&
        v.queueGeneration === p.queueGeneration &&
        !v.mount &&
        !v.purpose &&
        !v.sourceVolumeId &&
        v.preservationId &&
        v.snapshotId &&
        v.lockExpiresAt > w.deadline &&
        v.lastRecovery &&
        v.protectedBy === v.lastRecovery &&
        v.recoveryStatus === v.disposition &&
        (v.disposition === 'CLEARED' || v.disposition === 'PARKED') &&
        (gateDigest
          ? v.gateDigest === gateDigest
          : v.writerFence === 'COMPUTE_STOPPED' && p.fencedBy === v.preservationId),
      'WAL_UNRESOLVED',
    );
    const ref = { deploymentId: w.s.id, operationId: v.lastRecovery };
    const [protectedDisk, recovery, audit] = await Promise.all([
      protectedRecord(w, v, now),
      required<OperationRow>(w.db, operationKey(ref)),
      required<Audit>(w.db, operation(ref, 'DISPOSITION')),
    ]);
    const r = recovery.value,
      d = audit.value;
    requireEvidence(
      protectedDisk.stamp === source.stamp &&
        r.operationId === v.lastRecovery &&
        r.deploymentId === w.s.id &&
        r.phase === 'SUCCEEDED' &&
        r.outcome?.status === 'SUCCEEDED' &&
        r.outcome.phase === v.disposition &&
        r.request.kind === 'recover' &&
        r.request.volumeId === a.volumeId &&
        d.sourceVolumeId === a.volumeId &&
        d.snapshotId === v.snapshotId &&
        hex(d.baselineDigest) &&
        d.baselineDigest === v.journalDigest &&
        d.unknown === 0 &&
        d.permanent === 0 &&
        d.completedAt <= a.issuedAt &&
        d.result === v.disposition &&
        isDeepStrictEqual(d.parked, v.parked) &&
        hash(canonical(d)) === a.evidenceDigest,
      'DISPOSITION_MISMATCH',
    );
    guards.push(check(protectedDisk), check(recovery), check(audit));
  } else {
    const receipt = await required<DrainReceipt>(
      w.db,
      deployment(w.s.id, 'DRAIN#' + id + '#' + a.priorAttemptId),
    );
    const d = receipt.value;
    requireEvidence(
      w.s.mode === 'msk' &&
        d.instanceId === id &&
        d.role === a.role &&
        d.operationId === a.priorAttemptId &&
        d.revision === p.revision &&
        d.startId === p.startId &&
        d.gateDigest === gateDigest &&
        !d.volumeId &&
        d.at <= a.issuedAt &&
        (a.role === 'egress'
          ? d.disposition === 'WITHDRAWN' && hex(d.handoffDigest)
          : d.disposition === 'PRODUCER_SETTLED') &&
        hash(canonical(d)) === a.evidenceDigest,
      'MSK_HANDOFF_MISSING',
    );
    await verifyRetainedOffsets(w, p, now);
    guards.push(check(receipt));
  }
  return guards;
}
