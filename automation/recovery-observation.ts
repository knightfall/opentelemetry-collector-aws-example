import { isDeepStrictEqual } from 'node:util';
import type {
  HostInspection,
  MountReceipt,
  StartPermit,
  SenderEvidence,
} from '../scripts/ubuntu/contract.js';
import { canonical, hash, operation, requireEvidence, workKey, type WorkRow } from './contracts.js';
import { sameProcess } from './drain.js';
import type { RecoveryApproval } from './recovery-approval.js';
import {
  copyId,
  readerIdentity,
  refreshOwnership,
  verifyDisk,
  type Copy,
} from './recovery-copies.js';
import { replayDrained, sealedHost, verifyRecoveryMount } from './recovery-evidence.js';
import { protection, type Protected } from './recovery-storage.js';
import {
  authority,
  workerKey,
  workerReceipt,
  type Session,
  type Worker,
} from './recovery-worker.js';
import { currentUnit } from './registry.js';
import type { Run } from './runtime.js';
import { walKey } from './shutdown.js';
import { inspect } from './ssm.js';
import { check, put, required } from './store.js';

export type Observation = {
  worker: Worker;
  mount: MountReceipt;
  sample: HostInspection;
  previous?: SenderEvidence;
};
type Handoff = {
  operationId: string;
  attempt: number;
  volumeId: string;
  instanceId: string;
  copyId: string;
  approvalId: string;
  phase: 'INSPECTING' | 'REPLAY_MOUNTED' | 'OPEN';
  observedAt: number;
  through: number;
  startId?: string;
  mountDigest: string;
  processDigest?: string;
  projectionDigest: string;
  sender?: SenderEvidence;
};

async function running(w: Run, r: Worker) {
  const p = await currentUnit(w.db, w.s.id, r.instanceId, 'collector');
  requireEvidence(
    p &&
      p.state === 'RUNNING' &&
      p.startId === r.startId &&
      p.recoveryGeneration === r.recoveryGeneration &&
      p.credentialDigest === r.credentialDigest &&
      p.baselineRef === r.inspectionDigest &&
      p.bootId === r.bootId &&
      p.routeGeneration === r.routeGeneration &&
      p.volumeId === r.replayVolumeId &&
      p.filesystemUuid === r.filesystemUuid &&
      p.revision === r.revision &&
      p.operationId === r.operationId &&
      p.invocationId &&
      p.processStart &&
      p.graphDigest === r.replayConfig?.sha256,
    'REPLAY_LOST',
  );
  return p;
}

async function handoff(
  session: Session,
  r: Worker,
  mount: MountReceipt,
  permit?: StartPermit,
  sender?: SenderEvidence,
) {
  const { w, s, a } = session;
  const purpose = r.phase === 'INSPECTING' ? 'INSPECT' : 'REPLAY';
  const id = copyId(r, purpose);
  await w.change('checkpoint-observation', async (now) => {
    const prior = await w.db.get<Handoff>(operation(w.ref, 'HANDOFF#root#' + w.ref.attempt));
    const { row, guards } = await authority(session, r, now, id);
    const copy = await verifyDisk(session, r, purpose, true);
    const record: Handoff = {
      operationId: w.ref.operationId,
      attempt: w.ref.attempt,
      volumeId: s.volumeId,
      instanceId: r.instanceId,
      copyId: id,
      approvalId: a.approvalId,
      phase: permit ? 'OPEN' : purpose === 'INSPECT' ? 'INSPECTING' : 'REPLAY_MOUNTED',
      observedAt: prior.value?.observedAt ?? now,
      through: w.deadline,
      mountDigest: hash(canonical(mount)),
      projectionDigest: hash(canonical(r)),
      ...(permit && sender
        ? { startId: permit.startId, processDigest: hash(canonical(permit)), sender }
        : {}),
    };
    requireEvidence(
      now + 420 < r.expiresAt &&
        r.phase === record.phase &&
        (permit ||
          (!r.startId &&
            !copy.value.startId &&
            (purpose === 'INSPECT' || (r.reconcile && !r.reconciledDigest)))) &&
        isDeepStrictEqual(copy.value.mount, mount) &&
        (!permit || (sender && isDeepStrictEqual(await running(w, r), permit))) &&
        (!prior.value || isDeepStrictEqual(prior.value, record)),
      'UNSAFE_HANDOFF',
    );
    return [
      ...guards,
      ...(await protection(w, s, now)),
      check(row),
      check(copy),
      put(prior, record),
    ];
  });
  await w.unlockAll();
}

export async function resume(w: Run, a: RecoveryApproval, started: number) {
  const { record, mount, source, prior } = await w.read('linked-observer', async (now) => {
    const previous = w.row.previousAttempt;
    requireEvidence(previous && previous + 1 === w.ref.attempt, 'UNLINKED_RECOVERY');
    const [old, receipt, assignment, source] = await Promise.all([
      required<WorkRow>(w.db, workKey({ ...w.ref, attempt: previous })),
      required<Handoff>(w.db, operation(w.ref, 'HANDOFF#root#' + previous)),
      required<{ instanceId: string; launchToken: string; sourceVolumeId: string }>(
        w.db,
        workerReceipt(w),
      ),
      required<Protected>(w.db, walKey(w.s.id, a.volumeId)),
    ]);
    const h = receipt.value;
    requireEvidence(
      old.value.phase === 'SUCCEEDED' &&
        old.value.outcome?.phase === 'HANDOFF_REQUESTED' &&
        old.value.outcome.status === 'SUCCEEDED' &&
        old.value.workflow === 'recoverWalVolume' &&
        old.value.attempt === previous &&
        old.value.deadline === w.deadline &&
        isDeepStrictEqual(old.value.input, w.input) &&
        h.operationId === w.ref.operationId &&
        h.volumeId === a.volumeId &&
        h.approvalId === a.approvalId &&
        h.instanceId === assignment.value.instanceId &&
        h.volumeId === assignment.value.sourceVolumeId &&
        h.through === w.deadline &&
        h.attempt === previous &&
        h.observedAt <= now &&
        source.value.protectedBy === h.operationId &&
        source.value.disposition === 'RETAINED',
      'INVALID_HANDOFF',
    );
    const [worker, copy] = await Promise.all([
      required<Worker>(w.db, workerKey(w, h.instanceId)),
      required<Copy>(w.db, walKey(w.s.id, h.copyId)),
    ]);
    const r = worker.value;
    requireEvidence(
      r.attempt === previous &&
        r.launchToken === assignment.value.launchToken &&
        r.phase === h.phase &&
        r.authorized &&
        h.projectionDigest === hash(canonical(r)) &&
        (h.phase === 'OPEN'
          ? h.sender &&
            r.startId === h.startId &&
            r.replayVolumeId === h.copyId &&
            hash(canonical(await running(w, r))) === h.processDigest
          : !h.startId &&
            !h.processDigest &&
            !h.sender &&
            !r.startId &&
            !copy.value.startId &&
            (h.phase === 'INSPECTING'
              ? !r.replayVolumeId && r.inspectionVolumeId === h.copyId
              : h.phase === 'REPLAY_MOUNTED' &&
                r.reconcile &&
                !r.reconciledDigest &&
                r.replayVolumeId === h.copyId)) &&
        copy.value.mount &&
        h.mountDigest === hash(canonical(copy.value.mount)),
      'RECOVERY_IDENTITY_CHANGED',
    );
    return { prior: r, source: source.value, mount: copy.value.mount, record: h };
  });
  const session = { w, s: source, a, started };
  const worker = await refreshOwnership(
    session,
    prior,
    record.phase === 'INSPECTING' ? 'INSPECT' : 'REPLAY',
    mount,
    'successor',
  );
  const sample = await inspect(
    w,
    worker.instanceId,
    'replay',
    'resume-observation',
    worker.expiresAt,
  );
  return {
    session,
    observation: { worker, mount, sample, ...(record.sender ? { previous: record.sender } : {}) },
  };
}

// The long-lived claim resides in WAL# and RECOVERY#. No mutation lease or
// outstanding SSM command crosses a five-minute wait or controller handoff.
export async function observeCopy(session: Session, original: Observation) {
  const { w, s } = session;
  const { mount } = original;
  let { worker: r, sample: x, previous } = original;
  const scan = r.phase === 'INSPECTING';
  const purpose = scan ? 'INSPECT' : 'REPLAY';
  const id = copyId(r, purpose);
  const reconciling =
    r.phase === 'REPLAY_MOUNTED' && r.reconcile && !r.reconciledDigest && !r.startId;
  const permit =
    scan || reconciling ? undefined : await w.read('observe-existing-writer', () => running(w, r));
  for (let poll = 0; ; poll++) {
    verifyRecoveryMount(r, purpose, mount, x.mount, mount.volumeGeneration, mount.actionId!);
    const done = await w.read(
      'verify-observation',
      async (now) => {
        await Promise.all([
          authority(session, r, now, id),
          protection(w, s, now),
          verifyDisk(session, r, purpose, true),
        ]);
        if (!permit) {
          sealedHost(x, r.bootId!, now);
          readerIdentity(r, x.reader, purpose);
          return x.reader.status === 'EXITED';
        }
        requireEvidence(
          r.queues && r.phase === 'OPEN' && isDeepStrictEqual(permit, await running(w, r)),
          'REPLAY_CHANGED',
        );
        const f = await currentUnit(w.db, w.s.id, r.instanceId, 'forwarder');
        if (r.forwarderDigest) {
          requireEvidence(
            f &&
              f.graphDigest === r.forwarderDigest &&
              f.state === 'RUNNING' &&
              f.volumeId === id &&
              f.recoveryGeneration === r.recoveryGeneration &&
              f.credentialDigest === permit.credentialDigest,
            'FORWARDER_CHANGED',
          );
          sameProcess(f, x);
        } else
          requireEvidence(
            !f &&
              x.forwarder.slot === null &&
              !x.forwarder.pid &&
              x.forwarder.queuedJob === false &&
              x.forwarder.listeners?.length === 0 &&
              ['ABSENT', 'STOPPED'].includes(x.forwarder.state),
            'UNEXPECTED_FORWARDER',
          );
        return replayDrained(permit, x, r.queues, now, previous);
      },
      r.expiresAt,
    );
    if (done) return { worker: r, sample: x, permit };
    previous = permit ? x.drain?.sender : undefined;
    const usage = w.h.usage;
    if (
      usage.operations >= 12000 ||
      usage.bytes >= 40 * 1024 * 1024 ||
      w.at - session.started >= 23 * 3600
    ) {
      await handoff(session, r, mount, permit, previous);
      return;
    }
    await w.unlockAll();
    await w.wait(300, r.expiresAt - 120);
    const label = (reconciling ? 'reconcile' : purpose.toLowerCase()) + '-observe-' + poll;
    r = await refreshOwnership(session, r, purpose, mount, label);
    x = await inspect(w, r.instanceId, 'replay', label, r.expiresAt);
  }
}
