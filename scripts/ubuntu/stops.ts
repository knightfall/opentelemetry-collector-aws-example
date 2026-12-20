import { admission } from './admission.js';
import { requireProof } from './authority.js';
import type { HostCloud } from './cloud.js';
import type { HostRole, Intent, SenderEvidence, Slot, Unit } from './contract.js';
import { request } from './ipc.js';
import { isolate } from './isolation.js';
import { inspectUnit, queued, sampleListeners } from './process.js';
import { record, removeFiles, update } from './records.js';
import { senderFacts } from './sockets.js';
import { exclusive, show, systemctl, unitNames } from './system.js';

export function authorizedStop(intent: Intent, slot: Slot | undefined, role: HostRole) {
  requireProof(
    intent.verb === 'stop' &&
      intent.startId &&
      intent.unit &&
      slot &&
      slot.startId === intent.startId &&
      slot.instanceId === intent.instanceId &&
      slot.unit === intent.unit &&
      intent.isolated &&
      intent.gateDigest &&
      /^[a-f0-9]{64}$/.test(intent.gateDigest),
    'STOP_GATE',
  );
  const mode =
    role === 'msk-egress' ? 'WITHDRAW' : role === 'wal-replay' ? 'REPLAY_COMPLETE' : 'DRAINED';
  requireProof(
    intent.reason === 'CANCEL'
      ? slot.state === 'REVOKED'
      : intent.reason === mode && slot.state === 'STOPPING',
    'STOP_PHASE',
  );
}
export type StopJob = {
  unit: Unit;
  revision: string;
  startId: string;
  cancel: boolean;
  invocationId?: string;
  sender: boolean;
};
export async function sealStop(
  cloud: HostCloud,
  intent: Intent,
  confirm: () => Promise<void>,
): Promise<StopJob> {
  const { unit, startId } = intent;
  requireProof(unit && startId && intent.expectedRevision, 'STOP_SCOPE');
  const { role } = cloud.cfg;
  const state = record(unit);
  const item = state.installed;
  const current = await inspectUnit(cloud, unit);
  const cancel = intent.reason === 'CANCEL';
  authorizedStop(intent, current.slot ?? undefined, role);
  requireProof(
    cancel ||
      (item?.startId === startId &&
        item.invocationId === current.invocationId &&
        item.revision === current.runningRevision &&
        current.state === 'RUNNING'),
    'STOP_IDENTITY',
  );
  if (current.pid)
    requireProof(
      current.startId === startId && current.invocationId === item?.invocationId,
      'STOP_PID',
    );
  if (unit === 'forwarder') {
    const collector = await inspectUnit(cloud, 'collector');
    requireProof(
      collector.state === 'STOPPED' && !collector.pid && !collector.queuedJob,
      'COLLECTOR_ACTIVE',
    );
  }
  await confirm();
  authorizedStop(intent, await cloud.slot(unit), role);
  const invocationId = item?.startId === startId ? item.invocationId : undefined;
  const sender = unit === 'collector' && role !== 'ebs-ingress' && !!invocationId;
  // Permanently invalidate this start before cancelling any queued job.
  update(unit, { ...state, blocked: startId });
  if (unit === 'collector' && role.endsWith('ingress')) admission(cloud.host.privateIp, false);
  if (sender) {
    const sealed = (await request('sender', 'SEAL', { startId, invocationId })) as SenderEvidence;
    requireProof(
      sealed.startId === startId &&
        sealed.generation === invocationId &&
        sealed.sealed &&
        !sealed.gap,
      'SENDER_SEAL',
    );
  }
  isolate();
  return {
    unit,
    revision: intent.expectedRevision,
    startId,
    cancel,
    ...(invocationId && { invocationId }),
    sender,
  };
}
export function settled(sender: SenderEvidence | undefined, job: StopJob) {
  return (
    !!sender &&
    sender.startId === job.startId &&
    sender.generation === job.invocationId &&
    sender.handshake &&
    sender.sealed &&
    !sender.gap &&
    sender.outstanding === 0 &&
    sender.unknown === 0 &&
    sender.admitted === sender.acknowledged + sender.rejected
  );
}

export async function waitForStop(job: StopJob) {
  const name = unitNames[job.unit];
  const before = show(name, 'LoadState', 'InvocationID');
  if (job.invocationId) requireProof(before.InvocationID === job.invocationId, 'STOP_CHANGED');
  if (before.LoadState !== 'not-found') systemctl('stop', name);
  await exclusive(async () => {
    const state = record(job.unit);
    requireProof(
      state.blocked === job.startId && !queued(job.unit) && !sampleListeners(job.unit).length,
      'STOP_CONFLICT',
    );
    const info = show(
      name,
      'LoadState',
      'MainPID',
      'ControlPID',
      'ActiveState',
      'ExecMainStatus',
      'ExecMainCode',
      'Result',
    );
    requireProof(
      info.ActiveState === 'inactive' && !Number(info.MainPID) && !Number(info.ControlPID),
      'STOP_INCOMPLETE',
    );
    const cleanExit =
      info.Result === 'success' && info.ExecMainCode === '1' && info.ExecMainStatus === '0';
    if (job.sender) requireProof(settled(senderFacts(), job), 'SENDER_OUTSTANDING');
    if (job.invocationId) {
      requireProof(state.installed?.startId === job.startId && cleanExit, 'UNCERTAIN_EXIT');
      state.lastStopped = {
        startId: job.startId,
        revision: job.revision,
        invocationId: job.invocationId,
        cleanExit,
      };
      removeFiles(state.installed, false);
    } else requireProof(job.cancel, 'NO_STOPPED_PROCESS');
    update(job.unit, state);
  });
}
