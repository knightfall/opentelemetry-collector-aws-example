import { isDeepStrictEqual } from 'node:util';
import { expectedRevision, requireLease, requireProof } from './authority.js';
import { absentServices } from './boot.js';
import { archiveReconciliation, prepareReconciliation } from './clone-reconciliation.js';
import type { HostCloud } from './cloud.js';
import type { HostAction, HostResult, Intent, Recovery, Unit, Wal } from './contract.js';
import { applyAgent } from './monitor.js';
import { inspectUnit } from './process.js';
import { archiveReader, launchReader } from './reader.js';
import { record, recordMount, verifiedMount } from './records.js';
import { stage } from './stage.js';
import { installUnit, waitForStart, type StartJob } from './starts.js';
import { sealStop, waitForStop, type StopJob } from './stops.js';
import {
  growVerified,
  mountVerified,
  unmountVerified,
  verifyClone,
  verifySource,
} from './storage.js';
import { inspect } from './supervisor.js';
import { bootId, exclusive, hash, now, readState, stateRoot, writeState } from './system.js';
import { event } from './telemetry.js';

type Recorded = { digest: string; action: HostAction; bootId: string; result?: HostResult };
type Effect = {
  result: HostResult;
  start?: StartJob;
  stop?: StopJob;
  path?: string;
  digest?: string;
};
const file = (action: HostAction) =>
  stateRoot +
  '/actions/action-' +
  hash(JSON.stringify([action.operationId, action.actionId])) +
  '.json';
export function fingerprint(action: HostAction, projection: Intent) {
  const {
    workId,
    attempt,
    instanceId,
    unit,
    startId,
    replayPhase,
    variant,
    reason,
    gateDigest,
    isolated,
    rolloutGeneration,
    sourceGeneration,
  } = projection;
  return hash(
    JSON.stringify([
      action,
      workId,
      attempt,
      instanceId,
      unit,
      startId,
      replayPhase,
      variant,
      reason,
      gateDigest,
      isolated,
      rolloutGeneration,
      sourceGeneration,
    ]),
  );
}
export function priorResult(row: Recorded, digest: string) {
  requireProof(
    row.digest === digest && row.result?.status === 'OK',
    'INCOMPLETE_OR_CONFLICTING_ACTION',
  );
  return row.result;
}

async function checkExpected(cloud: HostCloud, intent: Intent) {
  const unit: Unit = intent.unit ?? 'collector';
  const service = await inspectUnit(cloud, unit);
  const local = record(unit);
  const reservation =
    service.slot?.startId === intent.startId &&
    !!intent.startId &&
    (service.slot?.state === 'STARTING' || service.slot?.state === 'REVOKED');
  const adding =
    unit === 'forwarder' &&
    local.absentRevision &&
    reservation &&
    service.queuedJob === false &&
    !service.pid &&
    service.listeners?.length === 0;
  const cancelled =
    reservation &&
    intent.reason === 'CANCEL' &&
    local.installed?.startId === intent.startId &&
    !local.installed?.consumed &&
    !service.pid;
  const revision = adding
    ? local.absentRevision
    : cancelled
      ? local.installed?.revision
      : expectedRevision(service);
  requireProof(revision && revision === intent.expectedRevision, 'REVISION_CONFLICT');
  return revision;
}

async function recoveryFor(cloud: HostCloud, intent: Intent) {
  const r = await cloud.required<Recovery>('RECOVERY#' + cloud.host.instanceId);
  const lease = await cloud.volumeLease(r.sourceVolumeId);
  verifySource(await cloud.required('WAL#' + r.sourceVolumeId), r);
  requireLease(lease, intent.operationId, r.sourceGeneration, now());
  requireProof(
    r.authorized &&
      r.expiresAt > now() &&
      r.bootId === bootId() &&
      r.revision === intent.expectedRevision &&
      r.az === cloud.host.availabilityZone &&
      r.operationId === intent.operationId &&
      r.attempt === intent.attempt &&
      r.workId === intent.workId &&
      r.instanceId === intent.instanceId &&
      r.hostGeneration === intent.hostGeneration &&
      r.sourceGeneration === intent.sourceGeneration,
    'RECOVERY_AUTHORITY',
  );
  return r;
}

async function storageAction(
  cloud: HostCloud,
  intent: Intent,
  result: HostResult,
  confirm: () => Promise<void>,
) {
  const { volumeId, filesystemUuid, volumeGeneration, actionId } = intent;
  requireProof(volumeId && filesystemUuid && volumeGeneration, 'VOLUME_SCOPE');
  const wal = await cloud.required<Wal>('WAL#' + volumeId);
  requireProof(
    wal.owner === intent.instanceId &&
      wal.volumeId === volumeId &&
      wal.uuid === filesystemUuid &&
      wal.az === cloud.host.availabilityZone,
    'WAL_BINDING',
  );
  const recovery = cloud.cfg.role === 'wal-replay' ? await recoveryFor(cloud, intent) : undefined;
  const purpose = recovery ? wal.purpose : 'LIVE';
  requireProof(
    purpose &&
      (!recovery ||
        (recovery.snapshotId === wal.snapshotId &&
          recovery.sourceVolumeId === wal.sourceVolumeId &&
          recovery.sourceVolumeId !== volumeId &&
          recovery.filesystemUuid === filesystemUuid)),
    'RECOVERY_BINDING',
  );
  const authorized = async () => {
    await cloud.attachment(volumeId, purpose, wal.snapshotId, intent.targetGiB);
    if (recovery)
      requireProof(
        isDeepStrictEqual(await recoveryFor(cloud, intent), recovery),
        'RECOVERY_CHANGED',
      );
    requireProof(
      isDeepStrictEqual(await cloud.required<Wal>('WAL#' + volumeId), wal),
      'WAL_CHANGED',
    );
    await confirm();
  };
  if (intent.verb === 'grow-wal' || intent.verb === 'unmount-wal') {
    const mount = verifiedMount();
    requireProof(
      mount.volumeId === volumeId && mount.filesystemUuid === filesystemUuid,
      'WRONG_MOUNT',
    );
    if (intent.verb === 'grow-wal') {
      requireProof(
        purpose === 'LIVE' &&
          mount.writable &&
          intent.targetGiB &&
          wal.disposition === 'OPEN' &&
          wal.startId === record('collector').installed?.startId,
        'GROWTH_SCOPE',
      );
      await authorized();
      result.geometry = await growVerified(mount, intent.targetGiB, authorized);
      result.mount = verifiedMount();
    } else {
      await absentServices(cloud);
      requireProof(
        purpose === 'LIVE'
          ? ['CLEAN_EMPTY', 'PARKED'].includes(wal.disposition)
          : wal.disposition === (purpose === 'INSPECT' ? 'INSPECT_ATTACHED' : 'REPLAY_STOPPED'),
        'ACTIVE_WRITER',
      );
      await authorized();
      if (purpose === 'INSPECT') archiveReader(volumeId);
      else if (recovery) archiveReconciliation(recovery, mount);
      unmountVerified(mount);
      recordMount(null);
      applyAgent(cloud.cfg.deploymentId, cloud.cfg.role, undefined, cloud.host.region);
    }
    return;
  }
  requireProof(recovery && purpose !== 'LIVE', 'RECOVERY_ONLY');
  if (intent.verb === 'inspect-wal-copy') {
    requireProof(
      purpose === 'INSPECT' &&
        recovery.sourceVolumeId === intent.sourceVolumeId &&
        recovery.snapshotId === intent.snapshotId,
      'INSPECTION_BINDING',
    );
  } else
    requireProof(
      intent.verb === 'replay-wal' &&
        intent.replayPhase === 'PREPARE_MOUNT' &&
        purpose === 'REPLAY' &&
        !intent.startId &&
        !intent.unit,
      'MOUNT_ONLY',
    );
  const check = async () => {
    await absentServices(cloud);
    await authorized();
    verifyClone(recovery, wal, purpose, bootId(), now());
  };
  await check();
  const mount = await mountVerified({
    purpose,
    volumeId,
    volumeGeneration,
    uuid: filesystemUuid,
    actionId,
    confirm: check,
  });
  recordMount(mount);
  applyAgent(cloud.cfg.deploymentId, cloud.cfg.role, volumeId, cloud.host.region);
  result.mount = verifiedMount(mount);
  if (purpose === 'INSPECT') {
    await check();
    result.reader = launchReader(recovery, mount);
  } else {
    const receipt = await prepareReconciliation(recovery, mount, check);
    if (receipt) result.reader = receipt;
  }
}

async function begin(cloud: HostCloud, action: HostAction): Promise<Effect> {
  const projection = await cloud.action(action);
  const result: HostResult = {
    schemaVersion: 1,
    actionId: action.actionId,
    instanceId: cloud.host.instanceId,
    hostGeneration: action.hostGeneration,
    status: 'OK',
  };
  if (action.verb === 'inspect') {
    result.inspection = await inspect(cloud);
    await cloud.action(action);
    return { result };
  }
  const digest = fingerprint(action, projection);
  const path = file(action);
  const previous = readState<Recorded>(path);
  if (previous) return { result: priorResult(previous, digest) };
  const confirm = async () => {
    const current = await cloud.action(action);
    requireProof(fingerprint(action, current) === digest, 'AUTHORITY_CHANGED');
  };
  const historical = cloud.cfg.role === 'wal-replay';
  const revision = await checkExpected(cloud, projection);
  result.observedRevision = revision;
  const entry: Recorded = { action, bootId: bootId(), digest };
  writeState(path, entry);
  await confirm();
  if (action.verb === 'stage') {
    requireProof(action.revision && !projection.unit, 'STAGE_SCOPE');
    const recovery = historical ? await recoveryFor(cloud, projection) : undefined;
    if (recovery) requireProof(action.revision === revision, 'HISTORICAL_ONLY');
    await stage(
      cloud,
      action.revision,
      async () => {
        if (recovery)
          requireProof(
            isDeepStrictEqual(await recoveryFor(cloud, projection), recovery),
            'RECOVERY_CHANGED',
          );
        await confirm();
      },
      projection.variant,
      recovery,
    );
    result.stagedRevision = action.revision;
    event('STAGED');
  } else if (action.verb === 'stop') {
    return { result, stop: await sealStop(cloud, projection, confirm), path, digest };
  } else if (
    action.verb === 'activate' ||
    (action.verb === 'replay-wal' && projection.replayPhase === 'START_UNIT')
  ) {
    requireProof(
      (action.verb === 'replay-wal') === historical && projection.unit && projection.startId,
      'START_SCOPE',
    );
    if (historical) {
      const r = await recoveryFor(cloud, projection);
      const mount = verifiedMount();
      requireProof(
        mount.writable &&
          r.replayVolumeId === action.volumeId &&
          mount.volumeId === action.volumeId &&
          mount.filesystemUuid === action.filesystemUuid &&
          r.filesystemUuid === action.filesystemUuid,
        'REPLAY_MOUNT',
      );
    }
    const target = action.revision ?? revision;
    const start = await installUnit(
      cloud,
      projection.unit,
      projection.startId,
      target,
      projection.expiresAt,
      confirm,
    );
    return { result, start, path, digest };
  } else await storageAction(cloud, projection, result, confirm);
  writeState(path, { ...entry, result });
  return { result };
}

export async function execute(cloud: HostCloud, action: HostAction): Promise<HostResult> {
  const { result, start, stop, path, digest } = await exclusive(() => begin(cloud, action));
  if (start) {
    await waitForStart(cloud, start);
    result.observedRevision = start.revision;
    event('STARTED');
  }
  if (stop) {
    await waitForStop(stop);
    event('STOPPED');
  }
  if (path)
    await exclusive(async () => {
      const row = readState<Recorded>(path);
      requireProof(
        row && row.digest === digest && !row.result && row.bootId === bootId(),
        'ACTION_RACE',
      );
      writeState(path, { ...row, result });
    });
  return result;
}
