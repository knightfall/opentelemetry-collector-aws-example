import { readFileSync } from 'node:fs';
import { setTimeout as pause } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';
import { requireRuntimeGuards } from '../../collector/render/guards.js';
import { fileDigest } from './archive.js';
import { installedManifest, releaseDirectory } from './artifacts.js';
import { authorizeStart, requireProof } from './authority.js';
import { verifyReconciliation } from './clone-reconciliation.js';
import type { HostCloud } from './cloud.js';
import {
  recoveryCredentialDigest,
  type Grant,
  type HostPolicy,
  type HostRole,
  type Pending,
  type Recovery,
  type Routes,
  type Unit,
  type Wal,
} from './contract.js';
import { request } from './ipc.js';
import { replayOrigin, requireQueueGeneration } from './replay-scope.js';
import { recheckCredentials } from './stage.js';
import { verifySource } from './storage.js';
import { assertIsolated } from './isolation.js';
import { inspectUnit, requireForwarder, verifyLoaded } from './process.js';
import {
  checkFiles,
  installFiles,
  record,
  update,
  verifiedMount,
  type Candidate,
} from './records.js';
import {
  atomic,
  bootId,
  checkedDirectory,
  exclusive,
  now,
  run,
  show,
  systemctl,
  unitNames,
} from './system.js';
import { dataUnits, roleServices } from './units.js';

async function currentPermit(cloud: HostCloud, item: Candidate, startId: string) {
  const { instanceId, templateId, templateVersion } = cloud.host;
  const { role } = cloud.cfg;
  const { unit } = item;
  const recoveryStart = role === 'wal-replay';
  const [slot, permit, hostLease, routes, pending, activeRevision, recovery, policy] =
    await Promise.all([
      cloud.slot(unit),
      cloud.permit(startId),
      cloud.hostLease(),
      cloud.required<Routes>('ROUTES'),
      recoveryStart ? undefined : cloud.row<Pending>('PENDING'),
      recoveryStart ? undefined : cloud.active(),
      recoveryStart ? cloud.required<Recovery>('RECOVERY#' + instanceId) : undefined,
      cloud.required<HostPolicy>('HOST_POLICY#' + role),
    ]);
  requireProof(
    slot &&
      slot.startId === startId &&
      policy.role === role &&
      isDeepStrictEqual(policy, cloud.host.policy) &&
      policy.deploymentId === cloud.cfg.deploymentId,
    'START_SCOPE',
  );
  // Validate the immutable recovery fields while all staging files are
  // still in place. Never discover a bad generation after installFiles.
  const origin = recovery && replayOrigin(recovery);
  if (recovery) {
    verifySource(await cloud.required('WAL#' + recovery.sourceVolumeId), recovery);
    verifyReconciliation(recovery, item.mount);
    requireProof(
      (item.startId === undefined || isDeepStrictEqual(item.replayOrigin, origin)) &&
        recovery.credentialDigest === recoveryCredentialDigest(recovery) &&
        recovery.hostGeneration === permit.hostGeneration &&
        recovery.attempt === hostLease.attempt &&
        recovery.workId === hostLease.workId &&
        item.replayQueues?.length &&
        isDeepStrictEqual(recovery.queues, item.replayQueues) &&
        recovery.manifestDigest === item.manifestDigest,
      'RECOVERY_APPROVAL',
    );
  }
  const fleet = role === 'msk-egress' ? 'egress' : 'ingress';
  const [wal, volumeLease, sourceLease, grant, rolloutLease] = await Promise.all([
    permit.volumeId ? cloud.required<Wal>('WAL#' + permit.volumeId) : undefined,
    permit.volumeId ? cloud.volumeLease(permit.volumeId) : undefined,
    recovery ? cloud.volumeLease(recovery.sourceVolumeId) : undefined,
    pending
      ? cloud.required<Grant>('GRANT#' + pending.operationId + '#' + fleet + '#' + instanceId)
      : undefined,
    pending ? cloud.lock('ROLLOUT') : undefined,
  ]);
  authorizeStart({
    now: now(),
    instanceId,
    bootId: bootId(),
    role,
    unit,
    permit,
    prepared: item,
    slot,
    hostLease,
    routes,
    pending,
    activeRevision,
    grant,
    rolloutLease,
    templateId,
    templateVersion,
    wal,
    volumeLease,
    recovery,
    sourceLease,
  });
  const manifest = installedManifest(item.revision, item.manifestDigest, role);
  if (recovery)
    requireProof(manifest.offlineReader?.sha256 === recovery.readerDigest, 'RECOVERY_READER');
  if (unit === 'collector') {
    requireProof(
      Number.isSafeInteger(permit.routeGeneration) &&
        permit.routeGeneration > 0 &&
        (item.startId === undefined ||
          (permit.routeGeneration === item.routeGeneration &&
            permit.baselineRef === item.baselineRef)),
      'ROUTE_BINDING',
    );
    if (item.mount) {
      requireQueueGeneration(wal?.queueGeneration, permit.queueGeneration);
      if (item.startId !== undefined)
        requireQueueGeneration(item.queueGeneration, permit.queueGeneration);
    }
    if (role === 'ebs-ingress')
      requireProof(
        permit.schemaDigest === item.schemaDigest &&
          permit.walRuntime?.releaseDigest === item.manifestDigest &&
          permit.walRuntime.binaryDigest === manifest.collector.binarySha256 &&
          permit.walRuntime.readerDigest === manifest.offlineReader?.sha256 &&
          permit.probeId &&
          /^[a-f0-9]{32}$/.test(permit.probeId) &&
          !/^0+$/.test(permit.probeId),
        'PROBE_BINDING',
      );
    else requireProof(permit.baselineRef, 'MISSING_BASELINE');
  }
  requireRuntimeGuards(role, manifest.collector.binarySha256, policy.runtimeProof);
  assertIsolated();
  if (item.mount) verifiedMount(item.mount);
  return { permit, manifest, recovery, origin };
}

function verifyContent(item: Candidate, role: HostRole) {
  const manifest = installedManifest(item.revision, item.manifestDigest, role);
  const bin = releaseDirectory(item.revision);
  if (item.unit === 'collector') {
    requireProof(
      item.graphDigest === item.files['collector.yaml'] &&
        fileDigest(bin + '/otelcol-contrib', true) === manifest.collector.binarySha256,
      'COLLECTOR_CHANGED',
    );
  } else
    requireProof(
      fileDigest(bin + '/forwarder.mjs') === manifest.artifacts.forwarder.sha256,
      'FORWARDER_CHANGED',
    );
}

export type StartJob = { unit: Unit; startId: string; revision: string; expiresAt: number };
export async function installUnit(
  cloud: HostCloud,
  unit: Unit,
  startId: string,
  revision: string,
  deadline: number,
  confirm: () => Promise<void>,
): Promise<StartJob> {
  const state = record(unit);
  const item = state.staged;
  const role = cloud.cfg.role;
  const service = await inspectUnit(cloud, unit);
  requireProof(
    item &&
      item.revision === revision &&
      item.unit === unit &&
      item.bootId === bootId() &&
      service.state === 'STOPPED' &&
      service.queuedJob === false &&
      !service.pid &&
      service.listeners?.length === 0 &&
      state.blocked !== startId,
    'UNSAFE_INSTALL',
  );
  if (unit === 'collector') requireForwarder(item, await inspectUnit(cloud, 'forwarder'), role);
  verifyContent(item, role);
  const { permit, origin } = await currentPermit(cloud, item, startId);
  await confirm();
  const expiresAt = Math.min(permit.expiresAt, deadline);
  requireProof(expiresAt > now() + 5, 'NO_START_BUDGET');
  installFiles(item, state.installed);
  for (const [name, content] of Object.entries(dataUnits(role, revision, unit))) {
    const parent = '/etc/systemd/system/';
    if (name.includes('/')) checkedDirectory(parent + name.split('/')[0], 0o755);
    atomic(parent + name, content, 0o644);
  }
  state.installed = {
    ...item,
    startId,
    ...(unit === 'collector' && {
      routeGeneration: permit.routeGeneration,
      ...(permit.baselineRef !== undefined && { baselineRef: permit.baselineRef }),
      ...(item.mount && { queueGeneration: permit.queueGeneration }),
    }),
    ...(origin && { replayOrigin: origin }),
  };
  delete state.staged;
  delete state.absentRevision;
  update(unit, state);
  systemctl('daemon-reload');
  verifyLoaded(item, role);
  return { unit, startId, revision, expiresAt };
}

// Called outside the local action lock. ExecStartPre must acquire that lock itself.
export async function waitForStart(cloud: HostCloud, job: StartJob) {
  const timeout = Math.min(110000, (job.expiresAt - now()) * 1000);
  requireProof(timeout > 1000, 'START_EXPIRED');
  run('/usr/bin/systemctl', ['start', unitNames[job.unit]], { timeout });
  while (now() < job.expiresAt) {
    const sample = await inspectUnit(cloud, job.unit);
    if (
      sample.state === 'RUNNING' &&
      sample.runningRevision === job.revision &&
      sample.startId === job.startId &&
      sample.ready &&
      !sample.queuedJob
    ) {
      if (job.unit === 'collector') {
        await exclusive(async () => {
          const installed = record('collector').installed;
          requireProof(
            installed?.startId === job.startId && installed.consumed,
            'INSTALL_REPLACED',
          );
          if (
            cloud.cfg.role === 'msk-ingress' ||
            !installed.routes.some((route) => route !== 'main')
          ) {
            requireForwarder(installed, await inspectUnit(cloud, 'forwarder'), cloud.cfg.role);
            update('forwarder', { absentRevision: job.revision });
          }
        });
      }
      return sample;
    }
    requireProof(sample.state !== 'STOPPED', 'START_FAILED');
    await pause(500);
  }
  throw new Error('START_TIMEOUT');
}

function invocation(unit: Unit) {
  const id = process.env.INVOCATION_ID;
  const current = show(unitNames[unit], 'ControlPID', 'InvocationID', 'ActiveState', 'SubState');
  requireProof(
    id &&
      /^[a-f0-9]{32}$/.test(id) &&
      current.InvocationID === id &&
      current.ActiveState === 'activating' &&
      current.SubState === 'start-pre' &&
      current.ControlPID === String(process.pid) &&
      readFileSync('/proc/self/cgroup', 'utf8')
        .trim()
        .endsWith('/' + unitNames[unit]),
    'PRE_START_UNIT',
  );
  return id;
}

export async function consumeStart(cloud: HostCloud, unit: Unit) {
  const invocationId = invocation(unit);
  await exclusive(async () => {
    const state = record(unit);
    const item = state.installed;
    const { role } = cloud.cfg;
    requireProof(
      item &&
        item.unit === unit &&
        !item.consumed &&
        item.startId &&
        state.blocked !== item.startId &&
        item.bootId === bootId(),
      'NOT_PREPARED',
    );
    verifyLoaded(item, role);
    checkFiles(item, false);
    verifyContent(item, role);
    if (item.mount) {
      const recovery =
        role === 'wal-replay'
          ? await cloud.required<Recovery>('RECOVERY#' + cloud.host.instanceId)
          : undefined;
      await cloud.attachment(
        item.mount.volumeId,
        recovery ? 'REPLAY' : 'LIVE',
        recovery?.snapshotId,
      );
    }
    if (unit === 'collector') {
      for (const service of roleServices[role])
        requireProof(systemctl('is-active', service) === 'active', 'MISSING_DEPENDENCY');
      requireForwarder(item, await inspectUnit(cloud, 'forwarder'), role);
    }
    const { permit, manifest, recovery } = await currentPermit(cloud, item, item.startId);
    const needsForwarder = role !== 'msk-ingress' && item.routes.some((route) => route !== 'main');
    const companion =
      unit === 'forwarder'
        ? record('collector').staged
        : needsForwarder
          ? record('forwarder').installed
          : undefined;
    if (companion) checkFiles(companion, unit === 'forwarder');
    await recheckCredentials(cloud, manifest, item, companion, recovery);
    // Discovery and secret reads can be slow. Do not consume stale authority
    // or rely on a forwarder that exited while waiting for those calls.
    await cloud.revalidateIdentity();
    checkFiles(item, false);
    if (companion) checkFiles(companion, unit === 'forwarder');
    if (unit === 'collector') requireForwarder(item, await inspectUnit(cloud, 'forwarder'), role);
    const checkFence = async () => {
      const current = await currentPermit(cloud, item, permit.startId);
      requireProof(
        isDeepStrictEqual(current.permit, permit) &&
          isDeepStrictEqual(current.recovery, recovery) &&
          invocation(unit) === invocationId &&
          permit.expiresAt > now(),
        'LATE_CONSUMPTION',
      );
    };
    await checkFence();
    if (unit === 'collector' && role !== 'ebs-ingress') {
      const startId = permit.startId;
      const receipt = await request('sender', 'ARM', {
        startId,
        invocationId,
        role,
        bootId: bootId(),
        revision: item.revision,
        routes: item.routes,
        baselineRef: permit.baselineRef,
      });
      requireProof(receipt === startId, 'OBSERVER_ARM');
      await checkFence();
    }
    state.installed = { ...item, consumed: true, invocationId };
    update(unit, state);
  });
}
