import { existsSync, readdirSync, readlinkSync, realpathSync } from 'node:fs';
import { setTimeout as pause } from 'node:timers/promises';
import { admission } from './admission.js';
import { fetchRelease } from './artifacts.js';
import { requireLease, requireProof, validateAgent } from './authority.js';
import { HostCloud, type Host } from './cloud.js';
import type { Enroll, Pending, Recovery, Routes, Unit, Wal } from './contract.js';
import { initializeIsolation } from './isolation.js';
import { applyAgent } from './monitor.js';
import { queued, sampleListeners } from './process.js';
import { record, recordMount, update } from './records.js';
import { stage } from './stage.js';
import { installUnit, waitForStart } from './starts.js';
import { mountVerified, verifySource } from './storage.js';
import {
  bootId,
  checkedDirectory,
  exclusive,
  now,
  readState,
  run,
  runRoot,
  show,
  systemctl,
  unitNames,
  writeState,
} from './system.js';
import { event } from './telemetry.js';

const launchPath = runRoot + '/launch.json';
type Enrollment = { bootId: string; enroll: Enroll };

export function agentIdentity() {
  const snap = '/snap/amazon-ssm-agent/current/amazon-ssm-agent';
  const path = realpathSync(snap);
  const executable = run(snap, ['-version']);
  const version = /\b(\d+\.\d+\.\d+\.\d+)\b/.exec(executable)?.[1] ?? '';
  const matching = readdirSync('/proc').filter((pid) => {
    if (!/^[0-9]+$/.test(pid)) return false;
    try {
      return readlinkSync('/proc/' + pid + '/exe') === path;
    } catch {
      return false;
    }
  });
  const unit = show('snap.amazon-ssm-agent.amazon-ssm-agent.service', 'MainPID', 'ActiveState');
  const deb = run(
    '/usr/bin/dpkg-query',
    ['-W', '-f=$' + '{db:Status-Abbrev}', 'amazon-ssm-agent'],
    { codes: [0, 1] },
  );
  validateAgent(
    version,
    unit.ActiveState === 'active' && matching.length === 1 && matching[0] === unit.MainPID,
    deb.startsWith('ii'),
  );
}

export async function absentServices(cloud: HostCloud) {
  for (const unit of ['collector', 'forwarder'] as const) {
    const service = show(unitNames[unit], 'ActiveState', 'MainPID', 'ControlPID');
    requireProof(
      service.ActiveState === 'inactive' &&
        !Number(service.MainPID) &&
        !Number(service.ControlPID) &&
        !queued(unit) &&
        !sampleListeners(unit).length &&
        !(await cloud.slot(unit)),
      'UNRESOLVED_SERVICE',
    );
  }
}
export function checkEnrollment(
  host: Host,
  enroll: Enroll,
  currentBoot: string,
  time: number,
  routes: Routes,
  active: string | undefined,
  pending?: Pending,
) {
  requireProof(
    enroll.instanceId === host.instanceId &&
      enroll.role === host.policy.role &&
      enroll.templateId === host.templateId &&
      enroll.templateVersion === host.templateVersion &&
      enroll.az === host.availabilityZone &&
      enroll.expiresAt > time &&
      enroll.expiresAt <= time + 600 &&
      enroll.previousBootId !== currentBoot &&
      enroll.routeGeneration === routes.routeGeneration &&
      /^r[0-9]{4,32}$/.test(enroll.revision),
    'ENROLL_SCOPE',
  );
  if (!active)
    requireProof(
      pending && pending.expectedRevision === null && pending.revision === enroll.revision,
      'MISSING_ACTIVE',
    );
  else
    requireProof(
      active === enroll.revision ||
        pending?.revision === enroll.revision ||
        pending?.expectedRevision === enroll.revision,
      'ENROLL_TARGET',
    );
  if (enroll.role === 'ebs-ingress')
    requireProof(enroll.volumeId && enroll.volumeGeneration, 'MISSING_DISK');
  else
    requireProof(
      !enroll.volumeId && !enroll.volumeGeneration && !enroll.previousBootId,
      'FOREIGN_DISK',
    );
}
async function fleetEnrollment(cloud: HostCloud) {
  const [enroll, active, pending, routes, lease] = await Promise.all([
    cloud.required<Enroll>('ENROLL#' + cloud.host.instanceId),
    cloud.active(),
    cloud.row<Pending>('PENDING'),
    cloud.required<Routes>('ROUTES'),
    cloud.hostLease(),
  ]);
  checkEnrollment(cloud.host, enroll, bootId(), now(), routes, active, pending);
  requireLease(lease, enroll.operationId, enroll.hostGeneration, now());
  requireProof(lease.workId === enroll.workId && lease.attempt === enroll.attempt, 'ENROLL_OWNER');
  return enroll;
}

async function prepareFleet(cloud: HostCloud, enroll: Enroll) {
  const { volumeId, volumeGeneration } = enroll;
  const confirm = async () => {
    const fresh = await fleetEnrollment(cloud);
    const fields = [
      'instanceId',
      'operationId',
      'workId',
      'attempt',
      'hostGeneration',
      'revision',
      'routeGeneration',
      'volumeId',
      'volumeGeneration',
      'previousBootId',
      'variant',
      'phase',
    ] as const;
    requireProof(
      fields.every((key) => fresh[key] === enroll[key]),
      'ENROLL_CHANGED',
    );
    if (volumeId && volumeGeneration) {
      await cloud.attachment(volumeId, 'LIVE');
      requireLease(await cloud.volumeLease(volumeId), enroll.operationId, volumeGeneration, now());
    }
  };
  await confirm();
  if (enroll.previousBootId) {
    const prior = record('collector');
    requireProof(
      prior.lastStopped?.cleanExit && prior.installed?.startId === prior.lastStopped.startId,
      'UNCLEAN_REPLACEMENT',
    );
  }
  if (volumeId && volumeGeneration) {
    const wal = await cloud.required<Wal>('WAL#' + volumeId);
    const creation = wal.disposition === 'ENROLLING' && !wal.uuid && enroll.phase === 'ENROLLING';
    requireProof(
      wal.owner === cloud.host.instanceId &&
        wal.az === cloud.host.availabilityZone &&
        wal.volumeId === volumeId &&
        (creation ||
          (!enroll.previousBootId &&
            wal.uuid &&
            ['NEW_EMPTY', 'CLEAN_EMPTY'].includes(wal.disposition))),
      'UNCERTAIN_WAL',
    );
    const mount = await mountVerified({
      volumeId,
      volumeGeneration,
      uuid: creation ? null : wal.uuid!,
      purpose: 'LIVE',
      actionId: enroll.operationId,
      confirm: async () => {
        await confirm();
        const fresh = await cloud.required<Wal>('WAL#' + volumeId);
        requireProof(
          fresh.disposition === wal.disposition &&
            fresh.uuid === wal.uuid &&
            fresh.owner === wal.owner &&
            fresh.az === wal.az &&
            fresh.volumeId === wal.volumeId,
          'WAL_CHANGED',
        );
      },
    });
    recordMount(mount);
    applyAgent(cloud.cfg.deploymentId, cloud.cfg.role, volumeId, cloud.host.region);
  }
  await stage(cloud, enroll.revision, confirm, enroll.variant);
  writeState(launchPath, { bootId: bootId(), enroll });
}

async function prepareRecovery(cloud: HostCloud, r: Recovery) {
  requireProof(
    r.authorized &&
      r.phase === 'PREPARING' &&
      r.expiresAt > now() &&
      r.attempt > 0 &&
      r.instanceId === cloud.host.instanceId &&
      r.az === cloud.host.availabilityZone &&
      r.templateId === cloud.host.templateId &&
      r.templateVersion === cloud.host.templateVersion &&
      (!r.bootId || r.bootId === bootId()) &&
      r.operationId &&
      r.workId &&
      /^vol-[0-9a-f]{17}$/.test(r.sourceVolumeId) &&
      /^snap-[0-9a-f]{17}$/.test(r.snapshotId),
    'RECOVERY_HOST',
  );
  await fetchRelease(cloud, r.revision, r);
  verifySource(await cloud.required('WAL#' + r.sourceVolumeId), r);
  update('collector', { preparedRevision: r.revision });
  update('forwarder', { absentRevision: r.revision });
}

async function poll<T>(deadline: number, observe: () => Promise<T>) {
  do {
    try {
      return await observe();
    } catch {
      await pause(5000);
    }
  } while (now() < deadline);
  throw new Error('PREPARATION_TIMEOUT');
}
export async function prepare() {
  const deadline = now() + 480;
  checkedDirectory(runRoot, 0o755);
  requireProof(!existsSync(launchPath), 'REPEATED_BOOT');
  const cloud = await poll(deadline, () => HostCloud.connect());
  const { role, deploymentId, region } = cloud.cfg;
  event('BOOT');
  initializeIsolation(role, () => applyAgent(deploymentId, role, undefined, region));
  if (role.endsWith('ingress')) admission(cloud.host.privateIp, false);
  await poll(deadline, async () => {
    agentIdentity();
    requireProof(
      run('/usr/bin/timedatectl', ['show', '--property=NTPSynchronized', '--value']) === 'yes',
      'CLOCK_UNSYNCED',
    );
  });
  if (role === 'wal-replay') {
    const projection = await poll(deadline, () =>
      cloud.required<Recovery>('RECOVERY#' + cloud.host.instanceId),
    );
    await exclusive(async () => {
      await absentServices(cloud);
      await prepareRecovery(cloud, projection);
    });
  } else {
    const enrollment = await poll(deadline, () => fleetEnrollment(cloud));
    await exclusive(async () => {
      await absentServices(cloud);
      await prepareFleet(cloud, enrollment);
    });
  }
  event('STAGED');
}

export async function launch(cloud: HostCloud) {
  const saved = readState<Enrollment>(launchPath);
  requireProof(
    saved &&
      saved.bootId === bootId() &&
      saved.enroll.instanceId === cloud.host.instanceId &&
      saved.enroll.role === cloud.cfg.role &&
      cloud.cfg.role !== 'wal-replay',
    'LAUNCH_SCOPE',
  );
  const { enroll } = saved;
  if (enroll.previousBootId) return;
  requireProof(systemctl('is-active', 'otel-prepare.service') === 'active', 'NOT_PREPARED');
  const order: Unit[] = record('forwarder').staged ? ['forwarder', 'collector'] : ['collector'];
  for (const unit of order) {
    const slot = await poll(enroll.expiresAt, async () => {
      const value = await cloud.slot(unit);
      requireProof(value, 'WAITING_FOR_START');
      return value;
    });
    const confirm = async () => {
      const permit = await cloud.permit(slot.startId);
      requireProof(
        slot.state === 'STARTING' &&
          permit.operationId === enroll.operationId &&
          permit.hostGeneration === enroll.hostGeneration &&
          permit.revision === enroll.revision &&
          permit.bootId === saved.bootId &&
          (!enroll.starts?.[unit] || enroll.starts[unit] === slot.startId) &&
          enroll.expiresAt > now(),
        'LAUNCH_PERMIT',
      );
    };
    await confirm();
    const job = await exclusive(() =>
      installUnit(cloud, unit, slot.startId, enroll.revision, enroll.expiresAt, confirm),
    );
    await waitForStart(cloud, job);
    event('STARTED');
  }
}
