import { existsSync } from 'node:fs';
import { setTimeout as pause } from 'node:timers/promises';
import { admission, certificateDays, probeFor, submitProbe, validReceipt } from './admission.js';
import { canAdmit, requireProof } from './authority.js';
import type { HostCloud } from './cloud.js';
import type { DrainFacts, HostInspection, StartPermit, UnitInspection } from './contract.js';
import { allow, assertIsolated, isolate } from './isolation.js';
import { countConnections, MetricWindow } from './monitor.js';
import { inspectUnit, localGet, requireForwarder } from './process.js';
import { inspectReader } from './reader.js';
import { mountReceipt, readAdmission, record, verifiedMount, type Candidate } from './records.js';
import { journalFailed, senderFacts, senderSample, writerConnected } from './sockets.js';
import { mounted } from './storage.js';
import {
  atomic,
  bootId,
  hash,
  native,
  now,
  readState,
  runRoot,
  systemctl,
  writeState,
} from './system.js';
import { event, Publisher } from './telemetry.js';

const snapshotPath = runRoot + '/sample.json';
type Snapshot = {
  generation: string;
  time: number;
  metrics: Omit<DrainFacts, 'activeConnections'>;
  continuous: boolean;
  firstAt: number;
  idleReceiver?: boolean;
};
function generation(unit: UnitInspection) {
  return hash(
    JSON.stringify([
      bootId(),
      unit.startId,
      unit.runningRevision,
      unit.runningGraphDigest,
      unit.invocationId,
      unit.pid,
      unit.processStart,
    ]),
  );
}
function safe<T>(read: () => T): T | undefined {
  try {
    return read();
  } catch {
    return undefined;
  }
}
export async function inspect(cloud: HostCloud): Promise<HostInspection> {
  const [collector, forwarder] = await Promise.all([
    inspectUnit(cloud, 'collector'),
    inspectUnit(cloud, 'forwarder'),
  ]);
  const boot = bootId();
  const result: HostInspection = { bootId: boot, sampledAt: now(), collector, forwarder };
  const mount = safe(() => {
    if (mountReceipt()) return verifiedMount();
    requireProof(!mounted(), 'UNIDENTIFIED_MOUNT');
    return null;
  });
  if (mount !== undefined) result.mount = mount;
  const reader = safe(inspectReader);
  if (reader) result.reader = reader;
  const snapshot = safe(() => readState<Snapshot>(snapshotPath));
  const sender = safe(senderFacts);
  const drain: DrainFacts = {
    activeConnections: safe(countConnections) ?? null,
    uptime: null,
    accepted: null,
    refused: null,
    queues: [],
  };
  const current =
    snapshot &&
    snapshot.generation === generation(collector) &&
    snapshot.continuous &&
    snapshot.time <= result.sampledAt &&
    snapshot.time + 5 >= result.sampledAt;
  if (current) Object.assign(drain, snapshot.metrics);
  const { slot, invocationId } = collector;
  if (cloud.cfg.role === 'msk-egress' && slot?.state === 'STARTING') {
    // The controller grants assignments only to RUNNING starts. Its SSM
    // inspection waits for a baseline, while supervise uses inspectUnit
    // directly and can take that first scrape with the receiver still paused.
    collector.ready = !!(
      collector.ready &&
      current &&
      snapshot.idleReceiver &&
      slot.startId === collector.startId &&
      invocationId &&
      sender?.startId === slot.startId &&
      sender.generation === invocationId &&
      sender.handshake &&
      sender.sequence === 1 &&
      !sender.gap &&
      !sender.sealed &&
      safe(() => writerConnected(slot, invocationId))
    );
  }
  if (sender) drain.sender = sender;
  result.drain = drain;
  if (collector.startId && collector.invocationId) {
    const probe = safe(() => probeFor(collector.startId!, collector.invocationId!));
    if (probe) result.probe = probe;
    const receipt = safe(readAdmission);
    result.admission =
      validReceipt(receipt, boot, cloud.host.privateIp, result.sampledAt) &&
      receipt?.startId === collector.startId &&
      receipt.invocationId === collector.invocationId;
  }
  return result;
}

function requireStorage(item: Candidate) {
  if (!item.mount) return true;
  try {
    const mount = verifiedMount(item.mount);
    return !!mount.freeBytes;
  } catch {
    atomic(runRoot + '/suspended', 'MOUNT_CHANGED');
    isolate();
    event('SUSPENDED');
    // No force kill, automatic restart, detach or remount.
    systemctl('stop', '--no-block', 'otelcol.service');
    throw new Error('MOUNT_CHANGED');
  }
}

function deliveryCoverage(cloud: HostCloud, item: Candidate, permit: StartPermit) {
  const role = cloud.cfg.role;
  const sample = role === 'ebs-ingress' ? undefined : senderSample();
  const sender = sample?.evidence;
  const observed =
    sender &&
    sender.startId === permit.startId &&
    sender.generation === item.invocationId &&
    sender.handshake &&
    !sender.gap &&
    sender.unknown === 0;
  const channel = item.invocationId ? writerConnected(permit, item.invocationId) : undefined;
  const journal = channel?.journal;
  const needsJournal = role === 'ebs-ingress' || role === 'wal-replay';
  const verified =
    (role === 'ebs-ingress' || !!observed) &&
    (!needsJournal || !!journal) &&
    (role !== 'msk-egress' || !!channel);
  const noAdmissions =
    verified &&
    (needsJournal ? journal?.requests === 0 : sender?.admitted === 0 && sender.refused === 0);
  const noAttempts = verified && (needsJournal ? journal?.attempts === 0 : sender?.admitted === 0);
  const paths = needsJournal ? journal?.paths : sample?.paths;
  return {
    verified,
    ...(verified && paths && !journal?.unresolved && { paths }),
    noAdmissions,
    noAttempts,
    idleStart: verified && (role === 'wal-replay' || (noAdmissions && noAttempts)),
    journalGap: needsJournal && (!journal || journal.lost > 0 || journal.unresolved),
    sealed: sender?.sealed === true,
  };
}

async function checkForwarder(cloud: HostCloud, item: Candidate, forwarder: UnitInspection) {
  try {
    requireForwarder(item, forwarder, cloud.cfg.role);
    const metrics = forwarder.state === 'RUNNING' ? await localGet(8889) : '';
    const targets = forwarder.listeners?.filter((p) => p === 14318 || p === 14319) ?? [];
    allow({ forwarding: targets });
    return metrics;
  } catch {
    allow({ forwarding: [] });
    return undefined;
  }
}

// A consumed permit can precede the Collector process. STOPPING can precede
// the SSM stop command. Neither interval alone proves a journal loss.
export function boundedTransition(
  permit: StartPermit,
  collector: UnitInspection,
  item: Pick<
    Candidate,
    'startId' | 'invocationId' | 'revision' | 'bootId' | 'challenge' | 'graphDigest'
  >,
  instanceId: string,
  at: number,
) {
  const slot = collector.slot;
  if (
    !slot ||
    !item.startId ||
    !item.invocationId ||
    slot.unit !== 'collector' ||
    permit.unit !== 'collector' ||
    slot.state !== permit.state ||
    slot.instanceId !== instanceId ||
    permit.instanceId !== instanceId ||
    slot.startId !== item.startId ||
    permit.startId !== item.startId ||
    permit.bootId !== item.bootId ||
    permit.revision !== item.revision ||
    permit.challenge !== item.challenge ||
    permit.graphDigest !== item.graphDigest ||
    collector.invocationId !== item.invocationId
  )
    return;
  if (
    permit.state === 'STARTING' &&
    Number.isSafeInteger(permit.expiresAt) &&
    permit.expiresAt > at &&
    permit.expiresAt <= at + 120
  )
    return 'STARTING';
  const { stopRequestedAt: started, stopExpiresAt: end } = permit;
  if (
    permit.state === 'STOPPING' &&
    started !== undefined &&
    end !== undefined &&
    Number.isSafeInteger(started) &&
    Number.isSafeInteger(end) &&
    started <= at &&
    at < end &&
    end <= started + 90 &&
    collector.startId === item.startId &&
    permit.invocationId === item.invocationId &&
    !!permit.processStart &&
    collector.processStart === permit.processStart &&
    collector.runningRevision === item.revision &&
    collector.runningGraphDigest === item.graphDigest
  )
    return 'STOPPING';
}

// Admission owns the monitor for ingress. A separate process checks egress
// and replay so waiting on systemd cannot block a sender acknowledgement.
export async function supervise(cloud: HostCloud) {
  const { role } = cloud.cfg;
  const ingress = role.endsWith('ingress');
  const ip = cloud.host.privateIp;
  const reporter = new Publisher(cloud);
  assertIsolated();
  if (ingress) admission(ip, false);
  native().ready();
  const needsJournal = role === 'ebs-ingress' || role === 'wal-replay';
  let window: MetricWindow | undefined;
  let failure = false;
  while (true) {
    let sampleStarted = false;
    let journalFailure = false;
    try {
      assertIsolated();
      requireProof(!existsSync(runRoot + '/suspended'), 'HOST_SUSPENDED');
      const state = record('collector');
      const item = state.installed;
      if (
        !item?.consumed ||
        !item.invocationId ||
        !item.startId ||
        item.bootId !== bootId() ||
        state.blocked === item.startId
      ) {
        isolate();
        if (ingress) admission(ip, false);
        await pause(1500);
        continue;
      }
      const storageOk = requireStorage(item);
      const [collector, forwarder, permit] = await Promise.all([
        inspectUnit(cloud, 'collector'),
        inspectUnit(cloud, 'forwarder'),
        cloud.permit(item.startId),
      ]);
      const slot = collector.slot;
      const transition = boundedTransition(permit, collector, item, cloud.host.instanceId, now());
      const first = deliveryCoverage(cloud, item, permit);
      const waiting =
        transition === 'STOPPING' ||
        (transition === 'STARTING' && (!collector.ready || !first.verified));
      journalFailure =
        needsJournal &&
        (waiting ? journalFailed(item.startId, item.invocationId) : first.journalGap);
      if (waiting && !journalFailure) {
        isolate();
        if (ingress) admission(ip, false);
        await pause(1500);
        continue;
      }
      requireProof(
        collector.ready &&
          collector.runningRevision === item.revision &&
          collector.runningGraphDigest === item.graphDigest &&
          collector.invocationId === item.invocationId &&
          collector.processStart &&
          slot &&
          slot.startId === item.startId &&
          permit.startId === item.startId &&
          permit.bootId === bootId() &&
          permit.unit === 'collector' &&
          permit.instanceId === cloud.host.instanceId &&
          permit.state === slot.state &&
          (slot.state === 'RUNNING' || (slot.state === 'STARTING' && permit.expiresAt > now())),
        'UNVERIFIED_PROCESS',
      );
      const identity = generation(collector);
      requireProof(first.verified, 'SESSION_GAP');
      const [text, forwarderMetrics, days] = await Promise.all([
        localGet(8888),
        checkForwarder(cloud, item, forwarder),
        ingress ? certificateDays(cloud, item) : undefined,
      ]);
      // Recheck after the scrape so a path cannot be inferred idle from a
      // proof that predates a concurrent admission, dispatch or refusal.
      const coverage = deliveryCoverage(cloud, item, permit);
      journalFailure ||= coverage.journalGap;
      requireProof(coverage.verified, 'SESSION_GAP');
      if (!window || window.generation !== identity)
        window = new MetricWindow(identity, role, item.routes, item.replayQueues);
      sampleStarted = true;
      const time = now();
      const metrics = window.sample(text, forwarderMetrics, time, coverage);
      const snapshot: Snapshot = {
        generation: identity,
        time,
        metrics,
        continuous: window.continuous,
        firstAt: window.baseline.firstAt,
        ...(role === 'msk-egress' && {
          idleReceiver:
            permit.state === 'STARTING' &&
            first.idleStart &&
            coverage.idleStart &&
            forwarderMetrics !== undefined &&
            metrics.accepted === 0 &&
            metrics.refused === 0 &&
            metrics.queues.length > 0 &&
            metrics.queues.every((q) => q.inFlight === 0 && q.failures === 0),
        }),
      };
      writeState(snapshotPath, snapshot);
      writeState(runRoot + '/baseline.json', {
        ...window.baseline,
        bootId: bootId(),
        invocationId: item.invocationId,
        processStart: collector.processStart,
        revision: item.revision,
        routes: item.routes,
      });
      const room =
        storageOk &&
        metrics.queues.every(
          (q) =>
            q.capacityBytes === null ||
            (q.pendingBytes !== null && q.pendingBytes < q.capacityBytes),
        );
      const pressure =
        !room ||
        metrics.queues.some(
          (q) =>
            q.capacityBytes && q.pendingBytes !== null && q.pendingBytes >= q.capacityBytes * 0.85,
        );
      if (ingress && days !== undefined) {
        let probe = probeFor(item.startId, item.invocationId);
        if (
          role === 'ebs-ingress' &&
          !probe &&
          permit.state === 'STARTING' &&
          window.continuous &&
          coverage.noAdmissions &&
          coverage.noAttempts &&
          metrics.queues.length > 0 &&
          metrics.queues.every((q) => q.pendingBytes === 0)
        ) {
          submitProbe(permit, item.invocationId);
          probe = probeFor(item.startId, item.invocationId);
        }
        const admitted = canAdmit({
          role,
          permit,
          slot,
          bootId: bootId(),
          startId: item.startId,
          processStart: collector.processStart,
          invocationId: item.invocationId,
          revision: item.revision,
          graphDigest: item.graphDigest,
          schemaDigest: item.schemaDigest,
          ...(probe?.status === 'SUBMITTED' && { probeId: probe.probeId }),
          durable: room && !coverage.journalGap && !coverage.sealed,
          monitored: window.continuous && now() - time <= 4,
          sockets: true,
          tls: days > 0,
          healthy: true,
        });
        admission(ip, admitted, item.startId, item.invocationId, days);
      }
      reporter.observe(
        {
          measurements: metrics,
          ...(days !== undefined && { certificateDays: days }),
          healthy: window.continuous && forwarderMetrics !== undefined,
          journalGap: coverage.journalGap,
          capacity: pressure,
        },
        window,
      );
      if (failure) event('MONITOR_RECOVERED');
      failure = false;
    } catch {
      if (!failure) event('MONITOR_GAP');
      failure = true;
      if (!sampleStarted) window?.gap();
      isolate();
      if (ingress) admission(ip, false);
      reporter.observe(
        { healthy: false, ...(journalFailure && { journalGap: true }), capacity: false },
        window,
      );
    }
    await pause(1500);
  }
}
