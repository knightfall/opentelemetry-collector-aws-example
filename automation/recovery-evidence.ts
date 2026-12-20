import { isDeepStrictEqual } from 'node:util';
import { queueId } from '../collector/render/routes.js';
import { signals } from '../lib/configuration/schema.js';
import type { ReleaseBindings } from '../lib/releases/manifest.js';
import {
  recoveryCredentialDigest,
  type Destination,
  type HostInspection,
  type MountReceipt,
  type ReaderEvidence,
  type Recovery,
  type SenderEvidence,
  type StartPermit,
} from '../scripts/ubuntu/contract.js';
import { hash, requireEvidence } from './contracts.js';
import { sameProcess } from './drain.js';
import { GiB, type GrowthIntent } from './growth.js';
import type { Interval } from './readJournal.js';
import { pendingItems } from './recovery-overlap.js';

export function sealedHost(x: HostInspection, bootId: string, now: number) {
  requireEvidence(
    x.bootId === bootId &&
      !x.admission &&
      x.sampledAt >= now - 15 &&
      x.sampledAt <= now + 3 &&
      [x.collector, x.forwarder].every(
        (u) =>
          (u.state === 'ABSENT' || u.state === 'STOPPED') &&
          !u.pid &&
          u.slot === null &&
          u.queuedJob === false &&
          u.listeners?.length === 0,
      ),
    'UNSEALED_HOST',
  );
}

export function verifyRecoveryMount(
  r: Recovery,
  purpose: 'INSPECT' | 'REPLAY',
  receipt: MountReceipt | undefined,
  actual: MountReceipt | null | undefined,
  generation: number,
  actionId: string,
) {
  const id = purpose === 'INSPECT' ? r.inspectionVolumeId : r.replayVolumeId;
  requireEvidence(
    id &&
      id !== r.sourceVolumeId &&
      id !== (purpose === 'INSPECT' ? r.replayVolumeId : r.inspectionVolumeId) &&
      actual &&
      receipt &&
      generation > 0 &&
      actionId,
    'WRONG_COPY',
  );
  for (const m of [receipt, actual]) {
    requireEvidence(
      m.volumeId === id &&
        m.filesystemUuid === r.filesystemUuid &&
        m.volumeGeneration === generation &&
        m.bootId === r.bootId &&
        m.serial.replace('-', '') === id.replace('-', '') &&
        m.actionId === actionId &&
        m.writable === (purpose === 'REPLAY') &&
        !m.creation &&
        m.uid === 981 &&
        m.gid === 981 &&
        m.mode === 0o700 &&
        m.mountId > 0 &&
        /^\/dev\/nvme[0-9]+n[0-9]+$/.test(m.device) &&
        /^[0-9]+:[0-9]+$/.test(m.majorMinor),
      'WRONG_MOUNT',
    );
  }
  requireEvidence(
    receipt.serial === actual.serial &&
      receipt.device === actual.device &&
      receipt.majorMinor === actual.majorMinor &&
      receipt.mountId === actual.mountId &&
      receipt.deviceBytes === actual.deviceBytes &&
      receipt.filesystemBytes === actual.filesystemBytes,
    'MOUNT_REPLACED',
  );
  return actual;
}

export function verifyCopyGeometry(
  mount: Pick<MountReceipt, 'deviceBytes' | 'filesystemBytes'>,
  size: number,
  growth?: GrowthIntent,
) {
  requireEvidence(mount.deviceBytes === size * GiB, 'WRONG_GEOMETRY');
  if (!growth || growth.phase === 'COMPLETED') return;
  const fs = mount.filesystemBytes;
  requireEvidence(
    fs &&
      Number.isSafeInteger(fs) &&
      fs >= growth.originalBytes &&
      fs <= growth.target * GiB &&
      size >= growth.target &&
      (growth.phase === 'EXTENDED'
        ? fs === growth.geometryBytes
        : fs <= growth.size * GiB || fs >= growth.target * GiB * 0.95),
    'UNVERIFIED_XFS_GEOMETRY',
  );
}

export function bindDestinations(
  original: ReleaseBindings,
  authorizer: ReleaseBindings,
  roles: Destination[],
) {
  const destinations: NonNullable<Recovery['destinations']> = {};
  const credentialRefs: NonNullable<Recovery['credentialRefs']> = {};
  const credentialVersions: NonNullable<Recovery['credentialVersions']> = {};
  for (const role of roles) {
    const prior = original.routes.find((r) => r.role === role);
    const next = authorizer.routes.find((r) => r.role === role);
    const ref = authorizer.credentialRefs[role];
    const version = authorizer.credentialVersions[role];
    requireEvidence(
      prior &&
        next &&
        isDeepStrictEqual(prior, next) &&
        ref &&
        version &&
        (role === 'a'
          ? typeof version === 'number' && Number.isSafeInteger(version) && version > 0
          : typeof version === 'string' && !/^(latest|current|awscurrent|null)$/i.test(version)),
      'DESTINATION_MISMATCH',
    );
    destinations[role] = prior.destinationId;
    credentialRefs[role] = ref;
    if (role === 'a') credentialVersions.a = authorizer.credentialVersions.a!;
    else credentialVersions[role] = authorizer.credentialVersions[role]!;
  }
  const binding = { destinations, credentialRefs, credentialVersions };
  return { ...binding, credentialDigest: recoveryCredentialDigest(binding) };
}

export type Selection = ReturnType<typeof verifyInventory>;
export function verifyInventory(
  r: Recovery,
  reader: ReaderEvidence | undefined,
  roles: readonly Destination[],
  baseline: Interval['queues'],
  approved: Destination[],
  drained: Interval['queues'] = [],
) {
  const inactive = [...new Set(drained.map((q) => q.route))];
  const expected = [...roles, ...inactive]
    .flatMap((route) => signals.map((signal) => queueId(route, signal)))
    .sort();
  const rows = reader?.queues;
  requireEvidence(
    reader?.status === 'EXITED' &&
      reader.snapshotId === r.snapshotId &&
      reader.sourceVolumeId === r.sourceVolumeId &&
      reader.readerDigest === r.readerDigest &&
      reader.volumeId === r.inspectionVolumeId &&
      reader.volumeId !== r.sourceVolumeId &&
      reader.volumeId !== r.replayVolumeId &&
      rows &&
      rows.length > 0 &&
      rows.length === expected.length &&
      baseline.length === roles.length * signals.length &&
      baseline.every((q) => roles.includes(q.route)) &&
      drained.length === inactive.length * signals.length &&
      drained.every((q) => q.route !== 'main' && q.pending === '0') &&
      reader.inventoryDigest &&
      new Set(expected).size === expected.length &&
      approved.every((route) => roles.includes(route)),
    'INCOMPLETE_INSPECTION',
  );
  // The wire digest uses the Go reader's ordered output, including zero-valued fields.
  // Reconstruct it explicitly because DynamoDB maps do not preserve key order.
  const ordered = rows.map(
    ({
      id,
      first,
      next,
      pending,
      dispatched,
      items,
      decodable,
      digest,
      itemDigest,
      uninitialized,
      excluded,
    }) => ({
      id,
      first,
      next,
      pending,
      dispatched,
      items,
      decodable,
      digest,
      itemDigest,
      ...(uninitialized === true ? { uninitialized } : {}),
      ...(excluded
        ? {
            excluded: {
              ordinals: excluded.ordinals,
              items: excluded.items,
              batchDigest: excluded.batchDigest,
              remainingDigest: excluded.remainingDigest,
            },
          }
        : {}),
    }),
  );
  requireEvidence(hash(JSON.stringify(ordered)) === reader.inventoryDigest, 'READER_DIGEST');
  const evidence = new Map([...baseline, ...drained].map((q) => [queueId(q.route, q.signal), q]));
  const entries = ordered.map((row, index) => {
    const { id, first, next, pending, dispatched, items, decodable, digest, itemDigest } = row;
    const q = evidence.get(id);
    requireEvidence(
      id === expected[index] &&
        q &&
        (!q.neverWritten || (first === 0 && q.admitted === '0')) &&
        (row.uninitialized
          ? decodable === false && q.neverWritten === true && items === 0 && digest === hash('')
          : decodable === true) &&
        /^[a-f0-9]{64}$/.test(digest) &&
        /^[a-f0-9]{64}$/.test(itemDigest) &&
        (items > 0 || itemDigest === hash(id + '\0')) &&
        [first, next, pending, dispatched, items].every((n) => Number.isSafeInteger(n) && n >= 0) &&
        next - first === pending &&
        dispatched <= first &&
        items >= pending + dispatched &&
        (items === 0) === (pending + dispatched === 0) &&
        BigInt(q.delivered) + BigInt(q.pending) === BigInt(q.admitted),
      'UNRECONCILED_QUEUE',
    );
    const pendingOnly = pendingItems(row, q);
    requireEvidence(
      pendingOnly.itemDigest === q.itemDigest && BigInt(q.pending) === BigInt(pendingOnly.items),
      'UNRECONCILED_QUEUE',
    );
    const disposition =
      pendingOnly.items === 0
        ? ('CLEARED' as const)
        : approved.includes(q.route)
          ? ('PENDING' as const)
          : ('PARKED' as const);
    return {
      ...row,
      ...pendingOnly,
      route: q.route,
      signal: q.signal,
      admitted: q.admitted,
      delivered: q.delivered,
      disposition,
    };
  });
  const eligible = entries.filter((q) => q.disposition === 'PENDING');
  return {
    inspectionDigest: reader.inventoryDigest,
    entries,
    queues: eligible.map((q) => q.id),
    roles: [...new Set(eligible.map((q) => q.route))],
  };
}

function sameSender(
  p: StartPermit,
  s: SenderEvidence | undefined,
  sealed: boolean,
): asserts s is SenderEvidence {
  requireEvidence(
    s &&
      s.startId === p.startId &&
      s.generation === p.invocationId &&
      s.handshake &&
      s.sealed === sealed &&
      s.sequence > 0 &&
      !s.gap &&
      !s.unknown &&
      !s.rejected &&
      !s.refused &&
      s.admitted === s.acknowledged + s.outstanding,
    'REPLAY_SENDER_GAP',
  );
}

function advances(s: SenderEvidence, previous?: SenderEvidence) {
  requireEvidence(
    !previous ||
      (s.generation === previous.generation &&
        s.startId === previous.startId &&
        s.sequence >= previous.sequence &&
        s.admitted >= previous.admitted &&
        s.acknowledged >= previous.acknowledged &&
        (s.sequence > previous.sequence ||
          (s.admitted === previous.admitted && s.acknowledged === previous.acknowledged))),
    'REPLAY_SENDER_REGRESSION',
  );
}

export function replayDrained(
  p: StartPermit,
  x: HostInspection,
  queues: readonly string[],
  now: number,
  previous?: SenderEvidence,
) {
  sameProcess(p, x);
  const d = x.drain;
  requireEvidence(
    d &&
      !x.admission &&
      x.sampledAt >= now - 15 &&
      x.sampledAt <= now + 3 &&
      d.activeConnections === 0 &&
      d.uptime !== null &&
      d.accepted === 0 &&
      d.refused === 0 &&
      d.queues.length === queues.length &&
      queues.length > 0,
    'REPLAY_UNOBSERVED',
  );
  const s = d.sender;
  sameSender(p, s, false);
  advances(s, previous);
  const seen = new Set(queues);
  let finished =
    s.admitted > 0 && s.admitted === s.acknowledged && !s.outstanding && !s.oldestUnsettledSeconds;
  for (const q of d.queues) {
    requireEvidence(
      seen.delete(queueId(q.destination, q.signal)) &&
        q.capacityBytes &&
        q.capacityBytes > 0 &&
        q.pendingBytes !== null &&
        q.pendingBytes >= 0 &&
        q.pendingBytes <= q.capacityBytes &&
        q.inFlight !== null &&
        q.failures !== null,
      'QUEUE_UNOBSERVED',
    );
    if (q.pendingBytes || q.inFlight) finished = false;
  }
  return finished;
}

export function verifyReplayExit(
  selection: Selection,
  completed: Interval['queues'],
  permit: StartPermit,
  sender: SenderEvidence | undefined,
  previous?: SenderEvidence,
) {
  sameSender(permit, sender, true);
  advances(sender, previous);
  requireEvidence(
    sender.admitted > 0 &&
      sender.acknowledged === sender.admitted &&
      !sender.outstanding &&
      sender.oldestUnsettledSeconds === 0 &&
      completed.length === selection.queues.length,
    'UNSETTLED_REPLAY',
  );
  // Sender events count dispatches. The independent journal counts item identities.
  // Equality of byte totals, dispatch counts or queue lengths cannot substitute for it.
  return selection.entries.map((q) => {
    if (q.disposition !== 'PENDING') return q;
    const receipt = completed.find((c) => c.route === q.route && c.signal === q.signal);
    requireEvidence(
      receipt &&
        receipt.itemDigest === q.itemDigest &&
        BigInt(receipt.admitted) === BigInt(q.items) &&
        BigInt(receipt.delivered) === BigInt(q.items) &&
        receipt.pending === '0',
      'REPLAY_RECEIPTS',
    );
    return { ...q, disposition: 'CLEARED' as const, replayed: receipt.delivered };
  });
}
