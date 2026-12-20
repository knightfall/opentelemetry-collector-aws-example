import {
  closeSync,
  constants,
  existsSync,
  fstatSync,
  fsyncSync,
  ftruncateSync,
  openSync,
  writeFileSync,
} from 'node:fs';
import { isDeepStrictEqual } from 'node:util';
import { z } from 'zod';
import { requireProof } from './authority.js';
import type { Activity } from './activity.js';
import type { HostCloud } from './cloud.js';
import {
  recoveryCredentialDigest,
  type Recovery,
  type SenderEvidence,
  type StartPermit,
} from './contract.js';
import { DispositionGuard, JournalClient, signedPost, streamKey } from './delivery.js';
import {
  checkServicePeer,
  checkStopPeer,
  CredentialBroker,
  observePeer,
  serve,
  type Session,
} from './ipc.js';
import { record } from './records.js';
import { replayOrigin, requireQueueGeneration } from './replay-scope.js';
import { armSchema, SenderJournal, senderWrite, type Generation } from './sender.js';
import {
  atomic,
  bootId,
  hash,
  now,
  readState,
  runRoot,
  show,
  stateRoot,
  trustedFile,
  writeState,
  type Peer,
} from './system.js';

const evidencePath = stateRoot + '/units/sender.json';
const dataPath = stateRoot + '/units/dispatch.json';
const outbox = stateRoot + '/units/outbox.json';
const streamOutbox = (route: string, signal: string) =>
  stateRoot + '/units/outbox-' + route + '-' + signal + '.json';
const outboxes = [
  outbox,
  ...['main', 'a', 'b'].flatMap((route) =>
    ['logs', 'traces', 'metrics'].map((signal) => streamOutbox(route, signal)),
  ),
];
const senderPath = (startId: string) => stateRoot + '/actions/sender-' + hash(startId);
const continuity = (startId: string) => senderPath(startId) + '.continuous';
type Evidence = SenderEvidence & { receivedAt: number; service: string; paths: Activity };
type Channel = {
  startId: string;
  invocationId: string;
  connected: boolean;
  gap: boolean;
  service: string;
  journal?: ReturnType<JournalClient['facts']>;
};
// An ordinary handler exception becomes a per-request NACK. If we can no
// longer publish the state of the entire channel, the stale positive file
// must also lose its authority. writerConnected checks this live invocation
// and the collector unit is bound to this non-restarting service.
export function publishChannel(channel: Channel) {
  try {
    writeState(dataPath, channel);
  } catch {
    process.exit(1);
  }
}
export function senderFacts(): SenderEvidence | undefined {
  return senderSample()?.evidence;
}
export function senderSample() {
  const snapshot = readState<Evidence>(evidencePath);
  if (!snapshot) return;
  const { receivedAt, service, paths, ...evidence } = snapshot;
  try {
    if (
      trustedFile(continuity(evidence.startId), 64).toString('ascii') !== hash(evidence.generation)
    )
      evidence.gap = true;
  } catch {
    evidence.gap = true;
  }
  const current = show('otel-observe-sender.service', 'ActiveState', 'InvocationID');
  if (
    (!evidence.sealed || evidence.outstanding) &&
    (!service || current.ActiveState !== 'active' || current.InvocationID !== service)
  )
    evidence.gap = true;
  if (evidence.outstanding) evidence.oldestUnsettledSeconds += Math.max(0, now() - receivedAt);
  return { evidence, paths };
}
// A failed handshake or disconnect can leave positive loss evidence even
// when no channel is authorized to report the current writer as connected.
export function journalFailed(startId: string, invocationId: string) {
  const row = readState<Channel>(dataPath);
  return (
    !!row &&
    row.startId === startId &&
    row.invocationId === invocationId &&
    (row.gap || (!!row.journal && (row.journal.lost > 0 || row.journal.unresolved)))
  );
}
export function writerConnected(permit: Pick<StartPermit, 'startId'>, invocationId: string) {
  const row = readState<Channel>(dataPath);
  if (
    !row ||
    row.startId !== permit.startId ||
    row.invocationId !== invocationId ||
    !row.connected ||
    row.gap ||
    !row.service
  )
    return undefined;
  const process = show(
    row.journal ? 'otel-journal.service' : 'otel-disposition-client.service',
    'ActiveState',
    'InvocationID',
  );
  return process.ActiveState === 'active' && process.InvocationID === row.service ? row : undefined;
}

async function registration(
  cloud: HostCloud,
  peer: Peer,
  startId: string,
  kind: 'control' | 'credentials' | 'collector',
  invocation?: string,
) {
  const item = record('collector').installed;
  const id = invocation ?? item?.invocationId;
  requireProof(
    item &&
      item.startId === startId &&
      item.bootId === bootId() &&
      id &&
      (kind === 'control' ? !item.consumed : item.consumed && item.invocationId === id),
    'UNBOUND_CLIENT',
  );
  const binding = { revision: item.revision, invocationId: id };
  const actual = checkServicePeer(peer, binding, kind);
  // Bind both HELLOs and the pre-exec ARM to the installed graph and current
  // recovery. A socket peer cannot supply its own queue selection.
  const [slot, permit, r] = await Promise.all([
    cloud.slot('collector'),
    cloud.permit(startId),
    cloud.cfg.role === 'wal-replay'
      ? cloud.required<Recovery>('RECOVERY#' + cloud.host.instanceId)
      : undefined,
  ]);
  requireProof(
    slot?.startId === startId &&
      slot.instanceId === cloud.host.instanceId &&
      (slot.state === 'STARTING' || slot.state === 'RUNNING') &&
      slot.unit === 'collector' &&
      permit.state === slot.state &&
      permit.startId === startId &&
      permit.instanceId === slot.instanceId &&
      permit.unit === 'collector' &&
      permit.bootId === item.bootId &&
      permit.revision === item.revision &&
      permit.graphDigest === item.graphDigest &&
      permit.challenge === item.challenge &&
      isDeepStrictEqual(item.routes, permit.routes) &&
      Number.isSafeInteger(permit.routeGeneration) &&
      permit.routeGeneration > 0 &&
      permit.routeGeneration === item.routeGeneration &&
      permit.baselineRef === item.baselineRef &&
      (slot.state !== 'STARTING' || permit.expiresAt > now()) &&
      (slot.state !== 'RUNNING' || permit.invocationId === id),
    'STALE_SESSION',
  );
  if (cloud.cfg.role === 'ebs-ingress' || cloud.cfg.role === 'wal-replay') {
    requireQueueGeneration(item.queueGeneration, permit.queueGeneration);
    requireProof(
      item.mount?.writable &&
        item.mount.bootId === permit.bootId &&
        item.mount.volumeId === permit.volumeId &&
        item.mount.filesystemUuid === permit.filesystemUuid,
      'JOURNAL_MOUNT',
    );
  }
  if (cloud.cfg.role !== 'wal-replay') return { binding, actual, permit };
  requireProof(
    r &&
      r.authorized === true &&
      Number.isSafeInteger(r.expiresAt) &&
      r.expiresAt > now() &&
      r.phase === 'OPEN' &&
      r.instanceId === permit.instanceId &&
      r.operationId === permit.operationId &&
      r.bootId === permit.bootId &&
      r.startId === startId &&
      r.revision === permit.revision &&
      r.manifestDigest === item.manifestDigest &&
      isDeepStrictEqual(item.replayOrigin, replayOrigin(r)) &&
      r.replayConfig?.sha256 === permit.graphDigest &&
      r.inspectionDigest &&
      r.inspectionDigest === permit.baselineRef &&
      r.recoveryGeneration === permit.recoveryGeneration &&
      r.routeGeneration === permit.routeGeneration &&
      r.credentialDigest === recoveryCredentialDigest(r) &&
      r.credentialDigest === permit.credentialDigest &&
      r.credentialDigest === item.credentialDigest &&
      r.replayVolumeId === permit.volumeId &&
      r.filesystemUuid === permit.filesystemUuid &&
      [r.sourceVolumeId, r.inspectionVolumeId, r.replayVolumeId].every(
        (id) => typeof id === 'string' && /^vol-[a-f0-9]{17}$/.test(id),
      ) &&
      new Set([r.sourceVolumeId, r.inspectionVolumeId, r.replayVolumeId]).size === 3 &&
      Array.isArray(item.replayQueues) &&
      isDeepStrictEqual(item.replayQueues, r.queues),
    'REPLAY_SESSION',
  );
  return {
    binding,
    actual,
    permit,
    replay: { sourceVolumeId: r.sourceVolumeId, replayQueues: [...item.replayQueues] },
  };
}

export function brokerService(cloud: HostCloud) {
  requireProof(
    cloud.cfg.role.startsWith('msk-') && cloud.host.policy.kafkaRoleArn,
    'BROKER_POLICY',
  );
  const broker = new CredentialBroker(() => cloud.assumeKafka());
  return serve('credentials', () => {
    let used = false;
    return {
      async receive(frame, peer) {
        const id = record('collector').installed?.startId;
        requireProof(
          !used && id && frame.verb === 'GET' && frame.body === undefined,
          'CREDENTIAL_SCOPE',
        );
        used = true;
        await registration(cloud, peer, id, 'credentials');
        return broker.get(now());
      },
    };
  });
}

// Reserve a nonempty file before the first acknowledgement. Truncation needs
// no additional data block, so a full log or oversized open set cannot mask a
// gap by preventing a final append. If the marker itself cannot be synced,
// failing the bound observer also closes the active collector generation.
function invalidateContinuity(marker: string) {
  try {
    const fd = openSync(marker, constants.O_NOFOLLOW | constants.O_WRONLY | constants.O_NONBLOCK);
    try {
      const st = fstatSync(fd);
      requireProof(
        st.isFile() && st.uid === 0 && st.nlink === 1 && !(st.mode & 0o077),
        'SENDER_MARKER',
      );
      ftruncateSync(fd, 0);
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
  } catch {
    process.exit(1);
  }
}
export function durableObserver(generation: Generation) {
  const previous = senderFacts();
  requireProof(
    !previous ||
      (previous.sealed &&
        !previous.gap &&
        !previous.outstanding &&
        previous.startId !== generation.startId),
    'PREVIOUS_OBSERVER',
  );
  const path = senderPath(generation.startId) + '.jsonl';
  const marker = continuity(generation.startId);
  requireProof(!existsSync(path) && !existsSync(marker), 'REUSED_START');
  const service = process.env.INVOCATION_ID;
  requireProof(service, 'SERVICE_INVOCATION');
  atomic(marker, hash(generation.invocationId));
  let size = 0;
  const observer: SenderJournal = new SenderJournal(
    generation,
    (state, event) => {
      const { bytes, replace } = senderWrite(state, event, now(), size);
      if (!size) {
        requireProof(!existsSync(path) && replace, 'REUSED_START');
        atomic(path, bytes);
      } else {
        const fd = openSync(
          path,
          constants.O_APPEND | constants.O_NOFOLLOW | constants.O_WRONLY | constants.O_NONBLOCK,
        );
        try {
          const st = fstatSync(fd);
          requireProof(
            st.isFile() && st.uid === 0 && st.nlink === 1 && !(st.mode & 0o077) && st.size === size,
            'SENDER_JOURNAL_CHANGED',
          );
          if (replace) atomic(path, bytes);
          else {
            writeFileSync(fd, bytes);
            fsyncSync(fd);
          }
        } finally {
          closeSync(fd);
        }
      }
      size = (replace ? 0 : size) + bytes.length;
      const snapshot: Evidence = {
        ...observer.evidence(now()),
        receivedAt: now(),
        service,
        paths: state.paths,
      };
      writeState(evidencePath, snapshot);
    },
    () => invalidateContinuity(marker),
  );
  observer.arm();
  return observer;
}
const hello = z.strictObject({ startId: z.string().regex(/^[A-Za-z0-9_.:-]{1,160}$/) });
const seal = z.strictObject({
  startId: hello.shape.startId,
  invocationId: z.string().regex(/^[a-f0-9]{32}$/),
});

export function senderService(cloud: HostCloud) {
  requireProof(cloud.cfg.role !== 'ebs-ingress', 'SENDER_POLICY');
  let generation: Generation | undefined;
  let observer: SenderJournal | undefined;
  let active = false;
  return serve('sender', (): Session => {
    let registered: SenderJournal | undefined;
    let owner: Awaited<ReturnType<typeof registration>> | undefined;
    return {
      async receive(frame, peer) {
        if (!registered && frame.verb === 'ARM') {
          const body = armSchema.parse(frame.body);
          const current = await registration(
            cloud,
            peer,
            body.startId,
            'control',
            body.invocationId,
          );
          requireProof(
            !active &&
              body.role === cloud.cfg.role &&
              body.bootId === bootId() &&
              body.revision === current.permit.revision &&
              body.baselineRef === current.permit.baselineRef &&
              isDeepStrictEqual(body.routes, current.permit.routes),
            'ARM_SCOPE',
          );
          // Deployment identity comes from the verified host policy, never
          // from the producer supplying the callback topic.
          const bound = {
            ...body,
            deploymentId: cloud.cfg.deploymentId,
            ...(current.replay && { replayQueues: current.replay.replayQueues }),
          };
          observer = durableObserver(bound);
          generation = bound;
          return body.startId;
        }
        requireProof(generation && observer, 'UNARMED');
        if (!registered && frame.verb === 'SEAL') {
          checkStopPeer(peer);
          const body = seal.parse(frame.body);
          requireProof(
            body.startId === generation.startId && body.invocationId === generation.invocationId,
            'WRONG_GENERATION',
          );
          observer.seal();
          return observer.evidence(now());
        }
        if (!registered) {
          requireProof(frame.verb === 'HELLO' && !active, 'SENDER_REGISTRATION');
          const current = await registration(cloud, peer, generation.startId, 'collector');
          requireProof(
            !active &&
              current.binding.invocationId === generation.invocationId &&
              isDeepStrictEqual(current.replay?.replayQueues, generation.replayQueues),
            'WRONG_SENDER',
          );
          active = true;
          registered = observer;
          owner = current;
        } else {
          requireProof(
            frame.verb === 'EVENT' &&
              owner &&
              registered === observer &&
              isDeepStrictEqual(owner.actual, observePeer(peer)),
            'SENDER_PEER',
          );
        }
        return { sequence: registered.accept(frame.body, now()) };
      },
      closed() {
        if (registered) {
          registered.disconnect();
          active = false;
        }
      },
    };
  });
}

export function dispatchService(cloud: HostCloud, channel: 'journal' | 'disposition') {
  const { region, policy } = cloud.host;
  const { role, deploymentId } = cloud.cfg;
  const api = policy[channel];
  requireProof(
    api &&
      (channel === 'journal'
        ? role === 'ebs-ingress' || role === 'wal-replay'
        : role === 'msk-egress'),
    'DELIVERY_POLICY',
  );
  const post = signedPost(region, api, channel === 'journal' ? '/journal/events' : '/dispositions');
  const service = process.env.INVOCATION_ID;
  requireProof(service, 'SERVICE_INVOCATION');
  let active = false;
  return serve(channel, (): Session => {
    let connection: Channel | undefined;
    let owner: Awaited<ReturnType<typeof registration>> | undefined;
    let journal: JournalClient | undefined;
    let guard: DispositionGuard | undefined;
    return {
      key(frame) {
        if (frame.verb === 'EVENT') return streamKey(channel, frame.body);
        return undefined;
      },
      async receive(frame, peer) {
        if (!connection) {
          requireProof(frame.verb === 'HELLO' && !active, 'DELIVERY_REGISTRATION');
          const { startId } = hello.parse(frame.body);
          const current = await registration(cloud, peer, startId, 'collector');
          const { permit, binding } = current;
          const session = { deploymentId, startId, bootId: bootId(), routes: permit.routes };
          if (channel === 'disposition')
            guard = new DispositionGuard(
              { ...session, routeGeneration: permit.routeGeneration },
              post,
            );
          else {
            const volumeId = permit.volumeId;
            requireProof(volumeId && permit.queueGeneration, 'MISSING_QUEUE_GENERATION');
            for (const path of outboxes) {
              const old = readState<{
                event: { startId: string; boundary: string };
                receipt?: unknown;
              }>(path);
              requireProof(
                !old ||
                  (old.receipt &&
                    old.event.boundary !== 'UNKNOWN' &&
                    old.event.startId !== startId),
                'UNRESOLVED_BOUNDARY',
              );
            }
            journal = new JournalClient(
              {
                ...session,
                volumeId,
                ...(current.replay ?? { sourceVolumeId: volumeId }),
                instanceId: cloud.host.instanceId,
                revision: permit.revision,
                queueGeneration: permit.queueGeneration,
              },
              post,
              (record) => writeState(streamOutbox(record.event.route, record.event.signal), record),
            );
          }
          const previous = readState<Channel>(dataPath);
          requireProof(
            !active && previous?.startId !== startId && !previous?.connected && !previous?.gap,
            'CHANNEL_CONFLICT',
          );
          active = true;
          owner = current;
          connection = {
            service,
            startId,
            invocationId: binding.invocationId,
            connected: true,
            gap: false,
            ...(journal && { journal: journal.facts() }),
          };
          publishChannel(connection);
          return { startId, accepted: true };
        }
        requireProof(
          frame.verb === 'EVENT' &&
            connection.connected &&
            owner &&
            isDeepStrictEqual(owner.actual, observePeer(peer)),
          'SESSION_CHANGED',
        );
        requireProof(!existsSync(runRoot + '/suspended'), 'DISPATCH_SUSPENDED');
        if (guard) return guard.submit(frame.body);
        requireProof(journal, 'MISSING_WRITER');
        try {
          return await journal.append(frame.body);
        } finally {
          // A keyed failure affects its own outbox. A completion that races
          // disconnect can never republish a connected session.
          if (connection.connected) {
            connection.journal = journal.facts();
            publishChannel(connection);
          }
        }
      },
      closed() {
        if (!connection) return;
        active = false;
        const stopped = record('collector').blocked === connection.startId;
        connection.connected = false;
        connection.gap = !stopped || journal?.unsettled === true;
        publishChannel(connection);
      },
    };
  });
}
