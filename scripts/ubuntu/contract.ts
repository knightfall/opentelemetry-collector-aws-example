import { createHash } from 'node:crypto';
import { z } from 'zod';
import type { HostTemplate } from './host-capacity.js';
// Host-readable projections in DEPLOY#<deploymentId>. Times are Unix seconds.
// Never copy credentials, queue contents or command text into these records.
export const hostVerbs = [
  'stage',
  'inspect',
  'stop',
  'activate',
  'grow-wal',
  'unmount-wal',
  'inspect-wal-copy',
  'replay-wal',
] as const;
export type HostVerb = (typeof hostVerbs)[number];
export type Unit = 'collector' | 'forwarder';
export type HostRole = 'ebs-ingress' | 'msk-ingress' | 'msk-egress' | 'wal-replay';
export type Destination = 'main' | 'a' | 'b';
export type Signal = 'logs' | 'traces' | 'metrics';
export type HostAction = {
  verb: HostVerb;
  deploymentId: string;
  operationId: string;
  actionId: string;
  hostGeneration: number;
  expectedRevision?: string;
  revision?: string;
  volumeId?: string;
  volumeGeneration?: number;
  filesystemUuid?: string;
  targetGiB?: number;
  snapshotId?: string;
  sourceVolumeId?: string;
};
export type Intent = HostAction & {
  instanceId: string;
  workId: string;
  attempt: number;
  expiresAt: number;
  phase: 'ISSUING' | 'OBSERVING';
  rolloutGeneration?: number;
  sourceGeneration?: number;
  unit?: Unit;
  startId?: string;
  reason?: 'DRAINED' | 'WITHDRAW' | 'CANCEL' | 'REPLAY_COMPLETE';
  isolated?: boolean;
  gateDigest?: string;
  replayPhase?: 'PREPARE_MOUNT' | 'START_UNIT';
  variant?: '00' | '01' | '10' | '11';
};
export type Routes = {
  phase: 'OPEN' | 'CLOSING' | 'CLOSED';
  routeGeneration: number;
  allowed: readonly Destination[];
  ingress: readonly Destination[];
};
export type Pending = {
  operationId: string;
  generation: number;
  grantsState: 'OPEN' | 'BLOCKED';
  grantGeneration: number;
  expectedRevision: string | null;
  revision: string;
  phase: string;
};
export type Wal = {
  volumeId: string;
  owner: string;
  queueGeneration?: number;
  releaseDigest?: string;
  binaryDigest?: string;
  readerDigest?: string;
  az: string;
  uuid?: string;
  disposition: string;
  startId?: string;
  sourceVolumeId?: string;
  snapshotId?: string;
  purpose?: 'INSPECT' | 'REPLAY';
};
export type Grant = {
  operationId: string;
  instanceId: string;
  role: 'ingress' | 'egress';
  phase: 'APPROVED' | 'COMPLETE' | 'REVOKED';
  approvalId: string;
  bootId: string;
  templateId: string;
  templateVersion: number;
  revision: string;
  routeGeneration: number;
  grantGeneration: number;
  expiresAt: number;
  units: readonly Unit[];
};
export type HostLease = {
  owner: string;
  workId: string;
  attempt: number;
  claimId: string;
  generation: number;
  expiresAt: number;
};
export type PrivateApi = { host: string; stage: string };
export type HostPolicy = {
  network: {
    securityGroupId: string;
    instanceProfileArn: string;
    subnetIds: readonly string[];
  };
  deploymentId: string;
  role: HostRole;
  account: string;
  region: string;
  amiId: string;
  template: HostTemplate;
  previousTemplate?: HostTemplate & { amiId: string };
  availabilityZones: readonly string[];
  asg?: string;
  listenerFqdn?: string;
  listenerTrustBundleRef?: string;
  walKeyArn?: string;
  kafkaRoleArn?: string;
  disposition?: PrivateApi;
  journal?: PrivateApi;
  runtimeProof?: {
    role: HostRole;
    binarySha256: string;
    verified: readonly string[];
    expiresAt: number;
  };
};
export type Enroll = {
  instanceId: string;
  operationId: string;
  attempt: number;
  workId: string;
  role: HostRole;
  az: string;
  hostGeneration: number;
  templateId: string;
  templateVersion: number;
  revision: string;
  routeGeneration: number;
  expiresAt: number;
  phase: 'ENROLLING' | 'PREPARED' | 'REGISTERED';
  volumeId?: string;
  volumeGeneration?: number;
  previousBootId?: string;
  starts?: Partial<Record<Unit, string>>;
  variant?: '00' | '01' | '10' | '11';
};
export const deliveryExclusion = z.strictObject({
  ordinals: z
    .array(z.int().nonnegative())
    .min(1)
    .max(64)
    .refine((ids) => ids.every((id, i) => i === 0 || id > ids[i - 1]!)),
  items: z.int().positive(),
  batchDigest: z.string().regex(/^[a-f0-9]{64}$/),
  remainingDigest: z.string().regex(/^[a-f0-9]{64}$/),
});
export type DeliveryExclusion = z.infer<typeof deliveryExclusion>;
export type ReconcileQueue = {
  id: string;
  first: number;
  next: number;
  pending: number;
  dispatched: number;
  items: number;
  digest: string;
  excluded: DeliveryExclusion;
};
export type Recovery = {
  terminalOrdinals?: Record<string, number[]>;
  deliveryProofDigest?: string;
  reconcile?: ReconcileQueue[];
  reconciledDigest?: string;
  templateId?: string;
  templateVersion?: number;
  instanceId: string;
  operationId: string;
  attempt: number;
  workId: string;
  hostGeneration: number;
  sourceGeneration: number;
  az: string;
  revision: string;
  manifestDigest: string;
  readerDigest: string;
  sourceWriter: {
    instanceId: string;
    startId: string;
    binaryDigest: string;
    readerDigest?: string;
  };
  sourceVolumeId: string;
  snapshotId: string;
  filesystemUuid: string;
  recoveryGeneration: number;
  routeGeneration: number;
  phase:
    | 'PREPARING'
    | 'INSPECTING'
    | 'INSPECTED'
    | 'PREPARE_MOUNT'
    | 'REPLAY_MOUNTED'
    | 'REPLAY_READY'
    | 'OPEN'
    | 'STOPPED'
    | 'HELD';
  authorized: boolean;
  expiresAt: number;
  bootId?: string;
  inspectionVolumeId?: string;
  drainedRoutes?: readonly ('a' | 'b')[];
  replayVolumeId?: string;
  inspectionDigest?: string;
  startId?: string;
  copyGeneration?: number;
  replayMountGeneration?: number;
  forwarderDigest?: string;
  replayConfig?: { key: string; versionId: string; sha256: string };
  destinations?: Partial<Record<Destination, string>>;
  credentialRefs?: Partial<Record<Destination, string>>;
  credentialVersions?: { main?: string; a?: number; b?: string };
  credentialDigest?: string;
  queues?: readonly string[];
};

export function matchesSourceWriter(source: Wal, recovery: Recovery) {
  const writer = recovery.sourceWriter;
  return (
    !!writer &&
    !!writer.instanceId &&
    !!writer.startId &&
    source.owner === writer.instanceId &&
    source.startId === writer.startId &&
    /^[a-f0-9]{64}$/.test(writer.binaryDigest) &&
    source.binaryDigest === writer.binaryDigest &&
    source.releaseDigest === recovery.manifestDigest &&
    source.readerDigest === writer.readerDigest &&
    (writer.readerDigest === undefined || writer.readerDigest === recovery.readerDigest)
  );
}
export type Slot = {
  instanceId: string;
  unit: Unit;
  startId: string;
  state: 'STARTING' | 'RUNNING' | 'REVOKED' | 'STOPPING' | 'STOPPED' | 'ABORTED';
};
export function recoveryCredentialDigest(
  binding: Pick<Recovery, 'destinations' | 'credentialRefs' | 'credentialVersions'>,
) {
  const { destinations, credentialRefs, credentialVersions } = binding;
  const roles = ['main', 'a', 'b'] as const;
  const included = roles.filter((role) => destinations?.[role]);
  const rows = included.map((role) => [
    role,
    destinations?.[role],
    credentialRefs?.[role],
    credentialVersions?.[role],
  ]);
  if (
    !included.length ||
    rows.some((row) => row.some((item) => !item)) ||
    [destinations, credentialRefs, credentialVersions].some(
      (value) => !value || Object.keys(value).length !== rows.length,
    )
  )
    throw new Error('RECOVERY_BINDING');
  return createHash('sha256').update(JSON.stringify(rows)).digest('hex');
}
export type StartPermit = Slot & {
  walRuntime?: { releaseDigest: string; binaryDigest: string; readerDigest: string };
  operationId: string;
  stopRequestedAt?: number;
  stopExpiresAt?: number;
  hostGeneration: number;
  routeGeneration: number;
  bootId: string;
  challenge: string;
  revision: string;
  graphDigest: string;
  routes: readonly Destination[];
  expiresAt: number;
  approvalId?: string;
  grantGeneration?: number;
  rolloutGeneration?: number;
  rolloutOperationId?: string;
  volumeId?: string;
  filesystemUuid?: string;
  volumeGeneration?: number;
  recoveryGeneration?: number;
  credentialDigest?: string;
  invocationId?: string;
  pid?: number;
  processStart?: string;
  probeId?: string;
  markerVerdict?: 'PASS' | 'FAIL';
  schemaDigest?: string;
  baselineRef?: string;
  queueGeneration?: number;
};
export type UnitInspection = {
  state: 'RUNNING' | 'STOPPED' | 'ABSENT' | 'UNKNOWN';
  preparedRevision?: string;
  installedRevision?: string;
  stagedRevision?: string;
  lastStoppedRevision?: string;
  runningRevision?: string;
  graphDigest?: string;
  challenge?: string;
  routes?: readonly Destination[];
  runningGraphDigest?: string;
  runningRoutes?: readonly Destination[];
  slot?: Slot | null;
  queuedJob?: boolean;
  invocationId?: string;
  pid?: number;
  processStart?: string;
  listeners?: readonly number[];
  ready?: boolean;
  cleanExit?: boolean;
  startId?: string;
};
export type MountReceipt = {
  bootId: string;
  volumeId: string;
  volumeGeneration: number;
  serial: string;
  filesystemUuid: string;
  device: string;
  majorMinor: string;
  mountId: number;
  writable: boolean;
  uid: number;
  gid: number;
  mode: number;
  creation?: 'COMPLETE';
  actionId?: string;
  freeBytes?: number;
  deviceBytes?: number;
  filesystemBytes?: number;
};
export type SenderEvidence = {
  startId: string;
  generation: string;
  sequence: number;
  handshake: boolean;
  sealed: boolean;
  gap: boolean;
  admitted: number;
  refused: number;
  acknowledged: number;
  rejected: number;
  unknown: number;
  outstanding: number;
  oldestUnsettledSeconds: number;
};
export type QueueEvidence = {
  destination: Destination;
  signal: Signal;
  pendingBytes: number | null;
  capacityBytes: number | null;
  inFlight: number | null;
  failures: number | null;
};
export type DrainFacts = {
  activeConnections: number | null;
  uptime: number | null;
  accepted: number | null;
  refused: number | null;
  queues: readonly QueueEvidence[];
  sender?: SenderEvidence;
};
export type ReaderEvidence = {
  reconciliationDigest?: string;
  status: 'STARTED' | 'EXITED' | 'FAILED';
  snapshotId: string;
  sourceVolumeId: string;
  volumeId: string;
  readerDigest: string;
  inventoryDigest?: string;
  queues?: readonly {
    id: string;
    first: number;
    next: number;
    pending: number;
    dispatched: number;
    items: number;
    decodable: boolean;
    digest: string;
    itemDigest: string;
    uninitialized?: true | undefined;
    excluded?: DeliveryExclusion | undefined;
  }[];
};
export type HostInspection = {
  bootId: string;
  sampledAt: number;
  collector: UnitInspection;
  forwarder: UnitInspection;
  mount?: MountReceipt | null;
  reader?: ReaderEvidence;
  drain?: DrainFacts;
  probe?: { probeId: string; schemaDigest: string; status: 'SUBMITTING' | 'SUBMITTED' | 'FAILED' };
  admission?: boolean;
};
export type HostResult = {
  schemaVersion: 1;
  actionId: string;
  instanceId: string;
  hostGeneration: number;
  status: 'OK' | 'BLOCKED';
  reason?: string;
  observedRevision?: string;
  stagedRevision?: string;
  inspection?: HostInspection;
  mount?: MountReceipt;
  reader?: ReaderEvidence;
  geometry?: { blockSize: number; blocks: number; deviceBytes: number; freeBytes: number };
};

const id = /^[a-z0-9][a-z0-9-]{0,95}$/;
const revision = /^r[0-9]{4,32}$/;
const volume = /^vol-[a-f0-9]{17}$/;
const positive = /^[1-9][0-9]{0,15}$/;
export const filesystemUuid = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/;

export function parseHostAction(verb: string, env: NodeJS.ProcessEnv): HostAction {
  if (!hostVerbs.some((name) => name === verb)) throw new Error('UNSUPPORTED_VERB');
  const allowed = new Set<string>();
  function read(name: string, pattern: RegExp): string {
    const key = 'SSM_' + name;
    allowed.add(key);
    const value = env[key];
    if (!value || !pattern.test(value) || /[\r\n]/.test(value))
      throw new Error('INVALID_PARAMETER');
    return value;
  }
  function number(name: string, max = Number.MAX_SAFE_INTEGER): number {
    const n = Number(read(name, positive));
    if (!Number.isSafeInteger(n) || n > max) throw new Error('INVALID_NUMBER');
    return n;
  }
  const result: HostAction = {
    verb: verb as HostVerb,
    deploymentId: read('DeploymentId', id),
    operationId: read('OperationId', id),
    actionId: read('ActionId', id),
    hostGeneration: number('HostGeneration'),
  };
  if (verb !== 'inspect') result.expectedRevision = read('ExpectedRevision', revision);
  if (verb === 'stage' || verb === 'activate') result.revision = read('Revision', revision);
  if (['grow-wal', 'unmount-wal', 'inspect-wal-copy', 'replay-wal'].includes(verb)) {
    result.volumeId = read('VolumeId', volume);
    result.volumeGeneration = number('VolumeGeneration');
    result.filesystemUuid = read('FilesystemUuid', filesystemUuid);
  }
  if (verb === 'inspect-wal-copy') {
    result.snapshotId = read('SnapshotId', /^snap-[a-f0-9]{17}$/);
    result.sourceVolumeId = read('SourceVolumeId', volume);
    if (result.sourceVolumeId === result.volumeId) throw new Error('SOURCE_IS_NOT_A_COPY');
  }
  if (verb === 'grow-wal') result.targetGiB = number('TargetGiB', 65536);
  if (Object.keys(env).some((key) => key.startsWith('SSM_') && !allowed.has(key))) {
    throw new Error('UNEXPECTED_PARAMETER');
  }
  return result;
}

const journalId = z.string().regex(/^[a-zA-Z0-9_.:-]{1,128}$/);
export const journalEvent = z
  .strictObject({
    deploymentId: z.string().regex(id),
    instanceId: z.string().regex(/^i-[0-9a-f]{17}$/),
    bootId: z.string().regex(filesystemUuid),
    startId: journalId,
    revision: z.string().regex(revision),
    volumeId: z.string().regex(volume),
    sourceVolumeId: z.string().regex(volume),
    route: z.enum(['main', 'a', 'b']),
    signal: z.enum(['logs', 'traces', 'metrics']),
    queueGeneration: z.int().positive(),
    eventId: journalId,
    transport: z.enum(['grpc', 'http', 'probe']).optional(),
    itemIds: z
      .array(journalId)
      .min(1)
      .max(96)
      .refine((ids) => new Set(ids).size === ids.length),
    attemptId: journalId.optional(),
    boundary: z.enum([
      'INTENT',
      'ADMITTED',
      'REJECTED',
      'ATTEMPT',
      'DELIVERED',
      'RETRY',
      'UNKNOWN',
      'PERMANENT',
    ]),
  })
  .refine(
    (event) => ['INTENT', 'ADMITTED', 'REJECTED'].includes(event.boundary) === !event.attemptId,
  )
  .refine((event) => event.transport === undefined || event.boundary === 'INTENT');
export type JournalEvent = z.infer<typeof journalEvent>;
export const journalReceipt = z.strictObject({
  eventId: journalId,
  sha256: z.string().regex(/^[0-9a-f]{64}$/),
  sequence: z.int().positive(),
  recorded: z.literal(true),
  prior: z
    .strictObject({
      sourceVolumeId: z.string().regex(volume),
      queueGeneration: z.int().positive(),
      states: z
        .array(z.enum(['ADMITTED', 'RETRY']))
        .min(1)
        .max(96),
    })
    .optional(),
});
export type JournalReceipt = z.infer<typeof journalReceipt>;
