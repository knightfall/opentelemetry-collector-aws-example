import { z } from 'zod';
import type { HostResult } from '../scripts/ubuntu/contract.js';
import { deliveryExclusion, filesystemUuid } from '../scripts/ubuntu/contract.js';
import { strictJson } from '../lib/releases/manifest.js';
import { Blocked, identifier, instanceId, revision, volumeId } from './contracts.js';
import type { PreparedHost } from './intents.js';

const digest = z.string().regex(/^[a-f0-9]{64}$/);
const uuid = z.string().regex(filesystemUuid);
const short = z.string().regex(/^[a-f0-9]{32}$/);
const count = z.int().nonnegative();
const positive = z.int().positive();
const route = z.enum(['main', 'a', 'b']);
const unit = z.strictObject({
  state: z.enum(['RUNNING', 'STOPPED', 'ABSENT', 'UNKNOWN']),
  preparedRevision: revision.optional(),
  installedRevision: revision.optional(),
  stagedRevision: revision.optional(),
  lastStoppedRevision: revision.optional(),
  runningRevision: revision.optional(),
  graphDigest: digest.optional(),
  runningGraphDigest: digest.optional(),
  runningRoutes: z.array(route).max(3).optional(),
  challenge: z
    .string()
    .regex(/^[a-zA-Z0-9_-]{16,128}$/)
    .optional(),
  routes: z.array(route).max(3).optional(),
  slot: z
    .strictObject({
      instanceId,
      unit: z.enum(['collector', 'forwarder']),
      startId: identifier,
      state: z.enum(['STARTING', 'RUNNING', 'REVOKED', 'STOPPING', 'STOPPED', 'ABORTED']),
    })
    .nullable()
    .optional(),
  queuedJob: z.boolean().optional(),
  invocationId: short.optional(),
  pid: positive.optional(),
  processStart: z
    .string()
    .regex(/^[1-9][0-9]{0,19}$/)
    .optional(),
  listeners: z.array(positive.max(65535)).max(16).optional(),
  ready: z.boolean().optional(),
  cleanExit: z.boolean().optional(),
  startId: identifier.optional(),
});
const mount = z.strictObject({
  bootId: uuid,
  volumeId,
  volumeGeneration: positive,
  serial: z.string().regex(/^vol-?[a-f0-9]{17}$/),
  filesystemUuid: uuid,
  device: z.string().regex(/^\/dev\/nvme[0-9]+n[0-9]+$/),
  majorMinor: z.string().regex(/^[0-9]+:[0-9]+$/),
  mountId: positive,
  writable: z.boolean(),
  uid: count,
  gid: count,
  mode: count,
  creation: z.literal('COMPLETE').optional(),
  actionId: identifier.optional(),
  freeBytes: count.optional(),
  deviceBytes: positive.optional(),
  filesystemBytes: positive.optional(),
});
const reader = z.strictObject({
  reconciliationDigest: digest.optional(),
  status: z.enum(['STARTED', 'EXITED', 'FAILED']),
  snapshotId: z.string().regex(/^snap-[0-9a-f]{17}$/),
  sourceVolumeId: volumeId,
  volumeId,
  readerDigest: digest,
  inventoryDigest: digest.optional(),
  queues: z
    .array(
      z.strictObject({
        id: z.string().regex(/^[a-zA-Z0-9.:/_-]{1,150}$/),
        first: count,
        next: count,
        pending: count,
        dispatched: count,
        items: count,
        decodable: z.boolean(),
        digest,
        itemDigest: digest,
        uninitialized: z.literal(true).optional(),
        excluded: deliveryExclusion.optional(),
      }),
    )
    .max(9)
    .optional(),
});
const sender = z.strictObject({
  startId: identifier,
  generation: short,
  sequence: count,
  handshake: z.boolean(),
  sealed: z.boolean(),
  gap: z.boolean(),
  admitted: count,
  refused: count,
  acknowledged: count,
  rejected: count,
  unknown: count,
  outstanding: count,
  oldestUnsettledSeconds: z.number().nonnegative(),
});
const drain = z.strictObject({
  activeConnections: count.nullable(),
  uptime: z.number().nonnegative().nullable(),
  accepted: count.nullable(),
  refused: count.nullable(),
  sender: sender.optional(),
  queues: z
    .array(
      z.strictObject({
        destination: route,
        signal: z.enum(['logs', 'metrics', 'traces']),
        pendingBytes: count.nullable(),
        capacityBytes: count.nullable(),
        inFlight: count.nullable(),
        failures: count.nullable(),
      }),
    )
    .max(9),
});
const inspection = z.strictObject({
  bootId: uuid,
  sampledAt: positive,
  collector: unit,
  forwarder: unit,
  mount: mount.nullable().optional(),
  reader: reader.optional(),
  drain: drain.optional(),
  probe: z
    .strictObject({
      probeId: short,
      schemaDigest: digest,
      status: z.enum(['SUBMITTING', 'SUBMITTED', 'FAILED']),
    })
    .optional(),
  admission: z.boolean().optional(),
});
const result = z.strictObject({
  schemaVersion: z.literal(1),
  status: z.literal('OK'),
  instanceId,
  actionId: identifier,
  hostGeneration: positive,
  observedRevision: revision.optional(),
  stagedRevision: revision.optional(),
  inspection: inspection.optional(),
  mount: mount.optional(),
  reader: reader.optional(),
  geometry: z
    .strictObject({
      blockSize: positive,
      blocks: positive,
      deviceBytes: positive,
      freeBytes: count,
    })
    .optional(),
});

export function parseResult(action: PreparedHost, output: string): HostResult {
  let data: unknown;
  try {
    data = strictJson(Buffer.from(output), 23000);
  } catch {
    throw new Blocked('HOST_RESULT');
  }
  const parsed = result.safeParse(data);
  if (!parsed.success) throw new Blocked('HOST_RESULT');
  const v = parsed.data;
  if (
    v.instanceId !== action.instanceId ||
    v.actionId !== action.actionId ||
    v.hostGeneration !== action.hostGeneration ||
    (action.verb === 'inspect' && !v.inspection) ||
    (action.verb === 'stage' && v.stagedRevision !== action.revision) ||
    (action.verb === 'grow-wal' && !v.geometry)
  )
    throw new Blocked('HOST_RESULT');
  return v as HostResult;
}
