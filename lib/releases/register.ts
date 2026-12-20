import { isDeepStrictEqual } from 'node:util';
import { z } from 'zod';
import { digest, validate, type Role } from '../configuration/schema.js';
import { COLLECTOR_LOCK, verifyReaderLock, type CollectorLock } from './collector-lock.js';
import {
  artifactRefs,
  destinationsSchema,
  parseManifest,
  objectRefSchema,
  revisionSchema,
  registrationSchema,
  verifyObject,
  type ManifestRef,
  type RegistrationRequest,
  type ReleaseManifest,
} from './manifest.js';
import { checkTemplate, walQueueLimit, type ObjectStore } from './publish.js';
import { registeredPin, type WalRuntime } from './wal-lock.js';

const template = z.strictObject({
  id: z.string().regex(/^lt-(?:[0-9a-f]{8}|[0-9a-f]{17})$/),
  version: z.int().positive(),
});
export const approvalSchema = registrationSchema
  .extend({
    templates: z.strictObject({ ingress: template, egress: template.optional() }).optional(),
    rollbackRevision: revisionSchema.optional(),
    initialMsk: objectRefSchema
      .refine((ref) => ref.key.startsWith('approvals/offsets/') && !ref.key.endsWith('/'))
      .optional(),
    expiresAt: z.iso.datetime(),
    compatibility: digest,
    destinations: destinationsSchema,
    credentialsVerified: z.literal(true),
    templatesValidated: z.literal(true),
    guardsVerified: z.literal(true),
    strategy: z.enum(['bootstrap', 'ssm', 'instance-refresh']),
  })
  .refine(
    (a) =>
      a.rollbackRevision === undefined ||
      (a.expectedRevision !== null && a.rollbackRevision === a.expectedRevision),
  )
  .refine(
    (a) =>
      a.initialMsk === undefined || (a.strategy === 'bootstrap' && a.expectedRevision === null),
  );
export type Approval = z.infer<typeof approvalSchema>;
export type ReleaseRow = {
  pk: string;
  sk: string;
  deploymentId: string;
  candidate: ManifestRef;
  expectedRevision: string | null;
  durability: 'ebs' | 'msk';
  walRuntime?: WalRuntime;
  eligible: Role[];
  destinations: ReleaseManifest['destinations'];
  compatibility: string;
  queueBytesPerSignal?: number;
  credentialVersions: ReleaseManifest['credentialVersions'];
  credentialRefs: ReleaseManifest['credentialRefs'];
  strategy: Approval['strategy'];
  approvalExpiresAt: number;
  rollbackRevision?: string;
  templates?: NonNullable<Approval['templates']>;
  initialMsk?: NonNullable<Approval['initialMsk']>;
};
export interface RegistrationStore {
  getRelease(revision: string): Promise<ReleaseRow | undefined>;
  getApproval(revision: string): Promise<unknown>;
  activeRevision(): Promise<string | null>;
  insert(row: ReleaseRow): Promise<boolean>;
}
export type RegistrationContext = { deploymentId: string; mode: 'ebs' | 'msk'; now: number };
export type RegistrationReceipt = Pick<RegistrationRequest, 'deploymentId' | 'candidate'> & {
  ledgerKey: { pk: string; sk: string };
};

function checkApproval(
  input: unknown,
  request: RegistrationRequest,
  manifest: ReleaseManifest,
  now: number,
) {
  const approved = validate(approvalSchema, input, 'approval');
  if (
    !Number.isFinite(now) ||
    Date.parse(approved.expiresAt) <= now ||
    approved.deploymentId !== request.deploymentId ||
    approved.expectedRevision !== request.expectedRevision ||
    !isDeepStrictEqual(approved.candidate, request.candidate) ||
    approved.compatibility !== manifest.compatibility ||
    (approved.templates !== undefined &&
      !!approved.templates.egress !== (manifest.durability === 'msk')) ||
    (approved.initialMsk !== undefined && manifest.durability !== 'msk') ||
    !isDeepStrictEqual(approved.destinations, manifest.destinations) ||
    (approved.strategy === 'bootstrap') !== (request.expectedRevision === null)
  )
    throw new Error('Invalid release approval');
  return approved;
}

// Service errors must reach the caller unchanged. Only deterministic validation
// failures are grounds for recording a rejected recovery preflight.
export class WalReleaseMismatch extends Error {}

async function readRelease(
  request: RegistrationRequest,
  context: RegistrationContext,
  store: Pick<ObjectStore, 'get'>,
  lock: CollectorLock,
  use: 'active' | 'retained',
): Promise<ReleaseManifest> {
  const { candidate, expectedRevision, deploymentId } = request;
  if (deploymentId !== context.deploymentId) throw new Error('Invalid deployment');
  const ref = {
    key: candidate.manifestKey,
    versionId: candidate.versionId,
    sha256: candidate.sha256,
  };
  const bytes = await store.get(ref);
  try {
    verifyObject(ref, bytes);
    const m = parseManifest(bytes, use);
    if (
      m.revision !== candidate.revision ||
      m.deploymentId !== deploymentId ||
      m.predecessor !== expectedRevision ||
      m.durability !== context.mode ||
      m.collector.name !== lock.name ||
      m.collector.archiveSha256 !== lock.archiveSha256 ||
      m.collector.binarySha256 !== lock.binarySha256
    )
      throw new Error('Incompatible manifest');
    return m;
  } catch (error) {
    if (use === 'retained') throw new WalReleaseMismatch('Incompatible WAL manifest');
    throw error;
  }
}

export function loadRelease(
  request: RegistrationRequest,
  context: RegistrationContext,
  store: Pick<ObjectStore, 'get'>,
  lock: CollectorLock = COLLECTOR_LOCK,
) {
  return readRelease(request, context, store, lock, 'active');
}

export async function loadWalRelease(
  row: Pick<
    ReleaseRow,
    'deploymentId' | 'candidate' | 'durability' | 'expectedRevision' | 'walRuntime'
  >,
  context: RegistrationContext,
  store: Pick<ObjectStore, 'get'>,
) {
  if (row.durability !== 'ebs' || context.mode !== 'ebs')
    throw new WalReleaseMismatch('Expected EBS release');
  const { candidate, deploymentId, expectedRevision, walRuntime } = row;
  let pin;
  try {
    pin = registeredPin(walRuntime);
  } catch {
    throw new WalReleaseMismatch('Unknown WAL runtime');
  }
  const m = await readRelease(
    { schemaVersion: 1, candidate, deploymentId, expectedRevision },
    context,
    store,
    pin.collector,
    'retained',
  );
  if (
    m.offlineReader?.goVersion !== pin.goVersion ||
    m.storage.layout !== pin.layout ||
    (walRuntime && !isDeepStrictEqual(walRuntime.reader, m.offlineReader))
  )
    throw new WalReleaseMismatch('WAL reader mismatch');
  return m;
}

export async function registerRelease(
  input: unknown,
  context: RegistrationContext,
  store: Pick<ObjectStore, 'get'>,
  ledger: RegistrationStore,
  lock: CollectorLock = COLLECTOR_LOCK,
): Promise<RegistrationReceipt> {
  const request = validate(registrationSchema, input, 'registration');
  const { candidate, expectedRevision, deploymentId } = request;
  const manifest = await loadRelease(request, context, store, lock);
  const ledgerKey = { pk: 'RELEASE#' + deploymentId, sk: 'REV#' + candidate.revision };
  const previous = await ledger.getRelease(candidate.revision);
  if (
    previous &&
    (!isDeepStrictEqual(previous.candidate, candidate) ||
      previous.expectedRevision !== expectedRevision)
  ) {
    throw new Error('Release conflict');
  }
  // A duplicate can be acknowledged after promotion or expiry. It confers no fresh authority.
  const approval = checkApproval(
    await ledger.getApproval(candidate.revision),
    request,
    manifest,
    previous ? 0 : context.now,
  );
  const row: ReleaseRow = {
    ...ledgerKey,
    deploymentId,
    candidate,
    expectedRevision,
    durability: manifest.durability,
    ...(manifest.offlineReader && (!previous || previous.walRuntime)
      ? { walRuntime: { collector: lock, reader: manifest.offlineReader } }
      : {}),
    eligible: (['main', 'a', 'b'] as const).filter((role) => manifest.eligible[role]),
    compatibility: manifest.compatibility,
    ...('extension' in manifest.storage &&
      manifest.storage.queueBytesPerSignal !== undefined && {
        queueBytesPerSignal: manifest.storage.queueBytesPerSignal,
      }),
    destinations: manifest.destinations,
    credentialVersions: manifest.credentialVersions,
    credentialRefs: manifest.credentialRefs,
    strategy: approval.strategy,
    ...(approval.rollbackRevision && { rollbackRevision: approval.rollbackRevision }),
    ...(approval.templates && { templates: approval.templates }),
    ...(approval.initialMsk && { initialMsk: approval.initialMsk }),
    approvalExpiresAt: Math.floor(Date.parse(approval.expiresAt) / 1000),
  };
  const receipt = { deploymentId, candidate, ledgerKey };
  if (previous) {
    if (!isDeepStrictEqual(previous, row)) throw new Error('Release conflict');
    return receipt;
  }
  if ((await ledger.activeRevision()) !== expectedRevision) throw new Error('Stale predecessor');
  if (expectedRevision) {
    const predecessor = await ledger.getRelease(expectedRevision);
    if (
      !predecessor ||
      predecessor.candidate.revision !== expectedRevision ||
      predecessor.durability !== manifest.durability ||
      predecessor.deploymentId !== deploymentId ||
      (approval.strategy === 'ssm' &&
        (predecessor.compatibility !== row.compatibility ||
          predecessor.queueBytesPerSignal !== row.queueBytesPerSignal)) ||
      (['main', 'a', 'b'] as const).some(
        (id) =>
          predecessor.destinations[id] &&
          predecessor.destinations[id] !== manifest.destinations[id],
      )
    ) {
      throw new Error('Incompatible predecessor');
    }
  }
  const templates = new Set([
    manifest.templates.ingress.key,
    ...Object.values(manifest.templates.egress ?? {}).map((r) => r.key),
  ]);
  for (const ref of artifactRefs(manifest)) {
    const bytes = await store.get(ref);
    verifyObject(ref, bytes);
    if (templates.has(ref.key)) {
      const graph = checkTemplate({ bytes, sha256: ref.sha256 });
      if (manifest.durability === 'ebs' && walQueueLimit(graph) !== row.queueBytesPerSignal)
        throw new Error('Incompatible WAL queue cap');
    }
    if (manifest.offlineReader?.objectKey === ref.key) {
      verifyReaderLock(manifest.offlineReader, candidate.revision, manifest.storage.layout, bytes);
    }
  }
  if ((await ledger.activeRevision()) !== expectedRevision) throw new Error('Stale predecessor');
  if (
    !(await ledger.insert(row)) &&
    !isDeepStrictEqual(await ledger.getRelease(candidate.revision), row)
  ) {
    throw new Error('Release conflict');
  }
  return receipt;
}
