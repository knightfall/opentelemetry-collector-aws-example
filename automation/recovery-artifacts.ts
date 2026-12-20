import { isDeepStrictEqual } from 'node:util';
import { ListObjectVersionsCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { replayGraph } from '../collector/render/ebs.js';
import { s3Objects } from '../lib/releases/aws.js';
import { verifyReaderLock } from '../lib/releases/collector-lock.js';
import {
  objectRefSchema,
  resolveBindings,
  verifyObject,
  type ObjectRef,
} from '../lib/releases/manifest.js';
import { checkTemplate } from '../lib/releases/publish.js';
import { loadWalRelease, WalReleaseMismatch } from '../lib/releases/register.js';
import { historicalPin } from '../lib/releases/wal-lock.js';
import type { HostPolicy, Routes, StartPermit } from '../scripts/ubuntu/contract.js';
import { releaseFor, releaseRecord } from './admission.js';
import { bounded, config, env } from './aws.js';
import { inventoryOf, type Installed } from './configureInventory.js';
import { Blocked, deployment, hash, operation, requireEvidence } from './contracts.js';
import { requireQualified } from './qualification.js';
import { drainedEvidence } from './recovery-history.js';
import type { RecoveryApproval } from './recovery-approval.js';
import { bindDestinations, type Selection } from './recovery-evidence.js';
import { authorization } from './recovery-source.js';
import {
  matchesOriginalWriter,
  recoveryEvidenceDigest,
  writerBindingDigest,
} from './recovery-state.js';
import { protection, type Guard, type Protected, type Source } from './recovery-storage.js';
import { routeKey, startKey } from './registry.js';
import type { Run } from './runtime.js';
import { finalJournal } from './shutdown.js';
import { deliveryProof } from './recovery-overlap.js';
import { check, put, required } from './store.js';

async function replayRegistration(w: Run) {
  const inventory = await inventoryOf(w.db, w.s);
  requireQualified(inventory.policies, false);
  const generation = inventory.fleets.ingress.templateGeneration;
  const replay = inventory.replay;
  requireEvidence(
    replay &&
      replay.templateId === env('RECOVERY_TEMPLATE_ID') &&
      Number.isSafeInteger(replay.version) &&
      replay.version > 0 &&
      Number.isSafeInteger(generation) &&
      generation > 0 &&
      replay.generation === generation,
    'RECOVERY_CONFIGURATION',
  );
  const policy = await required<HostPolicy>(
    w.db,
    deployment(w.s.id, 'HOST_POLICY#wal-replay'),
    'RUNTIME_NOT_APPROVED',
  );
  return { inventory, generation, replay, policy };
}

function approvedRuntime(
  w: Run,
  { inventory, policy, replay }: Awaited<ReturnType<typeof replayRegistration>>,
  s: Pick<Source, 'az' | 'keyArn' | 'binaryDigest'>,
  a: RecoveryApproval,
  now: number,
) {
  const p = policy.value;
  requireEvidence(
    p.role === 'wal-replay' &&
      p.template?.id === replay.templateId &&
      p.template.version === replay.version &&
      p.template.capacity?.volumeKeyArn === s.keyArn &&
      !p.template.capacity.wal &&
      p.amiId &&
      p.account === w.s.account &&
      p.deploymentId === w.s.id &&
      p.region === w.s.region &&
      p.availabilityZones?.includes(s.az) &&
      p.walKeyArn === s.keyArn &&
      p.journal &&
      p.runtimeProof &&
      p.runtimeProof.binarySha256 === s.binaryDigest &&
      p.runtimeProof.expiresAt > now + 60 &&
      inventory.policies.some((q) => q.role === 'ebs-ingress') &&
      isDeepStrictEqual(
        p,
        inventory.policies.find((q) => q.role === 'wal-replay'),
      ) &&
      (!a.routes.includes('main') || p.runtimeProof.verified.includes('first-insert')),
    'RUNTIME_NOT_APPROVED',
  );
  return { ami: p.amiId, expiresAt: p.runtimeProof.expiresAt, capacity: p.template.capacity };
}

async function replayRoutes(w: Run, a: RecoveryApproval, now: number) {
  const [routes, release] = await Promise.all([
    required<Routes>(w.db, routeKey(w.s.id), 'REPLAY_REVOKED'),
    releaseRecord(w.s, w.db, a.authorizationRevision),
  ]);
  requireEvidence(
    release.value.candidate.sha256 === a.authorizationDigest &&
      Number.isSafeInteger(release.value.approvalExpiresAt) &&
      release.value.approvalExpiresAt > now + 60 &&
      routes.value.phase === 'OPEN' &&
      routes.value.routeGeneration === a.routeGeneration &&
      Array.isArray(routes.value.allowed) &&
      Array.isArray(release.value.eligible) &&
      a.routes.every((r) => routes.value.allowed.includes(r) && release.value.eligible.includes(r)),
    'REPLAY_REVOKED',
  );
  return { routes, release };
}

export async function preflightRegistration(w: Run, s: Source, a: RecoveryApproval, now: number) {
  requireEvidence(!a.preserveOnly, 'PRESERVATION_ONLY');
  const registration = await replayRegistration(w);
  const { generation, replay } = registration;
  // A locked source can outlive its original ceiling. Reject a known
  // oversize copy before claiming the source, then recheck EC2 under lease.
  if (s.sourceSize !== undefined) {
    const { buffer } = registration.inventory;
    requireEvidence(
      buffer.durability === 'ebs' &&
        buffer.maxWalGiB === Number(env('MAX_WAL_GIB')) &&
        Number.isSafeInteger(s.sourceSize) &&
        s.sourceSize > 0 &&
        s.sourceSize <= buffer.maxWalGiB,
      'WAL_CAP',
    );
  }
  // A parked row can predate the stored digest. Resolve the exact approved
  // release before taking its WAL lease, and reject conflicting recorded facts.
  const keyArn = env('WAL_KEY_ARN');
  requireEvidence(
    s.revision === a.revision &&
      (s.releaseDigest === undefined || s.releaseDigest === a.manifestDigest) &&
      (s.keyArn === undefined || s.keyArn === keyArn),
    'RUNTIME_NOT_APPROVED',
  );
  const { original } = await writerArtifacts(w, s, a, now);
  const binaryDigest = original.collector.binarySha256;
  const { ami, capacity } = approvedRuntime(
    w,
    registration,
    { az: s.az, keyArn, binaryDigest },
    a,
    now,
  );
  await replayRoutes(w, a, now);
  return {
    ami,
    capacity,
    generation,
    templateId: replay.templateId,
    templateVersion: replay.version,
  };
}

export async function replayAuthority(
  w: Run,
  s: Protected,
  a: RecoveryApproval,
  now: number,
  plan?: { templateId: string; templateVersion: number; generation: number; ami: string },
) {
  requireEvidence(!a.preserveOnly, 'PRESERVATION_ONLY');
  const registration = await replayRegistration(w);
  const { inventory, generation, replay, policy } = registration;
  const runtime = approvedRuntime(w, registration, s, a, now);
  const [approved, { routes, release }, installed] = await Promise.all([
    authorization(w, now, a),
    replayRoutes(w, a, now),
    required<Installed>(w.db, deployment(w.s.id, 'INVENTORY')),
  ]);
  requireEvidence(
    isDeepStrictEqual(installed.value, inventory) &&
      (!plan ||
        (plan.templateId === replay.templateId &&
          plan.templateVersion === replay.version &&
          plan.generation === generation &&
          plan.ami === runtime.ami)),
    'RECOVERY_INVENTORY_CHANGED',
  );
  requireEvidence(
    a.startId === s.startId &&
      a.volumeId === s.volumeId &&
      a.writerFence === s.writerFence &&
      s.disposition === 'RETAINED' &&
      s.protectedBy === a.operationId &&
      a.revision === s.revision &&
      a.manifestDigest === s.releaseDigest &&
      (!s.readerDigest || s.readerDigest === a.readerDigest),
    'REPLAY_REVOKED',
  );
  return {
    guards: [
      check(approved, now + 60),
      check(policy),
      check(routes),
      // Release registration is put-if-absent. Unstamped releases have an
      // existence check here. ROUTES is the mutable, versioned revocation gate.
      check(release),
      check(installed),
    ],
    expiresAt: Math.min(
      w.deadline,
      a.expiresAt,
      release.value.approvalExpiresAt,
      runtime.expiresAt,
      s.lockExpiresAt,
    ),
    ami: runtime.ami,
    capacity: runtime.capacity,
    generation,
    templateId: replay.templateId,
    templateVersion: replay.version,
  };
}

function objects(w: Run) {
  return s3Objects(env('ARTIFACT_BUCKET'), new S3Client(config(w.s)), w.s.account);
}
async function manifest(w: Run, revision: string, digest: string, now: number) {
  const row = await releaseFor(w.s, w.db, revision);
  requireEvidence(row.candidate.sha256 === digest, 'MANIFEST_DRIFT');
  const manifest = await loadWalRelease(
    row,
    { deploymentId: w.s.id, mode: 'ebs', now: now * 1000 },
    objects(w),
  ).catch((error: unknown) => {
    if (error instanceof WalReleaseMismatch) throw new Blocked('RUNTIME_NOT_APPROVED');
    throw error;
  });
  requireEvidence(
    manifest.offlineReader &&
      'extension' in manifest.storage &&
      manifest.storage.extension === 'file_storage/wal' &&
      isDeepStrictEqual(row.destinations, manifest.destinations) &&
      isDeepStrictEqual(row.credentialRefs, manifest.credentialRefs) &&
      isDeepStrictEqual(row.credentialVersions, manifest.credentialVersions),
    'BINDING_CHANGED',
  );
  return { value: manifest, row };
}

// Initial preflight and every resumed observation must authenticate the same
// writer. A linked handoff does not reacquire the original claim.
async function writerArtifacts(w: Run, s: Source, a: RecoveryApproval, now: number) {
  const [{ value: original, row }, { value: permit }] = await Promise.all([
    manifest(w, s.revision, a.manifestDigest, now),
    required<StartPermit>(w.db, startKey(w.s.id, s.owner, s.startId), 'RUNTIME_NOT_APPROVED'),
  ]);
  const reader = original.offlineReader;
  requireEvidence(reader && reader.sha256 === a.readerDigest, 'UNQUALIFIED_READER');
  const identity = {
    releaseDigest: a.manifestDigest,
    binaryDigest: original.collector.binarySha256,
    readerDigest: reader.sha256,
  };
  requireEvidence(
    a.startId === s.startId &&
      permit.state === 'STOPPED' &&
      permit.graphDigest === original.templates.ingress.sha256 &&
      matchesOriginalWriter(s, permit, row.walRuntime !== undefined, identity),
    'RUNTIME_NOT_APPROVED',
  );
  return { original, reader, permit, writerDigest: writerBindingDigest(row, permit.graphDigest) };
}

export async function historicalBaseline(w: Run, s: Protected, a: RecoveryApproval) {
  const context = await w.read('verify-historical-reader', async (now) => {
    await replayAuthority(w, s, a, now);
    const { original, reader, permit, writerDigest } = await writerArtifacts(w, s, a, now);
    requireEvidence(original.collector.binarySha256 === s.binaryDigest, 'UNQUALIFIED_READER');
    const ref = { key: reader.objectKey, versionId: reader.versionId, sha256: reader.sha256 };
    const pin = historicalPin(original.collector, reader.goVersion, original.storage.layout);
    verifyReaderLock(
      reader,
      s.revision,
      original.storage.layout,
      await objects(w).get(ref),
      pin.goVersion,
    );
    const roles = original.routes.map((r) => r.role);
    requireEvidence(
      isDeepStrictEqual([...permit.routes].sort(), [...roles].sort()) &&
        a.routes.every((r) => roles.includes(r)),
      'WRITER_MISMATCH',
    );
    const drained = await drainedEvidence(w.db, w.s.id, s, roles);
    return { permit, writerDigest, roles, drained, reader: ref, graph: original.templates.ingress };
  });
  const baseline = await finalJournal(w, context.permit, s.volumeId);
  const proof = deliveryProof(baseline.queues);
  requireEvidence(
    baseline.digest === a.evidenceDigest &&
      proof.deliveryProofDigest === a.deliveryProofDigest &&
      (!s.journalDigest || s.journalDigest === baseline.digest),
    'BASELINE_CHANGED',
  );
  const receipt = {
    baseline,
    writerDigest: context.writerDigest,
    ...(context.drained.length ? { drained: context.drained } : {}),
    snapshotId: s.snapshotId,
    sourceVolumeId: s.volumeId,
    uuid: s.uuid,
    releaseDigest: s.releaseDigest,
    binaryDigest: s.binaryDigest,
    revision: s.revision,
    reader: context.reader,
    storageDirectory: '/var/lib/otelcol/wal',
    extension: 'file_storage/wal',
    queueGeneration: s.queueGeneration,
  };
  await w.change('register-baseline', async (now) => {
    const audit = await w.db.get(operation(w.ref, 'BASELINE'));
    if (audit.value) {
      requireEvidence(isDeepStrictEqual(audit.value, receipt), 'BASELINE_CHANGED');
      return [];
    }
    return [
      ...(await protection(w, s, now)),
      ...(await replayAuthority(w, s, a, now)).guards,
      put(audit, receipt),
    ];
  });
  return {
    roles: context.roles,
    graph: context.graph,
    drained: context.drained,
    baseline,
    proof: { ...proof, evidenceBinding: recoveryEvidenceDigest(a, receipt) },
  };
}

async function render(w: Run, original: ObjectRef, queues: string[]) {
  const bytes = await objects(w).get(original);
  verifyObject(original, bytes);
  const body = Buffer.from(
    replayGraph(new TextDecoder('utf8', { fatal: true }).decode(bytes), queues),
  );
  const sha256 = hash(body);
  checkTemplate({ bytes: body, sha256 });
  return { body, sha256 };
}

export async function publishReplayGraph(
  w: Run,
  s: Protected,
  a: RecoveryApproval,
  copyId: string,
  selection: Selection,
  original: ObjectRef,
  guard: Guard,
) {
  const configKey =
    'recovery/' + w.s.id + '/' + w.ref.operationId + '/' + copyId + '/collector.yaml';
  const details = await w.read('bind-replay-graph', async (now) => {
    await replayAuthority(w, s, a, now);
    const [{ value: prior }, { value: current }] = await Promise.all([
      manifest(w, s.revision, a.manifestDigest, now),
      manifest(w, a.authorizationRevision, a.authorizationDigest, now),
    ]);
    const binding = bindDestinations(
      resolveBindings(prior),
      resolveBindings(current),
      selection.roles,
    );
    requireEvidence(
      selection.roles.every((r) => a.routes.includes(r)) &&
        isDeepStrictEqual(prior.templates.ingress, original),
      'UNAUTHORIZED_SELECTION',
    );
    const { sha256 } = await render(w, original, selection.queues);
    return { sha256, binding };
  });
  const { sha256, binding } = details;
  const replayConfig = await w.effect<ObjectRef>({
    id: 'publish-' + copyId,
    verb: 'publish-graph',
    interval: 5,
    seconds: 90,
    parameters: {
      key: configKey,
      sha256,
      inspectionDigest: selection.inspectionDigest,
      credentialDigest: binding.credentialDigest,
      authorizationDigest: a.authorizationDigest,
    },
    guard,
    issue: async () => {
      // Regenerate inside the issuing step. Neither YAML nor secret values enter history.
      const result = await render(w, original, selection.queues);
      requireEvidence(result.sha256 === sha256, 'GRAPH_CHANGED');
      const put = await new S3Client(config(w.s)).send(
        new PutObjectCommand({
          Bucket: env('ARTIFACT_BUCKET'),
          ExpectedBucketOwner: w.s.account,
          Key: configKey,
          Body: result.body,
          ChecksumAlgorithm: 'SHA256',
          IfNoneMatch: '*',
          ServerSideEncryption: 'aws:kms',
          SSEKMSKeyId: env('ARTIFACT_KEY_ARN'),
        }),
        bounded(),
      );
      return put.VersionId;
    },
    observe: async (version) => {
      const listed = await new S3Client(config(w.s)).send(
        new ListObjectVersionsCommand({
          Bucket: env('ARTIFACT_BUCKET'),
          ExpectedBucketOwner: w.s.account,
          Prefix: configKey,
          MaxKeys: 2,
        }),
        bounded(),
      );
      const versions = listed.Versions ?? [];
      requireEvidence(
        !listed.IsTruncated && !listed.DeleteMarkers?.length && versions.length <= 1,
        'AMBIGUOUS_GRAPH',
      );
      const item = versions[0];
      if (!item) return { state: 'waiting' };
      const parsed = objectRefSchema.safeParse({
        key: item.Key,
        versionId: item.VersionId,
        sha256,
      });
      requireEvidence(
        parsed.success &&
          parsed.data.key === configKey &&
          item.IsLatest &&
          (!version || version === item.VersionId),
        'GRAPH_VERSION',
      );
      verifyObject(parsed.data, await objects(w).get(parsed.data));
      return { state: 'verified', result: parsed.data };
    },
  });
  return {
    ...binding,
    replayConfig,
    queues: selection.queues,
    authorizationRevision: a.authorizationRevision,
    authorizationDigest: a.authorizationDigest,
  };
}
