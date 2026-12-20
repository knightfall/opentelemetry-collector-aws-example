import { randomUUID } from 'node:crypto';
import {
  closeSync,
  constants,
  existsSync,
  fsyncSync,
  openSync,
  renameSync,
  unlinkSync,
} from 'node:fs';
import { parse } from 'yaml';
import {
  COLLECTOR_LOCK,
  verifyComponents,
  verifyReaderLock,
} from '../../lib/releases/collector-lock.js';
import {
  artifactRefs,
  parseManifest,
  verifyObject,
  type ReleaseManifest,
} from '../../lib/releases/manifest.js';
import { checkTemplate } from '../../lib/releases/publish.js';
import { loadRelease } from '../../lib/releases/register.js';
import { extractCollector, fileDigest } from './archive.js';
import { requireProof } from './authority.js';
import type { HostCloud } from './cloud.js';
import type { Recovery } from './contract.js';
import { atomic, checkedDirectory, hash, now, run, trustedFile } from './system.js';

const root = '/opt/otel/releases/';
export function releaseDirectory(revision: string) {
  requireProof(/^r[0-9]{4,32}$/.test(revision), 'REVISION');
  return root + revision;
}
export type VerifiedRelease = {
  manifest: ReleaseManifest;
  manifestDigest: string;
  inputs: Map<string, Uint8Array>;
};
export function installedManifest(revision: string, digest: string) {
  const bytes = trustedFile(releaseDirectory(revision) + '/manifest.json');
  requireProof(hash(bytes) === digest, 'MANIFEST_CHANGED');
  const value = parseManifest(bytes);
  requireProof(
    value.revision === revision &&
      value.collector.binarySha256 === COLLECTOR_LOCK.binarySha256 &&
      value.collector.archiveSha256 === COLLECTOR_LOCK.archiveSha256,
    'BINARY_LOCK',
  );
  return value;
}

export function safeCollector(binary: string, args: string[], env: Record<string, string> = {}) {
  return run(
    '/usr/bin/setpriv',
    [
      '--reuid=981',
      '--regid=981',
      '--clear-groups',
      '--no-new-privs',
      '--bounding-set=-all',
      '--',
      binary,
      ...args,
    ],
    {
      timeout: 30000,
      env: { AWS_EC2_METADATA_DISABLED: 'true', ...env },
    },
  );
}

function verifyBinary(path: string, manifest: ReleaseManifest) {
  const binary = path + '/otelcol-contrib';
  requireProof(
    fileDigest(binary, true) === manifest.collector.binarySha256 &&
      safeCollector(binary, ['--version']) === 'otelcol-contrib version ' + COLLECTOR_LOCK.version,
    'UNEXPECTED_COLLECTOR',
  );
  verifyComponents(parse(safeCollector(binary, ['components'])));
  requireProof(
    fileDigest(path + '/forwarder.mjs') === manifest.artifacts.forwarder.sha256 &&
      fileDigest(path + '/otel-check-wal') === fileDigest('/opt/otel/host/otel-check-wal'),
    'HELPER_DIGEST',
  );
  if (manifest.offlineReader)
    requireProof(
      fileDigest(path + '/wal-reader-linux-amd64', true) === manifest.offlineReader.sha256,
      'READER_DIGEST',
    );
}

export async function fetchRelease(
  cloud: HostCloud,
  revision: string,
  recovery?: Recovery,
): Promise<VerifiedRelease> {
  const row = await cloud.release(revision);
  const { candidate, expectedRevision, deploymentId } = row;
  let raw: Uint8Array | undefined;
  const manifest = await loadRelease(
    { schemaVersion: 1, deploymentId, candidate, expectedRevision },
    { deploymentId, mode: row.durability, now: now() },
    {
      async get(ref) {
        raw = await cloud.object(ref, 1 << 20);
        return raw;
      },
    },
  );
  requireProof(
    raw &&
      row.compatibility === manifest.compatibility &&
      manifest.collector.name === COLLECTOR_LOCK.name,
    'REGISTRY_CONFLICT',
  );
  if (cloud.cfg.role === 'wal-replay') {
    requireProof(
      recovery &&
        recovery.authorized &&
        recovery.expiresAt > now() &&
        recovery.revision === revision &&
        candidate.sha256 === recovery.manifestDigest &&
        manifest.offlineReader?.sha256 === recovery.readerDigest,
      'HISTORICAL_RELEASE',
    );
  } else requireProof(!recovery, 'UNEXPECTED_RECOVERY');

  const final = releaseDirectory(revision);
  const fresh = !existsSync(final);
  const path = fresh ? root + '.' + randomUUID() : final;
  checkedDirectory(path, 0o755);
  const inputs = new Map<string, Uint8Array>();
  const templates = [manifest.templates.ingress, ...Object.values(manifest.templates.egress ?? {})];
  const reader = manifest.offlineReader;
  for (const ref of artifactRefs(manifest)) {
    const archive = ref.key === manifest.artifacts.archive.key;
    const readerObject = ref.key === reader?.objectKey;
    const bytes = await cloud.object(ref, archive ? 256 << 20 : 32 << 20);
    verifyObject(ref, bytes);
    if (archive) {
      requireProof(ref.sha256 === COLLECTOR_LOCK.archiveSha256, 'ARCHIVE_LOCK');
      if (fresh) atomic(path + '/archive.tar.gz', bytes);
    } else if (readerObject && reader) {
      verifyReaderLock(reader, revision, manifest.storage.layout, bytes);
      if (fresh) atomic(path + '/wal-reader-linux-amd64', bytes, 0o755);
    } else {
      if (templates.some((t) => t.key === ref.key)) checkTemplate({ bytes, sha256: ref.sha256 });
      if (ref.key === manifest.artifacts.forwarder.key && fresh)
        atomic(path + '/forwarder.mjs', bytes, 0o644);
      inputs.set(ref.key, bytes);
    }
  }
  if (fresh) {
    atomic(path + '/manifest.json', raw, 0o644);
    atomic(path + '/otel-check-wal', trustedFile('/opt/otel/host/otel-check-wal'), 0o755);
    extractCollector(path + '/archive.tar.gz', path + '/otelcol-contrib', 0o755);
    unlinkSync(path + '/archive.tar.gz');
  }
  // Every listed object is verified before executing the release as the service user.
  verifyBinary(path, manifest);
  if (fresh) {
    renameSync(path, final);
    const parent = openSync(
      root,
      constants.O_DIRECTORY | constants.O_RDONLY | constants.O_NOFOLLOW,
    );
    try {
      fsyncSync(parent);
    } finally {
      closeSync(parent);
    }
  }
  installedManifest(revision, candidate.sha256);
  return { manifest, manifestDigest: candidate.sha256, inputs };
}
