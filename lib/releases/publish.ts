import { routeProjection } from './eligibility.js';
import { parseDocument } from 'yaml';
import { z } from 'zod';
import { validateSettings } from '../configuration/resolve.js';
import { requireQueueLimit } from '../configuration/wal-queues.js';
import { digest, identifier, validate, type Settings } from '../configuration/schema.js';
import { COLLECTOR_LOCK, verifyReaderLock, type CollectorLock } from './collector-lock.js';
import {
  bindingsFor,
  manifestRefSchema,
  objectRefSchema,
  parseManifest,
  requiredVariants,
  revisionSchema,
  sha256,
  verifyObject,
  type ManifestRef,
  type ObjectRef,
  type ReleaseManifest,
  type Variant,
} from './manifest.js';

export interface ObjectStore {
  put(key: string, bytes: Uint8Array): Promise<string>;
  get(ref: ObjectRef): Promise<Uint8Array>;
}

export type Artifact = { bytes: Uint8Array; sha256: string };
export type ReleaseFiles = {
  settings: Settings;
  revision: string;
  predecessor: string | null;
  artifacts: Record<keyof ReleaseManifest['artifacts'], Artifact>;
  templates: { ingress: Artifact; egress?: Partial<Record<Variant, Artifact>> };
  trustBundles: Record<string, Artifact>;
  offlineReader?: Artifact & {
    version: string;
    goVersion: string;
    architecture: 'amd64';
    sourceRevision: string;
    layout: number;
  };
};

function check(file: Artifact) {
  if (
    !file ||
    !file.bytes.length ||
    !digest.safeParse(file.sha256).success ||
    sha256(file.bytes) !== file.sha256
  ) {
    throw new Error('Invalid artifact digest');
  }
}

function checkDependencies(lock: Artifact) {
  try {
    const value: unknown = JSON.parse(new TextDecoder('utf8', { fatal: true }).decode(lock.bytes));
    const schema = z.object({
      lockfileVersion: z.literal(3),
      packages: z.record(
        z.string(),
        z.object({
          resolved: z.string().optional(),
          inBundle: z.boolean().optional(),
          bundleDependencies: z.array(z.string()).optional(),
          integrity: z.string().optional(),
        }),
      ),
    });
    const { packages } = schema.parse(value);
    if (!packages['']) throw new Error();
    for (const [path, entry] of Object.entries(packages)) {
      if (!path) continue;
      if (
        !/^node_modules\/(?:@[a-z0-9_.-]+\/)?[a-z0-9_.-]+(?:\/node_modules\/(?:@[a-z0-9_.-]+\/)?[a-z0-9_.-]+)*$/i.test(
          path,
        ) ||
        path.split('/').some((piece) => piece === '.' || piece === '..')
      )
        throw new Error();
      if (entry.inBundle && !entry.resolved && !entry.integrity) {
        // npm omits individual integrity for transitive packages inside an already-pinned tarball.
        let parent = path;
        for (;;) {
          const split = parent.lastIndexOf('/node_modules/');
          if (split < 0) throw new Error();
          parent = parent.slice(0, split);
          const ancestor = packages[parent];
          if (!ancestor) throw new Error();
          if (ancestor.integrity && ancestor.bundleDependencies?.length) break;
          if (!ancestor.inBundle) throw new Error();
        }
        continue;
      }
      if (
        !entry.resolved ||
        !entry.integrity ||
        !/^sha(256|384|512)-[A-Za-z0-9+/=]+$/.test(entry.integrity)
      )
        throw new Error();
      const url = new URL(entry.resolved);
      if (url.protocol !== 'https:' || url.username || url.password || url.search || url.hash)
        throw new Error();
    }
  } catch {
    throw new Error('Missing or mutable dependency in package lock');
  }
}

export function checkTemplate(file: Artifact) {
  check(file);
  try {
    const text = new TextDecoder('utf8', { fatal: true }).decode(file.bytes);
    const doc = parseDocument(text, { uniqueKeys: true, prettyErrors: false });
    if (doc.errors.length || doc.warnings.length || file.bytes.length > 1024 * 1024)
      throw new Error();
    const template: unknown = doc.toJS({ maxAliasCount: 0 });
    z.object({ service: z.object({ pipelines: z.record(z.string(), z.unknown()) }) }).parse(
      template,
    );
    const visit = (v: unknown): void => {
      if (typeof v === 'string' && /https?:\/\/[^\s]*[?@#]|-----BEGIN [A-Z ]*PRIVATE KEY/.test(v))
        throw new Error();
      if (!v || typeof v !== 'object') return;
      for (const [key, value] of Object.entries(v)) {
        if (
          /^(authorization|headers|token|secret|api_key)$/i.test(key) ||
          (key === 'password' && value !== '${env:CLICKHOUSE_PASSWORD}') ||
          (key === 'username' && value !== '${env:CLICKHOUSE_USERNAME}')
        )
          throw new Error();
        visit(value);
      }
    };
    visit(template);
    return template;
  } catch {
    throw new Error('Unsafe or invalid Collector template');
  }
}

// Derive the effective cap from the immutable graph, including every enabled
// destination. A manifest field alone cannot establish what was rendered.
export function walQueueLimit(template: unknown) {
  const queue = z.object({
    sending_queue: z.object({
      enabled: z.literal(true),
      storage: z.literal('file_storage/wal'),
      sizer: z.literal('bytes'),
      queue_size: z.int().min(4194304),
    }),
  });
  const parsed = z.object({ exporters: z.record(z.string(), queue) }).safeParse(template);
  const exporters = parsed.success && parsed.data.exporters;
  const bytes = exporters && exporters['clickhouse/main']?.sending_queue.queue_size;
  if (!bytes || !Object.values(exporters).every((e) => e.sending_queue.queue_size === bytes))
    throw new Error('Invalid WAL template queue cap');
  return bytes;
}

export async function putVerified(
  store: ObjectStore,
  key: string,
  file: Artifact,
): Promise<ObjectRef> {
  check(file);
  const ref = validate(
    objectRefSchema,
    { key, versionId: await store.put(key, file.bytes), sha256: file.sha256 },
    'artifact',
  );
  verifyObject(ref, await store.get(ref));
  return ref;
}

export function compatibilityFor(
  s: Settings,
  lock: CollectorLock,
  storage: ReleaseManifest['storage'],
): string {
  // Independent of switches, strategy and credential versions. Platform, storage and grants stay bound.
  const { listener, exporters, deployment, ...base } = s;
  const { clickhouse, otlpUrl, otlpHeaders } = exporters;
  return sha256(
    Buffer.from(
      JSON.stringify({
        ...base,
        ...('extension' in storage && { queueBytesPerSignal: storage.queueBytesPerSignal }),
        lock,
        listener: { ...listener, tlsSecretVersionId: undefined },
        deployment: { ...deployment, strategy: undefined },
        clickhouse: { ...clickhouse, secretVersionId: undefined },
        otlpUrl: otlpUrl && { ...otlpUrl, enabled: undefined, parameterVersion: undefined },
        otlpHeaders: otlpHeaders && {
          ...otlpHeaders,
          enabled: undefined,
          headersSecretVersionId: undefined,
        },
      }),
    ),
  );
}

/** Stage only. No table, parameter, promotion or registration authority is needed here. */
export async function stageRelease(
  files: ReleaseFiles,
  store: ObjectStore,
  lock: CollectorLock = COLLECTOR_LOCK,
): Promise<ManifestRef> {
  const s = validateSettings(files.settings);
  const revision = validate(revisionSchema, files.revision, 'revision');
  const predecessor = validate(revisionSchema.nullable(), files.predecessor, 'predecessor');
  if (revision === predecessor) throw new Error('Invalid predecessor');
  const { artifacts, templates, offlineReader: reader, trustBundles } = files;
  const { destinations, eligible } = routeProjection(s);
  const expected = s.durability === 'msk' ? requiredVariants(destinations) : [];
  const prefix = `releases/${revision}/`;
  const names = {
    archive: lock.name,
    renderer: 'renderer.mjs',
    forwarder: 'forwarder.mjs',
    schema: 'schema.sql',
    packageLock: 'package-lock.json',
  };
  const keys = Object.keys(names) as (keyof typeof names)[];
  for (const key of keys) check(artifacts[key]);
  checkDependencies(artifacts.packageLock);
  if (artifacts.archive.sha256 !== lock.archiveSha256)
    throw new Error('Incompatible Collector digest');
  const ingressGraph = checkTemplate(templates.ingress);
  const storage: ReleaseManifest['storage'] =
    s.durability === 'ebs'
      ? {
          extension: 'file_storage/wal',
          layout: 1,
          queueBytesPerSignal: walQueueLimit(ingressGraph),
        }
      : { topicPrefix: s.deploymentId, partitions: s.msk.partitionsPerSignal, layout: 1 };
  if (s.durability === 'ebs' && 'extension' in storage)
    requireQueueLimit(s, storage.queueBytesPerSignal!);
  if (
    Object.keys(templates.egress ?? {}).length !== expected.length ||
    (s.durability === 'ebs') !== !!reader
  ) {
    throw new Error('Unexpected or missing release assets');
  }
  for (const v of expected) {
    const file = templates.egress?.[v];
    if (!file) throw new Error('Missing variant');
    checkTemplate(file);
  }
  const requiredTrust = new Set([
    s.listener.trustBundleRef,
    ...s.routes.flatMap((r) => ('trustBundleRef' in r ? [r.trustBundleRef] : [])),
  ]);
  if (Object.keys(trustBundles).length !== requiredTrust.size)
    throw new Error('Unexpected certificate bundles');
  for (const id of requiredTrust) {
    const file = trustBundles[id];
    if (
      !file ||
      !identifier.safeParse(id).success ||
      id.includes('..') ||
      Buffer.from(file.bytes).includes('PRIVATE KEY')
    )
      throw new Error('Invalid certificate bundle');
    check(file);
  }
  const readerKey = prefix + 'wal-reader-linux-amd64';
  if (reader) {
    check(reader);
    verifyReaderLock(
      { ...reader, objectKey: readerKey, versionId: 'preflight' },
      revision,
      1,
      reader.bytes,
    );
  }

  const uploaded = {} as ReleaseManifest['artifacts'];
  for (const key of keys)
    uploaded[key] = await putVerified(store, prefix + names[key], artifacts[key]);
  const trust: Record<string, ObjectRef> = {};
  for (const id of requiredTrust)
    trust[id] = await putVerified(store, prefix + 'trust/' + id + '.pem', trustBundles[id]!);
  const ingress = await putVerified(store, prefix + 'ingress.yaml', templates.ingress);
  const egress: Partial<Record<Variant, ObjectRef>> = {};
  const variantBindings: NonNullable<ReleaseManifest['variantBindings']> = {};
  for (const v of expected) {
    egress[v] = await putVerified(store, prefix + 'egress-' + v + '.yaml', templates.egress![v]!);
    variantBindings[v] = bindingsFor(s, v[0] === '1', v[1] === '1');
  }
  const offlineReader = reader && {
    version: reader.version,
    goVersion: reader.goVersion,
    sourceRevision: reader.sourceRevision,
    architecture: reader.architecture,
    layout: 1 as const,
    objectKey: readerKey,
    sha256: reader.sha256,
    versionId: (await putVerified(store, readerKey, reader)).versionId,
  };
  const manifest: ReleaseManifest = {
    schemaVersion: 1,
    deploymentId: s.deploymentId,
    revision,
    predecessor,
    durability: s.durability,
    eligible,
    destinations,
    ...bindingsFor(s, eligible.a, eligible.b),
    collector: {
      name: lock.name,
      binarySha256: lock.binarySha256,
      archiveSha256: lock.archiveSha256,
    },
    templates: { ingress, ...(expected.length > 0 && { egress }) },
    ...(expected.length > 0 && { variantBindings }),
    artifacts: uploaded,
    trustBundles: trust,
    listenerTrustBundleRef: s.listener.trustBundleRef,
    compatibility: compatibilityFor(s, lock, storage),
    storage,
    ...(offlineReader && { offlineReader }),
  };
  const bytes = Buffer.from(JSON.stringify(manifest));
  parseManifest(bytes);
  const ref = await putVerified(store, prefix + 'manifest.json', { bytes, sha256: sha256(bytes) });
  return validate(
    manifestRefSchema,
    { revision, manifestKey: ref.key, versionId: ref.versionId, sha256: ref.sha256 },
    'candidate',
  );
}
