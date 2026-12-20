import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { parseDocument } from 'yaml';
import { z } from 'zod';
import { MAX_MSK_PARTITIONS } from '../msk-groups.js';
import {
  deploymentId,
  digest,
  hostname,
  identifier,
  parameterName,
  secretArn,
  secretVersion,
  validate,
  type Role,
  type Settings,
} from '../configuration/schema.js';
import { READER_TOOLCHAIN, verifyReaderLock } from './collector-lock.js';
import { historicalPin } from './wal-lock.js';

export function sha256(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

export const revisionSchema = z.string().regex(/^r[0-9]{4,32}$/);
const versionId = z
  .string()
  .regex(/^[A-Za-z0-9._=+/-]{1,1024}$/)
  .refine((s) => !/^(null|latest)$/i.test(s));
export const objectRefSchema = z.strictObject({
  key: z
    .string()
    .regex(/^[A-Za-z0-9][A-Za-z0-9._/-]{1,1023}$/)
    .refine((s) => !s.includes('..') && !s.includes('//')),
  versionId,
  sha256: digest,
});
export type ObjectRef = z.infer<typeof objectRefSchema>;
export const manifestRefSchema = z
  .strictObject({
    revision: revisionSchema,
    manifestKey: objectRefSchema.shape.key,
    versionId,
    sha256: digest,
  })
  .refine((r) => r.manifestKey === `releases/${r.revision}/manifest.json`);
export type ManifestRef = z.infer<typeof manifestRefSchema>;
export const registrationSchema = z.strictObject({
  schemaVersion: z.literal(1),
  deploymentId,
  expectedRevision: revisionSchema.nullable(),
  candidate: manifestRefSchema,
});
export type RegistrationRequest = z.infer<typeof registrationSchema>;
export const variants = ['00', '01', '10', '11'] as const;
export type Variant = (typeof variants)[number];

const credentials = {
  credentialVersions: z.strictObject({
    listener: secretVersion,
    main: secretVersion,
    a: z.int().positive().optional(),
    b: secretVersion.optional(),
  }),
  credentialRefs: z.strictObject({
    listener: secretArn,
    main: secretArn,
    a: parameterName.optional(),
    b: secretArn.optional(),
  }),
  routes: z
    .array(
      z.strictObject({
        role: z.enum(['main', 'a', 'b']),
        destinationId: identifier,
        allowedHost: hostname,
        port: z.int().positive().max(65535),
        trustBundleRef: identifier.optional(),
        endpoint: z
          .string()
          .regex(/^https:\/\/[a-z0-9.-]+(?::[1-9][0-9]{0,4})?(?:\/[a-zA-Z0-9._~-]*)*$/)
          .optional(),
      }),
    )
    .min(1)
    .max(3),
};
const bindings = z.strictObject(credentials);
export type ReleaseBindings = z.infer<typeof bindings>;
export const destinationsSchema = z.strictObject({
  main: identifier,
  a: identifier.optional(),
  b: identifier.optional(),
});
export const manifestSchema = z.strictObject({
  schemaVersion: z.literal(1),
  deploymentId,
  revision: revisionSchema,
  predecessor: revisionSchema.nullable(),
  durability: z.enum(['ebs', 'msk']),
  eligible: z.strictObject({ main: z.literal(true), a: z.boolean(), b: z.boolean() }),
  destinations: destinationsSchema,
  ...credentials,
  collector: z.strictObject({
    name: z.string().regex(/^otelcol-contrib_[0-9]+\.[0-9]+\.[0-9]+_linux_amd64\.tar\.gz$/),
    binarySha256: digest,
    archiveSha256: digest,
  }),
  templates: z.strictObject({
    ingress: objectRefSchema,
    egress: z.partialRecord(z.enum(variants), objectRefSchema).optional(),
  }),
  variantBindings: z.partialRecord(z.enum(variants), bindings).optional(),
  artifacts: z.strictObject({
    archive: objectRefSchema,
    renderer: objectRefSchema,
    forwarder: objectRefSchema,
    schema: objectRefSchema,
    packageLock: objectRefSchema,
  }),
  trustBundles: z.record(identifier, objectRefSchema),
  listenerTrustBundleRef: identifier,
  compatibility: digest,
  storage: z.union([
    z.strictObject({
      extension: z.literal('file_storage/wal'),
      layout: z.literal(1),
      // Older immutable manifests are still required for historical replay.
      queueBytesPerSignal: z.int().positive().optional(),
    }),
    z.strictObject({
      topicPrefix: deploymentId,
      partitions: z.int().positive().max(MAX_MSK_PARTITIONS),
      layout: z.literal(1),
    }),
  ]),
  offlineReader: z
    .strictObject({
      version: identifier,
      goVersion: identifier,
      architecture: z.literal('amd64'),
      sourceRevision: z.string().regex(/^[0-9a-f]{40}$/),
      objectKey: objectRefSchema.shape.key,
      versionId,
      sha256: digest,
      layout: z.literal(1),
    })
    .optional(),
});
export type ReleaseManifest = z.infer<typeof manifestSchema>;

export function verifyObject(ref: ObjectRef, bytes: Uint8Array): void {
  validate(objectRefSchema, ref, 'object');
  if (bytes.byteLength === 0 || sha256(bytes) !== ref.sha256)
    throw new Error('Invalid artifact digest');
}

// JSON.parse alone silently accepts duplicate keys. Reject them before using parsed data for authority.
export function strictJson(bytes: Uint8Array, max = 1024 * 1024): unknown {
  try {
    if (bytes.byteLength > max) throw new Error();
    const text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
    const value: unknown = JSON.parse(text);
    const doc = parseDocument(text, { uniqueKeys: true, prettyErrors: false, schema: 'json' });
    if (doc.errors.length || doc.warnings.length) throw new Error();
    return value;
  } catch {
    throw new Error('Invalid JSON or duplicate field');
  }
}

export function bindingsFor(settings: Settings, a: boolean, b: boolean): ReleaseBindings {
  const { clickhouse: main, otlpUrl, otlpHeaders } = settings.exporters;
  const { listener } = settings;
  if ((a && !otlpUrl) || (b && !otlpHeaders)) throw new Error('GRANT_REQUIRED variant');
  return {
    credentialVersions: {
      listener: listener.tlsSecretVersionId,
      main: main.secretVersionId,
      ...(a && otlpUrl && { a: otlpUrl.parameterVersion }),
      ...(b && otlpHeaders && { b: otlpHeaders.headersSecretVersionId }),
    },
    credentialRefs: {
      listener: listener.tlsSecretArn,
      main: main.secretArn,
      ...(a && otlpUrl && { a: otlpUrl.endpointParameter }),
      ...(b && otlpHeaders && { b: otlpHeaders.headersSecretArn }),
    },
    routes: settings.routes
      .filter((r) => r.role === 'main' || (r.role === 'a' ? a : b))
      .map((r) => ({
        role: r.role,
        destinationId: r.destinationId,
        allowedHost: r.allowedHost,
        port: r.port,
        ...('trustBundleRef' in r && { trustBundleRef: r.trustBundleRef }),
        ...(r.role === 'b' && otlpHeaders && { endpoint: otlpHeaders.endpoint }),
      })),
  };
}

export function resolveBindings(manifest: ReleaseManifest, variant?: Variant): ReleaseBindings {
  if (variant === undefined) {
    const { credentialRefs, credentialVersions, routes } = manifest;
    return { credentialRefs, credentialVersions, routes };
  }
  const selected = manifest.variantBindings?.[variant];
  if (!selected || !manifest.templates.egress?.[variant])
    throw new Error('Unauthorized egress variant');
  return selected;
}

export function requiredVariants(destinations: ReleaseManifest['destinations']): Variant[] {
  return variants.filter(
    (v) => (v[0] === '0' || destinations.a) && (v[1] === '0' || destinations.b),
  );
}

export function artifactRefs(m: ReleaseManifest): ObjectRef[] {
  const reader = m.offlineReader;
  return [
    m.templates.ingress,
    ...Object.values(m.templates.egress ?? {}),
    ...Object.values(m.artifacts),
    ...Object.values(m.trustBundles),
    ...(reader
      ? [{ key: reader.objectKey, versionId: reader.versionId, sha256: reader.sha256 }]
      : []),
  ];
}

function checkBindings(
  m: ReleaseManifest,
  binding: ReleaseBindings,
  eligible: Record<Role, boolean>,
) {
  const { credentialRefs, credentialVersions, routes } = binding;
  if (
    credentialRefs.listener !== m.credentialRefs.listener ||
    credentialVersions.listener !== m.credentialVersions.listener ||
    new Set(routes.map((r) => r.role)).size !== routes.length
  )
    throw new Error('Invalid release bindings');
  for (const id of ['main', 'a', 'b'] as const) {
    const route = routes.find((r) => r.role === id);
    if (
      eligible[id] !== !!credentialRefs[id] ||
      eligible[id] !== !!credentialVersions[id] ||
      eligible[id] !== !!route ||
      (route &&
        (route.destinationId !== m.destinations[id] ||
          (route.trustBundleRef && !m.trustBundles[route.trustBundleRef]) ||
          (id === 'main' && (route.trustBundleRef || route.port !== 9440)) ||
          (id === 'b') !== !!route.endpoint))
    )
      throw new Error('Invalid release bindings');
    if (route?.endpoint) {
      if (!URL.canParse(route.endpoint)) throw new Error('Invalid header endpoint');
      const u = new URL(route.endpoint);
      if (u.hostname !== route.allowedHost || Number(u.port || 443) !== route.port)
        throw new Error('Invalid header endpoint');
    }
  }
}

export function parseManifest(
  bytes: Uint8Array,
  use: 'active' | 'retained' = 'active',
): ReleaseManifest {
  const m = validate(manifestSchema, strictJson(bytes), 'manifest');
  if (
    (use === 'retained' && m.durability !== 'ebs') ||
    m.predecessor === m.revision ||
    !m.trustBundles[m.listenerTrustBundleRef] ||
    m.collector.archiveSha256 !== m.artifacts.archive.sha256
  )
    throw new Error('Invalid release identity');
  const refs = artifactRefs(m);
  if (
    new Set(refs.map((r) => r.key)).size !== refs.length ||
    refs.some(
      (r) => !r.key.startsWith(`releases/${m.revision}/`) || r.key.endsWith('/manifest.json'),
    )
  )
    throw new Error('Invalid release artifact scope');
  checkBindings(m, resolveBindings(m), m.eligible);
  if (m.durability === 'ebs') {
    if (!m.offlineReader || !('extension' in m.storage) || m.templates.egress || m.variantBindings)
      throw new Error('Invalid WAL release');
    const toolchain =
      use === 'retained' && m.offlineReader.goVersion !== READER_TOOLCHAIN
        ? historicalPin(m.collector, m.offlineReader.goVersion, m.storage.layout).goVersion
        : undefined;
    verifyReaderLock(m.offlineReader, m.revision, m.storage.layout, undefined, toolchain);
  } else {
    const expected = requiredVariants(m.destinations);
    if (
      m.offlineReader ||
      !('topicPrefix' in m.storage) ||
      m.storage.topicPrefix !== m.deploymentId ||
      !isDeepStrictEqual(Object.keys(m.templates.egress ?? {}).sort(), expected) ||
      !isDeepStrictEqual(Object.keys(m.variantBindings ?? {}).sort(), expected)
    )
      throw new Error('Invalid MSK release');
    const full = resolveBindings(m, expected.at(-1));
    for (const v of expected) {
      const part = resolveBindings(m, v);
      checkBindings(m, part, { main: true, a: v[0] === '1', b: v[1] === '1' });
      for (const route of part.routes) {
        if (
          !isDeepStrictEqual(
            full.routes.find((r) => r.role === route.role),
            route,
          ) ||
          full.credentialRefs[route.role] !== part.credentialRefs[route.role] ||
          full.credentialVersions[route.role] !== part.credentialVersions[route.role]
        )
          throw new Error('Conflicting variant bindings');
      }
    }
    const selected: Variant = m.eligible.a
      ? m.eligible.b
        ? '11'
        : '10'
      : m.eligible.b
        ? '01'
        : '00';
    if (!isDeepStrictEqual(resolveBindings(m, selected), resolveBindings(m)))
      throw new Error('Invalid variant selection');
  }
  return m;
}
