import { X509Certificate } from 'node:crypto';
import {
  closeSync,
  constants,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  realpathSync,
  writeFileSync,
} from 'node:fs';
import { isBuiltin } from 'node:module';
import { join, resolve } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { build } from 'esbuild';
import { z } from 'zod';
import { renderCollector } from '../../collector/render/index.js';
import { schemaSql } from '../../collector/schema/ddl.js';
import {
  combineOverrides,
  releasePreview,
  type ReleaseOverrides,
} from '../configuration/context.js';
import { calculateCapacity } from '../configuration/capacity.js';
import type { BufferPlan } from '../types.js';
import { verifyBrokerSeeds } from '../configuration/project.js';
import { resolveConfig, releaseOverridesSchema } from '../configuration/resolve.js';
import { digest, identifier, validate, type Settings } from '../configuration/schema.js';
import {
  checkDigest,
  COLLECTOR_LOCK,
  verifyReaderLock,
  type CollectorLock,
} from './collector-lock.js';
import { historicalPin, matchesCollector } from './wal-lock.js';
import {
  bindingsFor,
  manifestRefSchema,
  objectRefSchema,
  parseManifest,
  registrationSchema,
  requiredVariants,
  resolveBindings,
  revisionSchema,
  sha256,
  strictJson,
  verifyObject,
  type ManifestRef,
  type Variant,
} from './manifest.js';
import {
  compatibilityFor,
  stageRelease,
  type Artifact,
  type ObjectStore,
  type ReleaseFiles,
} from './publish.js';

const planSchema = z
  .strictObject({
    schemaVersion: z.literal(1),
    revision: revisionSchema,
    expectedRevision: revisionSchema.nullable(),
    active: manifestRefSchema.optional(),
    flags: releaseOverridesSchema.optional(),
    trust: z.record(identifier, digest),
    reader: z
      .strictObject({
        version: identifier,
        goVersion: identifier,
        architecture: z.literal('amd64'),
        sourceRevision: z.string().regex(/^[0-9a-f]{40}$/),
        layout: z.literal(1),
        sha256: digest,
      })
      .optional(),
    brokerSeeds: z
      .strictObject({
        clusterArn: z.string(),
        region: z.string(),
        hosts: z.array(z.string()),
        observedAt: z.iso.datetime(),
        sha256: digest,
      })
      .optional(),
    maxSeedAgeMs: z.int().positive().optional(),
  })
  .refine(
    (p) => p.expectedRevision === (p.active?.revision ?? null) && p.expectedRevision !== p.revision,
  );
type PackagePlan = z.infer<typeof planSchema>;

function file(path: string, limit: number): Buffer {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const info = fstatSync(fd);
    if (!info.isFile() || !info.size || info.size > limit) throw new Error('Invalid release input');
    const data = readFileSync(fd);
    if (data.length !== info.size) throw new Error('Release input changed');
    return data;
  } finally {
    closeSync(fd);
  }
}
function artifact(bytes: Uint8Array): Artifact {
  return { bytes, sha256: sha256(bytes) };
}
const text = (value: string) => artifact(Buffer.from(value, 'utf8'));
const decode = (bytes: Uint8Array) => new TextDecoder('utf8', { fatal: true }).decode(bytes);

function trustFor(folder: string, settings: Settings, expected: PackagePlan['trust']) {
  const trust = join(folder, 'trust');
  if (!lstatSync(trust).isDirectory()) throw new Error('Invalid trust directory');
  const names = new Set([
    settings.listener.trustBundleRef,
    ...settings.routes.flatMap((r) => ('trustBundleRef' in r ? [r.trustBundleRef] : [])),
  ]);
  if (Object.keys(expected).length !== names.size) throw new Error('Incorrect trust inventory');
  const results: Record<string, Artifact> = {};
  for (const name of names) {
    if (!Object.hasOwn(expected, name) || name.includes('..'))
      throw new Error('Missing trust binding');
    const bytes = file(join(trust, name + '.pem'), 256 << 10);
    checkDigest(bytes, expected[name]!);
    const pem = decode(bytes);
    const pattern = /-----BEGIN CERTIFICATE-----\r?\n[A-Za-z0-9+/=\r\n]+-----END CERTIFICATE-----/g;
    const certificates = pem.match(pattern);
    if (
      !certificates?.length ||
      pem.replace(pattern, '').trim() ||
      certificates.some((cert) => !new X509Certificate(cert).ca)
    )
      throw new Error('Invalid public CA bundle');
    results[name] = artifact(bytes);
  }
  return results;
}

async function bundle(entry: 'collector/render/index.ts' | 'collector/forwarder/main.ts') {
  const result = await build({
    entryPoints: [entry],
    platform: 'node',
    format: 'esm',
    target: 'node24',
    bundle: true,
    legalComments: 'eof',
    write: false,
    metafile: true,
    logLevel: 'silent',
    banner: {
      js: "import {createRequire as createNodeRequire} from 'node:module';const require=createNodeRequire(import.meta.url);",
    },
  });
  if (
    result.outputFiles.length !== 1 ||
    Object.values(result.metafile.outputs).some((out) =>
      out.imports.some((dep) => !isBuiltin(dep.path)),
    )
  ) {
    throw new Error('Unresolved runtime dependency');
  }
  return artifact(result.outputFiles[0]!.contents);
}

async function checkActive(
  store: ObjectStore,
  ref: ManifestRef,
  prior: Settings,
  lock: CollectorLock,
  candidate: BufferPlan,
  strategy: Settings['deployment']['strategy'],
) {
  const object = { key: ref.manifestKey, versionId: ref.versionId, sha256: ref.sha256 };
  const raw = await store.get(object);
  verifyObject(object, raw);
  const refresh = prior.durability === 'ebs' && strategy === 'instance-refresh';
  const active = parseManifest(raw, refresh ? 'retained' : 'active');
  const previous =
    refresh && active.offlineReader && !matchesCollector(active.collector, lock)
      ? historicalPin(active.collector, active.offlineReader.goVersion, active.storage.layout)
          .collector
      : lock;
  const a = prior.exporters.otlpUrl?.enabled ?? false;
  const b = prior.exporters.otlpHeaders?.enabled ?? false;
  if (
    active.deploymentId !== prior.deploymentId ||
    active.durability !== prior.durability ||
    active.revision !== ref.revision ||
    !matchesCollector(active.collector, previous) ||
    active.compatibility !== compatibilityFor(prior, previous, active.storage) ||
    active.eligible.a !== a ||
    active.eligible.b !== b ||
    !isDeepStrictEqual(resolveBindings(active), bindingsFor(prior, a, b))
  )
    throw new Error('Conflicting active inventory');
  if (
    strategy === 'ssm' &&
    candidate.durability === 'ebs' &&
    (!('extension' in active.storage) ||
      active.storage.queueBytesPerSignal !== candidate.queueBytesPerSignal)
  )
    throw new Error('SSM requires an unchanged, verified WAL queue cap');
}

type Switches = {
  context?: ReleaseOverrides;
  flags?: ReleaseOverrides;
};
type Options = Switches & {
  live?: boolean;
  now?: number;
  /** Offline unit fixtures can replace the archive hash. Publication always uses the reviewed lock. */
  lock?: CollectorLock;
  validateGraphs?: (graphs: Readonly<Record<string, string>>) => void;
};

function resolvePackagePlan(folder: string, options: Switches, live: boolean) {
  const read = (name: string) => file(join(folder, name), 1 << 20);
  const plan = validate(planSchema, strictJson(read('plan.json')), 'release plan');
  const context = combineOverrides(options.context);
  const flags = combineOverrides(plan.flags, options.flags);
  const prior = plan.active ? resolveConfig(decode(read('active.yaml')), { live }) : undefined;
  const settings = resolveConfig(decode(read('settings.yaml')), {
    live,
    context,
    flags,
    expectedRevision: plan.expectedRevision,
    ...(plan.active && prior && { active: { revision: plan.active.revision, settings: prior } }),
  });
  if (settings.deployment.strategy === 'ssm' && !prior)
    throw new Error('SSM requires an active predecessor');
  return { plan, settings, prior };
}

/** Read only the local inputs. This cannot authenticate an active manifest or confer release authority. */
export function previewPackage(folder: string, options: Switches = {}) {
  const { plan, settings } = resolvePackagePlan(folder, options, false);
  return {
    mode: 'preview' as const,
    revision: plan.revision,
    expectedRevision: plan.expectedRevision,
    ...releasePreview(settings),
  };
}

/** Build and preflight local bytes before opening the publisher adapter. */
export async function stagePackage(
  folder: string,
  destination: (settings: Settings) => Promise<ObjectStore>,
  options: Options,
) {
  const live = options.live === true;
  if (live && (options.lock || options.now !== undefined || !options.validateGraphs))
    throw new Error('Live preflight required');
  const lock = live ? COLLECTOR_LOCK : (options.lock ?? COLLECTOR_LOCK);
  const read = (name: string, limit = 1 << 20) => file(join(folder, name), limit);
  const { plan, settings, prior } = resolvePackagePlan(folder, options, live);
  const { buffer, qualified } = calculateCapacity(settings, strictJson(read('capacity.json')));
  if (live && !qualified) throw new Error('Measured capacity required');
  const { reader, brokerSeeds, maxSeedAgeMs, revision } = plan;
  if (settings.durability === 'msk') {
    if (!brokerSeeds || !maxSeedAgeMs || reader) throw new Error('MSK discovery required');
    verifyBrokerSeeds(brokerSeeds, settings.env, options.now ?? Date.now(), maxSeedAgeMs);
  } else if (brokerSeeds || maxSeedAgeMs || !reader) {
    throw new Error('EBS reader required');
  }
  const offlineReader = reader && { ...reader, bytes: read('wal-reader-linux-amd64', 64 << 20) };
  if (offlineReader)
    verifyReaderLock(
      {
        ...offlineReader,
        objectKey: 'releases/' + revision + '/wal-reader-linux-amd64',
        versionId: 'preflight',
      },
      revision,
      1,
      offlineReader.bytes,
    );
  const trustBundles = trustFor(folder, settings, plan.trust);
  const archive = read(lock.name, 512 << 20);
  checkDigest(archive, lock.archiveSha256);
  const ingress = renderCollector(settings, {
    role: 'ingress',
    buffer,
    ...(brokerSeeds && { brokers: brokerSeeds.hosts }),
  });
  const graphs: Record<string, string> = { ingress };
  const egress: Partial<Record<Variant, Artifact>> = {};
  if (brokerSeeds) {
    const { clickhouse, otlpUrl, otlpHeaders } = settings.exporters;
    const variants = requiredVariants({
      main: clickhouse.destinationId,
      a: otlpUrl?.destinationId,
      b: otlpHeaders?.destinationId,
    });
    for (const code of variants) {
      const worker = structuredClone(settings);
      if (worker.exporters.otlpUrl) worker.exporters.otlpUrl.enabled = code[0] === '1';
      if (worker.exporters.otlpHeaders) worker.exporters.otlpHeaders.enabled = code[1] === '1';
      const yaml = renderCollector(worker, { role: 'egress', buffer, brokers: brokerSeeds.hosts });
      graphs['egress-' + code] = yaml;
      egress[code] = text(yaml);
    }
  }
  options.validateGraphs?.(graphs);
  const files: ReleaseFiles = {
    settings,
    revision,
    predecessor: plan.expectedRevision,
    trustBundles,
    templates: { ingress: text(ingress), ...(brokerSeeds && { egress }) },
    ...(offlineReader && { offlineReader }),
    artifacts: {
      archive: { bytes: archive, sha256: lock.archiveSha256 },
      renderer: await bundle('collector/render/index.ts'),
      forwarder: await bundle('collector/forwarder/main.ts'),
      schema: text(schemaSql(settings.exporters.clickhouse.database)),
      packageLock: artifact(file('package-lock.json', 16 << 20)),
    },
  };
  const store = await destination(settings);
  if (plan.active && prior)
    await checkActive(store, plan.active, prior, lock, buffer, settings.deployment.strategy);
  if (live && brokerSeeds && maxSeedAgeMs)
    verifyBrokerSeeds(brokerSeeds, settings.env, Date.now(), maxSeedAgeMs);
  const candidate = await stageRelease(files, store, lock);
  return registrationSchema.parse({
    schemaVersion: 1,
    deploymentId: settings.deploymentId,
    expectedRevision: plan.expectedRevision,
    candidate,
  });
}

/** Local previews use content-bound synthetic versions and never overwrite a prior path. */
export function localReleaseStore(directory: string): ObjectStore {
  const root = resolve(directory);
  mkdirSync(root, { mode: 0o700, recursive: true });
  if (realpathSync(root) !== root) throw new Error('Unsafe preview directory');
  function pathFor(key: string, create = false) {
    if (
      !objectRefSchema.shape.key.safeParse(key).success ||
      !/^releases\/r[0-9]{4,32}\/(trust\/)?[A-Za-z0-9_.-]+$/.test(key)
    )
      throw new Error('Invalid preview key');
    const path = key.split('/');
    const name = path.pop()!;
    let current = root;
    for (const part of path) {
      current = join(current, part);
      if (create) mkdirSync(current, { mode: 0o700, recursive: true });
      if (!lstatSync(current).isDirectory()) throw new Error('Unsafe preview path');
    }
    return join(current, name);
  }
  return {
    async put(key, bytes) {
      const version = 'local-' + sha256(bytes);
      const path = pathFor(key, true);
      try {
        writeFileSync(path, bytes, { mode: 0o600, flag: 'wx' });
      } catch (error) {
        if (
          (error as NodeJS.ErrnoException).code !== 'EEXIST' ||
          sha256(file(path, 512 << 20)) !== version.slice(6)
        )
          throw new Error('Preview conflict', { cause: error });
      }
      return version;
    },
    async get(ref) {
      const bytes = file(pathFor(ref.key), ref.key.endsWith('.tar.gz') ? 512 << 20 : 64 << 20);
      if (ref.versionId !== 'local-' + sha256(bytes)) throw new Error('Stale preview version');
      verifyObject(ref, bytes);
      return bytes;
    },
  };
}
