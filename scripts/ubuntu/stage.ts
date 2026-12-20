import { createPrivateKey, randomBytes, X509Certificate } from 'node:crypto';
import { unlinkSync } from 'node:fs';
import { isDeepStrictEqual } from 'node:util';
import { z } from 'zod';
import { loadTargets, type RouteFile } from '../../collector/forwarder/server.js';
import { replayGraph } from '../../collector/render/ebs.js';
import { queueId, roles } from '../../collector/render/routes.js';
import { verifyWriter } from '../../collector/schema/guard.js';
import { signals } from '../../lib/configuration/schema.js';
import {
  resolveBindings,
  strictJson,
  type ObjectRef,
  type ReleaseBindings,
  type ReleaseManifest,
  type Variant,
} from '../../lib/releases/manifest.js';
import {
  fetchRelease,
  releaseDirectory,
  safeCollector,
  type VerifiedRelease,
} from './artifacts.js';
import { requireProof } from './authority.js';
import { verifyReconciliation } from './clone-reconciliation.js';
import type { HostCloud } from './cloud.js';
import {
  recoveryCredentialDigest,
  type Destination,
  type Recovery,
  type Routes,
  type Unit,
} from './contract.js';
import {
  checkFiles,
  filesPath,
  prepareFolder,
  record,
  removeFiles,
  runtimeFolder,
  update,
  verifiedMount,
  type Candidate,
} from './records.js';
import {
  atomic,
  bootId,
  checkedDirectory,
  hash,
  now,
  run,
  trustedFile,
  walPath,
} from './system.js';

const nonempty = z
  .string()
  .min(1)
  .max(65536)
  .refine((value) => !!value.trim());
const listener = z.strictObject({ certPem: nonempty, keyPem: nonempty });
const writer = z.strictObject({ username: nonempty, password: nonempty });
const decode = (data: Uint8Array) => new TextDecoder('utf8', { fatal: true }).decode(data);
function input(release: VerifiedRelease, ref?: ObjectRef) {
  const bytes = ref && release.inputs.get(ref.key);
  requireProof(bytes && hash(bytes) === ref.sha256, 'STAGE_INPUT');
  return bytes;
}
export function environment(values: Record<string, string>) {
  const permitted = new Set([
    'OTEL_PRIVATE_IP',
    'OTEL_TLS_CERT_FILE',
    'OTEL_TLS_KEY_FILE',
    'OTEL_WAL_DIRECTORY',
    'CLICKHOUSE_USERNAME',
    'CLICKHOUSE_PASSWORD',
    'AWS_CONFIG_FILE',
    'AWS_EC2_METADATA_DISABLED',
    'AWS_REGION',
  ]);
  const result = Object.entries(values).map(([key, value]) => {
    requireProof(
      permitted.has(key) && value && Buffer.byteLength(value) <= 16384 && !/[\0\r\n]/.test(value),
      'UNSAFE_ENVIRONMENT',
    );
    return key + '="' + value.replace(/[\\"$`]/g, '\\$&') + '"';
  });
  return result.join('\n') + '\n';
}

export function listenerMaterial(raw: string, hostname: string) {
  const value = listener.parse(strictJson(Buffer.from(raw)));
  const certificate = new X509Certificate(value.certPem);
  requireProof(
    certificate.checkHost(hostname, { subject: 'never' }) &&
      certificate.checkPrivateKey(createPrivateKey(value.keyPem)) &&
      !certificate.ca &&
      certificate.validFromDate.getTime() <= Date.now() &&
      certificate.validToDate.getTime() > Date.now(),
    'CERTIFICATE',
  );
  return value;
}
export function writerMaterial(raw: string) {
  return writer.parse(strictJson(Buffer.from(raw)));
}

function authorizedRoutes(manifest: ReleaseManifest, r: Recovery) {
  requireProof(
    r.authorized &&
      r.expiresAt > now() &&
      r.revision === manifest.revision &&
      r.replayVolumeId &&
      r.inspectionVolumeId &&
      r.replayVolumeId !== r.inspectionVolumeId &&
      r.replayVolumeId !== r.sourceVolumeId &&
      r.credentialDigest === recoveryCredentialDigest(r) &&
      r.queues &&
      r.queues.length > 0 &&
      new Set(r.queues).size === r.queues.length,
    'RECOVERY_AUTHORIZATION',
  );
  const selected = roles.filter((role) =>
    signals.some((signal) => r.queues!.includes(queueId(role, signal))),
  );
  const bindings = manifest.routes.filter((route) => selected.includes(route.role));
  requireProof(
    r.destinations &&
      Object.keys(r.destinations).length === selected.length &&
      bindings.length === selected.length &&
      bindings.every((route) => route.destinationId === r.destinations?.[route.role]) &&
      r.queues.every((id) =>
        selected.some((role) => signals.some((signal) => queueId(role, signal) === id)),
      ),
    'UNAUTHORIZED_REPLAY',
  );
  return bindings;
}
export function recoveryRoutes(manifest: ReleaseManifest, r: Recovery, current: Routes) {
  const routes = authorizedRoutes(manifest, r);
  requireProof(
    r.phase === 'REPLAY_MOUNTED' &&
      r.routeGeneration === current.routeGeneration &&
      routes.every((route) => current.allowed.includes(route.role)),
    'UNAUTHORIZED_REPLAY',
  );
  return routes;
}
type Credentials = {
  routes: ReleaseBindings['routes'];
  refs: Partial<ReleaseBindings['credentialRefs']>;
  versions: Partial<ReleaseBindings['credentialVersions']>;
};
type Inputs = Credentials & { template: Uint8Array };
async function selectedInputs(
  cloud: HostCloud,
  release: VerifiedRelease,
  variant?: Variant,
  recovery?: Recovery,
): Promise<Inputs> {
  const m = release.manifest;
  const isEgress = cloud.cfg.role === 'msk-egress';
  requireProof(isEgress === !!variant, 'VARIANT_REQUIRED');
  const bound = resolveBindings(m, variant);
  const template = input(release, variant ? m.templates.egress?.[variant] : m.templates.ingress);
  if (!recovery)
    return {
      template,
      routes: bound.routes,
      refs: bound.credentialRefs,
      versions: bound.credentialVersions,
    };
  const routes = recoveryRoutes(m, recovery, await cloud.required<Routes>('ROUTES'));
  requireProof(
    recovery.queues &&
      recovery.replayConfig &&
      recovery.credentialRefs &&
      recovery.credentialVersions &&
      recovery.replayConfig.key.startsWith('recovery/'),
    'REPLAY_CONFIG',
  );
  const approved = await cloud.object(recovery.replayConfig, 1 << 20);
  requireProof(replayGraph(decode(template), recovery.queues) === decode(approved), 'REPLAY_GRAPH');
  return {
    template: approved,
    routes,
    refs: recovery.credentialRefs,
    versions: recovery.credentialVersions,
  };
}

async function forwarderInputs(cloud: HostCloud, release: VerifiedRelease, choice: Credentials) {
  const value: RouteFile = { schemaVersion: 1 };
  for (const route of choice.routes) {
    if (route.role === 'main') continue;
    const { allowedHost, port, destinationId, trustBundleRef } = route;
    const policy = {
      allowedHost,
      port,
      destinationId,
      ...(trustBundleRef && {
        caPem: decode(input(release, release.manifest.trustBundles[trustBundleRef])),
      }),
    };
    if (route.role === 'a') {
      requireProof(choice.refs.a && choice.versions.a, 'MISSING_A');
      value.a = { ...policy, url: await cloud.secureParameter(choice.refs.a, choice.versions.a) };
    } else {
      requireProof(choice.refs.b && choice.versions.b && route.endpoint, 'MISSING_B');
      value.b = {
        ...policy,
        endpoint: route.endpoint,
        headersJson: await cloud.secret(choice.refs.b, choice.versions.b),
      };
    }
  }
  loadTargets(value);
  return value;
}

type Write = (name: string, value: string | Uint8Array) => void;
const kafkaProfile = '[default]\ncredential_process = /usr/local/bin/otel-credentials\n';
async function collectorEnvironment(
  cloud: HostCloud,
  release: VerifiedRelease,
  choice: Credentials,
  stage: string,
  write: Write,
) {
  const { role } = cloud.cfg;
  const env: Record<string, string> = {};
  if (role.endsWith('ingress')) {
    const fqdn = cloud.host.policy.listenerFqdn;
    const m = release.manifest;
    requireProof(
      fqdn &&
        choice.refs.listener &&
        choice.versions.listener &&
        m.listenerTrustBundleRef === cloud.host.policy.listenerTrustBundleRef,
      'LISTENER_POLICY',
    );
    const pair = listenerMaterial(
      await cloud.secret(choice.refs.listener, choice.versions.listener),
      fqdn,
    );
    write('tls.crt', pair.certPem);
    write('tls.key', pair.keyPem);
    write('trust.pem', input(release, m.trustBundles[m.listenerTrustBundleRef]));
    run('/usr/bin/openssl', [
      'verify',
      '-no-CApath',
      '-no-CAstore',
      '-purpose',
      'sslserver',
      '-verify_hostname',
      fqdn,
      '-CAfile',
      stage + '/trust.pem',
      '-untrusted',
      stage + '/tls.crt',
      stage + '/tls.crt',
    ]);
    env.OTEL_PRIVATE_IP = cloud.host.privateIp;
    env.OTEL_TLS_CERT_FILE = stage + '/tls.crt';
    env.OTEL_TLS_KEY_FILE = stage + '/tls.key';
  }
  if (role.startsWith('msk-')) {
    env.AWS_CONFIG_FILE = '/run/otelcol/aws/config';
    env.AWS_EC2_METADATA_DISABLED = 'true';
    env.AWS_REGION = cloud.host.region;
  } else env.OTEL_WAL_DIRECTORY = walPath;
  const main = choice.routes.find((route) => route.role === 'main');
  if (main && role !== 'msk-ingress') {
    requireProof(
      choice.refs.main &&
        choice.versions.main &&
        main.port === 9440 &&
        !main.trustBundleRef &&
        !main.endpoint,
      'WRITER_SCOPE',
    );
    const credentials = writerMaterial(await cloud.secret(choice.refs.main, choice.versions.main));
    env.CLICKHOUSE_USERNAME = credentials.username;
    env.CLICKHOUSE_PASSWORD = credentials.password;
  }
  return env;
}

async function checkWriter(
  release: VerifiedRelease,
  choice: Credentials,
  env: Record<string, string>,
) {
  if (!env.CLICKHOUSE_USERNAME) return;
  const main = choice.routes.find((route) => route.role === 'main');
  requireProof(main && env.CLICKHOUSE_PASSWORD, 'WRITER_SCOPE');
  await verifyWriter({
    schema: input(release, release.manifest.artifacts.schema),
    host: main.allowedHost,
    port: main.port,
    username: env.CLICKHOUSE_USERNAME,
    password: env.CLICKHOUSE_PASSWORD,
  });
}

function installedEnvironment(revision: string, env: Record<string, string>) {
  if (!env.OTEL_TLS_CERT_FILE) return environment(env);
  const path = runtimeFolder('collector') + '/' + revision;
  return environment({
    ...env,
    OTEL_TLS_CERT_FILE: path + '/tls.crt',
    OTEL_TLS_KEY_FILE: path + '/tls.key',
  });
}

// Staging proves the selected bytes once. Every ExecStartPre must independently
// repeat the pinned reads, including those of its companion. A revoked writer
// blocks the forwarder and a revoked forwarding route blocks the Collector.
export async function recheckCredentials(
  cloud: HostCloud,
  manifest: ReleaseManifest,
  item: Candidate,
  companion: Candidate | undefined,
  recovery?: Recovery,
) {
  const { role, deploymentId } = cloud.cfg;
  const collector = item.unit === 'collector' ? item : companion;
  const forwarder = item.unit === 'forwarder' ? item : companion;
  requireProof(
    collector?.unit === 'collector' &&
      (!forwarder || forwarder.unit === 'forwarder') &&
      manifest.deploymentId === deploymentId &&
      manifest.revision === item.revision &&
      manifest.durability === (role.startsWith('msk-') ? 'msk' : 'ebs') &&
      (role === 'msk-egress') === !!item.variant &&
      (role === 'wal-replay') === !!recovery &&
      item.credentialDigest === recovery?.credentialDigest &&
      isDeepStrictEqual(item.replayQueues, recovery?.queues) &&
      (!companion ||
        (companion.bootId === item.bootId &&
          companion.manifestDigest === item.manifestDigest &&
          companion.revision === item.revision &&
          companion.variant === item.variant &&
          companion.credentialDigest === item.credentialDigest &&
          isDeepStrictEqual(companion.replayQueues, item.replayQueues))),
    'CREDENTIAL_SCOPE',
  );
  let choice: Credentials;
  if (recovery) {
    requireProof(
      recovery.phase === (item.unit === 'collector' ? 'OPEN' : 'REPLAY_READY') &&
        recovery.credentialRefs &&
        recovery.credentialVersions,
      'RECOVERY_CREDENTIALS',
    );
    choice = {
      routes: authorizedRoutes(manifest, recovery),
      refs: recovery.credentialRefs,
      versions: recovery.credentialVersions,
    };
  } else {
    const binding = resolveBindings(manifest, item.variant);
    choice = {
      routes: binding.routes,
      refs: binding.credentialRefs,
      versions: binding.credentialVersions,
    };
  }
  const routes = choice.routes.map((r) => r.role);
  const forwarding = role === 'msk-ingress' ? [] : routes.filter((r) => r !== 'main');
  requireProof(
    isDeepStrictEqual(collector.routes, routes) &&
      (forwarding.length
        ? forwarder && isDeepStrictEqual(forwarder.routes, forwarding)
        : !forwarder),
    'CREDENTIAL_ROUTES',
  );

  // Only the current role's approved trust bundles and schema may be read.
  // Rebuild credentials in memory without replacing any staged file.
  const refs = new Set<ObjectRef>();
  const trust = (name: string) => {
    const ref = manifest.trustBundles[name];
    requireProof(ref, 'MISSING_TRUST_BUNDLE');
    refs.add(ref);
  };
  if (role.endsWith('ingress')) trust(manifest.listenerTrustBundleRef);
  if (role !== 'msk-ingress')
    for (const route of choice.routes) {
      if (route.role === 'main') refs.add(manifest.artifacts.schema);
      else if (route.trustBundleRef) trust(route.trustBundleRef);
    }
  const release: VerifiedRelease = {
    manifest,
    manifestDigest: item.manifestDigest,
    inputs: new Map(),
  };
  await Promise.all(
    [...refs].map(async (ref) => {
      release.inputs.set(ref.key, await cloud.object(ref, 1 << 20));
    }),
  );
  const compare: Write = (name, data) =>
    requireProof(collector.files[name] === hash(data), 'CREDENTIAL_CHANGED');
  const env = await collectorEnvironment(
    cloud,
    release,
    choice,
    filesPath(collector, item.unit === 'forwarder'),
    compare,
  );
  compare('collector.env', installedEnvironment(item.revision, env));
  if (env.AWS_CONFIG_FILE)
    requireProof(
      trustedFile(env.AWS_CONFIG_FILE).toString('utf8') === kafkaProfile,
      'BROKER_PROFILE',
    );
  if (forwarder) {
    const value = await forwarderInputs(cloud, release, choice);
    requireProof(
      forwarder.files['routes.json'] === hash(JSON.stringify(value)),
      'CREDENTIAL_CHANGED',
    );
  }
  await checkWriter(release, choice, env);
}

function privateFolder(unit: Unit) {
  const challenge = randomBytes(32).toString('hex');
  const path = prepareFolder(unit, challenge);
  const files: Record<string, string> = {};
  const write: Write = (name, data) => {
    requireProof(/^[a-z]+\.[a-z]+$/.test(name) && !files[name], 'RUNTIME_PATH');
    const rootOnly = name === 'collector.env';
    atomic(
      path + '/' + name,
      data,
      rootOnly ? 0o600 : 0o640,
      rootOnly ? 0 : unit === 'collector' ? 981 : 982,
    );
    files[name] = hash(data);
  };
  const erase = () => {
    for (const name of Object.keys(files)) unlinkSync(path + '/' + name);
  };
  return { challenge, path, files, write, erase };
}

export async function stage(
  cloud: HostCloud,
  revision: string,
  confirm: () => Promise<void>,
  variant?: Variant,
  recovery?: Recovery,
) {
  const { role } = cloud.cfg;
  const inspecting = recovery && ['PREPARING', 'INSPECTING'].includes(recovery.phase);
  if (inspecting)
    requireProof(
      recovery.reconcile === undefined && recovery.reconciledDigest === undefined,
      'RECONCILIATION_PHASE',
    );
  else if (recovery) verifyReconciliation(recovery, verifiedMount());
  const release = await fetchRelease(cloud, revision, recovery);
  const m = release.manifest;
  if (inspecting) {
    await confirm();
    update('collector', { ...record('collector'), preparedRevision: revision });
    return;
  }
  const wal = role === 'ebs-ingress' || role === 'wal-replay';
  const mount = wal ? verifiedMount() : undefined;
  if (wal)
    requireProof(
      mount?.writable &&
        (!recovery ||
          (mount.volumeId === recovery.replayVolumeId &&
            mount.filesystemUuid === recovery.filesystemUuid)),
      'STAGE_MOUNT',
    );
  const choice = await selectedInputs(cloud, release, variant, recovery);
  const routes: Destination[] = choice.routes.map((route) => route.role);
  const forward = role !== 'msk-ingress' && routes.some((route) => route !== 'main');
  const shared = {
    bootId: bootId(),
    revision,
    manifestDigest: release.manifestDigest,
    schemaDigest: m.artifacts.schema.sha256,
    ...(mount && { mount }),
    ...(variant && { variant }),
    ...(recovery?.credentialDigest && { credentialDigest: recovery.credentialDigest }),
    ...(recovery?.queues && { replayQueues: recovery.queues }),
  };
  const collector = privateFolder('collector');
  const forwarder = forward ? privateFolder('forwarder') : undefined;
  const candidates: Candidate[] = [];
  let persisted = false;
  try {
    const env = await collectorEnvironment(cloud, release, choice, collector.path, collector.write);
    if (env.AWS_CONFIG_FILE) {
      checkedDirectory('/run/otelcol/aws', 0o750, 981);
      atomic(env.AWS_CONFIG_FILE, kafkaProfile, 0o640, 981);
    }
    await checkWriter(release, choice, env);
    collector.write('collector.yaml', choice.template);
    safeCollector(
      releaseDirectory(revision) + '/otelcol-contrib',
      ['validate', '--config=' + collector.path + '/collector.yaml'],
      env,
    );
    collector.write('collector.env', installedEnvironment(revision, env));
    candidates.push({
      ...shared,
      unit: 'collector',
      routes,
      graphDigest: hash(choice.template),
      files: collector.files,
      challenge: collector.challenge,
    });
    if (forwarder) {
      const enabled = routes.filter((r) => r !== 'main');
      const privateRoutes = await forwarderInputs(cloud, release, choice);
      forwarder.write('routes.json', JSON.stringify(privateRoutes));
      const graphDigest = hash(
        JSON.stringify([
          m.artifacts.forwarder.sha256,
          choice.routes.filter((route) => route.role !== 'main'),
          enabled.map((r) => [r, choice.refs[r], choice.versions[r]]),
        ]),
      );
      candidates.push({
        ...shared,
        unit: 'forwarder',
        routes: enabled,
        graphDigest,
        files: forwarder.files,
        challenge: forwarder.challenge,
      });
    }
    for (const item of candidates) checkFiles(item, true);
    await confirm();
    const both = ['collector', 'forwarder'] as const;
    for (const unit of both) {
      const slot = await cloud.slot(unit);
      const installed = record(unit).installed;
      requireProof(
        !slot || (slot.state === 'RUNNING' && slot.startId === installed?.startId),
        'UNRESOLVED_START',
      );
    }
    if (mount) verifiedMount(mount);
    await confirm();
    persisted = true;
    for (const unit of both) {
      const prior = record(unit);
      const item = candidates.find((candidate) => candidate.unit === unit);
      if (prior.staged) removeFiles(prior.staged, true);
      delete prior.staged;
      if (item) prior.staged = item;
      if (!prior.installed && !prior.lastStopped && !prior.absentRevision) {
        if (item) prior.preparedRevision = item.revision;
        else prior.absentRevision = revision;
      }
      update(unit, prior);
    }
  } finally {
    if (!persisted) {
      collector.erase();
      forwarder?.erase();
    }
  }
}
