import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import type {
  ObjectRef,
  ReleaseBindings,
  ReleaseManifest,
  Variant,
} from '../../lib/releases/manifest.js';
import { HostCloud } from '../../scripts/ubuntu/cloud.js';
import { recoveryCredentialDigest, type Recovery } from '../../scripts/ubuntu/contract.js';
import type { Candidate } from '../../scripts/ubuntu/records.js';
import { environment, recheckCredentials, stage } from '../../scripts/ubuntu/stage.js';
import { consumeStart } from '../../scripts/ubuntu/starts.js';
import type { Unit } from '../../scripts/ubuntu/contract.js';
import type { UnitRecord } from '../../scripts/ubuntu/records.js';
import { hash } from '../../scripts/ubuntu/system.js';

const verify = vi.hoisted(() => vi.fn());
const fixtureHost = vi.hoisted(() => ({
  release: vi.fn(),
  installed: vi.fn(),
  record: vi.fn(),
  save: vi.fn(),
  arm: vi.fn(),
}));
vi.mock('node:fs', async (original) => {
  const fs = await original<typeof import('node:fs')>();
  return {
    ...fs,
    readFileSync: (...args: unknown[]) =>
      args[0] === '/proc/self/cgroup'
        ? '0::/otelcol.slice/otelcol.service'
        : Reflect.apply(fs.readFileSync, fs, args),
    unlinkSync: vi.fn(),
  };
});
// Synthetic systemd, release qualification and local storage for the
// consumption path. No real service, file, cloud or database writes.
vi.mock('../../scripts/ubuntu/artifacts.js', () => ({
  fetchRelease: fixtureHost.release,
  installedManifest: fixtureHost.installed,
  releaseDirectory: () => '/fixture',
  safeCollector: vi.fn(),
}));
vi.mock('../../scripts/ubuntu/archive.js', () => ({ fileDigest: () => 'a'.repeat(64) }));
vi.mock('../../scripts/ubuntu/records.js', async (original) => ({
  ...(await original<typeof import('../../scripts/ubuntu/records.js')>()),
  record: fixtureHost.record,
  update: fixtureHost.save,
  checkFiles: vi.fn(),
  prepareFolder: () => '/fixture',
}));
vi.mock('../../scripts/ubuntu/process.js', () => ({
  verifyLoaded: vi.fn(),
  inspectUnit: vi.fn(),
  requireForwarder: vi.fn(),
}));
vi.mock('../../scripts/ubuntu/ipc.js', () => ({ request: fixtureHost.arm }));
vi.mock('../../scripts/ubuntu/isolation.js', () => ({ assertIsolated: vi.fn() }));
vi.mock('../../collector/render/guards.js', () => ({ requireRuntimeGuards: vi.fn() }));
vi.mock('../../collector/schema/guard.js', () => ({ verifyWriter: verify }));
vi.mock('../../scripts/ubuntu/system.js', async (original) => ({
  ...(await original<typeof import('../../scripts/ubuntu/system.js')>()),
  run: vi.fn(),
  atomic: vi.fn(),
  checkedDirectory: vi.fn(),
  bootId: () => 'boot',
  exclusive: (fn: () => unknown) => fn(),
  systemctl: () => 'active',
  show: () => ({
    InvocationID: process.env.INVOCATION_ID,
    ActiveState: 'activating',
    SubState: 'start-pre',
    ControlPID: String(process.pid),
  }),
  trustedFile: () =>
    Buffer.from('[default]\ncredential_process = /usr/local/bin/otel-credentials\n'),
}));

const region = 'ap-southeast-2';
const accountId = '111122223333';
const deploymentId = 'example';
const arn = 'arn:aws:secretsmanager:' + region + ':' + accountId + ':secret:';
const version = (n: string) => n.repeat(32);
const url = 'https://a.example.invalid/tenant';
const headers = '{"x-tenant":"synthetic"}';
const auth = { username: 'writer', password: 'synthetic' };
const schema = Buffer.from('schema');
const trust = Buffer.from('trust');
const config = {
  AWS_CONFIG_FILE: '/run/otelcol/aws/config',
  AWS_EC2_METADATA_DISABLED: 'true',
  AWS_REGION: region,
};
const a = { allowedHost: 'a.example.invalid', port: 443, destinationId: 'a-1' };
const b = {
  allowedHost: 'b.example.invalid',
  port: 443,
  destinationId: 'b-1',
  endpoint: 'https://b.example.invalid',
};
const main = {
  allowedHost: 'main.example.invalid',
  port: 9440,
  destinationId: 'writer',
  role: 'main' as const,
};
const variant = (v: Variant): ReleaseBindings => ({
  routes: [
    main,
    ...(v[0] === '1' ? [{ role: 'a' as const, ...a, trustBundleRef: 'ca' }] : []),
    ...(v[1] === '1' ? [{ role: 'b' as const, ...b }] : []),
  ],
  credentialRefs: {
    listener: arn + 'listener',
    main: arn + 'main',
    ...(v[0] === '1' && { a: '/otel/example/a' }),
    ...(v[1] === '1' && { b: arn + 'b' }),
  },
  credentialVersions: {
    listener: version('1'),
    main: version('2'),
    ...(v[0] === '1' && { a: 7 }),
    ...(v[1] === '1' && { b: version('3') }),
  },
});
const ref = (key: string, bytes: Uint8Array) => ({ key, versionId: 'pinned', sha256: hash(bytes) });
const manifest = {
  ...variant('11'),
  deploymentId,
  durability: 'msk',
  revision: 'r0041',
  collector: { binarySha256: 'a'.repeat(64) },
  templates: {
    egress: { '00': ref('00', schema), '01': ref('01', schema), '11': ref('11', schema) },
  },
  variantBindings: { '00': variant('00'), '01': variant('01'), '11': variant('11') },
  listenerTrustBundleRef: 'ca',
  trustBundles: { ca: ref('ca', trust) },
  artifacts: { schema: ref('schema', schema) },
} as unknown as ReleaseManifest;
function fixture(v: Variant = '11') {
  const pins = variant(v);
  const shared = {
    bootId: 'boot',
    revision: 'r0041',
    manifestDigest: hash('original'),
    schemaDigest: hash(schema),
    variant: v,
    challenge: hash('nonce'),
    graphDigest: hash('config'),
  };
  const collector: Candidate = {
    ...shared,
    unit: 'collector',
    routes: pins.routes.map((r) => r.role),
    files: {
      'collector.env': hash(
        environment({
          ...config,
          CLICKHOUSE_USERNAME: auth.username,
          CLICKHOUSE_PASSWORD: auth.password,
        }),
      ),
      'collector.yaml': shared.graphDigest,
    },
  };
  const forwarder: Candidate = {
    ...shared,
    unit: 'forwarder',
    routes: collector.routes.filter((r) => r !== 'main'),
    files: {
      'routes.json': hash(
        JSON.stringify({
          schemaVersion: 1,
          ...(pins.credentialRefs.a && { a: { ...a, caPem: 'trust', url } }),
          ...(pins.credentialRefs.b && { b: { ...b, headersJson: headers } }),
        }),
      ),
    },
  };
  const values = new Map([
    [arn + 'main', JSON.stringify(auth)],
    [arn + 'b', headers],
  ]);
  const revoked = new Set<string>();
  const ssm = vi.fn(async (_request: unknown) => ({
    Parameter: { Name: '/otel/example/a', Value: url, Type: 'SecureString', Version: 7 },
  }));
  const secrets = vi.fn(async ({ input }: { input: { SecretId: string; VersionId: string } }) => ({
    ARN: input.SecretId,
    VersionId: input.VersionId,
    SecretString: values.get(input.SecretId),
    VersionStages: revoked.has(input.SecretId) ? ['REVOKED'] : ['AWSPREVIOUS'],
  }));
  const object = vi.fn(async (r: ObjectRef) => (r.key === 'ca' ? trust : schema));
  // Actual pinned selector and revocation checks. Only the SDK transports are faked.
  const cloud: HostCloud = Object.assign(Object.create(HostCloud.prototype), {
    host: {
      accountId,
      region,
      privateIp: '192.0.2.1',
      policy: { listenerFqdn: 'listener.example.invalid', listenerTrustBundleRef: 'ca' },
    },
    cfg: { role: 'msk-egress', deploymentId },
    object,
    ssm: { send: ssm },
    secrets: { send: secrets },
  });
  return { cloud, collector, forwarder, values, revoked, ssm, secrets, object };
}

it.each(['collector', 'forwarder'] as const)(
  'refuses a revoked, deleted or substituted rollback credential before consuming %s',
  async (unit) => {
    const f = fixture();
    const check = () =>
      recheckCredentials(
        f.cloud,
        manifest,
        f[unit],
        unit === 'collector' ? f.forwarder : f.collector,
      );
    await check();
    expect(f.secrets.mock.calls.map(([r]) => r.input)).toEqual([
      { SecretId: arn + 'main', VersionId: version('2') },
      { SecretId: arn + 'b', VersionId: version('3') },
    ]);
    expect(f.ssm).toHaveBeenCalledWith(
      expect.objectContaining({ input: { Name: '/otel/example/a:7', WithDecryption: true } }),
    );
    f.revoked.add(arn + 'b');
    await expect(check()).rejects.toThrow();
    f.revoked.clear();
    f.values.delete(arn + 'main');
    await expect(check()).rejects.toThrow();
    f.values.set(arn + 'main', JSON.stringify({ ...auth, password: 'changed' }));
    await expect(check()).rejects.toThrow();
    f.values.set(arn + 'main', JSON.stringify(auth));
    f.ssm.mockRejectedValueOnce(new Error('ParameterNotFound'));
    await expect(check()).rejects.toThrow();
    f.ssm.mockResolvedValueOnce({
      Parameter: {
        Name: '/otel/example/a',
        Value: url + '/changed',
        Type: 'SecureString',
        Version: 7,
      },
    });
    await expect(check()).rejects.toThrow();
    await check();
  },
);
it('reads only the selected egress variant and rejects a companion from another revision', async () => {
  const f = fixture('01');
  await recheckCredentials(f.cloud, manifest, f.collector, f.forwarder);
  expect(f.ssm).not.toHaveBeenCalled();
  expect(f.secrets).toHaveBeenCalledTimes(2);
  await expect(
    recheckCredentials(f.cloud, manifest, f.collector, { ...f.forwarder, revision: 'r0042' }),
  ).rejects.toThrow();
  await expect(recheckCredentials(f.cloud, manifest, f.collector, undefined)).rejects.toThrow();
  await expect(
    recheckCredentials(f.cloud, manifest, { ...f.collector, variant: '11' }, f.forwarder),
  ).rejects.toThrow();
  const disabled = fixture('00');
  await recheckCredentials(disabled.cloud, manifest, disabled.collector, undefined);
  expect(disabled.secrets).toHaveBeenCalledTimes(1);
  expect(disabled.ssm).not.toHaveBeenCalled();
});
it('uses only fresh recovery selectors for the authorized historical queues', async () => {
  const f = fixture('01');
  f.cloud.cfg.role = 'wal-replay';
  const binding = {
    destinations: { b: 'b-1' },
    credentialRefs: { b: arn + 'replay' },
    credentialVersions: { b: version('4') },
  };
  const recovery = {
    ...binding,
    authorized: true,
    phase: 'OPEN',
    expiresAt: Math.floor(Date.now() / 1000) + 90,
    revision: 'r0041',
    queues: ['exporter_otlp_http_b_logs'],
    replayVolumeId: 'copy',
    inspectionVolumeId: 'inspection',
    sourceVolumeId: 'source',
    credentialDigest: recoveryCredentialDigest(binding),
  } as unknown as Recovery;
  f.values.set(arn + 'replay', headers);
  for (const item of [f.collector, f.forwarder]) {
    delete item.variant;
    item.credentialDigest = recovery.credentialDigest!;
    item.replayQueues = recovery.queues!;
    item.routes = ['b'];
  }
  f.collector.files['collector.env'] = hash(
    environment({ OTEL_WAL_DIRECTORY: '/var/lib/otelcol/wal' }),
  );
  const historical = { ...manifest, durability: 'ebs' as const };
  const check = () => recheckCredentials(f.cloud, historical, f.collector, f.forwarder, recovery);
  await check();
  expect(f.secrets.mock.calls.map(([r]) => r.input)).toEqual([
    { SecretId: arn + 'replay', VersionId: version('4') },
  ]);
  expect(f.ssm).not.toHaveBeenCalled();
  expect(f.object).not.toHaveBeenCalled();
  f.revoked.add(arn + 'replay');
  await expect(check()).rejects.toThrow();
  f.revoked.clear();
  recovery.credentialVersions = { b: version('5') };
  await expect(check()).rejects.toThrow();
});
it('rechecks the listener and its private key on ingress without fetching downstream secrets', async () => {
  const root = mkdtempSync(join(tmpdir(), 'host-credentials-'));
  try {
    const file = (name: string) => join(root, name);
    execFileSync(
      'openssl',
      [
        'req',
        '-x509',
        '-nodes',
        '-newkey',
        'ec',
        '-pkeyopt',
        'ec_paramgen_curve:prime256v1',
        '-days',
        '1',
        '-subj',
        '/CN=example.invalid',
        '-addext',
        'subjectAltName=DNS:listener.example.invalid',
        '-addext',
        'basicConstraints=critical,CA:FALSE',
        '-keyout',
        file('key.pem'),
        '-out',
        file('cert.pem'),
      ],
      { stdio: 'ignore' },
    );
    const certPem = readFileSync(file('cert.pem'), 'utf8'),
      keyPem = readFileSync(file('key.pem'), 'utf8');
    const f = fixture();
    f.cloud.cfg.role = 'msk-ingress';
    f.values.set(arn + 'listener', JSON.stringify({ certPem, keyPem }));
    delete f.collector.variant;
    const base = '/run/otelcol/r0041/';
    f.collector.files = {
      'tls.crt': hash(certPem),
      'tls.key': hash(keyPem),
      'trust.pem': hash(trust),
      'collector.yaml': f.collector.graphDigest,
      'collector.env': hash(
        environment({
          OTEL_PRIVATE_IP: '192.0.2.1',
          OTEL_TLS_CERT_FILE: base + 'tls.crt',
          OTEL_TLS_KEY_FILE: base + 'tls.key',
          ...config,
        }),
      ),
    };
    const check = () => recheckCredentials(f.cloud, manifest, f.collector, undefined);
    await check();
    expect(f.ssm).not.toHaveBeenCalled();
    expect(f.secrets.mock.calls.map(([r]) => r.input)).toEqual([
      { SecretId: arn + 'listener', VersionId: version('1') },
    ]);
    f.revoked.add(arn + 'listener');
    await expect(check()).rejects.toThrow();
    f.revoked.clear();
    f.values.delete(arn + 'listener');
    await expect(check()).rejects.toThrow();
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

it('holds a staged, approved start on post-stage revocation, network drift or a late fence', async () => {
  const f = fixture('00');
  const instanceId = 'i-0123456789abcdef0';
  const policy = { role: 'msk-egress', deploymentId };
  const current: Record<Unit, UnitRecord> = { collector: {}, forwarder: {} };
  const expiresAt = Math.floor(Date.now() / 1000) + 90;
  const startId = 'start-01';
  const slot = { unit: 'collector', instanceId, state: 'STARTING', startId };
  const network = vi.fn(async () => ({}));
  let promoted = false;
  let revoked = false;
  Object.assign(f.cloud.host, { instanceId, policy });
  Object.assign(f.cloud, {
    slot: async () => (promoted ? slot : undefined),
    permit: async () => ({
      ...slot,
      bootId: 'boot',
      challenge: current.collector.installed!.challenge,
      graphDigest: current.collector.installed!.graphDigest,
      revision: 'r0041',
      routes: ['main'],
      hostGeneration: 1,
      routeGeneration: 2,
      expiresAt,
      operationId: 'roll-back',
      baselineRef: 'baseline',
    }),
    required: async (key: string) =>
      key === 'ROUTES' ? { routeGeneration: 2, allowed: revoked ? [] : ['main'] } : policy,
    hostLease: async () => ({
      owner: 'roll-back',
      generation: 1,
      expiresAt: expiresAt + 120,
      claimId: 'claim',
    }),
    row: async () => undefined,
    active: async () => 'r0041',
    revalidateIdentity: network,
  });
  fixtureHost.record.mockImplementation((unit: Unit) => structuredClone(current[unit]));
  fixtureHost.save.mockImplementation((unit: Unit, state: UnitRecord) => {
    current[unit] = structuredClone(state);
  });
  fixtureHost.installed.mockReturnValue(manifest);
  fixtureHost.release.mockResolvedValue({
    manifest,
    manifestDigest: f.collector.manifestDigest,
    inputs: new Map([
      ['00', schema],
      ['schema', schema],
    ]),
  });
  fixtureHost.arm.mockResolvedValue(startId);
  await stage(f.cloud, 'r0041', async () => {}, '00');
  expect(current.collector.staged?.files).toEqual({
    ...f.collector.files,
    'collector.yaml': hash(schema),
  });
  // Transfer the successfully staged files to the unit's installed slot.
  current.collector = {
    installed: {
      ...current.collector.staged!,
      startId,
      routeGeneration: 2,
      baselineRef: 'baseline',
    },
  };
  fixtureHost.save.mockClear();
  promoted = true;
  const consume = () => consumeStart(f.cloud, 'collector');
  vi.stubEnv('INVOCATION_ID', '1'.repeat(32));
  try {
    f.revoked.add(arn + 'main');
    await expect(consume()).rejects.toThrow('SECRET_VERSION');
    f.revoked.clear();
    f.values.delete(arn + 'main');
    await expect(consume()).rejects.toThrow('SECRET_VERSION');
    expect(network).not.toHaveBeenCalled();
    f.values.set(arn + 'main', JSON.stringify(auth));
    network.mockRejectedValueOnce(new Error('HOST_IDENTITY'));
    await expect(consume()).rejects.toThrow('HOST_IDENTITY');
    expect(fixtureHost.arm).not.toHaveBeenCalled();
    network.mockImplementationOnce(async () => {
      revoked = true;
      return {};
    });
    await expect(consume()).rejects.toThrow('ROUTE_FENCE');
    expect(fixtureHost.arm).not.toHaveBeenCalled();
    revoked = false;
    fixtureHost.arm.mockImplementationOnce(async () => {
      revoked = true;
      return startId;
    });
    await expect(consume()).rejects.toThrow('ROUTE_FENCE');
    expect(fixtureHost.save).not.toHaveBeenCalled();
    expect(current.collector.installed?.consumed).toBeUndefined();
    revoked = false;
    await consume();
    expect(fixtureHost.save).toHaveBeenCalledTimes(1);
    expect(current.collector.installed?.consumed).toBe(true);
    await expect(consume()).rejects.toThrow('NOT_PREPARED');
  } finally {
    vi.unstubAllEnvs();
  }
});
