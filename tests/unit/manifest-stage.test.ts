import { mkdtempSync, mkdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { rootCertificates } from 'node:tls';
import { GetObjectCommand, PutObjectCommand, type S3Client } from '@aws-sdk/client-s3';
import { s3Objects } from '../../lib/releases/aws.js';
import { X509Certificate } from 'node:crypto';
import { afterEach, expect, it, vi } from 'vitest';
import { parse } from 'yaml';
import { ebsEvidence, mskEvidence } from '../../examples/capacity.js';
import { schemaSql } from '../../collector/schema/ddl.js';
import { COLLECTOR_LOCK, READER_TOOLCHAIN } from '../../lib/releases/collector-lock.js';
import {
  artifactRefs,
  parseManifest,
  registrationSchema,
  sha256,
  verifyObject,
} from '../../lib/releases/manifest.js';
import { localReleaseStore, stagePackage } from '../../lib/releases/package.js';

const dirs: string[] = [];
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});
function fixture(mode: 'ebs' | 'msk') {
  const input = mkdtempSync(join(tmpdir(), 'synthetic-release-'));
  dirs.push(input);
  const put = (name: string, value: string | Uint8Array) => writeFileSync(join(input, name), value);
  const output = join(input, 'preview');
  const now = Date.parse('2026-12-01T10:00:00Z');
  const source = readFileSync('examples/' + mode + '.yaml', 'utf8');
  put('settings.yaml', source);
  put('capacity.json', JSON.stringify(mode === 'ebs' ? ebsEvidence : mskEvidence));
  const binary = Buffer.alloc(32);
  binary.writeUInt32BE(0x7f454c46);
  binary[4] = 2;
  binary[5] = 1;
  binary.writeUInt16LE(62, 18);
  const archive = Buffer.from('isolated test archive');
  const lock = { ...COLLECTOR_LOCK, archiveSha256: sha256(archive) };
  put(lock.name, archive);
  mkdirSync(join(input, 'trust'));
  // Public trust data only, no keys, OS trust-store lookup or network access.
  const ca = rootCertificates.find((value) => new X509Certificate(value).ca)!;
  put('trust/private-ca-v1.pem', ca);
  const seed = {
    clusterArn: 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/test/a1-b2',
    region: 'ap-southeast-2',
    hosts: ['b-1.example.invalid:9098', 'b-2.example.invalid:9098', 'b-3.example.invalid:9098'],
    observedAt: new Date(now - 1000).toISOString(),
  };
  const seeds = { ...seed, sha256: sha256(Buffer.from(JSON.stringify(seed))) };
  if (mode === 'ebs') put('wal-reader-linux-amd64', binary);
  const plan = {
    schemaVersion: 1,
    revision: 'r0041',
    expectedRevision: null,
    trust: { 'private-ca-v1': sha256(Buffer.from(ca)) },
    ...(mode === 'ebs'
      ? {
          reader: {
            version: '1.0.0',
            goVersion: READER_TOOLCHAIN,
            sourceRevision: '11'.repeat(20),
            layout: 1,
            architecture: 'amd64',
            sha256: sha256(binary),
          },
        }
      : { brokerSeeds: seeds, maxSeedAgeMs: 30000 }),
  };
  const target = vi.fn(async () => localReleaseStore(output));
  const stage = (options: Record<string, unknown> = {}) => {
    put('plan.json', JSON.stringify({ ...plan, ...options }));
    return stagePackage(input, target, { now, lock });
  };
  return { input, output, target, stage, put, seeds, source, lock, now, plan };
}
it.each(['ebs', 'msk'] as const)(
  'builds complete %s assets offline with only immutable, independently readable references',
  async (mode) => {
    const { stage, output } = fixture(mode);
    const request = registrationSchema.parse(await stage());
    const store = localReleaseStore(output);
    const candidate = request.candidate;
    const ref = {
      key: candidate.manifestKey,
      versionId: candidate.versionId,
      sha256: candidate.sha256,
    };
    const bytes = await store.get(ref);
    verifyObject(ref, bytes);
    const manifest = parseManifest(bytes);
    expect(request.expectedRevision).toBeNull();
    expect(manifest.durability).toBe(mode);
    for (const object of artifactRefs(manifest)) verifyObject(object, await store.get(object));
    const text = async (object: typeof ref) => Buffer.from(await store.get(object)).toString();
    expect(await text(manifest.artifacts.schema)).toEqual(schemaSql('otel'));
    expect(await text(manifest.artifacts.renderer)).toMatch(/renderCollector/);
    expect(await text(manifest.artifacts.forwarder)).toContain('/opt/otel/host/native.node');
    expect(await text(manifest.artifacts.packageLock)).toEqual(
      readFileSync('package-lock.json', 'utf8'),
    );
    const graph = parse(await text(manifest.templates.ingress));
    if (mode === 'ebs') {
      expect(graph.exporters['otlp_http/a'].sending_queue.queue_size).toBe(36238786560);
      expect(manifest.offlineReader?.version).toBe('1.0.0');
      expect(manifest.templates.egress).toBeUndefined();
    } else {
      expect(graph.exporters['kafka/msk'].auth.sasl.mechanism).toBe('AWS_MSK_IAM_OAUTHBEARER');
      expect(Object.keys(manifest.templates.egress!).sort()).toEqual(['00', '01', '10', '11']);
      for (const [code, obj] of Object.entries(manifest.templates.egress!)) {
        const worker = parse(await text(obj));
        expect(!!worker.exporters['otlp_http/a']).toBe(code[0] === '1');
        expect(!!worker.exporters['otlp_http/b']).toBe(code[1] === '1');
      }
    }
    await expect(store.get({ ...ref, versionId: 'unversioned' })).rejects.toThrow();
    await expect(store.put(ref.key, Buffer.from('conflicting'))).rejects.toThrow();
  },
);
it('authenticates the old archive and compatibility on refresh without allowing a fast binary change', async () => {
  const { stage, put, source, target, input, now, plan, lock } = fixture('ebs');
  const first = await stage();
  put('active.yaml', source);
  // A different reviewed archive can have the same extracted executable.
  vi.resetModules();
  vi.doMock('../../lib/releases/collector-lock.js', async (original) => ({
    ...(await original<typeof import('../../lib/releases/collector-lock.js')>()),
    COLLECTOR_LOCK: lock,
  }));
  try {
    const { stagePackage: stageNew } = await import('../../lib/releases/package.js');
    const { registeredPin } = await import('../../lib/releases/wal-lock.js');
    const store = await target();
    const bytes = await store.get({
      key: first.candidate.manifestKey,
      versionId: first.candidate.versionId,
      sha256: first.candidate.sha256,
    });
    const old = parseManifest(bytes);
    const newer = { ...lock, binarySha256: sha256(Buffer.from('candidate')) };
    const candidate = (strategy: string) => {
      put(
        'plan.json',
        JSON.stringify({
          ...plan,
          revision: 'r0042',
          expectedRevision: 'r0041',
          active: first.candidate,
          flags: { strategy },
        }),
      );
      return stageNew(input, target, { now, lock: newer });
    };
    await expect(candidate('ssm')).rejects.toThrow();
    await expect(candidate('instance-refresh')).resolves.toMatchObject({
      expectedRevision: 'r0041',
    });
    expect(registeredPin({ collector: lock, reader: old.offlineReader! }).collector).toEqual(lock);
    expect(
      registeredPin({ collector: COLLECTOR_LOCK, reader: old.offlineReader! }).collector,
    ).toEqual(COLLECTOR_LOCK);
  } finally {
    vi.doUnmock('../../lib/releases/collector-lock.js');
    vi.resetModules();
  }
});

it('binds the new queue limit to the release while keeping existing occupancy separate', async () => {
  const { put, output, source, stage } = fixture('ebs');
  const evidence = { ...structuredClone(ebsEvidence), deployedQueueBytes: 16.875 * 2 ** 30 };
  put('capacity.json', JSON.stringify(evidence));
  const first = await stage();
  const active = parseManifest(readFileSync(join(output, first.candidate.manifestKey)));
  expect(active.storage).toMatchObject({ queueBytesPerSignal: 33.75 * 2 ** 30 });
  const graph = parse(readFileSync(join(output, active.templates.ingress.key), 'utf8'));
  for (const exporter of Object.values(graph.exporters))
    expect(exporter).toMatchObject({ sending_queue: { queue_size: 33.75 * 2 ** 30 } });
  evidence.deployedQueueBytes = 33.75 * 2 ** 30;
  evidence.startingBytes['b.logs'] = 2 ** 30;
  put('active.yaml', source);
  put('capacity.json', JSON.stringify(evidence));
  const next = { revision: 'r0042', expectedRevision: 'r0041', active: first.candidate };
  await expect(stage({ ...next, flags: { strategy: 'ssm' } })).rejects.toThrow(/queue/);
  const candidate = await stage({ ...next, flags: { strategy: 'instance-refresh' } });
  const updated = parseManifest(readFileSync(join(output, candidate.candidate.manifestKey)));
  expect(updated.storage).toMatchObject({ queueBytesPerSignal: 35.75 * 2 ** 30 });
  expect(updated.compatibility).not.toEqual(active.compatibility);
});

it('rechecks the pinned predecessor and carries forward switches omitted by the caller', async () => {
  const { stage, put, source, output } = fixture('ebs');
  const first = await stage({ flags: { otlpUrlEnabled: 'false' } });
  put('active.yaml', source.replace('otlpUrl:\n    enabled: true', 'otlpUrl:\n    enabled: false'));
  const expected = {
    revision: 'r0042',
    expectedRevision: 'r0041',
    active: first.candidate,
    flags: { strategy: 'ssm' },
  };
  const next = await stage(expected);
  const manifest = parseManifest(readFileSync(join(output, next.candidate.manifestKey)));
  expect(manifest.eligible).toEqual({ main: true, a: false, b: true });
  expect(manifest.credentialVersions.a).toBeUndefined();
  expect(manifest.predecessor).toBe('r0041');
  await expect(
    stage({ ...expected, active: { ...first.candidate, sha256: '0'.repeat(64) } }),
  ).rejects.toThrow();
  put('active.yaml', source);
  await expect(stage(expected)).rejects.toThrow(/active/i);
});
it('rejects stale discovery, missing inventory, illegal controls and mismatched digests before any object write', async () => {
  const { stage, put, seeds, target, input } = fixture('msk');
  await expect(stage({ expectedRevision: 'r0040' })).rejects.toThrow();
  await expect(stage({ brokerSeeds: undefined })).rejects.toThrow();
  await expect(stage({ maxSeedAgeMs: 10 })).rejects.toThrow();
  await expect(stage({ brokerSeeds: { ...seeds, hosts: [seeds.hosts[1]] } })).rejects.toThrow();
  await expect(stage({ flags: { otlpUrlEnabled: true } })).rejects.toThrow();
  await expect(stage({ trust: { 'private-ca-v1': '0'.repeat(64) } })).rejects.toThrow();
  const privateData = Buffer.from('-----BEGIN PRIVATE KEY-----\nno-value');
  put('trust/private-ca-v1.pem', privateData);
  await expect(stage({ trust: { 'private-ca-v1': sha256(privateData) } })).rejects.toThrow();
  expect(target).not.toHaveBeenCalled();
  await expect(stagePackage(input, target, { live: true })).rejects.toThrow();
  expect(target).not.toHaveBeenCalled();
});
it('rejects duplicate plan keys, symlinked archive, unreviewed reader and non-pinned releases', async () => {
  const { input, target, put, stage } = fixture('ebs');
  put('plan.json', '{"revision":"r0041","revision":"r0043"}');
  await expect(stagePackage(input, target, {})).rejects.toThrow(/JSON/);
  await expect(stage({ reader: undefined })).rejects.toThrow();
  const reader = readFileSync(join(input, 'wal-reader-linux-amd64'));
  put('wal-reader-linux-amd64', Buffer.alloc(32));
  await expect(stage()).rejects.toThrow(/SHA-256/);
  put('wal-reader-linux-amd64', reader);
  put(COLLECTOR_LOCK.name, Buffer.from('different'));
  await expect(stage()).rejects.toThrow(/SHA-256/);
  const file = join(input, COLLECTOR_LOCK.name);
  rmSync(file);
  symlinkSync('settings.yaml', file);
  await expect(stage()).rejects.toMatchObject({ code: 'ELOOP' });
  expect(target).not.toHaveBeenCalled();
});

it('binds KMS writes and exact version reads to the expected deployment bucket owner', async () => {
  const bytes = Buffer.from('non-secret artifact');
  const key = 'releases/r0041/ingress.yaml';
  const owner = '111122223333';
  const output = { VersionId: 'v1', ServerSideEncryption: 'aws:kms' };
  const send = vi.fn(async (command: PutObjectCommand | GetObjectCommand) => {
    expect(command.input).toMatchObject({
      Bucket: 'example-bucket',
      ExpectedBucketOwner: owner,
      Key: key,
    });
    if (command instanceof PutObjectCommand) {
      expect(command.input).toMatchObject({ Body: bytes, ChecksumAlgorithm: 'SHA256' });
      return output;
    }
    expect(command).toBeInstanceOf(GetObjectCommand);
    expect(command.input.VersionId).toBe('v1');
    return {
      ...output,
      ContentLength: bytes.length,
      Body: { transformToByteArray: async () => bytes },
    };
  });
  const store = s3Objects('example-bucket', { send } as unknown as S3Client, owner);
  const versionId = await store.put(key, bytes);
  const ref = { key, versionId, sha256: sha256(bytes) };
  expect(await store.get(ref)).toEqual(bytes);
  output.VersionId = 'wrong';
  await expect(store.get(ref)).rejects.toThrow(/version/);
  output.ServerSideEncryption = 'AES256';
  await expect(store.put(key, bytes)).rejects.toThrow(/unencrypted/);
  expect(send).toHaveBeenCalledTimes(4);
});

it('keeps publication off when the graph validator fails or the live input contains fixture values', async () => {
  const { input, stage, target, lock, now } = fixture('msk');
  const request = await stage();
  expect(request.deploymentId).toBe('example');
  target.mockClear();
  const validateGraphs = vi.fn(() => {
    throw new Error('invalid graph');
  });
  await expect(stagePackage(input, target, { live: true, validateGraphs })).rejects.toThrow(
    /real sizing/i,
  );
  expect(validateGraphs).not.toHaveBeenCalled();
  await expect(stagePackage(input, target, { lock, now, validateGraphs })).rejects.toThrow(
    /invalid graph/,
  );
  expect(validateGraphs).toHaveBeenCalledOnce();
  expect(target).not.toHaveBeenCalled();
});

it('applies direct switches to the immutable update and preserves a disabled predecessor role', async () => {
  const { input, source, stage, put, lock, now, target, output, plan } = fixture('ebs');
  const first = await stage({ flags: { otlpHeadersEnabled: 'false' } });
  put(
    'active.yaml',
    source.replace('otlpHeaders:\n    enabled: true', 'otlpHeaders:\n    enabled: false'),
  );
  put(
    'plan.json',
    JSON.stringify({
      ...plan,
      revision: 'r0042',
      expectedRevision: 'r0041',
      active: first.candidate,
      flags: { strategy: 'ssm' },
    }),
  );
  target.mockClear();
  const candidate = await stagePackage(input, target, {
    lock,
    now,
    flags: { otlpUrlEnabled: 'false' },
  });
  expect(target).toHaveBeenCalledWith(
    expect.objectContaining({ deployment: expect.objectContaining({ strategy: 'ssm' }) }),
  );
  const updated = parseManifest(readFileSync(join(output, candidate.candidate.manifestKey)));
  expect(updated.eligible).toEqual({ main: true, a: false, b: false });
  expect(updated.predecessor).toBe('r0041');
  expect(updated.routes.map((r) => r.role)).toEqual(['main']);
});

it('rejects conflicting plan, application and publisher settings before opening a store', async () => {
  const { input, plan, put, lock, now, target } = fixture('msk');
  put('plan.json', JSON.stringify({ ...plan, flags: { otlpUrlEnabled: 'true' } }));
  for (const options of [
    { flags: { otlpUrlEnabled: 'false' } },
    { context: { otlpUrlEnabled: 'false' } },
    { flags: { otlpHeadersEnabled: 'false' }, context: { otlpHeadersEnabled: 'true' } },
    { flags: { strategy: 'ssm' }, context: { strategy: 'instance-refresh' } },
    { flags: { strategy: 'bootstrap' } },
    { flags: { strategy: 'ssm' } },
  ])
    await expect(stagePackage(input, target, { lock, now, ...options })).rejects.toThrow();
  expect(target).not.toHaveBeenCalled();
});

it('previews the reviewed release plan without looking up a publisher, reading assets or printing references', async () => {
  const { input, source, put, target } = fixture('ebs');
  const { stageCommand } = await import('../../tools/stage-release.js');
  const active = {
    revision: 'r0041',
    manifestKey: 'releases/r0041/manifest.json',
    versionId: 'synthetic',
    sha256: '1'.repeat(64),
  };
  const plan = {
    schemaVersion: 1,
    revision: 'r0042',
    expectedRevision: 'r0041',
    active,
    trust: {},
  };
  put('plan.json', JSON.stringify(plan));
  const args = [input, '--preview', '--otlp-url-enabled=false', '--strategy=ssm'];
  await expect(stageCommand(args)).rejects.toThrow();
  put('active.yaml', source);
  const preview = await stageCommand(args);
  expect(preview).toEqual({
    mode: 'preview',
    revision: 'r0042',
    expectedRevision: 'r0041',
    eligible: { main: true, a: false, b: true },
    strategy: 'ssm',
  });
  expect(() => registrationSchema.parse(preview)).toThrow();
  put('plan.json', JSON.stringify({ ...plan, expectedRevision: 'r0040' }));
  await expect(stageCommand(args)).rejects.toThrow();
  put('plan.json', JSON.stringify({ ...plan, flags: { otlpUrlEnabled: 'true' } }));
  await expect(stageCommand(args)).rejects.toThrow(/conflict/);
  expect(target).not.toHaveBeenCalled();
});
