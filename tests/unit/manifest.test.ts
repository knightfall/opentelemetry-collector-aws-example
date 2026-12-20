import { readFileSync } from 'node:fs';
import { expect, it } from 'vitest';
import { resolveConfig } from '../../lib/configuration/resolve.js';
import { renderEbs } from '../../collector/render/ebs.js';
import { ebsEvidence } from '../../examples/capacity.js';
import { calculateCapacity } from '../../lib/configuration/capacity.js';
import { COLLECTOR_LOCK, READER_TOOLCHAIN } from '../../lib/releases/collector-lock.js';
import {
  parseManifest,
  resolveBindings,
  sha256,
  type ObjectRef,
} from '../../lib/releases/manifest.js';
import { stageRelease, type ObjectStore } from '../../lib/releases/publish.js';
import {
  registerRelease,
  type RegistrationStore,
  type ReleaseRow,
} from '../../lib/releases/register.js';

const binary = Buffer.alloc(32);
binary.writeUInt32BE(0x7f454c46);
binary[4] = 2;
binary[5] = 1;
binary.writeUInt16LE(62, 18);
const lock = { ...COLLECTOR_LOCK, archiveSha256: sha256(binary) };
const file = (text: string) => {
  const bytes = Buffer.from(text);
  return { bytes, sha256: sha256(bytes) };
};
const fixtures = (mode: 'ebs' | 'msk' = 'ebs') => {
  const settings = resolveConfig(
    readFileSync(new URL('../../examples/' + mode + '.yaml', import.meta.url), 'utf8'),
    { context: { otlpUrlEnabled: 'false' } },
  );
  const template = file(
    mode === 'ebs'
      ? renderEbs(settings, calculateCapacity(settings, ebsEvidence).buffer)
      : 'service: {pipelines: {traces: {}, metrics: {}, logs: {}}}',
  );
  const artifacts = {
    archive: { bytes: binary, sha256: lock.archiveSha256 },
    renderer: file('renderer-v1'),
    forwarder: file('forwarder-v1'),
    schema: file('schema-v1'),
    packageLock: file('{"lockfileVersion":3,"packages":{"":{}}}'),
  };
  const reader = {
    ...artifacts.archive,
    version: '1.0.0',
    architecture: 'amd64' as const,
    goVersion: READER_TOOLCHAIN,
    sourceRevision: '19'.repeat(20),
    layout: 1,
  };
  const objects = new Map<string, Uint8Array>();
  const writes: string[] = [];
  const store: ObjectStore = {
    async put(key, bytes) {
      const versionId = 'v' + (objects.size + 1);
      writes.push(key);
      objects.set(key + ':' + versionId, Buffer.from(bytes));
      return versionId;
    },
    async get(ref) {
      const data = objects.get(ref.key + ':' + ref.versionId);
      if (!data) throw new Error('Missing exact version');
      return data;
    },
  };
  const plan = {
    settings,
    revision: 'r0042',
    predecessor: 'r0041',
    artifacts,
    trustBundles: { 'private-ca-v1': file('synthetic certificate') },
    templates: {
      ingress: template,
      ...(mode === 'msk' && {
        egress: { '00': template, '01': template, '10': template, '11': template },
      }),
    },
    ...(mode === 'ebs' && { offlineReader: reader }),
  };
  return { store, writes, objects, plan };
};

it('refuses an MSK release above the Kafka observer partition limit', async () => {
  const { plan, store } = fixtures('msk');
  const candidate = await stageRelease(plan, store, lock);
  const manifest = parseManifest(await store.get({ ...candidate, key: candidate.manifestKey }));
  const read = (partitions: number) =>
    parseManifest(
      Buffer.from(JSON.stringify({ ...manifest, storage: { ...manifest.storage, partitions } })),
    );
  expect(read(256).storage).toMatchObject({ partitions: 256 });
  expect(() => read(257)).toThrow(/manifest/);
});

it.each(['ebs', 'msk'] as const)(
  'stages %s manifest last, preserves old versions and omits parked selectors',
  async (mode) => {
    const { store, plan, writes } = fixtures(mode);
    const candidate = await stageRelease(plan, store, lock);
    expect(writes.at(-1)).toBe('releases/r0042/manifest.json');
    await store.put(candidate.manifestKey, Buffer.from('malformed'));
    const manifest = parseManifest(await store.get({ ...candidate, key: candidate.manifestKey }));
    expect(manifest.credentialVersions.a).toBeUndefined();
    expect(manifest.credentialRefs.b).toBe(plan.settings.exporters.otlpHeaders?.headersSecretArn);
    expect(manifest.destinations.a).toBe('a-tenant-1');
    if (mode === 'msk') {
      expect(resolveBindings(manifest, '11').credentialVersions.a).toBe(7);
      expect(resolveBindings(manifest, '00').credentialRefs.b).toBeUndefined();
    } else {
      expect(manifest.offlineReader?.layout).toBe(1);
      expect(JSON.stringify(manifest)).not.toContain('marker-Ver1Fy');
    }
  },
);

it('rejects corrupt input before upload and mismatched readback', async () => {
  const { store, plan, writes } = fixtures();
  const bad = {
    ...plan,
    artifacts: { ...plan.artifacts, schema: { ...file('ok'), bytes: Buffer.from('changed') } },
  };
  await expect(stageRelease(bad, store, lock)).rejects.toThrow(/digest/);
  expect(writes).toHaveLength(0);
  await expect(
    stageRelease(plan, { ...store, get: async () => Buffer.from('bad') }, lock),
  ).rejects.toThrow(/digest/);
  const unsafe = { ...plan, templates: { ingress: file('password: fake-do-not-print') } };
  await expect(stageRelease(unsafe, store, lock)).rejects.toThrow(/template/);
});

it('refuses inconsistent exporter sizes and a uniform cap below the headroom floor before staging', async () => {
  const { store, plan, writes } = fixtures();
  const graph = Buffer.from(plan.templates.ingress.bytes).toString();
  for (const altered of [
    graph.replace('36238786560', '36238786561'),
    graph.replaceAll('36238786560', '18119393280'),
    graph.replace('sizer: bytes', 'sizer: items'),
  ]) {
    await expect(
      stageRelease({ ...plan, templates: { ingress: file(altered) } }, store, lock),
    ).rejects.toThrow(/queue cap/);
  }
  expect(writes).toEqual([]);
});

it('requires independent approval, verifies each object, and returns the same receipt after promotion', async () => {
  const { store, plan, objects } = fixtures();
  const candidate = await stageRelease(plan, store, lock);
  const request = {
    schemaVersion: 1,
    deploymentId: 'example',
    expectedRevision: 'r0041',
    candidate,
  };
  const manifest = parseManifest(await store.get({ ...candidate, key: candidate.manifestKey }));
  const approval = {
    ...request,
    expiresAt: '2027-01-01T00:00:00Z',
    compatibility: manifest.compatibility,
    destinations: manifest.destinations,
    credentialsVerified: true,
    templatesValidated: true,
    guardsVerified: true,
    strategy: 'ssm',
  };
  let row: ReleaseRow | undefined;
  let predecessorLimit = 36238786560;
  let active: string | null = 'r0041';
  const db: RegistrationStore = {
    getRelease: async (rev) =>
      rev === 'r0041'
        ? {
            deploymentId: 'example',
            pk: 'RELEASE#example',
            sk: 'REV#r0041',
            candidate: { ...candidate, revision: rev },
            durability: 'ebs',
            eligible: ['main', 'a', 'b'],
            compatibility: manifest.compatibility,
            queueBytesPerSignal: predecessorLimit,
            destinations: manifest.destinations,
            credentialVersions: manifest.credentialVersions,
            credentialRefs: manifest.credentialRefs,
            strategy: 'bootstrap',
            approvalExpiresAt: 1798761600,
            expectedRevision: null,
          }
        : row,
    getApproval: async () => approval,
    activeRevision: async () => active,
    insert: async (record) => {
      if (row) return false;
      row = record;
      return true;
    },
  };
  const env = {
    deploymentId: 'example',
    mode: 'ebs' as const,
    now: Date.parse('2026-01-01T00:00:00Z'),
  };
  const register = () => registerRelease(request, env, store, db, lock);
  active = 'r0040';
  await expect(register()).rejects.toThrow(/predecessor/);
  active = 'r0041';
  predecessorLimit--;
  await expect(register()).rejects.toThrow(/predecessor/);
  predecessorLimit++;
  await expect(
    registerRelease(request, env, store, { ...db, getApproval: async () => null }, lock),
  ).rejects.toThrow(/approval/);
  const ref: ObjectRef = manifest.artifacts.schema;
  const key = ref.key + ':' + ref.versionId;
  const original = await store.get(ref);
  objects.set(key, Buffer.from('tampered'));
  await expect(register()).rejects.toThrow(/digest/);
  objects.set(key, original);
  const receipt = await register();
  expect(receipt.ledgerKey).toEqual({ pk: 'RELEASE#example', sk: 'REV#r0042' });
  expect(row).toMatchObject({
    eligible: ['main', 'b'],
    candidate,
    queueBytesPerSignal: 36238786560,
  });
  active = 'r0042';
  expect(await register()).toEqual(receipt);
  const other = await stageRelease(
    { ...plan, artifacts: { ...plan.artifacts, schema: file('changed') } },
    store,
    lock,
  );
  await expect(
    registerRelease({ ...request, candidate: other }, env, store, db, lock),
  ).rejects.toThrow(/conflict/);
});

import { submitApproval, requestRegistration } from '../../lib/releases/client.js';
import { strictJson } from '../../lib/releases/manifest.js';

it('checks independently uploaded review requests and rejects unverified receipts', async () => {
  const { store, plan } = fixtures();
  const candidate = await stageRelease(plan, store, lock);
  const manifest = parseManifest(await store.get({ ...candidate, key: candidate.manifestKey }));
  const request = {
    schemaVersion: 1,
    deploymentId: 'example',
    expectedRevision: 'r0041',
    candidate,
  };
  const review = {
    ...request,
    strategy: 'ssm',
    expiresAt: '2027-01-01T00:00:00Z',
    compatibility: manifest.compatibility,
    destinations: manifest.destinations,
    credentialsVerified: true,
    templatesValidated: true,
    guardsVerified: true,
  };
  const verified = await submitApproval(
    review,
    store,
    async (name, payload) => {
      expect(name).toBe('otel-example-approveRelease');
      return payload;
    },
    Date.parse('2026-11-01T00:00:00Z'),
  );
  expect(strictJson(await store.get(verified.approval))).toEqual(review);
  await expect(requestRegistration(request, async () => ({}))).rejects.toThrow(/receipt/);
  expect(() => strictJson(Buffer.from('{"a":1,"a":2}'))).toThrow();
});

it('rejects unsupported reader, mutable package references, cross-release keys and missing variants', async () => {
  const { store, plan, writes } = fixtures();
  await expect(
    stageRelease(
      { ...plan, offlineReader: { ...plan.offlineReader!, goVersion: 'wrong' } },
      store,
      lock,
    ),
  ).rejects.toThrow(/reader/);
  await expect(
    stageRelease(
      {
        ...plan,
        artifacts: {
          ...plan.artifacts,
          packageLock: file('{"lockfileVersion":3,"packages":{"":{},"x":{}}}'),
        },
      },
      store,
      lock,
    ),
  ).rejects.toThrow(/dependency/);
  expect(writes).toHaveLength(0);
  const msk = fixtures('msk');
  await expect(
    stageRelease({ ...msk.plan, templates: { ingress: plan.templates.ingress } }, store, lock),
  ).rejects.toThrow();
  const candidate = await stageRelease(plan, store, lock);
  const manifest = parseManifest(await store.get({ ...candidate, key: candidate.manifestKey }));
  manifest.templates.ingress.key = 'releases/r0041/ingress.yaml';
  expect(() => parseManifest(Buffer.from(JSON.stringify(manifest)))).toThrow(/scope/);
});

it('accepts npm bundled dependencies only under verified parent archives', async () => {
  const { store, plan } = fixtures();
  plan.artifacts.packageLock = file(readFileSync('package-lock.json', 'utf8'));
  await stageRelease(plan, store, lock);
  for (const path of ['node_modules/fake', 'node_modules/unknown/node_modules/fake']) {
    plan.artifacts.packageLock = file(
      JSON.stringify({
        lockfileVersion: 3,
        packages: { '': {}, [path]: { inBundle: true, version: '1.0.0' } },
      }),
    );
    await expect(stageRelease(plan, store, lock)).rejects.toThrow(/lock/);
  }
});

import { approvalSchema } from '../../lib/releases/register.js';
it('binds bootstrap offsets, numbered templates and the exact rollback predecessor to approval', async () => {
  const { plan, store } = fixtures('msk');
  const candidate = await stageRelease({ ...plan, predecessor: null }, store, lock);
  const manifest = parseManifest(await store.get({ ...candidate, key: candidate.manifestKey }));
  const request = { schemaVersion: 1, deploymentId: 'example', expectedRevision: null, candidate };
  const approval = {
    ...request,
    strategy: 'bootstrap',
    expiresAt: '2027-01-01T00:00:00Z',
    credentialsVerified: true,
    templatesValidated: true,
    guardsVerified: true,
    compatibility: manifest.compatibility,
    destinations: manifest.destinations,
    initialMsk: {
      key: 'approvals/offsets/first.json',
      versionId: 'version-1',
      sha256: '1'.repeat(64),
    },
    templates: {
      ingress: { id: 'lt-11111111111111111', version: 1 },
      egress: { id: 'lt-22222222222222222', version: 2 },
    },
  };
  const database: RegistrationStore = {
    activeRevision: async () => null,
    getRelease: async () => undefined,
    getApproval: async () => approval,
    insert: async (row) => {
      expect(row).toMatchObject({ initialMsk: approval.initialMsk, templates: approval.templates });
      return true;
    },
  };
  await registerRelease(
    request,
    { deploymentId: 'example', mode: 'msk', now: 1 },
    store,
    database,
    lock,
  );
  for (const invalid of [
    { rollbackRevision: 'r0041' },
    { initialMsk: { ...approval.initialMsk, key: 'approvals/wrong.json' } },
    { initialMsk: { ...approval.initialMsk, versionId: 'latest' } },
    { templates: { ingress: { ...approval.templates.ingress, version: '$Latest' } } },
  ]) {
    expect(approvalSchema.safeParse({ ...approval, ...invalid }).success).toBe(false);
  }
  const { initialMsk: _initial, ...upgrade } = approval;
  expect(
    approvalSchema.safeParse({
      ...upgrade,
      expectedRevision: 'r0041',
      rollbackRevision: 'r0041',
      strategy: 'instance-refresh',
    }).success,
  ).toBe(true);
});

import { vi } from 'vitest';
import * as recovery from '../../automation/recovery-approval.js';
import { handler as approve } from '../../automation/approveRelease.js';
it('dispatches recovery approval only to the dedicated recovery authority', async () => {
  const approval = { kind: 'recover', approvalId: 'manual' };
  const answer = { operationId: 'recovery', approvalId: 'manual', expiresAt: 100 };
  const identity = { invokedFunctionArn: 'synthetic' };
  const spy = vi.spyOn(recovery, 'approveRecovery').mockResolvedValue(answer);
  try {
    expect(await approve(approval, identity)).toEqual(answer);
    expect(spy).toHaveBeenCalledWith(approval, identity);
    await expect(approve({ kind: 'wrong' }, identity)).rejects.toThrow();
    expect(spy).toHaveBeenCalledOnce();
  } finally {
    spy.mockRestore();
  }
});
