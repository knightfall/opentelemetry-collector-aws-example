import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { parse, stringify } from 'yaml';
import { renderCollector } from '../../collector/render/index.js';
import { ebsEvidence, mskEvidence } from '../../examples/capacity.js';
import { calculateCapacity } from '../../lib/configuration/capacity.js';
import { resolveConfig } from '../../lib/configuration/resolve.js';
import { configurationJsonSchema, type Settings } from '../../lib/configuration/schema.js';

const fixture = (mode = 'ebs') =>
  readFileSync(new URL('../../examples/' + mode + '.yaml', import.meta.url), 'utf8');

describe.each(['ebs', 'msk'] as const)('%s effective settings', (mode) => {
  const yaml = fixture(mode);
  it.each([
    ['true', 'true'],
    ['true', 'false'],
    ['false', 'true'],
    ['false', 'false'],
  ] as const)(
    'resolves A=%s and B=%s identically on both paths',
    (otlpUrlEnabled, otlpHeadersEnabled) => {
      const switches = { otlpUrlEnabled, otlpHeadersEnabled };
      const file = resolveConfig(yaml, { context: switches });
      const published = resolveConfig(yaml, {
        flags: { ...switches, strategy: 'ssm' },
        active: { revision: 'r0041', settings: resolveConfig(yaml) },
        expectedRevision: 'r0041',
      });
      expect(file.deployment.strategy).toBe('instance-refresh');
      expect(published.deployment.strategy).toBe('ssm');
      expect(file.exporters).toEqual(published.exporters);
      const graphs = (settings: Settings) => {
        const { buffer } = calculateCapacity(settings, mode === 'ebs' ? ebsEvidence : mskEvidence);
        if (mode === 'ebs') return [renderCollector(settings, { role: 'ingress', buffer })];
        const brokers = [1, 2, 3].map((n) => 'b-' + n + '.example.invalid:9098');
        return (['ingress', 'egress'] as const).map((role) =>
          renderCollector(settings, { role, buffer, brokers }),
        );
      };
      expect(graphs(file)).toEqual(graphs(published));
      expect(file.exporters.otlpUrl?.enabled).toBe(otlpUrlEnabled === 'true');
      expect(file.exporters.otlpHeaders?.enabled).toBe(otlpHeadersEnabled === 'true');
    },
  );
  it('inherits committed switches and keeps pre-authorized references', () => {
    const settings = resolveConfig(yaml, { context: { otlpHeadersEnabled: 'false' } });
    const after = resolveConfig(yaml, {
      flags: { otlpUrlEnabled: 'false', strategy: 'ssm' },
      active: { revision: 'r0042', settings },
      expectedRevision: 'r0042',
    });
    expect(after.exporters.otlpHeaders).toMatchObject({
      enabled: false,
      destinationId: 'b-tenant-1',
    });
    expect(after.exporters.otlpUrl).toMatchObject({ enabled: false, parameterVersion: 7 });
  });
  it('rejects unreviewed changes and preserves the expected predecessor', () => {
    const active = { revision: 'r0042', settings: resolveConfig(yaml) };
    expect(() => resolveConfig(yaml, { active })).toThrow(/expectedRevision/);
    expect(() => resolveConfig(yaml, { active, expectedRevision: 'r0041' })).toThrow(
      /expectedRevision/,
    );
    expect(() =>
      resolveConfig(yaml.replace('m7i.large', 'm7i.xlarge'), {
        active,
        expectedRevision: 'r0042',
        flags: { strategy: 'ssm' },
      }),
    ).toThrow(/incompatible/);
    expect(() =>
      resolveConfig(yaml.replaceAll('a-tenant-1', 'different-tenant'), {
        active,
        expectedRevision: 'r0042',
      }),
    ).toThrow(/destinationId/);
    expect(() => resolveConfig(yaml, { live: true })).toThrow(/measurementRef/);
  });
});

it.each(['no', '0', 'False', '', ' true', '1'])(
  'rejects nonliteral override %j',
  (otlpUrlEnabled) => {
    expect(() => resolveConfig(fixture(), { flags: { otlpUrlEnabled } })).toThrow(/otlpUrlEnabled/);
  },
);

it('rejects conflicting sources and unexpected or duplicate YAML keys without echoing values', () => {
  expect(() =>
    resolveConfig(fixture(), {
      flags: { otlpUrlEnabled: 'true' },
      context: { otlpUrlEnabled: 'false' },
    }),
  ).toThrow(/conflict/);
  for (const text of [
    'schemaVersion: 1',
    'exporters: {}',
    'token: fake-do-not-print',
    'a: &a [*a]',
  ]) {
    const attempt = () => resolveConfig(fixture() + '\n' + text);
    expect(attempt).toThrow();
    expect(attempt).not.toThrow(/fake-do-not-print/);
  }
  expect(configurationJsonSchema().$schema).toContain('json-schema');
});

it.each(['ebs', 'msk'])(
  'allows main-only %s deployment and rejects an ungranted override',
  (mode) => {
    const settings = parse(fixture(mode)) as Settings;
    delete settings.exporters.otlpHeaders;
    delete settings.exporters.otlpUrl;
    settings.routes = settings.routes.filter((r) => r.role === 'main');
    const yaml = stringify(settings);
    expect(resolveConfig(yaml).exporters.otlpUrl).toBeUndefined();
    expect(() => resolveConfig(yaml, { flags: { otlpUrlEnabled: 'true' } })).toThrow(
      /GRANT_REQUIRED/,
    );
  },
);

it.each(['instance-refresh', 'ssm'] as const)(
  'keeps MSK destination groups fixed while allowing eligibility changes via %s',
  (strategy) => {
    const input = parse(fixture('msk')) as Settings;
    delete input.exporters.otlpHeaders;
    input.routes = input.routes.filter((route) => route.role !== 'b');
    const withUrl = stringify(input);
    delete input.exporters.otlpUrl;
    input.routes = input.routes.filter((route) => route.role === 'main');
    const active = { revision: 'r0041', settings: resolveConfig(stringify(input)) };
    const request = { expectedRevision: active.revision, flags: { strategy } };
    expect(() => resolveConfig(withUrl, { ...request, active })).toThrow(/MSK destination/);
    const parked = resolveConfig(withUrl, { flags: { otlpUrlEnabled: 'false' } });
    const result = resolveConfig(withUrl, {
      ...request,
      active: { ...active, settings: parked },
      flags: { strategy, otlpUrlEnabled: 'true' },
    });
    expect(result.exporters.otlpUrl?.enabled).toBe(true);
  },
);

it('requires egress capacity to fit one observed group and its available partitions', () => {
  const input = parse(fixture('msk')) as Extract<Settings, { durability: 'msk' }>;
  input.egress.max = 128;
  input.msk.partitionsPerSignal = 256;
  expect(resolveConfig(stringify(input))).toMatchObject({ egress: { max: 128 } });
  input.egress.max = 129;
  expect(() => resolveConfig(stringify(input))).toThrow();
  input.egress.max = 128;
  input.msk.partitionsPerSignal = 127;
  expect(() => resolveConfig(stringify(input))).toThrow();
});

it('bounds MSK settings by the largest observable topic', () => {
  const settings = (partitions: number) =>
    resolveConfig(
      fixture('msk').replace('partitionsPerSignal: 12', 'partitionsPerSignal: ' + partitions),
    );
  expect(settings(256)).toMatchObject({ msk: { partitionsPerSignal: 256 } });
  expect(() => settings(257)).toThrow();
});

it.each([
  ['durability: ebs', 'durability: msk'],
  ['measurementRef: fixture-only', 'measurementRef: '],
  ['outageHours: 24', 'outageHours: -1'],
  ['enabled: true', 'enabled: no'],
  ['headersSecretArn:', 'token:'],
  ['parameterVersion: 7', 'parameterVersion: 0'],
  ['endpoint: https://headers.', 'endpoint: https://user:fake@headers.'],
  ['endpoint: tcp://clickhouse.', 'endpoint: http://clickhouse.'],
  ['trust: system', 'trustBundleRef: unreviewed'],
  ['desired: 3', 'desired: 6'],
  [
    'arn:aws:secretsmanager:ap-southeast-2:111122223333:',
    'arn:aws:secretsmanager:ap-southeast-2:111122223334:',
  ],
  ['role: b', 'role: a'],
])('rejects invalid settings at %s', (before, after) => {
  expect(() => resolveConfig(fixture().replace(before, after))).toThrow();
});

import { projectEnvironment, type DeploymentInventory } from '../../lib/configuration/project.js';
import { exampleEnvironment } from '../../bin/fixtures.js';

it.each(['ebs', 'msk'] as const)(
  'projects %s grants without leaking selectors or mutable switches',
  (mode) => {
    const settings = resolveConfig(fixture(mode), { flags: { otlpUrlEnabled: 'false' } });
    const environment = exampleEnvironment(mode);
    const inventory: DeploymentInventory = {
      phase: 'foundations',
      release: null,
      rollbackRevision: null,
      host: { amiId: environment.host.amiId, templateGeneration: 1, acceptedTemplate: null },
      ...(mode === 'msk' && {
        egress: { amiId: environment.host.amiId, templateGeneration: 2, acceptedTemplate: null },
      }),
    };
    const projected = projectEnvironment(settings, environment, inventory);
    const qualification = {
      key: 'proof/qualified.json',
      versionId: 'version-1',
      sha256: '3'.repeat(64),
    };
    expect(
      projectEnvironment(settings, environment, { ...inventory, qualification }).qualification,
    ).toEqual(qualification);
    expect(() =>
      projectEnvironment(settings, environment, {
        ...inventory,
        qualification: { ...qualification, versionId: 'latest' },
      }),
    ).toThrow();
    expect(projected.grants.url?.parameterName).toBe('/otel/example/otlp-url');
    expect(projected.listener).not.toHaveProperty('tlsSecretVersionId');
    expect(projected).not.toHaveProperty('exporters');
    expect(projected).toMatchObject({ host: { templateGeneration: 1 }, release: null });
    if (mode === 'msk') expect(projected.egress?.templateGeneration).toBe(2);
    expect(() =>
      projectEnvironment(settings, environment, { ...inventory, phase: 'serving' }),
    ).toThrow();
  },
);
