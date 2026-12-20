import { readFileSync } from 'node:fs';
import { App, Stage } from 'aws-cdk-lib';
import { expect, it } from 'vitest';
import {
  readReleaseContext,
  releasePreview,
  resolveCdkConfig,
  resolveConfig,
} from '../../lib/index.js';
import { examplePlan } from '../../bin/fixtures.js';

const source = readFileSync('examples/ebs.yaml', 'utf8');
const app = (context: Record<string, unknown> = {}) => new App({ autoSynth: false, context });
const desired = { otlpUrlEnabled: 'false', otlpHeadersEnabled: 'true', strategy: 'ssm' };
const switches = { eligible: { main: true, a: false, b: true }, strategy: 'ssm' };

it.each(['ebs', 'msk'] as const)(
  'builds the same offline %s grants across release switches in create and import mode',
  (mode) => {
    for (const network of ['create', 'import']) {
      const plan = examplePlan(app({ ...desired, durability: mode, network }));
      const initial = examplePlan(app({ durability: mode, network }));
      expect(plan.preview).toEqual(switches);
      expect(initial.preview).toEqual({
        eligible: { main: true, a: true, b: true },
        strategy: 'instance-refresh',
      });
      expect(plan.environment).toMatchObject({
        phase: 'foundations',
        release: null,
        network: { kind: network },
        buffer: { durability: mode },
      });
      if (network === 'create') expect(plan.environment).toEqual(initial.environment);
      const { network: _network, ...projected } = plan.environment;
      const { network: _other, ...same } = initial.environment;
      expect(projected).toEqual(same);
      expect(projected.grants.url).toBeDefined();
      expect(projected.grants.headers).toBeDefined();
      expect(projected).not.toHaveProperty('exporters');
    }
  },
);

it('reads just the release keys inherited from an existing CDK scope', () => {
  const scope = new Stage(app({ ...desired, anotherApplication: 'do-not-print' }), 'Embedded');
  expect(readReleaseContext(scope)).toEqual(desired);
  expect(releasePreview(resolveCdkConfig(scope, source))).toEqual(switches);
  expect(() =>
    resolveCdkConfig(scope, source, { context: { strategy: 'instance-refresh' } }),
  ).toThrow(/conflict/);
  expect(() => resolveCdkConfig(scope, source, { flags: { otlpUrlEnabled: 'true' } })).toThrow(
    /conflict/,
  );
  expect(() =>
    resolveCdkConfig(scope, source, { flags: { strategy: 'instance-refresh' } }),
  ).toThrow(/conflict/);
});

it.each([false, 0, null, '0', 'False', 'yes', 'false ', '', 'do-not-print'])(
  'requires literal CDK strings for %j',
  (otlpUrlEnabled) => {
    const attempt = () => resolveCdkConfig(app({ otlpUrlEnabled }), source);
    expect(attempt).toThrow(/otlpUrlEnabled/);
    expect(attempt).not.toThrow(/do-not-print/);
  },
);
it('rejects invalid example selectors before stack construction', () => {
  for (const input of [
    { network: 'external' },
    { durability: 'file' },
    { strategy: 'bootstrap' },
    { otlpHeadersEnabled: true },
    { otlpUrlEnabld: 'false' },
  ])
    expect(() => examplePlan(app(input))).toThrow();
});
it('preserves a previously disabled B, validates the active predecessor and applies only explicit changes', () => {
  const active = {
    revision: 'r0041',
    settings: resolveConfig(source, { flags: { otlpHeadersEnabled: 'false' } }),
  };
  const scope = app({ otlpUrlEnabled: 'false', strategy: 'ssm' });
  expect(
    releasePreview(resolveCdkConfig(scope, source, { active, expectedRevision: active.revision })),
  ).toEqual({ eligible: { main: true, a: false, b: false }, strategy: 'ssm' });
  expect(() => resolveCdkConfig(scope, source, { active })).toThrow(/expectedRevision/);
  expect(() => resolveCdkConfig(scope, source, { active, expectedRevision: 'r0042' })).toThrow(
    /expectedRevision/,
  );
  expect(() =>
    resolveCdkConfig(scope, source.replace('m7i.large', 'm7i.xlarge'), {
      active,
      expectedRevision: 'r0041',
    }),
  ).toThrow(/incompatible/);
});
