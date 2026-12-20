import { readFileSync } from 'node:fs';
import { expect, it } from 'vitest';
import { resolveConfig } from '../../lib/configuration/resolve.js';
import { decideReplay, readRouteHeaders } from '../../lib/releases/eligibility.js';
import { resolveRoutes } from '../../collector/render/routes.js';

const yaml = readFileSync(new URL('../../examples/ebs.yaml', import.meta.url), 'utf8');
it.each(['00', '01', '10', '11'])(
  'selects stable exporters for %s and omits off inputs',
  (code) => {
    const settings = resolveConfig(yaml, {
      flags: {
        otlpUrlEnabled: String(code[0] === '1'),
        otlpHeadersEnabled: String(code[1] === '1'),
      },
    });
    const state = resolveRoutes(settings, 'r0042');
    expect(state.variant).toBe(code);
    expect(state.headers).toEqual({ 'otelcol.route.a': code[0], 'otelcol.route.b': code[1] });
    expect(state.exporterIds.includes('otlp_http/a')).toBe(code[0] === '1');
    expect(state.exporterIds.includes('otlp_http/b')).toBe(code[1] === '1');
    expect(state.exporterIds[0]).toBe('clickhouse/main');
    expect(!!state.bindings.credentialRefs.a).toBe(code[0] === '1');
    expect(!!state.bindings.credentialRefs.b).toBe(code[1] === '1');
  },
);
it('persists r0042 exclusions through r0043 and rejects a changed backend identity', () => {
  const first = resolveRoutes(resolveConfig(yaml), 'r0041');
  const disabled = resolveRoutes(
    resolveConfig(yaml, { flags: { otlpUrlEnabled: 'false' } }),
    'r0042',
    first,
  );
  const next = resolveRoutes(resolveConfig(yaml), 'r0043', disabled);
  expect(disabled.parked).toEqual(['a']);
  expect(decideReplay('a', first, disabled)).toBe('PARK');
  expect(decideReplay('a', first, next)).toBe('DELIVER');
  expect(decideReplay('a', disabled, next)).toBe('EXCLUDE');
  expect(decideReplay('b', disabled, next)).toBe('DELIVER');
  expect(() =>
    resolveRoutes(resolveConfig(yaml.replaceAll('a-tenant-1', 'a-tenant-2')), 'r0043', disabled),
  ).toThrow();
});
it('validates the raw Kafka flags before normalizing client metadata', () => {
  const a = { key: 'otelcol.route.a', value: Buffer.from('0') };
  const b = { key: 'otelcol.route.b', value: Buffer.from('1') };
  expect(readRouteHeaders([a, b])).toEqual({ a: '0', b: '1' });
  for (const headers of [
    [a],
    [a, b, a],
    [a, b, { ...a, key: 'OTELCOL.route.A' }],
    [a, { ...b, value: Buffer.from('00') }],
    [a, b, { ...b, key: 'otelcol.offset' }],
    [a, { ...b, value: Buffer.from([0xb1]) }],
  ]) {
    expect(() => readRouteHeaders(headers)).toThrow();
  }
});
