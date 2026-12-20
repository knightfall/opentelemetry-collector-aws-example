import { expect, it } from 'vitest';
import {
  verifyTransition,
  confirmedPointer,
  planRevision,
  projectWindow,
} from '../../lib/releases/promote.js';
const release = (revision: string) => ({
  revision,
  manifestKey: 'releases/' + revision + '/manifest.json',
  versionId: 'v1',
  sha256: 'a'.repeat(64),
});
const previous = { manifest: release('r0041'), version: 15 };
const target = release('r0042');
it('adopts only the exact next parameter version and immutable candidate', () => {
  expect(confirmedPointer(previous, target, { manifest: target, version: 16 })).toEqual(16);
  expect(confirmedPointer(null, target, { manifest: target, version: 1 }, '1')).toEqual(1);
  expect(confirmedPointer(previous, target, previous)).toBeNull();
  for (const observed of [
    { manifest: target, version: 18 },
    { manifest: { ...target, versionId: 'old' }, version: 16 },
    { manifest: release('r0043'), version: 16 },
    null,
  ])
    expect(() => confirmedPointer(previous, target, observed)).toThrow();
  expect(() =>
    confirmedPointer(previous, target, { manifest: target, version: 16 }, '17'),
  ).toThrow();
});
it('fences the current revision including the original parameter version', () => {
  expect(() => verifyTransition(previous, previous, 'r0041')).not.toThrow();
  expect(() => verifyTransition(previous, { ...previous, version: 17 }, 'r0041')).toThrow();
  expect(() => verifyTransition(previous, previous, 'r0040')).toThrow();
  expect(() => verifyTransition(null, previous, null)).toThrow();
});
it('changes MSK egress before the ingress flags and preserves disabled routes through the fence', () => {
  const before = {
    routeGeneration: 7,
    allowed: ['main', 'a'] as const,
    ingress: ['main', 'a'] as const,
    phase: 'OPEN' as const,
  };
  const next = planRevision('msk', before, ['main', 'b']);
  expect(next.disabled).toEqual(['a']);
  expect(next.first).toEqual({
    ...before,
    allowed: ['main', 'b'],
    phase: 'CLOSING',
    routeGeneration: 8,
  });
  expect(next.final).toEqual({
    ...next.first,
    phase: 'OPEN',
    ingress: ['main', 'b'],
    routeGeneration: 9,
  });
  expect(planRevision('ebs', before, ['main', 'b']).final.routeGeneration).toBe(8);
  expect(() => planRevision('msk', before, ['b'])).toThrow();
});
it('rejects a rollout too large for a single bounded child, including compensation and operation count', () => {
  expect(projectWindow('ssm', 3, true).duration).toBeLessThan(24 * 3600);
  expect(() => projectWindow('instance-refresh', 40, false)).toThrow();
  expect(() => projectWindow('ssm', 0, true)).toThrow();
});
