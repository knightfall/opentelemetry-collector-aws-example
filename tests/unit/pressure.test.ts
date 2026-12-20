import { expect, it } from 'vitest';
import { evaluatePressure, type DiskSample } from '../../automation/evaluatePressure.js';
const now = 200000;
function points(first: number, last = first): DiskSample[] {
  return Array.from({ length: 16 }, (_, n) => {
    const usedPercent = first + ((last - first) * n) / 15;
    const total = 100 * 1024 ** 3;
    return {
      identity: 'one',
      time: now - 60 * (15 - n),
      usedPercent,
      total,
      free: Math.round((total * (100 - usedPercent)) / 100),
    };
  });
}
it('calculates independent utilization and runway triggers and warns on missing trend', () => {
  expect(evaluatePressure(points(59), 'one', now)).toMatchObject({
    trigger: false,
    severity: 'OK',
    runway: null,
    trend: 'flat',
  });
  expect(evaluatePressure(points(60), 'one', now).severity).toBe('WARNING');
  expect(evaluatePressure(points(70), 'one', now)).toMatchObject({
    trigger: true,
    reason: 'UTILIZATION',
  });
  expect(evaluatePressure(points(85), 'one', now)).toMatchObject({
    trigger: true,
    severity: 'CRITICAL',
  });
  expect(evaluatePressure(points(45, 50), 'one', now)).toMatchObject({
    trigger: true,
    reason: 'FORECAST',
    runway: 9000,
  });
  expect(evaluatePressure(points(65, 64), 'one', now)).toMatchObject({
    trigger: false,
    runway: null,
  });
  expect(evaluatePressure(points(69).slice(-3), 'one', now)).toMatchObject({
    trigger: false,
    trend: 'unknown',
  });
  expect(evaluatePressure(points(70).slice(-3), 'one', now)).toMatchObject({
    trigger: true,
    trend: 'unknown',
  });
});
it('does not combine stale data, a changed attachment, a missing minute, or an XFS resize', () => {
  expect(() => evaluatePressure(points(90), 'two', now)).toThrow('DISK_IDENTITY');
  expect(() => evaluatePressure(points(90), 'one', now + 181)).toThrow('DISK_STALE');
  const gap = points(60, 75);
  gap.splice(-2, 1);
  expect(evaluatePressure(gap, 'one', now)).toMatchObject({ trigger: false, trend: 'unknown' });
  const next = points(60, 65);
  next[0]!.total *= 2;
  expect(evaluatePressure(next, 'one', now)).toMatchObject({ trigger: false, trend: 'unknown' });
});
