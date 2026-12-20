import { expect, it } from 'vitest';
import { growthTarget, checkBudget, verifyGeometry, changeState } from '../../automation/growth.js';
const GiB = 1024 ** 3;
const input = {
  size: 343,
  ceiling: 700,
  used: 239.4 * GiB,
  bytesPerSecond: (65.8125 * GiB) / 86400,
  reserve: 8 * GiB,
};
it('requests one 515 GiB step and pages on insufficient room for the following step', () => {
  expect(growthTarget(input)).toEqual({
    target: 515,
    forecast: 314,
    clipped: false,
    next: 773,
    capped: true,
  });
  expect(() => growthTarget({ ...input, size: 515 })).toThrow('WAL_CAP');
  expect(growthTarget({ ...input, bytesPerSecond: GiB / 60 })).toMatchObject({
    target: 700,
    clipped: true,
  });
  expect(() => growthTarget({ ...input, reserve: -1 })).toThrow();
});
it('counts the rolling 24 hours and checks both regional quotas without a fixed cooldown', () => {
  const state = {
    size: 343,
    target: 515,
    now: 100000,
    history: [1, 30000, 60000, 99999],
    totalGiB: 1000,
    storageQuotaGiB: 1200,
    modifyingGiB: 10,
    modificationQuotaGiB: 530,
  };
  expect(() => checkBudget(state)).not.toThrow();
  expect(() => checkBudget({ ...state, history: [15000, ...state.history] })).toThrow(
    'MODIFICATION_BUDGET',
  );
  expect(() => checkBudget({ ...state, storageQuotaGiB: 1100 })).toThrow('REGIONAL_QUOTA');
  expect(() => checkBudget({ ...state, modificationQuotaGiB: 520 })).toThrow('REGIONAL_QUOTA');
});
it('adopts only an exact observed modification and requires real filesystem capacity', () => {
  const change = {
    VolumeId: 'vol-1234567890abcdef0',
    OriginalSize: 343,
    TargetSize: 515,
    StartTime: new Date(101000),
    ModificationState: 'optimizing' as const,
  };
  expect(changeState(change, change.VolumeId, 343, 515, 100)).toBe('usable');
  expect(
    changeState({ ...change, ModificationState: 'completed' }, change.VolumeId, 343, 515, 100),
  ).toBe('completed');
  expect(changeState(undefined, change.VolumeId, 343, 515, 100)).toBe('waiting');
  expect(() => changeState(change, change.VolumeId, 343, 600, 100)).toThrow(
    'MODIFICATION_CONFLICT',
  );
  const result = {
    blockSize: 4096,
    blocks: (514 * GiB) / 4096,
    freeBytes: 200 * GiB,
    deviceBytes: 515 * GiB,
  };
  expect(() => verifyGeometry(515, 342 * GiB, result)).not.toThrow();
  expect(() => verifyGeometry(515, 342 * GiB, { ...result, blocks: (342 * GiB) / 4096 })).toThrow();
});
