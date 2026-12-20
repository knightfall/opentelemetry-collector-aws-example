import { describe, expect, it } from 'vitest';
import { preflight, signed } from '../../tools/sandbox-plan.js';
import { fixture, signApproval } from '../sandbox/fixture.js';

describe.each(['ebs', 'msk'] as const)('offline V18 %s guards', (mode) => {
  it('accepts only the independent signature and an exact protected environment', () => {
    const { plan, context, key } = fixture(mode);
    const approved = signApproval(plan);
    expect(signed(approved, key)).toEqual(plan);
    expect(() => signed({ ...approved, data: { ...plan, account: '999999999999' } }, key)).toThrow(
      /signature/,
    );
    expect(() => signed(undefined, key)).toThrow(/approval/);
    expect(preflight(plan, context)).toEqual(plan);
    for (const mismatch of [
      { account: '999999999999' },
      { region: 'us-east-1' },
      { commit: 'a'.repeat(40) },
      { environment: 'pull-request' },
      { repository: 'other/example' },
      { deploymentId: 'other' },
      { auditRole: 'arn:aws:iam::111122223333:role/admin' },
      { now: Date.parse(plan.expiresAt) },
    ])
      expect(() => preflight(plan, { ...context, ...mismatch })).toThrow();
  });
  it('rejects missing, foreign, over-budget and incomplete plans without any credentials', () => {
    const { plan, context } = fixture(mode);
    for (const invalid of [
      undefined,
      { ...plan, owner: '' },
      { ...plan, cleanupOwner: '' },
      { ...plan, approvedBy: '' },
      { ...plan, stopper: undefined },
      { ...plan, environment: 'production' },
      { ...plan, privateReceivers: false },
      { ...plan, charges: { ...plan.charges, maxCents: 1 } },
      { ...plan, charges: { ...plan.charges, forecastCents: 0 } },
      { ...plan, checks: plan.checks.slice(1) },
      { ...plan, checks: plan.checks.map((x) => ({ ...x, selected: 0 })) },
      { ...plan, checks: plan.checks.map((x) => ({ ...x, status: 'blocked' })) },
      { ...plan, faults: [] },
      { ...plan, faults: [{ kind: 'retryable-sink', target: 'external' }] },
      { ...plan, quotas: { ...plan.quotas, regionalSupport: false } },
      { ...plan, cidrs: ['0.0.0.0/0'] },
      { ...plan, scenarios: [mode === 'ebs' ? 'V21' : 'V20'] },
    ])
      expect(() => preflight(invalid, context)).toThrow();
  });
});
