import { expect, it } from 'vitest';
import { fixture, fixtureDigest } from './fixture.js';
import { checkTerms, requiredChecks, reconcile, transition } from '../../tools/sandbox-stages.js';
import { fingerprint } from '../../tools/sandbox-plan.js';

it('blocks skipped, duplicate, post-terminal, or out-of-mode steps', () => {
  const { plan } = fixture();
  expect(transition(plan, [], 'start')).toBe('start');
  expect(transition(plan, ['start'], 'abort')).toBe('abort');
  for (const next of ['finish', 'V20', 'V21', 'start'] as const)
    expect(() => transition(plan, ['start'], next)).toThrow();
  expect(() => transition(plan, ['start', 'ready', 'abort'], 'finish')).toThrow();
  expect(() => transition(plan, ['start', 'ready', 'V19'], 'V19')).toThrow();
  expect(transition(plan, ['start', 'ready', 'V19', 'V20'], 'finish')).toBe('finish');
});

it('preserves incomplete evidence and unapproved effects as unresolved', () => {
  const { plan } = fixture();
  const results = requiredChecks(plan, 'V20').map((name) => ({
    name,
    status: 'passed' as const,
    sha256: fixtureDigest,
  }));
  expect(checkTerms(plan, 'V20', results, plan.faults.slice(0, 3).map(fingerprint))).toEqual([]);
  expect(checkTerms(plan, 'V20', results.slice(1), [])).toContain(results[0]!.name);
  expect(checkTerms(plan, 'V20', results, ['0'.repeat(64)])).toContain('unapproved-fault');
  expect(
    checkTerms(
      plan,
      'V20',
      results.map((r) => ({ ...r, status: 'blocked' })),
      [],
    ),
  ).toContain(results[0]!.name);
});

it('requires an authorized owner, budget and disposal date per retained dependency', () => {
  const { plan, context } = fixture();
  const baseline = { id: 'c'.repeat(64), kind: 'endpoints' as const };
  const key = { id: 'd'.repeat(64), kind: 'keys' as const };
  const copy = { id: 'e'.repeat(64), kind: 'snapshots' as const };
  const history = [[baseline], [baseline, key, copy]];
  const removal = { id: copy.id, proof: fixtureDigest };
  const hold = {
    id: key.id,
    owner: plan.cleanupOwner,
    reason: 'snapshot-lock',
    costCents: 500,
    disposeAfter: '2027-02-01T00:00:00Z',
    authorization: fixtureDigest,
  };
  const current = [baseline, key];
  expect(reconcile(plan, context.now, history, current, [hold], [removal])).toEqual([]);
  expect(reconcile(plan, context.now, history, current, [], [])).toEqual(
    expect.arrayContaining(['unowned-resource', 'missing-removal-proof']),
  );
  expect(reconcile(plan, context.now, history, [key], [hold], [removal])).toContain(
    'baseline-changed',
  );
  expect(
    reconcile(plan, context.now, history, current, [{ ...hold, costCents: 999999 }], [removal]),
  ).toContain('retention-over-budget');
  expect(
    reconcile(
      plan,
      context.now,
      history,
      current,
      [{ ...hold, disposeAfter: '2025-01-01T00:00:00Z' }],
      [removal],
    ),
  ).toContain('invalid-hold');
});

it.each(['ebs', 'msk'] as const)(
  'requires the exact approved %s fault types for each exercise',
  (mode) => {
    const { plan } = fixture(mode);
    const stage = mode === 'ebs' ? 'V20' : 'V21';
    const results = requiredChecks(plan, stage).map((name) => ({
      name,
      status: 'passed' as const,
      sha256: fixtureDigest,
    }));
    const faults = plan.faults.map(fingerprint);
    expect(checkTerms(plan, stage, results, [faults[1]!])).toContain('missing-fault-evidence');
    expect(checkTerms(plan, stage, results, faults.slice(0, 3))).toEqual([]);
    const v19 = requiredChecks(plan, 'V19').map((name) => ({
      name,
      status: 'passed' as const,
      sha256: fixtureDigest,
    }));
    expect(checkTerms(plan, 'V19', v19, faults.slice(3))).toEqual([]);
    expect(checkTerms(plan, 'V19', v19, [faults[0]!])).toContain('wrong-fault');
  },
);
