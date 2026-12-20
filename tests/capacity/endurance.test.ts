import { expect, it } from 'vitest';
import { enduranceReport, reconcileIds } from '../../tools/capacity-report.js';
import { trial } from './fixture.js';

it.each(['ebs', 'msk'] as const)(
  'keeps %s compressed runs separate from the 24 hour lower bound',
  (mode) => {
    const { profile, observed } = trial(mode);
    expect(enduranceReport(profile, observed)).toMatchObject({
      lowerBoundSeconds: 43200,
      outageSeconds: 120,
      recoverySeconds: 60,
      scope: 'accelerated',
      issues: [],
      missing: 0,
      duplicates: 0,
      rejected: 0,
      claim: 'unverified',
    });
  },
);
it('detects gaps even when duplicates exactly balance the missing count', () => {
  expect(
    reconcileIds(10, [
      [0, 4],
      [6, 10],
      [2, 4],
    ]),
  ).toEqual({ missing: 2, duplicates: 2, unexpected: 0 });
  expect(
    reconcileIds(3, [
      [0, 3],
      [4, 6],
    ]),
  ).toEqual({ missing: 0, duplicates: 0, unexpected: 2 });
});
it('records all failed conditions instead of dropping a late or over-budget run', () => {
  const { profile, observed } = trial('ebs', 1440);
  observed.samples.at(-1)!.at = '2026-01-02T12:01:00Z';
  observed.actualCostCents = profile.budgetCents;
  observed.samples[0]!.rejected = 4;
  observed.samples[2]!.queueFraction = 1;
  observed.variants[0]!.volumeIops = 8000;
  observed.deliveries[1]!.ranges = [[0, 20]];
  const report = enduranceReport(profile, observed);
  expect(report.issues).toEqual(
    expect.arrayContaining([
      'sample-gap',
      'cost',
      'admission',
      'logical-cap',
      'io-headroom',
      'missing-ids',
      'deadline',
    ]),
  );
  expect(report.claim).toBe('unverified');
  expect(report.missing).toBeGreaterThan(0);
});
it('requires the exact profile, materialized observations and complete per-channel ledgers', () => {
  const { profile, observed } = trial();
  expect(() => enduranceReport({ ...profile, runId: 'different' }, observed)).toThrow(/profile/);
  expect(() => enduranceReport(profile, { ...observed, samples: [] })).toThrow();
  observed.deliveries.pop();
  expect(enduranceReport(profile, observed).issues).toContain('ledger-coverage');
});

it('keeps simulated full-duration evidence unverified despite timely completion', () => {
  const { profile, observed } = trial('msk', 1440);
  observed.source = 'simulation';
  expect(enduranceReport(profile, observed)).toMatchObject({
    issues: [],
    claim: 'unverified',
    scope: 'simulation',
    outageSeconds: 86400,
    recoverySeconds: 43200,
  });
  observed.source = 'live';
  expect(enduranceReport(profile, observed).issues).toContain('unqualified-run');
});

it('rejects a fixture as an authorized cloud profile, including a forged live label', async () => {
  const { profile, observed } = trial();
  const { fixture } = await import('../sandbox/fixture.js');
  const { plan } = fixture();
  expect(() => enduranceReport(profile, observed, plan)).toThrow(/outside sandbox/);
});

it('preserves overload of a single worker and any stalled sink as separate failures', () => {
  const { profile, observed } = trial('msk');
  observed.variants[0]!.partitionP99Ms = 1000;
  observed.samples.at(-1)!.sinks[0]!.backlogBytes = 100;
  observed.samples.at(-1)!.healthyP99Ms = 2000;
  observed.variants[0]!.throttled = 1;
  expect(enduranceReport(profile, observed).issues).toEqual(
    expect.arrayContaining([
      'partition-headroom',
      'backlog-accounting',
      'unresolved-backlog',
      'healthy-sink-impact',
      'sink-pressure',
    ]),
  );
});

it.each(['ebs', 'msk'] as const)(
  'refuses %s underload despite matching bytes, IDs and campaign totals',
  (mode) => {
    const { profile, observed } = trial(mode);
    const [first, next] = observed.samples;
    const a = first!.counters;
    const b = next!.counters;
    a.receiver[0]!.requests--;
    b.receiver[0]!.requests++;
    first!.acceptedIds.metrics--;
    next!.acceptedIds.metrics++;
    if (a.backend.source === 'wal-admissions' && b.backend.source === 'wal-admissions') {
      a.backend.hosts[0]!.branches[0]!.admissions.logs--;
      b.backend.hosts[0]!.branches[0]!.admissions.logs++;
    }
    if (a.backend.source === 'kafka-appends' && b.backend.source === 'kafka-appends') {
      a.backend.records.traces--;
      b.backend.records.traces++;
    }
    expect(enduranceReport(profile, observed).issues).toEqual(
      expect.arrayContaining([
        'receiver-request-shape',
        'signal-gap',
        mode === 'ebs' ? 'wal-branch-rate' : 'kafka-record-rate',
      ]),
    );
  },
);
it('checks pre-batch WAL host, request and branch identity separately', () => {
  const { profile, observed } = trial();
  const b = observed.samples[0]!.counters.backend;
  if (b.source !== 'wal-admissions') throw new Error();
  b.hosts[1]!.id = b.hosts[0]!.id;
  b.hosts[1]!.requests.traces = 0;
  b.hosts[1]!.branches[1]!.role = 'main';
  const report = enduranceReport(profile, observed);
  expect(report.issues).toEqual(
    expect.arrayContaining(['wal-host-coverage', 'wal-host-rate', 'wal-branch-coverage']),
  );
});
it('cannot exchange a receiver shape or backend counter type for a matching ID count', () => {
  const { profile, observed } = trial('msk');
  const sample = observed.samples[0]!;
  sample.counters.backend = trial('ebs').observed.samples[0]!.counters.backend;
  sample.counters.receiver[0]!.bytes++;
  expect(enduranceReport(profile, observed).issues).toEqual(
    expect.arrayContaining(['receiver-request-shape', 'wrong-backend-counters']),
  );
  expect(() =>
    enduranceReport(profile, { ...observed, samples: [{ ...sample, counters: undefined }] }),
  ).toThrow();
});
it.each(['ebs', 'msk'] as const)(
  'refuses a signed %s profile that reduces operation counts',
  (mode) => {
    const { profile, observed } = trial(mode);
    profile.sender.requestsPerSecond = { logs: 1, metrics: 1, traces: 1 };
    expect(() => enduranceReport(profile, observed)).toThrow(/request/);
  },
);
