import { expect, it } from 'vitest';
import { complete } from '../../tools/load-otlp.js';
import { trial } from './fixture.js';
import { fixture, signApproval, signObservation } from '../sandbox/fixture.js';
import { fingerprint } from '../../tools/sandbox-plan.js';
import { authorizeLoad, buildFrames, drive, heartbeat, markerBatch } from '../../tools/load.js';
import { countItems } from '../../collector/forwarder/protobuf.js';

it('accepts only complete bounded JSON probe replies with unique keys', () => {
  for (const reply of ['{}', '{"partialSuccess":{}}'])
    expect(complete(Buffer.from(reply), true)).toBe(true);
  const refusal = '{"partialSuccess":{"rejectedSpans":"1"}}';
  expect(complete(Buffer.from(refusal), true)).toBe(false);
  expect(() =>
    complete(Buffer.from(refusal.slice(0, -1) + ',"partialSuccess":{}}'), true),
  ).toThrow();
  expect(() => complete(Buffer.from(' '.repeat(4096) + '{}'), true)).toThrow();
});
function schedule(mode: 'ebs' | 'msk' = 'ebs') {
  const { plan, key, context } = fixture(mode);
  const { profile } = trial(mode);
  plan.scenarios = ['V22'];
  plan.capacityProfile = fingerprint(profile);
  plan.fqdn = profile.settings.listener.fqdn;
  plan.deploymentId = profile.settings.deploymentId;
  const prior = 'f'.repeat(64);
  const permit = {
    plan: fingerprint(plan),
    prior,
    profile: fingerprint(profile),
    fqdn: plan.fqdn,
    addresses: ['10.90.1.2', '10.90.2.3', '10.90.3.4'],
    wire: 'protobuf' as const,
    streams: 4,
    maxRequestBytes: 4 * 2 ** 20,
    startsAt: new Date(context.now + 2000).toISOString(),
    endsAt: new Date(context.now + 4000).toISOString(),
  };
  const approved = authorizeLoad(signApproval(permit), key, plan, prior, profile, context.now);
  return { plan, key, prior, permit, profile, approved, context };
}

it('rejects unsigned, stale, foreign and over-limit traffic without first connecting', () => {
  const { permit, plan, key, prior, profile, context } = schedule();
  for (const bad of [
    { ...permit, fqdn: 'other.invalid' },
    { ...permit, addresses: ['203.0.113.1', '10.90.2.3', '10.90.3.4'] },
    { ...permit, endsAt: plan.expiresAt },
    { ...permit, prior: '0'.repeat(64) },
    { ...permit, streams: 1_000_000 },
  ])
    expect(() =>
      authorizeLoad(signApproval(bad), key, plan, prior, profile, context.now),
    ).toThrow();
  expect(() =>
    authorizeLoad(signObservation(permit), key, plan, prior, profile, context.now),
  ).toThrow();
});
it('encodes a full second of bounded synthetic private traffic at the requested size', () => {
  const { plan, profile, approved, context } = schedule();
  const frames = buildFrames(plan, profile, approved);
  let bytes = 0;
  for (const frame of frames) {
    const batch = markerBatch(profile, approved, frame, context.now, 0);
    bytes += batch.length;
    expect(batch.length).toBe(frame.bytes);
    expect(countItems(frame.signal, batch)).toBe(
      frame.count * (frame.signal === 'metrics' ? 5 : 1),
    );
  }
  expect(bytes).toBe(profile.settings.sizing.measuredInputBytesPerSecond);
});
it('paces windows under an offline clock and cannot dispatch after the signed stop', async () => {
  const { approved, plan, profile } = schedule();
  const start = Date.parse(approved.startsAt),
    stop = Date.parse(approved.endsAt);
  const frames = buildFrames(plan, profile, approved);
  let now = start;
  const sent: number[] = [];
  const clock = {
    now: () => now,
    sleep: async (ms: number) => {
      now += ms;
    },
  };
  const driver = {
    clock,
    until: () => stop,
    send: async () => {
      sent.push(now);
    },
    record: () => {},
  };
  await drive(approved, frames, driver);
  expect(sent).toHaveLength(frames.length * 2);
  expect(sent[0]).toBe(start);
  expect(sent[frames.length]).toBe(start + 1000);
  expect(sent.at(-1)!).toBeLessThan(stop);
  now = start;
  await expect(
    drive(approved, frames, {
      ...driver,
      send: async () => {
        now = stop;
      },
    }),
  ).rejects.toThrow(/deadline/);
  now = start;
  await expect(drive(approved, frames, { ...driver, until: () => now })).rejects.toThrow(
    /deadline/,
  );
});
it('requires current independently signed spend and traffic permits', () => {
  const { approved, plan, context } = schedule();
  const state = {
    permit: fingerprint(approved),
    at: new Date(context.now).toISOString(),
    until: new Date(context.now + 10000).toISOString(),
    active: true,
    watcher: true,
    spentCents: 100,
    remainingCents: 5000,
    resourcesWithinCaps: true,
    admissionHealthy: true,
  };
  expect(heartbeat(signObservation(state), plan, approved, context.now)).toBe(
    Date.parse(state.until),
  );
  for (const change of [
    { watcher: false },
    { spentCents: 50000 },
    { active: false },
    { resourcesWithinCaps: false },
    { until: state.at },
  ])
    expect(() =>
      heartbeat(signObservation({ ...state, ...change }), plan, approved, context.now),
    ).toThrow();
});

it('rejects a rewritten, interrupted or incomplete sender ledger', async () => {
  const { validateSender } = await import('../../tools/load-evidence.js');
  const { approved, plan, profile } = schedule();
  const frames = buildFrames(plan, profile, approved);
  const first = Date.parse(approved.startsAt);
  const header = { plan: fingerprint(plan), permit: fingerprint(approved), frames };
  const rows = [0, 1].map((second) => ({
    second,
    at: new Date(first + second * 1000 + 990).toISOString(),
    accepted: [[0, frames.length]],
    status: 'complete',
  }));
  const observation = {
    startedAt: approved.startsAt,
    finishedAt: approved.endsAt,
    offeredBytes: 2 * 2 ** 20,
    counts: { traces: 120, metrics: 120, logs: 120 },
    receiverRequests: { traces: 10, metrics: 10, logs: 10 },
    walAdmissions: { traces: 30, metrics: 30, logs: 30 },
    kafkaRecords: { traces: 0, metrics: 0, logs: 0 },
    issues: [],
  };
  const ledger = (records: unknown[]) =>
    Buffer.from([header, ...records].map((r) => JSON.stringify(r)).join('\n') + '\n');
  expect(() => validateSender(plan, profile, approved, ledger(rows), observation)).not.toThrow();
  for (const mismatch of [
    { issues: ['wal-host-rate'] },
    { receiverRequests: { ...observation.receiverRequests, logs: 2 } },
    { walAdmissions: { ...observation.walAdmissions, metrics: 29 } },
  ])
    expect(() =>
      validateSender(plan, profile, approved, ledger(rows), { ...observation, ...mismatch }),
    ).toThrow();
  for (const bad of [
    rows.slice(1),
    [rows[0], rows[0]],
    [rows[0], { ...rows[1], status: 'interrupted' }],
    [rows[0], { ...rows[1], accepted: [1, 2, 2] }],
    [rows[0], { ...rows[1], accepted: [[0, frames.length - 1]] }],
  ])
    expect(() => validateSender(plan, profile, approved, ledger(bad), observation)).toThrow();
});

it.each(['ebs', 'msk'] as const)('sustains %s request pressure even with a 4 MiB cap', (mode) => {
  const { plan, profile, approved } = schedule(mode);
  const frames = buildFrames(plan, profile, approved);
  const perSignal = mode === 'ebs' ? 5 : 300;
  const perSignalIds = mode === 'ebs' ? 60 : 300;
  expect(frames.length).toEqual(3 * perSignal);
  for (const signal of ['traces', 'metrics', 'logs'] as const) {
    const group = frames.filter((f) => f.signal === signal);
    expect(group).toHaveLength(perSignal);
    expect(group.every((f) => f.count === perSignalIds / perSignal)).toBe(true);
    expect(group.reduce((n, f) => n + f.count, 0)).toBe(perSignalIds);
  }
  plan.quotas.maxRequestsPerSecond = frames.length - 1;
  expect(() => buildFrames(plan, profile, approved)).toThrow();
});

it.each(['ebs', 'msk'] as const)(
  'binds independent %s counters to this permit and this outage target',
  async (mode) => {
    const { validateCounters, counterProjection } = await import('../../tools/load-evidence.js');
    const { approved, plan, profile } = schedule(mode);
    const { observed } = trial(mode);
    const { receiver, backend } = counterProjection(approved, observed);
    const checks = [
      { name: 'measured-profile', sha256: plan.capacityProfile! },
      { name: 'receiver-counters', sha256: fingerprint(receiver) },
      { name: backend.source, sha256: fingerprint(backend) },
    ];
    const faults = [fingerprint({ kind: 'retryable-sink', target: 'a' })];
    expect(() => validateCounters(plan, profile, approved, observed, checks, faults)).not.toThrow();
    for (const invalid of [
      checks.slice(0, 2),
      checks.map((r) => ({ ...r, sha256: '1'.repeat(64) })),
    ])
      expect(() => validateCounters(plan, profile, approved, observed, invalid, faults)).toThrow();
    expect(() => validateCounters(plan, profile, approved, observed, checks, [])).toThrow();
    expect(() =>
      validateCounters(plan, profile, { ...approved, streams: 10 }, observed, checks, faults),
    ).toThrow();
    observed.samples[0]!.counters.receiver[0]!.requests--;
    expect(() => validateCounters(plan, profile, approved, observed, checks, faults)).toThrow();
  },
);

it('rejects a heartbeat whose projection exceeds the profile or rewinds observed spend', () => {
  const { approved, plan, context } = schedule();
  const state = signObservation({
    permit: fingerprint(approved),
    at: new Date(context.now).toISOString(),
    until: new Date(context.now + 10000).toISOString(),
    active: true,
    watcher: true,
    resourcesWithinCaps: true,
    admissionHealthy: true,
    spentCents: 100,
    remainingCents: 5000,
  });
  expect(() =>
    heartbeat(state, plan, approved, context.now, { budgetCents: 5000, spentCents: 0, at: 0 }),
  ).toThrow();
  expect(() =>
    heartbeat(state, plan, approved, context.now, {
      budgetCents: 10000,
      spentCents: 150,
      at: context.now,
    }),
  ).toThrow();
});

it('refuses unobserved, stale, overloaded, or foreign starting storage before dispatch', async () => {
  const { validateBaseline } = await import('../../tools/load.js');
  const { profile, approved, plan, context } = schedule();
  if (profile.measurements.durability !== 'ebs') throw new Error();
  const baseline = {
    permit: fingerprint(approved),
    at: new Date(context.now).toISOString(),
    startingBytes: 2 ** 20,
    parkedBytes: 0,
    capacityBytes: 343 * 2 ** 30,
    queueFraction: 0.5,
    liveQueues: profile.measurements.startingBytes,
  };
  const prior = context.now - 120000;
  expect(
    validateBaseline(signObservation(baseline), plan, profile, approved, prior, context.now),
  ).toEqual(baseline);
  for (const change of [
    { at: new Date(prior).toISOString() },
    { at: approved.startsAt },
    { startingBytes: profile.maxStartingBytes + 1 },
    { parkedBytes: 1 },
    { capacityBytes: 2 ** 20 },
    { liveQueues: {} },
    { liveQueues: { ...baseline.liveQueues, 'a.traces': 1 } },
    { permit: '0'.repeat(64) },
    { queueFraction: profile.maxQueueFraction },
  ])
    expect(() =>
      validateBaseline(
        signObservation({ ...baseline, ...change }),
        plan,
        profile,
        approved,
        prior,
        context.now,
      ),
    ).toThrow();
  expect(() =>
    validateBaseline(signApproval(baseline), plan, profile, approved, prior, context.now),
  ).toThrow();
});
