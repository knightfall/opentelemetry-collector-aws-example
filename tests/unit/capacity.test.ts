import { readFileSync } from 'node:fs';
import { expect, it } from 'vitest';
import { calculateCapacity, GiB } from '../../lib/configuration/capacity.js';
import { resolveConfig } from '../../lib/configuration/resolve.js';
import { ebsEvidence, mskEvidence } from '../../examples/capacity.js';

const settings = (mode: string) =>
  resolveConfig(readFileSync(new URL('../../examples/' + mode + '.yaml', import.meta.url), 'utf8'));

it('sizes occupied demand independently of the largest EBS cap and computes journal rates', () => {
  const s = settings('ebs');
  const e = structuredClone(ebsEvidence);
  const plan = calculateCapacity(s, e);
  expect(plan.buffer).toEqual({
    durability: 'ebs',
    walGiB: 343,
    reserveGiB: 8,
    maxWalGiB: 700,
    queueBytesPerSignal: 36238786560,
    iops: 3000,
    throughputMiBps: 125,
  });
  expect(plan).toMatchObject({
    maximumFootprintGiB: 402.875,
    firstGrowthGiB: 515,
    journalEntriesPerSecond: 132,
    peakEntries: 260,
    journalWriters: 7,
    fleetJournal: { journalAppends: 1820, journalReads: 140, endpointBytes: 32112640 },
    peakLocalSyncs: 1560,
    rootIopsDemand: 2120,
    hottestStreamUtilization: 0.52,
    catchUpSeconds: 43200,
  });
  expect(plan.cost.maximumGrowth.total).toBeGreaterThan(plan.cost.steady.total);
  expect(plan.cost.recovery.total).toBeGreaterThan(plan.cost.steady.total);
  s.sizing.destinationEncodingFactors.a = 1.2;
  expect(calculateCapacity(s, e)).toMatchObject({
    buffer: { walGiB: 365, queueBytesPerSignal: 40.5 * GiB },
    maximumFootprintGiB: 481.85,
  });
  s.sizing.destinationEncodingFactors.a = 1;
  e.parkedBytes = 2 * GiB;
  expect(calculateCapacity(s, e)).toMatchObject({ maximumFootprintGiB: 404.875 });
  s.sizing.signalWeights = { traces: 15, metrics: 5, logs: 80 };
  expect(() => calculateCapacity(s, e)).toThrow(/maxGiB/);
});

it('reserves aggregate service headroom for every serving host and the allowed clone concurrency', () => {
  const s = settings('ebs');
  const e = structuredClone(ebsEvidence);
  e.fleetRequestsPerSecond = 27;
  for (const bound of [
    { appendLimit: 300 },
    { appendLimit: 2000 },
    { readLimit: 160 },
    { bytesPerSecondLimit: 39_000_000 },
  ])
    expect(() => calculateCapacity(s, { ...e, journal: { ...e.journal, ...bound } })).toThrow(
      /fleet journal/,
    );
  const one = calculateCapacity(s, e);
  e.cost.cloneLimit = 2;
  const two = calculateCapacity(s, e);
  expect(two.cost.recovery.journal).toBeGreaterThan(one.cost.recovery.journal);
  expect(two.cost.steady.journal).toBe(one.cost.steady.journal);
  e.journal.appendLimit = 2500;
  expect(() => calculateCapacity(s, e)).toThrow(/fleet journal appends/);
});

it('checks existing queue and disk runway separately from the new WAL limits', () => {
  const s = settings('ebs');
  if (s.durability !== 'ebs') throw new Error();
  const e = { ...structuredClone(ebsEvidence), deployedQueueBytes: 16.875 * GiB };
  const fresh = calculateCapacity(s, ebsEvidence);
  const planned = calculateCapacity(s, e);
  expect(planned.buffer).toEqual(fresh.buffer);
  expect(planned).toMatchObject({
    existing: { logicalRunwaySeconds: 86400, physicalRunwaySeconds: null },
    logicalRunwaySeconds: 172800,
  });
  expect(() => calculateCapacity(s, { ...e, deployedAvailableBytes: 0 })).toThrow(
    /deployedAvailableBytes/,
  );
  const full = calculateCapacity(s, { ...e, deployedAvailableBytes: 300 * GiB });
  if (!('existing' in full) || !full.existing) throw new Error('Missing runway');
  expect(full.existing.physicalRunwaySeconds).toBeGreaterThan(86400);
  expect(full.minimumRunwaySeconds).toBeLessThan(full.logicalRunwaySeconds);
  expect(full.minimumRunwaySeconds).toBeGreaterThan(86400);
  s.sizing.signalWeights = { traces: 30, metrics: 20, logs: 50 };
  e.startingBytes['a.logs'] = GiB;
  expect(() => calculateCapacity(s, e)).toThrow(/deployedQueueBytes/);
  e.deployedQueueBytes = 28 * GiB;
  expect(calculateCapacity(s, e)).toMatchObject({
    buffer: { queueBytesPerSignal: 52.625 * GiB },
  });
});

it('requires journal, known starting bounds, IO headroom, surplus and approved spend', () => {
  const s = settings('ebs');
  const e = structuredClone(ebsEvidence);
  expect(() => calculateCapacity(s, { ...e, startingBytes: {} })).toThrow(/startingBytes/);
  expect(() => calculateCapacity(s, { ...e, journal: undefined })).toThrow(/journal/);
  expect(() => calculateCapacity(s, { ...e, hostRequestsPerSecond: 614.4 })).toThrow(/IOPS/);
  expect(() => calculateCapacity(s, { ...e, cost: { ...e.cost, ceiling: 1 } })).toThrow(/ceiling/);
  e.startingBytes['main.traces'] = 20 * GiB;
  expect(() => calculateCapacity(s, e)).toThrow(/maxGiB/);
  expect(() => calculateCapacity(s, { ...e, deployedQueueBytes: 33.75 * GiB })).toThrow(
    /deployedQueueBytes/,
  );
  s.sizing.measuredDeliveryBytesPerSecondPerSink = s.sizing.measuredInputBytesPerSecond;
  expect(() => calculateCapacity(s, e)).toThrow(/surplus/);
});

it('sizes one replicated stream with all nine groups and both disposition transactions', () => {
  const s = settings('msk');
  const plan = calculateCapacity(s, mskEvidence);
  expect(plan).toMatchObject({
    buffer: { brokerGiB: 389, partitions: 12, retentionMs: 172800000 },
    assignments: 108,
    limiterDemandMiB: 10688,
    softLimitMiB: 12288,
    insertsPerSecond: 6300,
    minimumCallsPerSecond: 5400,
    callsBeforeOverhead: 16200,
    writesBeforeOverhead: 81000,
    readsBeforeOverhead: 40500,
    reassignmentChangesPerSecond: 75,
    controlReadUnits: 864,
    controlWriteUnits: 1728,
  });
  expect(plan.cost.recovery.total).toBeGreaterThan(plan.cost.steady.total);
});

it('rejects CPU, memory, quota, reassignment and hot partition overload independently', () => {
  const s = settings('msk');
  if (s.durability !== 'msk') throw new Error();
  const e = structuredClone(mskEvidence);
  const test = (change: Partial<typeof e>, reason: RegExp) =>
    expect(() => calculateCapacity(s, { ...e, ...change })).toThrow(reason);
  test({ hardLimitMiB: 2048, spikeMiB: 512 }, /softLimitMiB/);
  test({ keysOnHottestPartition: 2 }, /partition write/);
  test({ apiQuotaPerSecond: 10000 }, /apiQuota/);
  test({ readUnitsPerCall: 1 }, /readUnitsPerCall/);
  test({ tableReadLimit: 25000 }, /tableReadLimit/);
  test({ tableWriteLimit: 81000 }, /tableWriteLimit/);
  test({ attemptBytes: 1025 }, /partition write|tableWriteLimit/);
  expect(() => calculateCapacity(s, { ...e, lambdaMemoryMiB: 256 })).toThrow();
  const plan = calculateCapacity(s, e);
  if (!('retainedGiB' in plan)) throw new Error();
  expect(plan.retainedGiB).toBeCloseTo((108 * 1024 + 8100 * 1.1 * 2048 * 730 * 3600) / GiB);
  expect(plan.projectedWrites).toBeCloseTo(89420);
  expect(plan.projectedReads).toBeCloseTo(44720);
  test({ handoffDeadlineSeconds: 1 }, /handoff/);
  test({ meanFullCycleMs: 20 }, /partitions/);
  test({ offsetRetentionHours: 6 }, /retention/);
  test({ cost: { ...e.cost, ceiling: 1 } }, /ceiling/);
  s.msk.partitionsPerSignal = 23;
  test({ meanFullCycleMs: 20 }, /softLimitMiB/);
});

it('bounds ordered journal streams, local synchronous persistence and combined disk usage', () => {
  const s = settings('ebs');
  const e = structuredClone(ebsEvidence);
  const reject = (patch: Partial<typeof e.journal>, reason: RegExp) =>
    expect(() => calculateCapacity(s, { ...e, journal: { ...e.journal, ...patch } })).toThrow(
      reason,
    );
  reject({ hottestStreamShare: 0.1 }, /stream share/);
  reject({ meanCycleMs: 20 }, /stream fraction/);
  reject({ hottestStreamShare: 0.4 }, /stream fraction/);
  reject({ serializedLocalMs: 4 }, /serialized fraction/);
  reject({ syncsPerSecondLimit: 1700 }, /syncs/);
  reject({ rootIopsPerEntry: 9 }, /root IOPS/);
  reject({ rootBytesPerEntry: 1024 * 1024 }, /root MiB/);
  expect(() => calculateCapacity(s, { ...e, instanceIops: 3000 })).toThrow(
    /combined instance IOPS/,
  );
  expect(() =>
    calculateCapacity(s, { ...e, fleetRequestsPerSecond: 300, hostRequestsPerSecond: 100 }),
  ).toThrow(/root IOPS/);
  expect(() => calculateCapacity(s, { ...e, fleetRequestsPerSecond: 30 })).toThrow(
    /fleet requests/,
  );
  expect(() => calculateCapacity(s, { ...e, hostRequestsPerSecond: 16 })).toThrow(
    /host requests|root IOPS/,
  );
});
