import { readFileSync } from 'node:fs';
import { expect, it } from 'vitest';
import { parseGraph } from '../../collector/render/graph.js';
import { renderMskEgress } from '../../collector/render/kafka-consumer.js';
import { mskEvidence } from '../../examples/capacity.js';
import { calculateCapacity, GiB } from '../../lib/configuration/capacity.js';
import { resolveConfig } from '../../lib/configuration/resolve.js';

function settings() {
  const s = resolveConfig(
    readFileSync(new URL('../../examples/msk.yaml', import.meta.url), 'utf8'),
  );
  if (s.durability !== 'msk') throw new Error('Expected MSK');
  return s;
}

it.each([12, 14])('fits every assignment below the rendered worker limit at %i partitions', (n) => {
  const s = settings();
  s.msk.partitionsPerSignal = n;
  const plan = calculateCapacity(s, mskEvidence);
  if (!('softLimitMiB' in plan)) throw new Error('Expected worker capacity');
  const limiter = parseGraph(renderMskEgress(s, ['b-1.example.invalid:9098'])).processors
    .memory_limiter;
  expect(limiter).toEqual({ check_interval: '1s', limit_mib: 16384, spike_limit_mib: 4096 });
  const soft = Number(limiter?.limit_mib) - Number(limiter?.spike_limit_mib);
  expect(plan.softLimitMiB).toBe(soft);
  expect(plan.assignments).toBe(9 * n);
  expect(plan.limiterDemandMiB).toBeLessThan(soft);
  expect(() =>
    calculateCapacity(s, {
      ...mskEvidence,
      baselineMiB: mskEvidence.baselineMiB + soft - plan.limiterDemandMiB,
    }),
  ).toThrow(/softLimitMiB/);
});

it.each([
  { partitions: 16, hardLimitMiB: 20480, spikeMiB: 4096 },
  { partitions: 15, hardLimitMiB: 16384, spikeMiB: 3072 },
  { partitions: 12, hardLimitMiB: 18432, spikeMiB: 6144 },
])('rejects worker evidence at odds with the deployed limiter %o', ({ partitions, ...limits }) => {
  const s = settings();
  s.msk.partitionsPerSignal = partitions;
  expect(() => calculateCapacity(s, { ...mskEvidence, ...limits })).toThrow(/softLimitMiB/);
});

it('requires recovery strictly within topic retention and any shorter measured offset horizon', () => {
  const s = settings();
  for (const [topic, offset, horizon] of [
    [48, 168, 48],
    [48, 42, 42],
  ] as const) {
    s.msk.retentionHours = topic;
    const plan = calculateCapacity(s, { ...mskEvidence, offsetRetentionHours: offset });
    expect(plan).toMatchObject({ maxDisabledSeconds: (horizon - 17) * 3600 });
  }
  expect(() => calculateCapacity(s, { ...mskEvidence, offsetRetentionHours: 41 })).toThrow(
    /retention/,
  );
  s.msk.retentionHours = 41;
  expect(() => calculateCapacity(s, mskEvidence)).toThrow(/retention/);
});

it('rejects a long outage even when the topic and estimated offset horizon both cover it', () => {
  const s = settings();
  s.sizing.outageHours = 180;
  s.msk.retentionHours = 400;
  s.msk.maxBrokerGiB = 5000;
  expect(() =>
    calculateCapacity(s, {
      ...mskEvidence,
      offsetRetentionHours: 400,
      recoveryDeadlineSeconds: 90 * 3600,
      measuredCatchUpSeconds: 90 * 3600,
      partitionRetentionBytes: 200 * GiB,
    }),
  ).toThrow(/retention/);
});
