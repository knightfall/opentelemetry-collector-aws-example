import { readFileSync } from 'node:fs';
import { resolveConfig } from '../../lib/configuration/resolve.js';
import { ebsEvidence, mskEvidence } from '../../examples/capacity.js';
import { signals } from '../../lib/configuration/schema.js';
import { ratedFrames, requestHistogram } from '../../tools/load-shape.js';
import { fingerprint } from '../../tools/sandbox-plan.js';
import type { Profile, Observation } from '../../tools/capacity-report.js';
const MiB = 2 ** 20;
export function trial(mode: 'ebs' | 'msk' = 'ebs', minutes = 2) {
  const settings = resolveConfig(readFileSync('examples/' + mode + '.yaml', 'utf8'));
  const measurements = structuredClone(mode === 'ebs' ? ebsEvidence : mskEvidence);
  const r = mode === 'ebs' ? 5 : 300;
  const perMinute = measurements.recordsPerSecond.logs * 60;
  const hostRequests = (i: number) => {
    const perSignal = i === 0 ? 180 : 60;
    return { traces: perSignal, logs: perSignal, metrics: perSignal };
  };
  const profile: Profile = {
    version: 2,
    sender: { wire: 'protobuf', streams: 4, requestsPerSecond: { traces: r, logs: r, metrics: r } },
    runId: 'synthetic',
    commit: '1'.repeat(40),
    settings,
    measurements,
    blocked: ['a'],
    budgetCents: 50000,
    maxHealthyP99Ms: 1000,
    minFreeBytes: MiB,
    maxQueueFraction: 0.9,
    maxStartingBytes: 3 * MiB,
    maxOldestSeconds: 180000,
  };
  const start = Date.parse('2026-01-01T00:00:00Z');
  const totalMinutes = minutes * 1.5;
  const histogram = requestHistogram(ratedFrames(profile));
  const samples: Observation['samples'] = Array.from({ length: totalMinutes }, (_, i) => {
    const down = i < minutes;
    const lag = 60 * MiB * (down ? i + 1 : minutes - 2 * (i + 1 - minutes));
    return {
      at: new Date(start + (i + 1) * 60000).toISOString(),
      phase: down ? 'outage' : 'recovery',
      offeredBytes: 60 * MiB,
      acceptedBytes: 60 * MiB,
      rejected: 0,
      acceptedIds: { traces: perMinute, metrics: perMinute, logs: perMinute },
      counters: {
        receiver: histogram.map((h) => ({ ...h, requests: h.requests * 60 })),
        backend:
          mode === 'ebs'
            ? {
                source: 'wal-admissions',
                hosts: [0, 1, 2].map((i) => ({
                  id: fingerprint({ host: i }),
                  requests: hostRequests(i),
                  branches: (['main', 'a', 'b'] as const).map((role) => ({
                    role,
                    admissions: hostRequests(i),
                  })),
                })),
              }
            : { source: 'kafka-appends', records: { traces: 18000, metrics: 18000, logs: 18000 } },
      },
      sinks: [
        { role: 'a', retryable: down, backlogBytes: lag, deliveredBytes: down ? 0 : 180 * MiB },
      ],
      storageUsedBytes: MiB + lag,
      capacityBytes: 343 * 2 ** 30,
      busiestHostShare: mode === 'ebs' ? 0.6 : 0.55,
      queueFraction: 0.51,
      oldestSeconds: 60,
      healthyP99Ms: 500,
      growths: 0,
    };
  });
  const records = totalMinutes * perMinute;
  const observed: Observation = {
    profile: fingerprint(profile),
    source: 'accelerated',
    startedAt: new Date(start).toISOString(),
    startingBytes: MiB,
    parkedBytes: 0,
    actualCostCents: 4000,
    remainingCostCents: 15,
    samples,
    variants: [10240, 20480].map((requestBytes, j) => ({
      requestBytes,
      streams: 8 + j,
      rate: MiB,
      hostIops: 1800,
      volumeIops: 1200,
      hostMiBps: 45,
      volumeMiBps: 30,
      fsyncP99Ms: 11,
      workerRssMiB: 2500,
      partitionP99Ms: 1,
      insertsPerTable: 500,
      totalInserts: 4200,
      activeParts: 260,
      newPartsPerSecond: 500,
      mergeDebtBounded: true,
      throttled: 0,
    })),
    deliveries: (['main', 'a', 'b'] as const).flatMap((role) =>
      signals.map((signal) => ({ role, signal, ranges: [[0, records] as [number, number]] })),
    ),
  };
  return { profile, observed };
}
