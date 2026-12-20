import { z } from 'zod';
import { digest, signals } from '../lib/configuration/schema.js';
import type { Profile } from './capacity-report.js';
import type { Bucket } from './load-shape.js';

const natural = z.int().nonnegative();
const positive = z.int().positive();
export const channelCounts = z.strictObject({ traces: natural, metrics: natural, logs: natural });
export const counterSchema = z.strictObject({
  receiver: z
    .array(
      z.strictObject({
        signal: z.enum(signals),
        count: positive,
        bytes: positive,
        requests: positive,
      }),
    )
    .min(1)
    .max(12),
  backend: z.discriminatedUnion('source', [
    z.strictObject({
      source: z.literal('wal-admissions'),
      hosts: z
        .array(
          z.strictObject({
            id: digest,
            requests: channelCounts,
            branches: z
              .array(
                z.strictObject({ role: z.enum(['main', 'a', 'b']), admissions: channelCounts }),
              )
              .min(1)
              .max(3),
          }),
        )
        .min(1),
    }),
    z.strictObject({ source: z.literal('kafka-appends'), records: channelCounts }),
  ]),
});
export function emptyCounts() {
  return { traces: 0, metrics: 0, logs: 0 };
}

type Counters = z.infer<typeof counterSchema>;
export function totals() {
  return {
    receiverRequests: emptyCounts(),
    walAdmissions: emptyCounts(),
    kafkaRecords: emptyCounts(),
    peakHostRequestsPerSecond: 0,
  };
}

/** Count unique original WAL admissions before batching and unique appended Kafka data records before replication. */
export function checkCounters(
  profile: Profile,
  active: Profile['blocked'],
  expected: Bucket[],
  counters: Counters,
  seconds: number,
  observed: ReturnType<typeof totals>,
  issues: Set<string>,
) {
  const { receiver, backend } = counters;
  if (
    receiver.length !== expected.length ||
    expected.some(
      (bin) =>
        !receiver.some(
          (r) =>
            r.signal === bin.signal &&
            r.count === bin.count &&
            r.bytes === bin.bytes &&
            r.requests === bin.requests * seconds,
        ),
    )
  )
    issues.add('receiver-request-shape');
  for (const r of receiver) observed.receiverRequests[r.signal] += r.requests;
  const e = profile.measurements;
  if (e.durability === 'msk' && backend.source === 'kafka-appends') {
    for (const signal of signals) {
      observed.kafkaRecords[signal] += backend.records[signal];
      if (backend.records[signal] !== e.recordsPerSecond[signal] * seconds)
        issues.add('kafka-record-rate');
    }
  } else if (e.durability === 'ebs' && backend.source === 'wal-admissions') {
    const hosts = backend.hosts;
    if (
      new Set(hosts.map((h) => h.id)).size !== hosts.length ||
      hosts.length < profile.settings.compute.desired ||
      hosts.length > profile.settings.compute.max
    )
      issues.add('wal-host-coverage');
    const fleet = emptyCounts();
    let peak = 0;
    for (const h of hosts) {
      const count = signals.reduce((n, s) => n + h.requests[s], 0);
      if (!count) issues.add('wal-host-coverage');
      peak = Math.max(peak, count);
      for (const signal of signals) fleet[signal] += h.requests[signal];
      if (h.branches.length !== active.length) issues.add('wal-branch-coverage');
      for (const role of active) {
        const rows = h.branches.filter((r) => r.role === role);
        const row = rows[0];
        if (!row || rows.length !== 1) {
          issues.add('wal-branch-coverage');
          continue;
        }
        for (const signal of signals) {
          observed.walAdmissions[signal] += row.admissions[signal];
          if (row.admissions[signal] !== h.requests[signal]) issues.add('wal-branch-rate');
        }
      }
    }
    if (
      peak !== e.hostRequestsPerSecond * seconds ||
      signals.some((s) => fleet[s] !== profile.sender.requestsPerSecond[s] * seconds)
    )
      issues.add('wal-host-rate');
    if (seconds > 0)
      observed.peakHostRequestsPerSecond = Math.max(
        observed.peakHostRequestsPerSecond,
        peak / seconds,
      );
  } else issues.add('wrong-backend-counters');
}
