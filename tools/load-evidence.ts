import { z } from 'zod';
import { signals } from '../lib/configuration/schema.js';
import type { Profile, Observation, enduranceReport } from './capacity-report.js';
import { buildFrames, type Permit } from './load.js';
import { fingerprint, type Plan } from './sandbox-plan.js';

const ledgerRow = z.strictObject({
  second: z.int().nonnegative(),
  status: z.literal('complete'),
  accepted: z.tuple([z.tuple([z.literal(0), z.int().positive()])]),
  at: z.iso.datetime(),
});
type Summary = Pick<
  ReturnType<typeof enduranceReport>,
  | 'startedAt'
  | 'finishedAt'
  | 'offeredBytes'
  | 'counts'
  | 'receiverRequests'
  | 'walAdmissions'
  | 'kafkaRecords'
  | 'issues'
>;

function decode(line: string) {
  const value: unknown = JSON.parse(line);
  if (JSON.stringify(value) !== line) throw new Error('Invalid or duplicate NDJSON value');
  return value;
}

/** The bounded driver always emits the full fixed-rate schedule or interrupts the run. */
export function validateSender(
  p: Plan,
  profile: Profile,
  permit: Permit,
  bytes: Buffer,
  observation: Summary,
) {
  const frames = buildFrames(p, profile, permit);
  const start = Date.parse(permit.startsAt);
  const duration = (Date.parse(permit.endsAt) - start) / 1000;
  const lines = new TextDecoder('utf8', { fatal: true }).decode(bytes).split('\n');
  const active =
    1 +
    Number(!!profile.settings.exporters.otlpUrl?.enabled) +
    Number(!!profile.settings.exporters.otlpHeaders?.enabled);
  if (
    observation.issues.length ||
    lines.pop() !== '' ||
    lines.length !== duration + 1 ||
    fingerprint(decode(lines[0]!)) !==
      fingerprint({ plan: fingerprint(p), permit: fingerprint(permit), frames }) ||
    Date.parse(observation.startedAt) !== start ||
    Date.parse(observation.finishedAt) !== Date.parse(permit.endsAt) ||
    observation.offeredBytes !== profile.settings.sizing.measuredInputBytesPerSecond * duration ||
    signals.some(
      (signal) =>
        observation.counts[signal] !== profile.measurements.recordsPerSecond[signal] * duration ||
        observation.receiverRequests[signal] !==
          profile.sender.requestsPerSecond[signal] * duration ||
        (profile.measurements.durability === 'ebs'
          ? observation.walAdmissions[signal] !== observation.receiverRequests[signal] * active
          : observation.kafkaRecords[signal] !==
            profile.measurements.recordsPerSecond[signal] * duration),
    )
  )
    throw new Error('Sender header, workload or duration mismatch');
  for (let i = 0; i < duration; i++) {
    const r = ledgerRow.parse(decode(lines[i + 1]!));
    const at = Date.parse(r.at);
    if (
      r.second !== i ||
      r.accepted[0][1] !== frames.length ||
      at < start + i * 1000 + frames.at(-1)!.offset ||
      at > start + (i + 1) * 1000
    )
      throw new Error('Incomplete sender window');
  }
}

/** Canonical format for the two independently captured, observer-attested interval files. */
export function counterProjection(permit: Permit, observation: Observation) {
  const common = {
    version: 1,
    permit: fingerprint(permit),
    profile: observation.profile,
    startedAt: observation.startedAt,
  };
  return {
    receiver: {
      ...common,
      source: 'receiver-counters',
      samples: observation.samples.map(({ at, counters }) => ({ at, receiver: counters.receiver })),
    },
    backend: {
      ...common,
      source: observation.samples[0]!.counters.backend.source,
      samples: observation.samples.map(({ at, counters }) => ({ at, backend: counters.backend })),
    },
  };
}

/** checkEvidence has already rehashed the original canonical files named by the signed receipt. */
export function validateCounters(
  plan: Plan,
  profile: Profile,
  permit: Permit,
  observation: Observation,
  checks: { name: string; sha256: string }[],
  faults: string[],
) {
  const { receiver, backend } = counterProjection(permit, observation);
  const matches = (name: string, hash: string | undefined) =>
    checks.filter((c) => c.name === name && c.sha256 === hash).length === 1;
  if (
    observation.profile !== fingerprint(profile) ||
    permit.profile !== observation.profile ||
    !matches('measured-profile', plan.capacityProfile) ||
    !matches('receiver-counters', fingerprint(receiver)) ||
    !matches(plan.mode === 'ebs' ? 'wal-admissions' : 'kafka-appends', fingerprint(backend)) ||
    faults.length !== profile.blocked.length ||
    profile.blocked.some(
      (target) => !faults.includes(fingerprint({ kind: 'retryable-sink', target })),
    )
  )
    throw new Error('Unbound receiver, backend or outage evidence');
}
