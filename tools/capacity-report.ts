import { z } from 'zod';
import { calculateCapacity, GiB } from '../lib/configuration/capacity.js';
import { capacityEvidence } from '../lib/configuration/evidence.js';
import { configurationSchema, digest, identifier, signals } from '../lib/configuration/schema.js';
import { strictJson } from '../lib/releases/manifest.js';
import { ratedFrames, requestHistogram, markerBatch, evidenceLimit } from './load-shape.js';
import { channelCounts, counterSchema, totals, checkCounters } from './capacity-counters.js';
import { safeRange, fingerprint, type Plan } from './sandbox-plan.js';

const nonnegative = z.int().nonnegative();
const positive = z.int().positive();
const rate = z.number().nonnegative();
const fraction = z.number().min(0).max(1);
const role = z.enum(['main', 'a', 'b']);
export const profileSchema = z.strictObject({
  version: z.literal(2),
  sender: z.strictObject({
    wire: z.enum(['protobuf', 'grpc']),
    streams: positive,
    requestsPerSecond: z.strictObject({ traces: positive, metrics: positive, logs: positive }),
  }),
  runId: identifier,
  commit: z.string().regex(/^[a-f0-9]{40}$/),
  settings: configurationSchema,
  measurements: capacityEvidence,
  blocked: z.array(role).min(1),
  budgetCents: positive,
  maxHealthyP99Ms: rate.positive(),
  minFreeBytes: positive,
  maxQueueFraction: fraction.gt(0).lt(1),
  maxStartingBytes: nonnegative,
  maxOldestSeconds: positive,
});
const sample = z.strictObject({
  at: z.iso.datetime(),
  phase: z.enum(['outage', 'recovery']),
  offeredBytes: nonnegative,
  acceptedBytes: nonnegative,
  acceptedIds: channelCounts,
  counters: counterSchema,
  rejected: nonnegative,
  sinks: z.array(
    z.strictObject({
      role,
      retryable: z.boolean(),
      backlogBytes: nonnegative,
      deliveredBytes: nonnegative,
    }),
  ),
  storageUsedBytes: nonnegative,
  capacityBytes: positive,
  busiestHostShare: fraction,
  queueFraction: fraction,
  oldestSeconds: nonnegative,
  healthyP99Ms: rate,
  growths: nonnegative,
});
const shape = z.strictObject({
  requestBytes: positive,
  streams: positive,
  rate: positive,
  hostIops: rate,
  volumeIops: rate,
  hostMiBps: rate,
  volumeMiBps: rate,
  fsyncP99Ms: rate,
  workerRssMiB: rate,
  partitionP99Ms: rate,
  insertsPerTable: rate,
  totalInserts: rate,
  activeParts: nonnegative,
  newPartsPerSecond: rate,
  mergeDebtBounded: z.boolean(),
  throttled: nonnegative,
});
const range = z.tuple([nonnegative, positive]).refine(([from, to]) => from < to);
export const observationSchema = z.strictObject({
  profile: digest,
  source: z.enum(['accelerated', 'simulation', 'live']),
  startedAt: z.iso.datetime(),
  startingBytes: nonnegative,
  parkedBytes: nonnegative,
  actualCostCents: nonnegative.nullable(),
  remainingCostCents: nonnegative,
  samples: z.array(sample).min(1),
  variants: z.array(shape).min(1),
  deliveries: z.array(z.strictObject({ role, signal: z.enum(signals), ranges: z.array(range) })),
});
export type Profile = z.infer<typeof profileSchema>;
export type Observation = z.infer<typeof observationSchema>;

/** Compact full-duration JSON avoids constructing a second large YAML syntax tree. */
export function readObservations(bytes: Buffer) {
  if (bytes.length > evidenceLimit) throw new Error('Observation file too large');
  if (bytes.length <= 1024 * 1024) return strictJson(bytes);
  const text = new TextDecoder('utf8', { fatal: true }).decode(bytes);
  const value: unknown = JSON.parse(text);
  if (JSON.stringify(value) !== text)
    throw new Error('Expected compact, duplicate-free observation JSON');
  return value;
}

/** IDs are contiguous, per-signal sender ordinals. Intervals are half-open and may overlap on duplicate delivery. */
export function reconcileIds(accepted: number, ranges: readonly [number, number][]) {
  if (!Number.isSafeInteger(accepted) || accepted < 0) throw new Error('Invalid accepted count');
  let covered = 0,
    through = 0,
    duplicates = 0,
    unexpected = 0;
  for (const [from, to] of [...ranges].sort(([a], [b]) => a - b)) {
    if (!Number.isSafeInteger(from) || !Number.isSafeInteger(to) || from < 0 || from >= to)
      throw new Error('Invalid delivery range');
    const end = Math.min(accepted, to);
    unexpected += Math.max(0, to - Math.max(accepted, from));
    if (from >= end) continue;
    const n = Math.max(0, end - Math.max(through, from));
    covered += n;
    duplicates += end - from - n;
    through = Math.max(end, through);
  }
  return { missing: accepted - covered, duplicates, unexpected };
}

export function prepareProfile(raw: unknown, sandbox?: Plan) {
  const profile = profileSchema.parse(raw);
  const { settings: s, measurements: e, blocked } = profile;
  const sizing = calculateCapacity(s, e);
  const frames = ratedFrames(profile);
  const histogram = requestHistogram(frames);
  for (const bin of histogram)
    markerBatch(profile, e, { ...bin, first: 0, offset: 0 }, Date.parse(e.measuredAt), 0);
  const active = role.options.filter(
    (r) =>
      r === 'main' || (r === 'a' ? s.exporters.otlpUrl?.enabled : s.exporters.otlpHeaders?.enabled),
  );
  if (new Set(blocked).size !== blocked.length || blocked.some((r) => !active.includes(r)))
    throw new Error('Unapproved or duplicate outage destination');
  const incoming = s.sizing.measuredInputBytesPerSecond;
  const service = s.sizing.measuredDeliveryBytesPerSecondPerSink;
  const outage = Math.max(86400, s.sizing.outageHours * 3600);
  const lowerBoundSeconds = Math.ceil((outage * incoming) / (service - incoming));
  if (lowerBoundSeconds > e.recoveryDeadlineSeconds)
    throw new Error('Recovery deadline below physical lower bound');
  if (sandbox) {
    const q = sandbox.quotas;
    const start = Date.parse(sandbox.startsAt);
    if (
      !sizing.qualified ||
      Date.parse(e.measuredAt) > start ||
      fingerprint(profile) !== sandbox.capacityProfile ||
      e.cost.source.toLowerCase() === 'synthetic' ||
      !sandbox.scenarios.includes('V22') ||
      sandbox.commit !== profile.commit ||
      sandbox.runId !== profile.runId ||
      s.durability !== sandbox.mode ||
      s.env.account !== sandbox.account ||
      s.env.region !== sandbox.region ||
      s.deploymentId !== sandbox.deploymentId ||
      s.listener.fqdn !== sandbox.fqdn ||
      s.routes.some((r) => r.path !== 'private' || r.allowedCidrs.some((c) => !safeRange(c))) ||
      s.listener.allowedCidrs.some((c) => !safeRange(c)) ||
      incoming > q.maxBytesPerSecond ||
      frames.length > q.maxRequestsPerSecond ||
      (sizing.buffer.durability === 'msk' &&
        (sizing.buffer.partitions !== sandbox.msk?.partitions ||
          sizing.buffer.retentionMs !== sandbox.msk.retentionMs)) ||
      s.compute.max + (s.durability === 'msk' ? s.egress.max : 0) > q.maxInstances ||
      (sizing.buffer.durability === 'ebs'
        ? sizing.buffer.maxWalGiB > q.maxWalGiB
        : sizing.buffer.maxBrokerGiB > q.maxBrokerGiB) ||
      sandbox.charges.currency !== e.cost.currency ||
      profile.budgetCents > sandbox.charges.maxCents ||
      sandbox.charges.forecastCents + sandbox.charges.retainedCents > profile.budgetCents ||
      Date.parse(sandbox.stopper.at) - start < (outage + e.recoveryDeadlineSeconds) * 1000 ||
      blocked.some(
        (r) => !sandbox.faults.some((f) => f.kind === 'retryable-sink' && f.target === r),
      )
    )
      throw new Error('Measured profile outside sandbox authorization');
  }
  return { profile, histogram, sizing, active, incoming, service, outage, lowerBoundSeconds };
}

export function enduranceReport(profileInput: unknown, observationInput: unknown, sandbox?: Plan) {
  const {
    profile: p,
    histogram,
    sizing,
    active,
    incoming,
    service,
    outage,
    lowerBoundSeconds,
  } = prepareProfile(profileInput, sandbox);
  const o = observationSchema.parse(observationInput);
  if (o.profile !== fingerprint(p)) throw new Error('Unbound capacity profile');
  const e = p.measurements;
  const issues = new Set<string>();
  const backendTotals = totals();
  const counts = { traces: 0, metrics: 0, logs: 0 };
  const lag = new Map(p.blocked.map((r) => [r, 0]));
  const started = Date.parse(o.startedAt);
  let last = started,
    restored: number | undefined,
    peakStorageBytes = o.startingBytes + o.parkedBytes;
  let peakQueueFraction = 0,
    maxOldestSeconds = 0,
    minFreeBytes = Infinity,
    peakHealthyP99Ms = 0;
  let rejected = 0,
    growths = 0,
    offeredBytes = 0,
    acceptedBytes = 0,
    processed = 0,
    peakBacklogBytes = 0;
  let busiestHostShare = 0,
    catchUpAt: number | undefined;
  const capacityCeiling =
    (sizing.buffer.durability === 'ebs' ? sizing.buffer.maxWalGiB : sizing.buffer.maxBrokerGiB) *
    GiB;
  if (o.startingBytes > p.maxStartingBytes || peakStorageBytes + p.minFreeBytes > capacityCeiling)
    issues.add('initial-occupancy');
  if (e.durability === 'ebs' && e.parkedBytes !== o.parkedBytes) issues.add('parked-reservation');
  if (
    o.actualCostCents === null ||
    o.actualCostCents + o.remainingCostCents > p.budgetCents ||
    (sandbox && (!o.actualCostCents || o.remainingCostCents < sandbox.charges.retainedCents))
  )
    issues.add('cost');
  for (const s of o.samples) {
    const at = Date.parse(s.at);
    const seconds = (at - last) / 1000;
    if (!Number.isInteger(seconds) || seconds <= 0 || seconds > 60) issues.add('sample-gap');
    const down = s.phase === 'outage';
    if (!down && restored === undefined) restored = last;
    if (down && restored !== undefined) issues.add('interrupted-outage');
    if (s.offeredBytes !== incoming * seconds || s.acceptedBytes !== s.offeredBytes || s.rejected)
      issues.add('admission');
    if (sandbox && s.offeredBytes > sandbox.quotas.maxBytesPerSecond * seconds)
      issues.add('rate-cap');
    checkCounters(p, active, histogram, s.counters, seconds, backendTotals, issues);
    for (const signal of signals) {
      counts[signal] += s.acceptedIds[signal];
      if (s.acceptedIds[signal] !== e.recordsPerSecond[signal] * seconds) issues.add('signal-gap');
    }
    if (s.sinks.length !== lag.size) issues.add('sink-coverage');
    for (const [role, prior] of lag) {
      const rows = s.sinks.filter((row) => row.role === role);
      const row = rows[0];
      if (!row || rows.length !== 1) {
        issues.add('sink-coverage');
        continue;
      }
      if (row.retryable !== down || (down && row.deliveredBytes > 0)) issues.add('fault-window');
      if (prior + s.acceptedBytes - row.deliveredBytes !== row.backlogBytes)
        issues.add('backlog-accounting');
      if (!down) processed += row.deliveredBytes;
      peakBacklogBytes = Math.max(peakBacklogBytes, row.backlogBytes);
      lag.set(role, row.backlogBytes);
    }
    if (!down && [...lag.values()].every((n) => n === 0)) catchUpAt ??= at;
    const storage = s.storageUsedBytes + o.parkedBytes;
    if (storage + p.minFreeBytes > s.capacityBytes || s.capacityBytes > capacityCeiling)
      issues.add('storage-headroom');
    if (s.queueFraction >= p.maxQueueFraction) issues.add('logical-cap');
    if (s.busiestHostShare > p.settings.sizing.busiestSurvivingHostShare) issues.add('host-skew');
    if (s.healthyP99Ms > p.maxHealthyP99Ms) issues.add('healthy-sink-impact');
    if (
      s.oldestSeconds > p.maxOldestSeconds ||
      (sizing.buffer.durability === 'msk' && s.oldestSeconds * 1000 >= sizing.buffer.retentionMs)
    )
      issues.add('oldest-outstanding');
    peakStorageBytes = Math.max(storage, peakStorageBytes);
    busiestHostShare = Math.max(s.busiestHostShare, busiestHostShare);
    minFreeBytes = Math.min(s.capacityBytes - storage, minFreeBytes);
    peakQueueFraction = Math.max(peakQueueFraction, s.queueFraction);
    maxOldestSeconds = Math.max(maxOldestSeconds, s.oldestSeconds);
    peakHealthyP99Ms = Math.max(peakHealthyP99Ms, s.healthyP99Ms);
    rejected += s.rejected;
    offeredBytes += s.offeredBytes;
    acceptedBytes += s.acceptedBytes;
    growths += s.growths;
    last = at;
  }
  const outageSeconds = ((restored ?? last) - started) / 1000;
  const recoverySeconds = ((catchUpAt ?? last) - (restored ?? last)) / 1000;
  const scope = outageSeconds < outage || o.source === 'accelerated' ? 'accelerated' : o.source;
  if (!restored || !catchUpAt || [...lag.values()].some((value) => value !== 0))
    issues.add('unresolved-backlog');
  if (recoverySeconds > e.recoveryDeadlineSeconds) issues.add('deadline');
  if (outageSeconds <= 0 || recoverySeconds < (outageSeconds * incoming) / (service - incoming))
    issues.add('duration-inconsistent');
  if (o.source === 'live' && (!sizing.qualified || outageSeconds < outage))
    issues.add('unqualified-run');
  if (
    sandbox &&
    (scope !== 'live' ||
      started < Date.parse(sandbox.startsAt) ||
      last > Date.parse(sandbox.stopper.at))
  )
    issues.add('outside-window');
  if (
    new Set(o.variants.map((v) => v.requestBytes)).size < 2 ||
    new Set(o.variants.map((v) => v.streams)).size < 2
  )
    issues.add('traffic-variants');
  for (const v of o.variants) {
    if (
      v.requestBytes > e.maxRequestBytes ||
      v.streams > e.connectionLimit ||
      v.rate !== incoming ||
      (sandbox && v.rate / v.requestBytes > sandbox.quotas.maxRequestsPerSecond)
    )
      issues.add('request-shape');
    if (
      v.workerRssMiB > e.availableMiB ||
      v.activeParts > e.activePartsLimit ||
      v.insertsPerTable > e.insertsPerTableLimit ||
      v.totalInserts > e.totalInsertLimit ||
      !v.mergeDebtBounded ||
      v.throttled
    )
      issues.add('sink-pressure');
    if (
      e.durability === 'ebs' &&
      sizing.buffer.durability === 'ebs' &&
      (v.hostIops > e.instanceIops * e.operatingFraction ||
        v.volumeIops > sizing.buffer.iops * e.operatingFraction ||
        v.hostMiBps > e.instanceMiBps * e.operatingFraction ||
        v.volumeMiBps > sizing.buffer.throughputMiBps * e.operatingFraction ||
        v.fsyncP99Ms + 2 * e.journal.tailLatencyMs > e.senderDeadlineMs)
    )
      issues.add('io-headroom');
    if (
      e.durability === 'msk' &&
      (v.partitionP99Ms > e.cycleDeadlineMs || v.workerRssMiB > e.workerMiB)
    )
      issues.add('partition-headroom');
  }
  let missing = 0,
    duplicates = 0,
    unexpected = 0;
  for (const signal of signals)
    for (const destination of role.options) {
      const rows = o.deliveries.filter((row) => row.signal === signal && row.role === destination);
      const enabled = active.includes(destination);
      if (rows.length !== (enabled ? 1 : 0)) issues.add('ledger-coverage');
      const diff = reconcileIds(
        enabled ? counts[signal] : 0,
        rows.flatMap((row) => row.ranges),
      );
      missing += diff.missing;
      duplicates += diff.duplicates;
      unexpected += diff.unexpected;
    }
  if (missing) issues.add('missing-ids');
  if (unexpected) issues.add('ineligible-delivery');
  const recoveryWindow = (last - (restored ?? last)) / 1000;
  const measuredServiceBytesPerSecondPerSink =
    recoveryWindow > 0 ? processed / (recoveryWindow * p.blocked.length) : null;
  return {
    claim: 'unverified' as const,
    scope,
    mode: p.settings.durability,
    profile: o.profile,
    commit: p.commit,
    measurementRef: e.measurementRef,
    inputBytesPerSecond: incoming,
    plannedServiceBytesPerSecondPerSink: service,
    lowerBoundSeconds,
    outageSeconds,
    recoverySeconds,
    deadlineSeconds: e.recoveryDeadlineSeconds,
    startedAt: o.startedAt,
    finishedAt: new Date(last).toISOString(),
    measuredServiceBytesPerSecondPerSink,
    offeredBytes,
    acceptedBytes,
    rejected,
    counts,
    ...backendTotals,
    histogram,
    missing,
    duplicates,
    unexpected,
    peakBacklogBytes,
    peakStorageBytes,
    minFreeBytes,
    peakQueueFraction,
    peakHealthyP99Ms,
    maxOldestSeconds,
    growths,
    busiestHostShare,
    variants: o.variants,
    currency: e.cost.currency,
    actualCostCents: o.actualCostCents,
    remainingCostCents: o.remainingCostCents,
    budgetCents: p.budgetCents,
    issues: [...issues],
  };
}
