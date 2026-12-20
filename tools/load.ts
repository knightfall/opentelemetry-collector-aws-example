import { resolve4 } from 'node:dns/promises';
import { openSync, closeSync, fsyncSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { z } from 'zod';
import { digest, signals } from '../lib/configuration/schema.js';
import { strictJson } from '../lib/releases/manifest.js';
import { fingerprint, signed, type Plan } from './sandbox-plan.js';
import {
  approvedPlan,
  documentAt,
  evidenceAt,
  protectedContext,
  required,
} from './sandbox-preflight.js';
import { records } from './sandbox-history.js';
import { prepareProfile, type Profile } from './capacity-report.js';
import { ratedFrames, slotMs, evidenceLimit, markerBatch, type Frame } from './load-shape.js';
import { approvedAddresses, loadClient } from './load-otlp.js';

const permitSchema = z.strictObject({
  plan: digest,
  prior: digest,
  profile: digest,
  fqdn: z.string(),
  addresses: z.array(z.ipv4()).length(3),
  wire: z.enum(['grpc', 'protobuf']),
  streams: z.int().positive(),
  maxRequestBytes: z.int().positive(),
  startsAt: z.iso.datetime(),
  endsAt: z.iso.datetime(),
});
export type Permit = z.infer<typeof permitSchema>;
export function authorizeLoad(
  raw: unknown,
  key: string,
  p: Plan,
  prior: string,
  profile: Profile,
  now: number,
) {
  const permit = permitSchema.parse(signed(raw, key));
  const start = Date.parse(permit.startsAt),
    end = Date.parse(permit.endsAt);
  const m = profile.measurements;
  if (
    p.capacityProfile !== fingerprint(profile) ||
    p.mode !== profile.settings.durability ||
    !p.scenarios.includes('V22') ||
    permit.plan !== fingerprint(p) ||
    permit.prior !== prior ||
    permit.profile !== fingerprint(profile) ||
    permit.fqdn !== p.fqdn ||
    permit.fqdn !== profile.settings.listener.fqdn ||
    profile.settings.deploymentId !== p.deploymentId ||
    permit.streams !== profile.sender.streams ||
    permit.wire !== profile.sender.wire ||
    permit.streams > m.connectionLimit ||
    permit.maxRequestBytes > m.maxRequestBytes ||
    permit.maxRequestBytes > 4 * 2 ** 20 ||
    start < now ||
    start < Date.parse(p.startsAt) ||
    (m.qualification === 'measured' &&
      end - start <
        (Math.max(86400, profile.settings.sizing.outageHours * 3600) + m.recoveryDeadlineSeconds) *
          1000) ||
    end <= start ||
    (end - start) % 1000 !== 0 ||
    end >= Date.parse(p.stopper.at)
  )
    throw new Error('Unapproved load scope or duration');
  approvedAddresses(p, permit.addresses, permit.addresses);
  buildFrames(p, profile, permit);
  return permit;
}

export function validateBaseline(
  raw: unknown,
  p: Plan,
  profile: Profile,
  permit: Permit,
  prior: number,
  now: number,
) {
  const baseline = z
    .strictObject({
      permit: z.literal(fingerprint(permit)),
      at: z.iso.datetime(),
      startingBytes: z.int().nonnegative(),
      parkedBytes: z.int().nonnegative(),
      capacityBytes: z.int().positive(),
      queueFraction: z.number().min(0).max(1),
      liveQueues: z.record(z.string(), z.int().nonnegative()),
    })
    .parse(signed(raw, p.observerKey));
  const { at, startingBytes, parkedBytes, capacityBytes, queueFraction, liveQueues } = baseline;
  const captured = Date.parse(at),
    start = Date.parse(permit.startsAt),
    e = profile.measurements;
  const keys = e.durability === 'ebs' ? Object.keys(e.startingBytes) : [...signals];
  const limitGiB = e.durability === 'ebs' ? p.quotas.maxWalGiB : p.quotas.maxBrokerGiB;
  if (
    captured < prior ||
    captured > now ||
    captured > start ||
    start - captured > 60000 ||
    startingBytes > profile.maxStartingBytes ||
    capacityBytes > limitGiB * 2 ** 30 ||
    startingBytes + parkedBytes + profile.minFreeBytes > capacityBytes ||
    parkedBytes !== (e.durability === 'ebs' ? e.parkedBytes : 0) ||
    queueFraction >= profile.maxQueueFraction ||
    Object.keys(liveQueues).length !== keys.length ||
    keys.some(
      (k) =>
        liveQueues[k] === undefined ||
        (e.durability === 'ebs' && liveQueues[k] > e.startingBytes[k]!),
    )
  )
    throw new Error('Outside approved starting storage or pre-load window');
  return baseline;
}

export function heartbeat(
  raw: unknown,
  p: Plan,
  permit: Permit,
  now: number,
  guard = { budgetCents: p.charges.maxCents, spentCents: 0, at: Date.parse(p.startsAt) },
) {
  const state = z
    .strictObject({
      permit: z.literal(fingerprint(permit)),
      at: z.iso.datetime(),
      until: z.iso.datetime(),
      active: z.literal(true),
      watcher: z.literal(true),
      resourcesWithinCaps: z.literal(true),
      admissionHealthy: z.literal(true),
      spentCents: z.int().nonnegative(),
      remainingCents: z.int().nonnegative(),
    })
    .parse(signed(raw, p.observerKey));
  const at = Date.parse(state.at),
    until = Date.parse(state.until);
  if (
    at > now ||
    at < guard.at ||
    state.spentCents < guard.spentCents ||
    until <= now ||
    until - at > 60000 ||
    state.spentCents + state.remainingCents > Math.min(p.charges.maxCents, guard.budgetCents) ||
    state.remainingCents < p.charges.retainedCents ||
    now >= Date.parse(p.stopper.at)
  )
    throw new Error('Missing recent independent safety heartbeat');
  guard.at = at;
  guard.spentCents = state.spentCents;
  return until;
}

export function buildFrames(p: Plan, profile: Profile, permit: Permit) {
  const frames = ratedFrames(profile);
  if (
    profile.settings.sizing.measuredInputBytesPerSecond > p.quotas.maxBytesPerSecond ||
    frames.length > p.quotas.maxRequestsPerSecond ||
    frames.some((f) => f.bytes > permit.maxRequestBytes)
  )
    throw new Error('Rated workload exceeds authorized limits');
  const duration = (Date.parse(permit.endsAt) - Date.parse(permit.startsAt)) / 1000;
  if (
    duration * 160 + Buffer.byteLength(JSON.stringify(frames)) + 256 > evidenceLimit ||
    Object.values(profile.measurements.recordsPerSecond).some(
      (n) => !Number.isSafeInteger(n * duration),
    ) ||
    !Number.isSafeInteger(profile.settings.sizing.measuredInputBytesPerSecond * duration)
  )
    throw new Error('Unsupported ledger size or workload totals');
  return frames;
}

/** Exact half-open ranges preserve interrupted receipts without listing every ordinal on a successful run. */
export function acceptedRanges(indices: number[]) {
  const ranges: [number, number][] = [];
  for (const i of [...indices].sort((a, b) => a - b)) {
    const prior = ranges.at(-1);
    if (prior && i === prior[1]) prior[1]++;
    else ranges.push([i, i + 1]);
  }
  return ranges;
}

export { markerBatch };

type Driver = {
  clock: { now: () => number; sleep: (ms: number) => Promise<void> };
  until: () => number;
  send: (frame: Frame, second: number, deadline: number, index: number) => Promise<void>;
  record: (second: number, accepted: number[], status: 'complete' | 'interrupted') => void;
};
/** Never reissue an uncertain attempt, accumulate pacing debt, or dispatch past the earliest deadline. */
export async function drive(permit: Permit, frames: Frame[], driver: Driver) {
  const { clock } = driver;
  const start = Date.parse(permit.startsAt),
    stop = Date.parse(permit.endsAt);
  const pending = new Set<Promise<void>>();
  let failed = false;
  for (let t = start; t < stop; t += 1000) {
    const second = (t - start) / 1000;
    const accepted: number[] = [];
    try {
      if (t > clock.now()) await clock.sleep(t - clock.now());
      const deadline = Math.min(stop, t + 1000, driver.until());
      for (const [index, frame] of frames.entries()) {
        const scheduled = t + frame.offset;
        while (scheduled > clock.now()) await clock.sleep(scheduled - clock.now());
        if (pending.size >= permit.streams) await Promise.race(pending);
        const now = clock.now();
        if (failed || now >= deadline || now >= scheduled + slotMs || now < scheduled)
          throw new Error('Interrupted send or pacing deadline');
        const operation = driver
          .send(frame, second, deadline, index)
          .then(
            () => {
              accepted.push(index);
            },
            () => {
              failed = true;
            },
          )
          .finally(() => pending.delete(operation));
        pending.add(operation);
      }
      await Promise.all(pending);
      if (failed || clock.now() > deadline) throw new Error('Sender receipt or deadline failure');
    } catch {
      await Promise.all(pending);
      driver.record(second, accepted, 'interrupted');
      throw new Error('Traffic stopped at the pacing or safety deadline');
    }
    driver.record(second, accepted, 'complete');
  }
}

async function live(dir: string) {
  if (
    Object.keys(process.env).some((name) =>
      /^AWS_(?:WEB_IDENTITY_TOKEN_FILE|ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN|PROFILE|DEFAULT_PROFILE|SHARED_CREDENTIALS_FILE|CONFIG_FILE|CONTAINER_.*)$/.test(
        name,
      ),
    ) ||
    process.env.ACTIONS_ID_TOKEN_REQUEST_TOKEN ||
    process.env.NODE_TLS_REJECT_UNAUTHORIZED === '0'
  )
    throw new Error('Use a separate data-only runner');
  const key = required('SANDBOX_APPROVER_SPKI');
  const p = approvedPlan(dir, protectedContext(), key);
  const history = records(dir, p);
  const prior = history.at(-1);
  if (
    !p.capacityProfile ||
    !prior?.probe ||
    history.some((h) => h.issues.length) ||
    p.scenarios[history.length - 2] !== 'V22'
  )
    throw new Error('Complete prior gates before starting the rated trial');
  const { profile } = prepareProfile(strictJson(evidenceAt(dir, p.capacityProfile)), p);
  const permit = authorizeLoad(
    documentAt(dir, 'load'),
    key,
    p,
    fingerprint(prior),
    profile,
    Date.now(),
  );
  validateBaseline(
    documentAt(dir, 'load-start'),
    p,
    profile,
    permit,
    Date.parse(prior.observedAt),
    Date.now(),
  );
  const ca = evidenceAt(dir, p.caSha256);
  const frames = buildFrames(p, profile, permit);
  const origin = Date.now(),
    ticks = performance.now();
  const now = () => Math.max(Date.now(), origin + Math.floor(performance.now() - ticks));
  const guard = {
    budgetCents: profile.budgetCents,
    spentCents: prior.receipt.costCents,
    at: Date.parse(prior.observedAt),
  };
  const until = () => heartbeat(documentAt(dir, 'load-watch'), p, permit, now(), guard);
  until();
  for (const frame of frames) markerBatch(profile, permit, frame, now(), 0);
  const ips = approvedAddresses(p, await resolve4(p.fqdn), permit.addresses);
  const fd = openSync(join(dir, 'sender.ndjson'), 'wx', 0o600);
  const clients = ips.map((ip, index) =>
    loadClient(
      ip,
      permit.fqdn,
      ca,
      permit.wire,
      Math.floor(permit.streams / ips.length) + Number(index < permit.streams % ips.length),
    ),
  );
  try {
    const header = { plan: fingerprint(p), permit: fingerprint(permit), frames };
    writeFileSync(fd, JSON.stringify(header) + '\n');
    fsyncSync(fd);
    await drive(permit, frames, {
      clock: { now, sleep },
      until,
      async send(frame, second, deadline, index) {
        const data = markerBatch(profile, permit, frame, now(), second);
        const client = clients[(second + index) % clients.length]!;
        if (
          now() >=
          Math.min(deadline, Date.parse(permit.startsAt) + second * 1000 + frame.offset + slotMs)
        )
          throw new Error('Load deadline');
        await client.send(
          frame.signal,
          data,
          Math.min(deadline, now() + profile.measurements.senderDeadlineMs),
        );
      },
      record(second, accepted, status) {
        const result = {
          second,
          status,
          accepted: acceptedRanges(accepted),
          at: new Date(now()).toISOString(),
        };
        writeFileSync(fd, JSON.stringify(result) + '\n');
        fsyncSync(fd);
      },
    });
  } finally {
    for (const client of clients) client.close();
    closeSync(fd);
  }
}

if (import.meta.main) {
  try {
    const [flag, dir, ...extra] = process.argv.slice(2);
    if (flag !== '--live' || !dir || extra.length) throw new Error();
    await live(dir);
    console.log('Sender window complete. Reconcile receiver ledgers independently.');
  } catch {
    console.error(
      'Load blocked or interrupted. Restore the sink, preserve the sender ledger and reconcile uncertain requests.',
    );
    process.exitCode = 1;
  }
}
