import { fingerprint } from './sandbox-plan.js';
import { encodeExports, probeData } from '../collector/schema/probe.js';
import { signals, type Signal } from '../lib/configuration/schema.js';
import type { Profile } from './capacity-report.js';

export type Frame = { signal: Signal; offset: number; first: number; count: number; bytes: number };
export const slotMs = 50;
export const evidenceLimit = 64 * 1024 * 1024;

/** A request is an admission unit. Payload IDs are distinct from both admission and dispatch counts. */
export function ratedFrames(profile: Profile) {
  const { settings, measurements: e, sender } = profile;
  const { signalWeights: w, measuredInputBytesPerSecond: rate } = settings.sizing;
  const requests = signals.reduce((n, s) => n + sender.requestsPerSecond[s], 0);
  if (
    !Number.isSafeInteger(rate) ||
    !Number.isSafeInteger(requests) ||
    requests * 128 > evidenceLimit ||
    sender.streams < 3 ||
    sender.streams > e.connectionLimit ||
    (e.durability === 'ebs' && requests !== e.fleetRequestsPerSecond)
  )
    throw new Error('Unsupported rated request load');
  const sum = signals.reduce((n, s) => n + w[s], 0);
  const frames: Frame[] = [];
  let used = 0;
  for (const signal of signals) {
    const size = signal === signals.at(-1) ? rate - used : Math.floor((rate * w[signal]) / sum);
    used += size;
    const count = e.recordsPerSecond[signal];
    const n = sender.requestsPerSecond[signal];
    if (
      !Number.isSafeInteger(count * n) ||
      !Number.isSafeInteger(count) ||
      !Number.isSafeInteger(size * n) ||
      !Number.isSafeInteger(n) ||
      n < 1 ||
      count < n ||
      count * 2 > size ||
      Math.ceil(size / n) > e.maxRequestBytes ||
      (e.durability === 'msk' && count !== n)
    )
      throw new Error('Unqualified per-signal record or request rate');
    for (let i = 0; i < n; i++) {
      const first = Math.floor((i * count) / n);
      frames.push({
        signal,
        offset: i / n,
        first,
        count: Math.floor(((i + 1) * count) / n) - first,
        bytes: Math.floor(((i + 1) * size) / n) - Math.floor((i * size) / n),
      });
    }
  }
  // Signed profile v2 spreads each signal over 20 bounded slots. No late dispatch into a later slot.
  frames.sort((a, b) => a.offset - b.offset);
  for (const frame of frames) frame.offset = Math.floor(frame.offset * (1000 / slotMs)) * slotMs;
  return frames;
}

export type Bucket = Pick<Frame, 'signal' | 'count' | 'bytes'> & { requests: number };
export function requestHistogram(frames: Frame[]) {
  const bins = new Map<string, Bucket>();
  for (const { signal, bytes, count } of frames) {
    const key = signal + '/' + bytes + '/' + count;
    const bin = bins.get(key) ?? { signal, bytes, count, requests: 0 };
    bin.requests++;
    bins.set(key, bin);
  }
  return [...bins.values()];
}
export function markerBatch(
  profile: Profile,
  permit: { maxRequestBytes: number },
  frame: Frame,
  now: number,
  second: number,
) {
  const { signal } = frame;
  const data: ReturnType<typeof probeData> = {
    traces: { resourceSpans: [] },
    logs: { resourceLogs: [] },
    metrics: { resourceMetrics: [] },
  };
  const padding = { key: 'sandbox.padding', value: { stringValue: '' } };
  const first = second * profile.measurements.recordsPerSecond[signal] + frame.first;
  for (let i = 0; i < frame.count; i++) {
    const id = fingerprint({ run: profile.runId, signal, ordinal: first + i }).slice(0, 32);
    const item = probeData(id, now);
    const resource = item.logs.resourceLogs[0]!.resource;
    if (i === 0) resource.attributes.push(padding);
    if (signal === 'logs') data.logs.resourceLogs.push(...item.logs.resourceLogs);
    else if (signal === 'traces') data.traces.resourceSpans.push(...item.traces.resourceSpans);
    else {
      item.metrics.resourceMetrics[0]!.scopeMetrics[0]!.metrics.length =
        profile.measurements.metricFamilies;
      data.metrics.resourceMetrics.push(...item.metrics.resourceMetrics);
    }
  }
  let bytes = encodeExports(data)[signal];
  let n = 0;
  for (let i = 0; i < 5 && bytes.length !== frame.bytes; i++) {
    n += frame.bytes - bytes.length;
    if (n < 0 || n > permit.maxRequestBytes) break;
    padding.value.stringValue = 'x'.repeat(n);
    bytes = encodeExports(data)[signal];
  }
  if (bytes.length !== frame.bytes) throw new Error('Request shape cannot fit approved bytes');
  return bytes;
}
