import { requireEvidence } from './contracts.js';

export type DiskSample = {
  identity: string;
  time: number;
  usedPercent: number;
  free: number;
  total: number;
};
export type Pressure = {
  trigger: boolean;
  severity: 'OK' | 'WARNING' | 'CRITICAL';
  reason: 'FORECAST' | 'UTILIZATION' | 'NONE';
  trend: 'unknown' | 'flat' | 'growing';
  bytesPerSecond: number;
  runway: number | null;
  latest: DiskSample;
};
export function evaluatePressure(samples: DiskSample[], identity: string, now: number): Pressure {
  const points = samples.slice().sort((a, b) => a.time - b.time);
  const latest = points.at(-1);
  requireEvidence(latest && latest.time <= now && latest.time >= now - 180, 'DISK_STALE');
  requireEvidence(identity && points.every((p) => p.identity === identity), 'DISK_IDENTITY');
  requireEvidence(
    new Set(points.map((p) => p.time)).size === points.length &&
      points.every(
        (p) =>
          Number.isSafeInteger(p.time) &&
          Number.isSafeInteger(p.total) &&
          p.total > 0 &&
          Number.isSafeInteger(p.free) &&
          p.free >= 0 &&
          p.free <= p.total &&
          p.usedPercent >= 0 &&
          p.usedPercent <= 100,
      ),
    'DISK_MEASUREMENT',
  );
  const contiguous = points
    .slice(-16)
    .reverse()
    .findIndex((p, i) => latest.time - p.time !== i * 60 || p.total !== latest.total);
  const last = points
    .slice(-16)
    .reverse()
    .slice(0, contiguous < 0 ? 16 : contiguous);
  const utilization = last.length >= 3 && last.slice(0, 3).every((p) => p.usedPercent >= 70);
  const first = last[15];
  const bytesPerSecond = first ? Math.max(0, (first.free - latest.free) / 900) : 0;
  const runway = bytesPerSecond > 0 ? Math.floor(latest.free / bytesPerSecond) : null;
  const forecast = runway !== null && runway < 12 * 3600;
  return {
    trigger: utilization || forecast,
    reason: utilization ? 'UTILIZATION' : forecast ? 'FORECAST' : 'NONE',
    severity:
      latest.usedPercent >= 85
        ? 'CRITICAL'
        : latest.usedPercent >= 60 || forecast
          ? 'WARNING'
          : 'OK',
    bytesPerSecond,
    runway,
    trend: !first ? 'unknown' : bytesPerSecond > 0 ? 'growing' : 'flat',
    latest,
  };
}
