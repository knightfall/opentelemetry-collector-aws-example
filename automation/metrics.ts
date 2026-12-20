import {
  CloudWatchClient,
  ListMetricsCommand,
  GetMetricDataCommand,
  PutMetricDataCommand,
  type Metric,
  type MetricDataResult,
} from '@aws-sdk/client-cloudwatch';
import { bounded, config, type Scope } from './aws.js';
import { evaluatePressure, type DiskSample } from './evaluatePressure.js';
import { diskBinding, type WalRecord } from './growth.js';
import { canonical, requireEvidence } from './contracts.js';

let cw: CloudWatchClient | undefined;
export const monitor = (s: Scope) => (cw ??= new CloudWatchClient(config(s)));

export async function emit(
  s: Scope,
  metrics: Record<string, number>,
  dimensions: Record<string, string> = {},
) {
  const Dimensions = Object.entries({ DeploymentId: s.id, ...dimensions }).map(([Name, Value]) => ({
    Name,
    Value,
  }));
  const MetricData = Object.entries(metrics).map(([MetricName, Value]) => ({
    MetricName,
    Dimensions,
    Value,
  }));
  requireEvidence(
    MetricData.length && MetricData.every((m) => Number.isFinite(m.Value)),
    'INVALID_METRICS',
  );
  await monitor(s).send(
    new PutMetricDataCommand({ Namespace: 'Otel/Collector', MetricData }),
    bounded(),
  );
}

export function metricIdentity(wal: WalRecord, metrics: Metric[], name = 'disk_used_percent') {
  const expected = diskBinding(wal).dimensions;
  const candidates = metrics.flatMap((metric) => {
    if (
      metric.Namespace !== 'CWAgent' ||
      metric.MetricName !== name ||
      !metric.Dimensions ||
      !metric.Dimensions.every((d) => d.Name && d.Value)
    )
      return [];
    const dimensions = Object.fromEntries(metric.Dimensions.map((d) => [d.Name!, d.Value!]));
    if (
      Object.keys(dimensions).length !== metric.Dimensions.length ||
      dimensions.InstanceId !== expected.InstanceId ||
      dimensions.VolumeId !== expected.VolumeId ||
      dimensions.path !== expected.path ||
      dimensions.fstype !== 'xfs' ||
      (dimensions.device !== expected.device && dimensions.device !== '/dev/' + expected.device)
    )
      return [];
    return [dimensions];
  });
  requireEvidence(candidates.length === 1 && candidates[0], 'ALARM_DIMENSIONS_UNVERIFIED');
  return candidates[0];
}
export async function discoverDimensions(s: Scope, wal: WalRecord) {
  const { Metrics, NextToken } = await monitor(s).send(
    new ListMetricsCommand({
      Namespace: 'CWAgent',
      MetricName: 'disk_used_percent',
      Dimensions: [
        { Name: 'VolumeId', Value: wal.volumeId },
        { Name: 'InstanceId', Value: wal.owner },
      ],
    }),
    bounded(),
  );
  requireEvidence(!NextToken && Metrics, 'METRICS_INCOMPLETE');
  return metricIdentity(wal, Metrics);
}

export function samples(
  results: MetricDataResult[],
  identity: string,
  minTime: number,
): DiskSample[] {
  const data = new Map<number, Partial<DiskSample>>();
  requireEvidence(
    results.length === 3 && new Set(results.map((r) => r.Id)).size === 3,
    'MISSING_DISK_SERIES',
  );
  for (const series of results) {
    const name = series.Id === 'usage' ? 'usedPercent' : series.Id;
    requireEvidence(
      (name === 'usedPercent' || name === 'free' || name === 'total') &&
        series.StatusCode === 'Complete' &&
        series.Values?.length &&
        series.Timestamps?.length === series.Values.length,
      'MISSING_DISK_SERIES',
    );
    for (const [i, t] of series.Timestamps.entries()) {
      const time = Math.floor(t.getTime() / 1000);
      if (time < minTime) continue;
      const entry = data.get(time) ?? {};
      const value = series.Values[i];
      requireEvidence(
        entry[name] === undefined && value !== undefined && Number.isFinite(value),
        'DUPLICATE_DISK_SAMPLE',
      );
      entry[name] = value;
      data.set(time, entry);
    }
  }
  return [...data.entries()].map(([time, p]) => {
    requireEvidence(
      p.usedPercent !== undefined && p.free !== undefined && p.total !== undefined,
      'INCOMPLETE_DISK_SAMPLE',
    );
    return { time, identity, usedPercent: p.usedPercent, free: p.free, total: p.total };
  });
}
export async function diskPressure(s: Scope, wal: WalRecord, now: number, after = wal.attachedAt) {
  const dims = await discoverDimensions(s, wal);
  return readDiskSeries(s, wal, dims, now, after);
}
// Enrollment has a ten-minute budget. A new series may not appear in ListMetrics yet.
// Query the exact dimensions declared by the agent and reject conflicting measurements.
export async function readDiskSeries(
  s: Scope,
  wal: WalRecord,
  dims: Record<string, string>,
  now: number,
  after: number,
) {
  const Dimensions = Object.entries(dims).map(([Name, Value]) => ({ Name, Value }));
  const identity = canonical([diskBinding(wal).identity, dims]);
  const end = now - (now % 60);
  const input = [
    ['usage', 'disk_used_percent', 'Maximum'],
    ['total', 'disk_total', 'Maximum'],
    ['free', 'disk_free', 'Minimum'],
  ] as const;
  const { MetricDataResults: result, NextToken } = await monitor(s).send(
    new GetMetricDataCommand({
      StartTime: new Date(1000 * (end - 18 * 60)),
      EndTime: new Date(1000 * end),
      MetricDataQueries: input.map(([Id, MetricName, Stat]) => ({
        Id,
        MetricStat: { Period: 60, Stat, Metric: { Namespace: 'CWAgent', MetricName, Dimensions } },
      })),
    }),
    bounded(),
  );
  requireEvidence(result && !NextToken, 'METRICS_INCOMPLETE');
  return evaluatePressure(samples(result, identity, after), identity, now);
}
