import {
  GetMetricDataCommand,
  type MetricAlarm,
  type MetricDataQuery,
} from '@aws-sdk/client-cloudwatch';
import type { Destination } from '../scripts/ubuntu/contract.js';
import { bounded, type Scope } from './aws.js';
import { requireEvidence } from './contracts.js';
import { monitor } from './metrics.js';

export type Removal = { route: 'a' | 'b'; continuing: Destination[] };

const namespace = 'Otel/Collector';
const retry = 'RetryableDeliveryErrors';
const fill = 'QueueUtilizationPercent';
const pressure = 'PressuredQueues';

// Only these exact deployed alarm definitions can be corroborated by the
// bounded metric queries below. Alarm actions and identity are checked first.
function explainable(s: Scope, alarm: MetricAlarm) {
  const prefix = 'otel-' + s.id + '-';
  const retries = alarm.AlarmName === prefix + 'DeliveryRetry';
  const periods = retries ? 3 : 1;
  requireEvidence(
    (retries || (s.mode === 'ebs' && alarm.AlarmName === prefix + 'Queues85')) &&
      alarm.StateValue === 'ALARM' &&
      alarm.Namespace === namespace &&
      alarm.MetricName === (retries ? retry : fill) &&
      alarm.Dimensions?.length === 1 &&
      alarm.Dimensions[0]?.Name === 'DeploymentId' &&
      alarm.Dimensions[0].Value === s.id &&
      alarm.Statistic === (retries ? 'Sum' : 'Maximum') &&
      alarm.Period === 60 &&
      alarm.DatapointsToAlarm === periods &&
      alarm.EvaluationPeriods === periods &&
      alarm.Threshold === (retries ? 1 : 85) &&
      alarm.TreatMissingData === 'notBreaching' &&
      alarm.ComparisonOperator === 'GreaterThanOrEqualToThreshold' &&
      !alarm.Unit &&
      !alarm.Metrics?.length &&
      !alarm.ExtendedStatistic,
    'RELEASE_ALARM',
  );
  return alarm.MetricName;
}

export async function proveRemoval(
  s: Scope,
  active: MetricAlarm[],
  { route, continuing }: Removal,
  now: number,
) {
  const alerts = active.map((alarm) => explainable(s, alarm));
  const end = now - (now % 60);
  const queries: MetricDataQuery[] = [];
  const series = new Map<string, number[]>();
  function read(MetricName: string, destination?: Destination) {
    const Id = 'm' + queries.length;
    const dimensions = {
      DeploymentId: s.id,
      ...(destination && {
        Role: s.mode === 'ebs' ? 'ebs-ingress' : 'msk-egress',
        Destination: destination,
      }),
    };
    const Dimensions = Object.entries(dimensions).map(([Name, Value]) => ({ Name, Value }));
    queries.push({
      Id,
      MetricStat: {
        Metric: { Namespace: namespace, MetricName, Dimensions },
        Period: 60,
        Stat: MetricName === fill ? 'Maximum' : 'Sum',
      },
    });
    return (i: number) => series.get(Id)![i]!;
  }
  const zero = [
    'CriticalDeliveryErrors',
    'UnauthorizedDelivery',
    'ObservabilityGaps',
    ...(s.mode === 'ebs'
      ? ['JournalGaps']
      : ['BrokerObservationGaps', 'BrokerRetentionAtRisk', 'BrokerRetentionUnknown']),
  ].map((metric) => read(metric));
  const aggregate = read(retry);
  const selected = read(retry, route);
  const peers = continuing.map((r) => read(retry, r));
  const ebs = s.mode === 'ebs' && {
    max: read(fill),
    selected: read(fill, route),
    peers: continuing.map((r) => read(fill, r)),
    count: read(pressure),
    selectedCount: read(pressure, route),
  };
  const {
    MetricDataResults: results,
    NextToken,
    Messages,
  } = await monitor(s).send(
    new GetMetricDataCommand({
      MetricDataQueries: queries,
      StartTime: new Date((end - 180) * 1000),
      EndTime: new Date(end * 1000),
      ScanBy: 'TimestampDescending',
    }),
    bounded(),
  );
  requireEvidence(
    !NextToken && !Messages?.length && results?.length === queries.length,
    'RELEASE_ALARM',
  );
  for (const row of results) {
    requireEvidence(
      row.Id &&
        !series.has(row.Id) &&
        queries.some((q) => q.Id === row.Id) &&
        row.StatusCode === 'Complete' &&
        !row.Messages?.length &&
        row.Timestamps?.length === 3 &&
        row.Values?.length === 3 &&
        row.Timestamps.every((t, i) => t.getTime() === (end - 60 * (i + 1)) * 1000) &&
        row.Values.every((v) => Number.isFinite(v) && v >= 0),
      'RELEASE_ALARM',
    );
    series.set(row.Id, row.Values);
  }
  for (let i = 0; i < 3; i++) {
    // Every retry, including replay and ambiguous network failures counted
    // only by the aggregate, must be explained by the departing exporter.
    requireEvidence(
      zero.every((v) => v(i) === 0) &&
        peers.every((v) => v(i) === 0) &&
        Number.isSafeInteger(aggregate(i)) &&
        aggregate(i) === selected(i) &&
        (!alerts.includes(retry) || selected(i) > 0),
      'RELEASE_ALARM',
    );
    if (ebs)
      requireEvidence(
        ebs.max(i) < 100 &&
          ebs.max(i) >= ebs.selected(i) &&
          ebs.peers.every((v) => v(i) < 85 && v(i) <= ebs.max(i)) &&
          Number.isSafeInteger(ebs.count(i)) &&
          ebs.count(i) === ebs.selectedCount(i) &&
          (ebs.max(i) >= 85 ? ebs.count(i) > 0 : ebs.count(i) === 0) &&
          (!ebs.count(i) || ebs.max(i) === ebs.selected(i)) &&
          (i !== 0 || !alerts.includes(fill) || ebs.count(i) > 0),
        'RELEASE_ALARM',
      );
  }
  return route;
}
