import { aws_cloudwatch as cw, type Stack } from 'aws-cdk-lib';
import type { Collector } from '../stacks/collector.js';
import type { Networking } from '../stacks/networking.js';
import type { Environment } from '../types.js';
import { names } from './names.js';

export const namespace = 'Otel/Collector';
type Alarm = {
  id: string;
  metric: string;
  source?: string;
  dimensions?: Record<string, string>;
  statistic?: 'Sum' | 'Maximum' | 'Minimum' | 'Average';
  periods?: number;
  threshold?: number;
  comparison?: 'LessThanOrEqualToThreshold' | 'LessThanThreshold' | 'GreaterThanOrEqualToThreshold';
  missing?: boolean;
  action?: string;
  enabled?: boolean;
};

export function alarm(scope: Stack, props: Environment, spec: Alarm) {
  const periods = spec.periods ?? 1;
  const target = props.alarmTopicArn;
  return new cw.CfnAlarm(scope, spec.id + 'Alarm', {
    alarmName: names(props).prefix + '-' + spec.id,
    namespace: spec.source ?? namespace,
    metricName: spec.metric,
    dimensions: Object.entries(spec.dimensions ?? { DeploymentId: props.deploymentId }).map(
      ([name, value]) => ({ name, value }),
    ),
    statistic: spec.statistic ?? 'Sum',
    period: 60,
    evaluationPeriods: periods,
    datapointsToAlarm: periods,
    threshold: spec.threshold ?? 1,
    comparisonOperator: spec.comparison ?? 'GreaterThanOrEqualToThreshold',
    treatMissingData: spec.missing ? 'breaching' : 'notBreaching',
    alarmActions: [target, ...(spec.action ? [spec.action] : [])],
    okActions: [target],
    actionsEnabled: spec.enabled ?? true,
  });
}

export function serviceAlarms(
  scope: Stack,
  props: Environment,
  network: Networking,
  fleets: Collector,
) {
  const serving = props.phase === 'serving';
  const add = (spec: Alarm) => alarm(scope, props, spec);
  for (const [index, target] of network.targets.entries()) {
    const source = 'AWS/NetworkELB';
    const dimensions = {
      TargetGroup: target.attrTargetGroupFullName,
      LoadBalancer: network.lb.attrLoadBalancerFullName,
    };
    const metric = 'HealthyHostCount';
    const port = 4317 + index;
    add({
      id: 'ListenerLoss' + port,
      source,
      dimensions,
      metric,
      statistic: 'Maximum',
      comparison: 'LessThanThreshold',
      threshold: 1,
      enabled: serving,
    });
    add({
      id: 'ListenerCapacity' + port,
      source,
      dimensions,
      metric,
      statistic: 'Minimum',
      comparison: 'LessThanThreshold',
      threshold: props.host.min,
      periods: 3,
      missing: serving,
      enabled: serving,
    });
  }
  for (const [role, fleet] of [
    ['ingress', fleets.ingress],
    ['egress', fleets.egress],
  ] as const) {
    if (!fleet) continue;
    add({
      id: role + 'Retained',
      source: 'AWS/AutoScaling',
      metric: 'GroupTerminatingRetainedInstances',
      dimensions: { AutoScalingGroupName: fleet.group.ref },
      statistic: 'Maximum',
    });
    if (!fleet.scaleOut) continue;
    add({
      id: role + 'Capacity',
      ...(props.egress
        ? {
            source: 'AWS/EC2',
            metric: 'CPUUtilization',
            dimensions: { AutoScalingGroupName: fleet.group.ref },
            statistic: 'Average' as const,
            threshold: 70,
          }
        : {
            metric: 'CapacityPressure',
            dimensions: { DeploymentId: props.deploymentId, Fleet: role },
            statistic: 'Maximum' as const,
          }),
      periods: 3,
      action: fleet.scaleOut.ref,
    });
  }
  for (const metric of [
    'CriticalDeliveryErrors',
    'UnauthorizedDelivery',
    'RetainedHosts',
    'StaleOperations',
    'HookIncidents',
  ])
    add({ id: metric, metric });
  add({ id: 'DeliveryRetry', metric: 'RetryableDeliveryErrors', periods: 3 });
  add({ id: 'Telemetry', metric: 'ObservabilityGaps', periods: 3, missing: serving });
  for (const threshold of [30, 7])
    add({
      id: 'Certificate' + threshold,
      metric: 'CertificateDaysRemaining',
      statistic: 'Minimum',
      threshold,
      comparison: 'LessThanOrEqualToThreshold',
      periods: threshold === 30 ? 3 : 1,
      enabled: serving,
    });
  add({
    id: 'CertificateMissing',
    metric: 'CertificateDaysRemaining',
    statistic: 'Minimum',
    comparison: 'LessThanThreshold',
    threshold: 0,
    periods: 3,
    missing: serving,
    enabled: serving,
  });
  if (props.egress) {
    add({ id: 'BrokerObservation', metric: 'BrokerObservationGaps', periods: 3, missing: serving });
    for (const metric of [
      'BrokerStalledPartitions',
      'BrokerRetentionAtRisk',
      'BrokerRetentionUnknown',
    ])
      add({ id: metric, metric, statistic: 'Maximum' });
    add({
      id: 'OfflinePartitions',
      source: 'AWS/Kafka',
      metric: 'OfflinePartitionsCount',
      statistic: 'Maximum',
      dimensions: { 'Cluster Name': names(props).prefix },
    });
  } else {
    for (const metric of [
      'JournalGaps',
      'BlockedRecoveries',
      'HeldRecoveryHosts',
      'UnresolvedRecoveryHosts',
      'WalGrowthCapped',
      'WalForecastClipped',
      'WalAlarmGaps',
      'WalLockExpiring',
      'WalGrowthStalled',
    ])
      add({ id: metric, metric });
    for (const threshold of [60, 85])
      add({
        id: 'Queues' + threshold,
        metric: 'QueueUtilizationPercent',
        statistic: 'Maximum',
        threshold,
        periods: threshold === 60 ? 3 : 1,
      });
    add({
      id: 'QueueCoverage',
      metric: 'QueueUtilizationPercent',
      statistic: 'Maximum',
      threshold: 0,
      comparison: 'LessThanThreshold',
      periods: 3,
      missing: serving,
      enabled: serving,
    });
  }
}
