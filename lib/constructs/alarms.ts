import { aws_cloudwatch as cw, type Stack } from 'aws-cdk-lib';
import type { Collector } from '../stacks/collector.js';
import type { Networking } from '../stacks/networking.js';
import type { Environment } from '../types.js';
import { names } from './names.js';

export const namespace = 'Otel/Collector';
type Alarm = {
  id: string;
  description?: string;
  periods?: number;
  threshold?: number;
  comparison?: 'LessThanOrEqualToThreshold' | 'LessThanThreshold' | 'GreaterThanOrEqualToThreshold';
  missing?: boolean;
  action?: string;
  enabled?: boolean;
} & (
  | { expression: string }
  | {
      metric: string;
      source?: string;
      dimensions?: Record<string, string>;
      statistic?: 'Sum' | 'Maximum' | 'Minimum' | 'Average';
    }
);

export function alarm(scope: Stack, props: Environment, spec: Alarm) {
  const periods = spec.periods ?? 1;
  const target = props.alarmTopicArn;
  const measurement =
    'expression' in spec
      ? {
          metrics: [{ id: 'brokers', expression: spec.expression, period: 60, returnData: true }],
        }
      : {
          namespace: spec.source ?? namespace,
          metricName: spec.metric,
          dimensions: Object.entries(spec.dimensions ?? { DeploymentId: props.deploymentId }).map(
            ([name, value]) => ({ name, value }),
          ),
          statistic: spec.statistic ?? 'Sum',
          period: 60,
        };
  return new cw.CfnAlarm(scope, spec.id + 'Alarm', {
    alarmName: names(props).prefix + '-' + spec.id,
    ...(spec.description && { alarmDescription: spec.description }),
    ...measurement,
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

function brokerAlarms(scope: Stack, props: Environment, brokers: number) {
  const cluster = names(props).prefix;
  // Match the exact per-broker schema, including replacement brokers whose IDs
  // need not be contiguous. A cluster-wide average can hide one full disk.
  const source = `FROM SCHEMA("AWS/Kafka", "Cluster Name", "Broker ID") WHERE "Cluster Name" = '${cluster}' AND AWS.AccountId = CURRENT_ACCOUNT_ID()`;
  const runbook = ' See docs/runbooks/operations.md#restore-msk-delivery.';
  const rules = [
    {
      id: 'BrokerUnderReplicated',
      metric: 'UnderReplicatedPartitions',
      threshold: 1,
      periods: 1,
      description: 'Page the streaming owner. Check broker health and restore replication.',
    },
    {
      id: 'BrokerUnderMinIsr',
      metric: 'UnderMinIsrPartitionCount',
      threshold: 1,
      periods: 1,
      description: 'Page the streaming owner. Restore write quorum and check producer retries.',
    },
    {
      id: 'BrokerDiskWarning',
      metric: 'KafkaDataLogsDiskUsed',
      threshold: 70,
      periods: 3,
      description: 'Check the fullest broker, storage growth status, cap and remaining runway.',
    },
    {
      id: 'BrokerDiskCritical',
      metric: 'KafkaDataLogsDiskUsed',
      threshold: 85,
      periods: 1,
      description: 'Page the streaming owner. Restore broker storage headroom before exhaustion.',
    },
  ];
  for (const { metric, description, ...rule } of rules)
    alarm(scope, props, {
      ...rule,
      expression: `SELECT MAX(${metric}) ${source}`,
      description: description + runbook,
    });
  const offline = {
    source: 'AWS/Kafka',
    metric: 'OfflinePartitionsCount',
    dimensions: { 'Cluster Name': cluster },
    statistic: 'Maximum' as const,
  };
  alarm(scope, props, {
    ...offline,
    id: 'OfflinePartitions',
    description: 'Page the streaming owner. Restore partition availability.' + runbook,
  });
  // Native broker metrics begin when the cluster is ACTIVE. Monitor them
  // before enabling traffic. Require at least one sample per expected broker
  // in aggregate. COUNT cannot establish distinct broker identities.
  if (props.phase === 'foundations') return;
  const coverage = {
    periods: 3,
    missing: true,
    comparison: 'LessThanThreshold' as const,
    description:
      'Broker observations incomplete. Verify each live broker and its metrics.' + runbook,
  };
  for (const metric of new Set(rules.map((rule) => rule.metric)))
    alarm(scope, props, {
      ...coverage,
      id: metric + 'Missing',
      expression: `SELECT COUNT(${metric}) ${source}`,
      threshold: brokers,
    });
  alarm(scope, props, { ...offline, ...coverage, id: 'OfflinePartitionsMissing', threshold: 0 });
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
    brokerAlarms(scope, props, props.buffer.brokers);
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
