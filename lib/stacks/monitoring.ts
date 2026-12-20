import { workflowAlarms } from '../constructs/workflow-alarms.js';
import { RemovalPolicy, aws_cloudwatch as cw, aws_logs as logs, type Stack } from 'aws-cdk-lib';
import { handlers, logName, workflows } from '../constructs/functions.js';
import { namespace, serviceAlarms } from '../constructs/alarms.js';
import { names } from '../constructs/names.js';
import type { Environment } from '../types.js';
import type { Collector } from './collector.js';
import type { Networking } from './networking.js';

function dashboard(scope: Stack, props: Environment, network: Networking, dashboardName: string) {
  const { deploymentId } = props;
  const { prefix } = names(props);
  const widgets: Record<string, unknown>[] = [];
  function chart(title: string, metrics: unknown[], stat = 'Maximum') {
    const n = widgets.length;
    widgets.push({
      x: (n % 2) * 12,
      y: Math.floor(n / 2) * 6,
      width: 12,
      height: 6,
      type: 'metric',
      properties: {
        view: 'timeSeries',
        period: 60,
        region: props.env.region,
        title,
        stat,
        metrics,
      },
    });
  }
  const custom = (metric: string) => [namespace, metric, 'DeploymentId', deploymentId];
  const fleets = props.egress ? ['ingress', 'egress'] : ['ingress'];
  const byFleet = (metric: string, role: string) => [...custom(metric), 'Fleet', role];
  chart(
    'Healthy ingress targets by listener',
    network.targets.map((target, i) => [
      'AWS/NetworkELB',
      'HealthyHostCount',
      'LoadBalancer',
      network.lb.attrLoadBalancerFullName,
      'TargetGroup',
      target.attrTargetGroupFullName,
      { label: 'TCP ' + (4317 + i) },
    ]),
    'Minimum',
  );
  chart(
    props.egress ? 'Accepted items per second' : 'Accepted items per second and sustained pressure',
    fleets.flatMap((role) => [
      [...byFleet('InputItemsPerSecond', role), { stat: 'Sum' }],
      ...(props.egress ? [] : [byFleet('CapacityPressure', role)]),
    ]),
  );
  chart(
    'Delivery errors and unauthorized sends',
    ['CriticalDeliveryErrors', 'RetryableDeliveryErrors', 'UnauthorizedDelivery'].map(custom),
    'Sum',
  );
  chart('Serving certificate days remaining', [custom('CertificateDaysRemaining')], 'Minimum');
  chart(
    'Serving capacity and CPU by fleet',
    fleets.flatMap((role) => [
      ['AWS/AutoScaling', 'GroupInServiceInstances', 'AutoScalingGroupName', prefix + '-' + role],
      ['AWS/AutoScaling', 'GroupDesiredCapacity', 'AutoScalingGroupName', prefix + '-' + role],
      [
        'AWS/EC2',
        'CPUUtilization',
        'AutoScalingGroupName',
        prefix + '-' + role,
        { yAxis: 'right', stat: 'Average' },
      ],
    ]),
  );
  chart(
    'Missing evidence and stalled operations',
    ['ObservabilityGaps', 'StaleOperations', 'HeartbeatAgeSeconds', 'RetainedHosts'].map(custom),
  );
  if (props.egress) {
    chart('Active and retained MSK backlog in records', [
      byFleet('BrokerLagRecords', 'egress'),
      custom('BrokerLagChange'),
      custom('BrokerRetainedLagRecords'),
      custom('BrokerWorstPartition'),
    ]);
    chart(
      'Observed MSK retention windows in seconds',
      [custom('BrokerDataRunwaySeconds'), custom('BrokerOffsetRunwaySeconds')],
      'Minimum',
    );
    chart('MSK delivery stalls, retention warnings and incomplete observations', [
      custom('BrokerStalledPartitions'),
      custom('BrokerRetentionAtRisk'),
      custom('BrokerRetentionUnknown'),
      custom('BrokerObservationGaps'),
    ]);
    chart('Broker quorum and disk pressure', [
      ['AWS/Kafka', 'OfflinePartitionsCount', 'Cluster Name', prefix],
      ...[
        'UnderReplicatedPartitions',
        'UnderMinIsrPartitionCount',
        'KafkaDataLogsDiskUsed',
        'CpuUser',
      ].map((metric, i) => [
        {
          id: 'broker' + i,
          label: metric,
          expression: `SEARCH('{AWS/Kafka,"Cluster Name","Broker ID"} "Cluster Name"="${prefix}" MetricName="${metric}"', 'Maximum', 60)`,
        },
      ]),
    ]);
  } else {
    chart('Logical queue occupancy and independent journal gaps', [
      custom('QueueUtilizationPercent'),
      custom('JournalGaps'),
    ]);
    chart(
      'XFS utilization and capacity on the selected WAL',
      ['disk_used_percent', 'disk_free', 'disk_total'].map((metric, i) => [
        {
          id: 'disk' + i,
          label: metric,
          yAxis: i ? 'right' : 'left',
          expression: `SEARCH('{CWAgent,InstanceId,VolumeId,device,fstype,path} VolumeId="SELECTED_WAL" path="/var/lib/otelcol/wal" MetricName="${metric}"', 'Maximum', 60)`,
        },
      ]),
    );
    chart(
      'Selected WAL operations and latency',
      ['VolumeReadOps', 'VolumeWriteOps', 'VolumeTotalReadTime', 'VolumeTotalWriteTime'].map(
        (metric) => ['AWS/EBS', metric, 'VolumeId', 'SELECTED_WAL'],
      ),
    );
    chart('Blocked recovery and retained resources', [
      custom('BlockedRecoveries'),
      custom('HeldRecoveryHosts'),
      custom('UnresolvedRecoveryHosts'),
      custom('WalLockExpiring'),
      custom('WalGrowthCapped'),
      custom('ParkedVolumes'),
      custom('RetainedHosts'),
    ]);
  }
  chart('Reconciliation success and progress age', [
    custom('ReconciliationSuccess'),
    ...workflows(props).map((id) => [...custom('ProgressAgeSeconds'), 'Workflow', id]),
  ]);
  chart(
    'Invocation errors and throttling',
    workflows(props).flatMap((id) =>
      ['Errors', 'Throttles'].map((metric) => [
        'AWS/Lambda',
        metric,
        'FunctionName',
        prefix + '-' + id,
      ]),
    ),
    'Sum',
  );
  chart(
    'Failure queue depth and age',
    ['delivery', 'execution', 'hook'].flatMap((kind) =>
      ['ApproximateNumberOfMessagesVisible', 'ApproximateAgeOfOldestMessage'].map((metric) => [
        'AWS/SQS',
        metric,
        'QueueName',
        prefix + '-' + kind + '-failures',
      ]),
    ),
  );
  chart(
    'Blocked and failed work',
    workflows(props).flatMap((id) =>
      ['Failed', 'Blocked'].map((metric) => [...custom(metric), 'Workflow', id]),
    ),
    'Sum',
  );
  const variables = props.egress
    ? []
    : [
        {
          type: 'pattern',
          pattern: 'SELECTED_WAL',
          inputType: 'input',
          id: 'volume',
          label: 'Enrolled WAL volume ID',
          visible: true,
        },
      ];
  return new cw.CfnDashboard(scope, 'OperationsDashboard', {
    dashboardName,
    dashboardBody: scope.toJsonString({
      start: '-PT6H',
      periodOverride: 'inherit',
      widgets,
      variables,
    }),
  });
}

export function monitoringResources(
  scope: Stack,
  props: Environment,
  network: Networking,
  fleets: Collector,
  dashboardName: string,
) {
  const { deploymentId } = props;
  const groups = [
    ...['ingress', ...(props.egress ? ['egress', 'disposition-access'] : ['replay'])].map(
      (name) => '/otel/' + deploymentId + '/' + name,
    ),
    ...handlers(props).map((handler) => logName(deploymentId, handler)),
  ];
  for (const name of groups) {
    const id = name.split('/').at(-1);
    const group = new logs.CfnLogGroup(scope, id + 'Logs', {
      logGroupName: name,
      retentionInDays: 30,
    });
    group.applyRemovalPolicy(RemovalPolicy.RETAIN);
  }
  serviceAlarms(scope, props, network, fleets);
  workflowAlarms(scope, props);
  return dashboard(scope, props, network, dashboardName);
}
