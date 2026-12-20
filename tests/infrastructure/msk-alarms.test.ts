import { App } from 'aws-cdk-lib';
import { Template } from 'aws-cdk-lib/assertions';
import { expect, it } from 'vitest';
import { createCollectorStacks } from '../../lib/stacks/index.js';
import type { Environment } from '../../lib/types.js';
import { prepared } from './fixture.js';
import { syntheticEnvironment } from './synthetic.js';

function monitoring(props: Environment) {
  const stacks = createCollectorStacks(new App({ autoSynth: false }), 'Example', props);
  const template = Template.fromStack(stacks.monitoring);
  const alarms = Object.values(template.findResources('AWS::CloudWatch::Alarm')) as {
    Properties: { AlarmName: string; Metrics?: unknown[] };
  }[];
  return {
    dashboard: JSON.stringify(template.findResources('AWS::CloudWatch::Dashboard')),
    byId: (id: string) =>
      alarms.find((a) => a.Properties.AlarmName === 'otel-example-' + id)?.Properties,
    queries: alarms.filter((a) => JSON.stringify(a.Properties.Metrics ?? []).includes('AWS/Kafka')),
  };
}

it.each(['create', 'import'] as const)('alerts on the worst broker in the %s VPC', (network) => {
  const props = prepared('msk', 'serving', network);
  if (!props.egress) throw new Error('Expected MSK');
  const brokers = network === 'create' ? 3 : 6;
  props.buffer.brokers = brokers;
  const { dashboard, byId, queries } = monitoring(props);
  const sns = {
    AlarmActions: [props.alarmTopicArn],
    OKActions: [props.alarmTopicArn],
    ActionsEnabled: true,
  };
  const scope =
    'FROM SCHEMA("AWS/Kafka", "Cluster Name", "Broker ID") ' +
    'WHERE "Cluster Name" = \'otel-example\' AND AWS.AccountId = CURRENT_ACCOUNT_ID()';
  expect(queries).toHaveLength(7);
  for (const [id, metric, threshold, periods] of [
    ['BrokerUnderReplicated', 'UnderReplicatedPartitions', 1, 1],
    ['BrokerUnderMinIsr', 'UnderMinIsrPartitionCount', 1, 1],
    ['BrokerDiskWarning', 'KafkaDataLogsDiskUsed', 70, 3],
    ['BrokerDiskCritical', 'KafkaDataLogsDiskUsed', 85, 1],
  ] as const) {
    expect(dashboard).toContain(metric);
    const pressure = byId(id);
    expect(pressure).toMatchObject({
      ...sns,
      AlarmDescription: expect.stringContaining('restore-msk-delivery'),
      ComparisonOperator: 'GreaterThanOrEqualToThreshold',
      Threshold: threshold,
      EvaluationPeriods: periods,
      DatapointsToAlarm: periods,
      TreatMissingData: 'notBreaching',
    });
    expect(pressure?.Metrics).toEqual([
      {
        Id: 'brokers',
        Period: 60,
        ReturnData: true,
        Expression: 'SELECT MAX(' + metric + ') ' + scope,
      },
    ]);
    for (const field of ['MetricName', 'Namespace', 'Dimensions', 'Period', 'Statistic'])
      expect(pressure).not.toHaveProperty(field);
    const gap = byId(metric + 'Missing');
    expect(gap).toMatchObject({
      ...sns,
      ComparisonOperator: 'LessThanThreshold',
      Threshold: brokers,
      EvaluationPeriods: 3,
      DatapointsToAlarm: 3,
      TreatMissingData: 'breaching',
    });
    expect(gap?.Metrics).toEqual([
      {
        Id: 'brokers',
        Period: 60,
        ReturnData: true,
        Expression: 'SELECT COUNT(' + metric + ') ' + scope,
      },
    ]);
  }
  expect(dashboard).toContain('OfflinePartitionsCount');
  for (const [id, periods, missing, comparison, threshold] of [
    ['OfflinePartitions', 1, 'notBreaching', 'GreaterThanOrEqualToThreshold', 1],
    ['OfflinePartitionsMissing', 3, 'breaching', 'LessThanThreshold', 0],
  ] as const) {
    expect(byId(id)).toMatchObject({
      ...sns,
      Namespace: 'AWS/Kafka',
      MetricName: 'OfflinePartitionsCount',
      Dimensions: [{ Name: 'Cluster Name', Value: 'otel-example' }],
      Period: 60,
      Statistic: 'Maximum',
      ComparisonOperator: comparison,
      Threshold: threshold,
      EvaluationPeriods: periods,
      DatapointsToAlarm: periods,
      TreatMissingData: missing,
    });
  }
});

it('requires broker telemetry after provisioning even before collector traffic', () => {
  const foundation = monitoring(syntheticEnvironment('msk'));
  expect(foundation.queries).toHaveLength(4);
  expect(foundation.byId('OfflinePartitionsMissing')).toBeUndefined();
  const empty = monitoring(prepared('msk', 'empty'));
  expect(empty.queries).toHaveLength(7);
  expect(empty.byId('OfflinePartitionsMissing')).toBeDefined();
});

it('omits managed broker alerts on WAL deployments', () => {
  const ebs = monitoring(prepared('ebs', 'serving'));
  expect(ebs.queries).toHaveLength(0);
  expect(ebs.byId('OfflinePartitions')).toBeUndefined();
  expect(ebs.byId('OfflinePartitionsMissing')).toBeUndefined();
  expect(ebs.dashboard).not.toContain('AWS/Kafka');
});
