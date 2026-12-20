import { App } from 'aws-cdk-lib';
import { Match, Template } from 'aws-cdk-lib/assertions';
import { describe, expect, it } from 'vitest';
import { createCollectorStacks } from '../../lib/stacks/index.js';
import { attachmentAlarms } from '../../lib/constructs/attachment-alarms.js';
import { prepared } from './fixture.js';
import { releaseAlarms } from '../../automation/release-health.js';

const binding = {
  deploymentId: 'example',
  alarmTopicArn: 'arn:aws:sns:ap-southeast-2:111122223333:example-ops',
  generation: 3,
  dimensions: {
    InstanceId: 'i-00000000000000000',
    VolumeId: 'vol-00000000000000001',
    device: 'nvme2n1',
    fstype: 'xfs',
    path: '/var/lib/otelcol/wal',
  },
};

it('reconciles complete attachment dimensions, runway thresholds and missing measurements independently', () => {
  const alarms = attachmentAlarms(binding);
  expect(alarms).toHaveLength(6);
  for (const alarm of alarms) {
    expect(alarm.AlarmName).toContain('otel-example-wal-vol-00000000000000001-g3-');
    expect(alarm.Period).toBe(60);
    expect(alarm.AlarmActions).toEqual([binding.alarmTopicArn]);
    expect(Object.fromEntries(alarm.Dimensions!.map(({ Name, Value }) => [Name, Value]))).toEqual(
      binding.dimensions,
    );
  }
  expect(
    alarms
      .filter((a) => a.TreatMissingData === 'notBreaching')
      .map((a) => [a.Threshold, a.DatapointsToAlarm, a.EvaluationPeriods]),
  ).toEqual([
    [60, 3, 3],
    [70, 3, 3],
    [85, 1, 1],
  ]);
  expect(
    alarms
      .filter((a) => a.TreatMissingData === 'breaching')
      .map((a) => a.MetricName)
      .sort(),
  ).toEqual(['disk_free', 'disk_total', 'disk_used_percent']);
  const moved = attachmentAlarms({
    ...binding,
    generation: 4,
    dimensions: { ...binding.dimensions, device: 'nvme5n1' },
  });
  expect(moved[0]?.AlarmName).toContain('vol-00000000000000001-g4-');
  expect(moved[0]?.Dimensions).toContainEqual({ Name: 'device', Value: 'nvme5n1' });
  for (const change of [{ VolumeId: '' }, { device: '' }, { path: '/' }, { fstype: 'ext4' }])
    expect(() =>
      attachmentAlarms({ ...binding, dimensions: { ...binding.dimensions, ...change } }),
    ).toThrow(/attachment/);
});

describe.each(['ebs', 'msk'] as const)('%s monitoring', (mode) => {
  it('separates delivery, intake, fleet and storage views from bounded service logs', () => {
    const props = prepared(mode, 'serving');
    const { monitoring, outputs, collector } = createCollectorStacks(
      new App({ autoSynth: false }),
      'Example',
      props,
    );
    const template = Template.fromStack(monitoring);
    template.hasResourceProperties('AWS::CloudWatch::Dashboard', {
      DashboardName: outputs.dashboardName,
    });
    template.allResourcesProperties('AWS::Logs::LogGroup', { RetentionInDays: 30 });
    const dashboard = JSON.stringify(template.findResources('AWS::CloudWatch::Dashboard'));
    for (const expected of [
      'HealthyHostCount',
      'CriticalDeliveryErrors',
      'CPUUtilization',
      'CertificateDaysRemaining',
      'ReconciliationSuccess',
    ])
      expect(dashboard).toContain(expected);
    expect(dashboard.includes('CapacityPressure')).toBe(mode === 'ebs');
    expect(dashboard.includes('disk_used_percent')).toBe(mode === 'ebs');
    for (const metric of [
      'BrokerLagRecords',
      'BrokerRetainedLagRecords',
      'BrokerLagChange',
      'BrokerWorstPartition',
      'BrokerDataRunwaySeconds',
      'BrokerOffsetRunwaySeconds',
    ])
      expect(dashboard.includes(metric)).toBe(mode === 'msk');
    if (mode === 'msk')
      for (const metric of [
        'BrokerStalledPartitions',
        'BrokerRetentionAtRisk',
        'BrokerRetentionUnknown',
      ])
        template.hasResourceProperties('AWS::CloudWatch::Alarm', {
          MetricName: metric,
          Threshold: 1,
          AlarmActions: [props.alarmTopicArn],
          ActionsEnabled: true,
          TreatMissingData: 'notBreaching',
        });
    expect(dashboard).not.toContain('FILL(');
    for (const threshold of [7, 30])
      template.hasResourceProperties('AWS::CloudWatch::Alarm', {
        MetricName: 'CertificateDaysRemaining',
        Statistic: 'Minimum',
        Threshold: threshold,
        AlarmActions: [props.alarmTopicArn],
      });
    template.hasResourceProperties('AWS::CloudWatch::Alarm', {
      Namespace: 'AWS/AutoScaling',
      MetricName: 'GroupTerminatingRetainedInstances',
      Threshold: 1,
      EvaluationPeriods: 1,
      AlarmActions: [props.alarmTopicArn],
    });
    const instances = Template.fromStack(collector);
    const fleets = mode === 'msk' ? ['ingress', 'egress'] : ['ingress'];
    instances.resourceCountIs('AWS::AutoScaling::ScalingPolicy', fleets.length);
    instances.allResourcesProperties('AWS::AutoScaling::ScalingPolicy', {
      PolicyType: 'StepScaling',
      AdjustmentType: 'ChangeInCapacity',
      StepAdjustments: [{ MetricIntervalLowerBound: 0, ScalingAdjustment: 1 }],
    });
    instances.allResourcesProperties('AWS::EC2::LaunchTemplate', {
      LaunchTemplateData: Match.objectLike({ Monitoring: { Enabled: true } }),
    });
    for (const role of fleets) {
      const retained = template.findResources('AWS::CloudWatch::Alarm', {
        Properties: Match.objectLike({ AlarmName: 'otel-example-' + role + 'Retained' }),
      });
      const reference = Object.values(retained)[0] as { Properties: { Dimensions: unknown[] } };
      template.hasResourceProperties('AWS::CloudWatch::Alarm', {
        AlarmName: 'otel-example-' + role + 'Capacity',
        ...(mode === 'msk'
          ? {
              Namespace: 'AWS/EC2',
              MetricName: 'CPUUtilization',
              Statistic: 'Average',
              Threshold: 70,
              Dimensions: reference.Properties.Dimensions,
            }
          : {
              Namespace: 'Otel/Collector',
              MetricName: 'CapacityPressure',
              Statistic: 'Maximum',
              Threshold: 1,
              Dimensions: [
                { Name: 'DeploymentId', Value: 'example' },
                { Name: 'Fleet', Value: 'ingress' },
              ],
            }),
        Period: 60,
        EvaluationPeriods: 3,
        DatapointsToAlarm: 3,
        TreatMissingData: 'notBreaching',
        AlarmActions: [props.alarmTopicArn, Match.anyValue()],
      });
    }
    template.hasResourceProperties('AWS::CloudWatch::Alarm', {
      MetricName: 'ObservabilityGaps',
      EvaluationPeriods: 3,
      DatapointsToAlarm: 3,
      TreatMissingData: 'breaching',
    });
  });
});

it.each(['ebs', 'msk'] as const)(
  'keeps %s release prerequisites armed during bootstrap, adding expected-presence gates after activation',
  (mode) => {
    for (const phase of ['empty', 'serving'] as const) {
      const props = prepared(mode, phase);
      const { monitoring } = createCollectorStacks(new App({ autoSynth: false }), 'Example', props);
      const template = Template.fromStack(monitoring);
      const gates = releaseAlarms(
        { ...props.env, mode, id: props.deploymentId, partition: 'aws' },
        phase === 'serving',
      );
      const always = [
        'ReconciliationMissing',
        'RetentionCheckMissing',
        'HookHeartbeat',
        'HookIncidents',
      ];
      for (const id of always) expect(gates).toContain('otel-example-' + id);
      const alarms = Object.values(template.findResources('AWS::CloudWatch::Alarm')) as {
        Properties: {
          AlarmName: string;
          AlarmActions: string[];
          ActionsEnabled: boolean;
          TreatMissingData: string;
        };
      }[];
      for (const name of gates) {
        const matches = alarms.filter((a) => a.Properties.AlarmName === name);
        expect(matches, name).toHaveLength(1);
        const alarm = matches[0]!.Properties;
        expect(alarm.ActionsEnabled, name).toBe(true);
        expect(alarm.AlarmActions, name).toEqual([props.alarmTopicArn]);
        if (phase === 'empty' && alarm.TreatMissingData === 'breaching')
          expect(always.slice(0, 2).map((id) => 'otel-example-' + id)).toContain(name);
      }
      for (const id of [
        'CertificateMissing',
        'ListenerCapacity4317',
        'ListenerCapacity4318',
        ...(mode === 'ebs' ? ['QueueCoverage'] : []),
      ])
        expect(gates.includes('otel-example-' + id)).toBe(phase === 'serving');
    }
  },
);
