import type { PutMetricAlarmCommandInput } from '@aws-sdk/client-cloudwatch';

type Attachment = {
  deploymentId: string;
  generation: number;
  alarmTopicArn: string;
  dimensions: Record<string, string>;
};

/** The caller first matches this full metric identity to a current attachment and verified XFS UUID. */
export function attachmentAlarms(binding: Attachment): PutMetricAlarmCommandInput[] {
  const { deploymentId, generation, alarmTopicArn, dimensions } = binding;
  const { InstanceId, VolumeId, path, fstype, device } = dimensions;
  if (
    !Number.isSafeInteger(generation) ||
    generation <= 0 ||
    !/^[a-z][a-z0-9-]{0,30}$/.test(deploymentId) ||
    !/^arn:aws[a-z-]*:sns:[a-z0-9-]+:[0-9]{12}:[a-zA-Z0-9_-]+$/.test(alarmTopicArn) ||
    !/^i-[0-9a-f]{17}$/.test(InstanceId ?? '') ||
    !/^vol-[0-9a-f]{17}$/.test(VolumeId ?? '') ||
    path !== '/var/lib/otelcol/wal' ||
    fstype !== 'xfs' ||
    !device ||
    Object.keys(dimensions).length > 30 ||
    Object.entries(dimensions).some(
      ([k, v]) => !/^[a-zA-Z0-9_.-]{1,255}$/.test(k) || !/^[a-zA-Z0-9_./:-]{1,255}$/.test(v),
    )
  )
    throw new Error('Unverified WAL metric attachment');
  const prefix = `otel-${deploymentId}-wal-${VolumeId}-g${generation}-`;
  const base = {
    Namespace: 'CWAgent',
    Period: 60,
    Statistic: 'Maximum' as const,
    ActionsEnabled: true,
    Dimensions: Object.entries(dimensions)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([Name, Value]) => ({ Name, Value })),
    AlarmActions: [alarmTopicArn],
    OKActions: [alarmTopicArn],
  };
  return [
    ...(
      [
        ['warning', 60, 3],
        ['growth', 70, 3],
        ['critical', 85, 1],
      ] as const
    ).map(([suffix, Threshold, periods]) => ({
      ...base,
      AlarmName: prefix + suffix,
      MetricName: 'disk_used_percent',
      Threshold,
      ComparisonOperator: 'GreaterThanOrEqualToThreshold' as const,
      EvaluationPeriods: periods,
      DatapointsToAlarm: periods,
      TreatMissingData: 'notBreaching',
    })),
    ...['disk_used_percent', 'disk_free', 'disk_total'].map((MetricName) => ({
      ...base,
      AlarmName: prefix + 'missing-' + MetricName,
      MetricName,
      Threshold: 0,
      ComparisonOperator: 'LessThanThreshold' as const,
      EvaluationPeriods: 3,
      DatapointsToAlarm: 3,
      TreatMissingData: 'breaching',
    })),
  ];
}
