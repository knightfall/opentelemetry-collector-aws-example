import { DescribeAlarmsCommand, type MetricAlarm } from '@aws-sdk/client-cloudwatch';
import { bounded, env, type Scope } from './aws.js';
import { requireEvidence } from './contracts.js';
import { gate } from './fences.js';
import { monitor } from './metrics.js';
import type { Run } from './runtime.js';
export function releaseAlarms(s: Scope, serving: boolean) {
  const common = [
    'CriticalDeliveryErrors',
    'UnauthorizedDelivery',
    'RetainedHosts',
    'StaleOperations',
    'ReconciliationMissing',
    'RetentionCheckMissing',
    'HookHeartbeat',
    'HookIncidents',
    'Telemetry',
    'DeliveryRetry',
  ];
  if (serving)
    common.push(
      'Certificate7',
      'CertificateMissing',
      'ListenerLoss4317',
      'ListenerLoss4318',
      'ListenerCapacity4317',
      'ListenerCapacity4318',
    );
  if (s.mode === 'msk') common.push('BrokerObservation', 'OfflinePartitions');
  else
    common.push(
      'JournalGaps',
      'BlockedRecoveries',
      'Queues85',
      ...(serving ? ['QueueCoverage'] : []),
    );
  return common.map((name) => 'otel-' + s.id + '-' + name);
}
export function proveAlarms(s: Scope, alarms: MetricAlarm[], expected: string[], topic: string) {
  const prefix = 'arn:' + s.partition + ':cloudwatch:' + s.region + ':' + s.account + ':alarm:';
  requireEvidence(
    expected.length > 0 &&
      new Set(expected).size === expected.length &&
      alarms.length === expected.length &&
      expected.every((name) =>
        alarms.some(
          (a) =>
            a.AlarmName === name &&
            a.AlarmArn === prefix + name &&
            a.ActionsEnabled &&
            a.AlarmActions?.includes(topic) &&
            !!a.StateValue,
        ),
      ),
    'RELEASE_ALARMS_UNKNOWN',
  );
  requireEvidence(
    alarms.every((a) => a.StateValue === 'OK'),
    'RELEASE_ALARM',
  );
}
export async function healthy(s: Scope, serving: boolean) {
  const AlarmNames = releaseAlarms(s, serving);
  const alarms = await monitor(s).send(
    new DescribeAlarmsCommand({ AlarmNames, AlarmTypes: ['MetricAlarm'] }),
    bounded(),
  );
  requireEvidence(!alarms.NextToken && alarms.MetricAlarms, 'ALARMS_INCOMPLETE');
  proveAlarms(s, alarms.MetricAlarms, AlarmNames, env('ALARM_TOPIC_ARN'));
}
export async function releaseHealth(w: Run, serving = true) {
  await w.read('check-release-alarms', async () => {
    await Promise.all([healthy(w.s, serving), gate(w)]);
    return true;
  });
}
