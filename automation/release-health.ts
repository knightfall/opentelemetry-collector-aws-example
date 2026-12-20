import { DescribeAlarmsCommand, type MetricAlarm } from '@aws-sdk/client-cloudwatch';
import { bounded, env, type Scope } from './aws.js';
import { requireEvidence } from './contracts.js';
import { gate } from './fences.js';
import { monitor } from './metrics.js';
import { approvedRemoval } from './release-clearance.js';
import { proveRemoval, type Removal } from './release-evidence.js';
import type { Rollout } from './registry.js';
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
  if (s.mode === 'msk')
    common.push(
      'BrokerObservation',
      'OfflinePartitions',
      ...(serving ? ['BrokerRetentionAtRisk', 'BrokerRetentionUnknown'] : []),
    );
  else
    common.push(
      'JournalGaps',
      'BlockedRecoveries',
      'Queues85',
      ...(serving ? ['QueueCoverage', 'WalAlarmGaps', 'WalGrowthStalled', 'WalLockExpiring'] : []),
    );
  return common.map((name) => 'otel-' + s.id + '-' + name);
}
function inventory(s: Scope, alarms: MetricAlarm[], expected: string[], topic: string) {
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
}
export function proveAlarms(s: Scope, alarms: MetricAlarm[], expected: string[], topic: string) {
  inventory(s, alarms, expected, topic);
  requireEvidence(
    alarms.every((a) => a.StateValue === 'OK'),
    'RELEASE_ALARM',
  );
}
async function readAlarms(s: Scope, serving: boolean) {
  const AlarmNames = releaseAlarms(s, serving);
  const alarms = await monitor(s).send(
    new DescribeAlarmsCommand({ AlarmNames, AlarmTypes: ['MetricAlarm'] }),
    bounded(),
  );
  requireEvidence(!alarms.NextToken && alarms.MetricAlarms, 'ALARMS_INCOMPLETE');
  inventory(s, alarms.MetricAlarms, AlarmNames, env('ALARM_TOPIC_ARN'));
  return alarms.MetricAlarms.filter((a) => a.StateValue !== 'OK');
}
export async function healthy(s: Scope, serving: boolean) {
  requireEvidence(!(await readAlarms(s, serving)).length, 'RELEASE_ALARM');
}
export async function releaseHealth(
  w: Run,
  serving = true,
  proposed?: Rollout,
): Promise<Removal['route'] | void> {
  const retiring = await w.read('check-release-alarms', async (now) => {
    const [active, p] = await Promise.all([
      readAlarms(w.s, serving),
      proposed ?? gate(w).then(({ p }) => p),
    ]);
    if (!active.length) return null;
    requireEvidence(serving, 'RELEASE_ALARM');
    return proveRemoval(w.s, active, await approvedRemoval(w, p, now), now);
  });
  if (retiring) return retiring;
}
