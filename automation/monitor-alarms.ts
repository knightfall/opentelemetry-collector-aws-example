import {
  DeleteAlarmsCommand,
  DescribeAlarmsCommand,
  ListMetricsCommand,
  PutMetricAlarmCommand,
  type PutMetricAlarmCommandInput,
  type MetricAlarm,
} from '@aws-sdk/client-cloudwatch';
import { attachmentAlarms } from '../lib/constructs/attachment-alarms.js';
import { bounded, env, type Scope } from './aws.js';
import { Blocked, canonical, deployment, hash, requireEvidence } from './contracts.js';
import { diskBinding, type WalRecord } from './growth.js';
import { metricIdentity, monitor } from './metrics.js';
import { check, put, type Present, type Store } from './store.js';

export type AlarmApi = {
  describe: (names: string[]) => Promise<MetricAlarm[]>;
  write: (alarm: PutMetricAlarmCommandInput) => Promise<void>;
  remove: (names: string[]) => Promise<void>;
  dimensions: (w: WalRecord) => Promise<Record<string, string>>;
  topic: string;
};
type Binding = {
  volumeId: string;
  generation: number;
  digest: string;
  dimensions: Record<string, string>;
  retiredAt?: number;
};
const bindingKey = (s: Scope, w: WalRecord) => deployment(s.id, 'ALARMS#' + w.volumeId);

function ordered(dims: MetricAlarm['Dimensions']) {
  return dims?.map((d) => [d.Name, d.Value]).sort(([a], [b]) => String(a).localeCompare(String(b)));
}

export function exactAlarm(found: MetricAlarm, wanted: PutMetricAlarmCommandInput) {
  return (
    found.ActionsEnabled === true &&
    !found.Metrics?.length &&
    !found.InsufficientDataActions?.length &&
    !found.ExtendedStatistic &&
    !found.Unit &&
    canonical(ordered(found.Dimensions)) === canonical(ordered(wanted.Dimensions)) &&
    Object.entries(wanted).every(
      ([key, value]) =>
        key === 'Dimensions' || canonical(found[key as keyof MetricAlarm]) === canonical(value),
    )
  );
}

async function install(api: AlarmApi, alarms: PutMetricAlarmCommandInput[]) {
  const names = alarms.map((a) => a.AlarmName!);
  const current = await api.describe(names);
  const missing = (a: PutMetricAlarmCommandInput, list: MetricAlarm[]) =>
    list.filter((f) => f.AlarmName === a.AlarmName && exactAlarm(f, a)).length !== 1;
  const drift = alarms.filter((a) => missing(a, current));
  if (!drift.length) return false;
  for (const alarm of drift) await api.write(alarm);
  const actual = await api.describe(names);
  requireEvidence(
    actual.length === names.length && alarms.every((a) => !missing(a, actual)),
    'ALARM_DRIFT',
  );
  return true;
}

async function remove(api: AlarmApi, s: Scope, old: Binding) {
  const alarms = attachmentAlarms({
    deploymentId: s.id,
    alarmTopicArn: api.topic,
    generation: old.generation,
    dimensions: old.dimensions,
  });
  requireEvidence(old.dimensions.VolumeId === old.volumeId, 'WRONG_ALARM_VOLUME');
  const names = alarms.map((a) => a.AlarmName!);
  const current = await api.describe(names);
  if (!current.length) return;
  requireEvidence(
    current.every((f) => alarms.some((a) => exactAlarm(f, a))),
    'AMBIGUOUS_OLD_ALARM',
  );
  await api.remove(names);
  requireEvidence((await api.describe(names)).length === 0, 'ALARM_RETIREMENT_UNKNOWN');
}

// Authoritative inventory, one full metric identity and an exact policy readback precede
// the binding. No stale event can promote an older mapping to the active generation.
export async function bindAlarms(s: Scope, db: Store, api: AlarmApi, row: Present<WalRecord>) {
  const w = row.value,
    key = bindingKey(s, w);
  const previous = await db.get<Binding>(key);
  const old = previous.value;
  const dimensions = await api.dimensions(w);
  const digest = hash(canonical([diskBinding(w).identity, dimensions]));
  const generation = w.mappingGeneration;
  requireEvidence(
    !old ||
      (old.volumeId === w.volumeId &&
        (old.generation < generation ||
          (old.generation === generation && !old.retiredAt && old.digest === digest))),
    'STALE_MAPPING',
  );
  const alarms = attachmentAlarms({
    deploymentId: s.id,
    generation,
    alarmTopicArn: api.topic,
    dimensions,
  });
  const changed = await install(api, alarms);
  if (!old || old.digest !== digest) {
    const next = { volumeId: w.volumeId, generation, digest, dimensions };
    // If retirement fails after creating the replacement, retry against the same old record.
    if (old && !old.retiredAt) {
      requireEvidence((await db.get(row.key)).stamp === row.stamp, 'MAPPING_CHANGED');
      await remove(api, s, old);
    }
    try {
      await db.write([check(row), put(previous, next)]);
    } catch (error) {
      if (!(error instanceof Blocked && error.code === 'CONFLICT')) throw error;
      // An event and the inventory pass can independently prove the same binding.
      const [current, physical] = await Promise.all([db.get<Binding>(key), db.get(row.key)]);
      requireEvidence(
        physical.stamp === row.stamp &&
          current.value &&
          canonical(current.value) === canonical(next),
        'MAPPING_CHANGED',
      );
    }
  }
  return { dimensions, changed };
}

export async function retireAlarms(
  s: Scope,
  db: Store,
  api: AlarmApi,
  row: Present<WalRecord>,
  now: number,
  detached?: () => Promise<boolean>,
) {
  const previous = await db.get<Binding>(bindingKey(s, row.value));
  const old = previous.value;
  if (!old || old.retiredAt) return;
  requireEvidence(
    !row.value.mount &&
      (row.value.unmountedAt ||
        (detached &&
          row.value.snapshotId &&
          'writerFence' in row.value &&
          row.value.writerFence === 'COMPUTE_STOPPED' &&
          'preservationId' in row.value &&
          row.value.preservationId)) &&
      old.volumeId === row.value.volumeId &&
      old.generation === row.value.mappingGeneration &&
      (!detached || (await detached())) &&
      (await db.get(row.key)).stamp === row.stamp,
    'UNRESOLVED_ATTACHMENT',
  );
  await remove(api, s, old);
  await db.write([check(row), put(previous, { ...old, retiredAt: now })]);
}

export function alarmServices(s: Scope): AlarmApi {
  const client = monitor(s);
  return {
    topic: env('ALARM_TOPIC_ARN'),
    async describe(AlarmNames) {
      const response = await client.send(new DescribeAlarmsCommand({ AlarmNames }), bounded());
      requireEvidence(
        !response.NextToken && !response.CompositeAlarms?.length && response.MetricAlarms,
        'ALARM_INVENTORY',
      );
      return response.MetricAlarms;
    },
    async write(input) {
      await client.send(new PutMetricAlarmCommand(input), bounded());
    },
    async remove(AlarmNames) {
      await client.send(new DeleteAlarmsCommand({ AlarmNames }), bounded());
    },
    async dimensions(w) {
      const dims = await Promise.all(
        ['disk_used_percent', 'disk_total', 'disk_free'].map(async (MetricName) => {
          const { Metrics, NextToken } = await client.send(
            new ListMetricsCommand({
              Namespace: 'CWAgent',
              MetricName,
              Dimensions: [
                { Name: 'VolumeId', Value: w.volumeId },
                { Name: 'InstanceId', Value: w.owner },
              ],
            }),
            bounded(),
          );
          requireEvidence(
            !NextToken && Metrics && Metrics.every((m) => m.MetricName === MetricName),
            'DISK_METRIC_INCOMPLETE',
          );
          return metricIdentity(w, Metrics, MetricName);
        }),
      );
      const exact = dims[0];
      requireEvidence(
        exact && dims.every((d) => canonical(d) === canonical(exact)),
        'UNEQUAL_DISK_IDENTITIES',
      );
      return exact;
    },
  };
}
