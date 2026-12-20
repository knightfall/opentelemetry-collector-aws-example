import { it, expect } from 'vitest';
import { proveAlarms, releaseAlarms } from '../../automation/release-health.js';
import { fleetState } from '../../automation/fleet-state.js';
import type { AutoScalingGroup } from '@aws-sdk/client-auto-scaling';
const s = {
  id: 'example',
  mode: 'ebs' as const,
  region: 'ap-southeast-2',
  partition: 'aws',
  account: '111122223333',
};
const topic = 'arn:aws:sns:ap-southeast-2:111122223333:alerts';
it('requires complete, enabled, scoped and healthy release alarms and positive delivery health', () => {
  const names = releaseAlarms(s, true);
  const alarms = names.map((name) => ({
    AlarmName: name,
    AlarmArn: 'arn:aws:cloudwatch:' + s.region + ':' + s.account + ':alarm:' + name,
    AlarmActions: [topic],
    ActionsEnabled: true,
    StateValue: 'OK' as const,
  }));
  expect(() => proveAlarms(s, alarms, names, topic)).not.toThrow();
  for (const patch of [
    { AlarmArn: 'wrong' },
    { ActionsEnabled: false },
    { AlarmActions: [] },
    { StateValue: 'ALARM' as const },
    { StateValue: 'INSUFFICIENT_DATA' as const },
  ]) {
    expect(() =>
      proveAlarms(s, [{ ...alarms[0], ...patch }, ...alarms.slice(1)], names, topic),
    ).toThrow();
  }
  expect(() => proveAlarms(s, alarms.slice(1), names, topic)).toThrow();
  expect(names).toContain('otel-example-ListenerCapacity4317');
  expect(names).toContain('otel-example-ListenerCapacity4318');
});
it('rejects an unresolved retained host, symbolic template version and unsafe hook policy', () => {
  const group = {
    AutoScalingGroupName: 'otel-example-ingress',
    AvailabilityZones: ['z1', 'z2', 'z3'],
    MinSize: 3,
    DesiredCapacity: 3,
    MaxSize: 6,
    InstanceLifecyclePolicy: { RetentionTriggers: { TerminateHookAbandon: 'retain' } },
    LaunchTemplate: { LaunchTemplateId: 'lt-0123456789abcdef0', Version: '1' },
    Instances: [
      {
        InstanceId: 'i-00000000000000000',
        LaunchTemplate: { LaunchTemplateId: 'lt-0123456789abcdef0', Version: '1' },
        AvailabilityZone: 'z1',
        HealthStatus: 'Healthy',
        LifecycleState: 'InService',
      },
    ],
  } as AutoScalingGroup;
  expect(fleetState('ingress', group).template.version).toBe(1);
  for (const patch of [
    { InstanceLifecyclePolicy: {} },
    { LaunchTemplate: { ...group.LaunchTemplate, Version: '$Latest' } },
    { Instances: [{ ...group.Instances![0], LifecycleState: 'Terminating:Retained' }] },
  ])
    expect(() => fleetState('ingress', { ...group, ...patch } as AutoScalingGroup)).toThrow();
});
