import { it, expect } from 'vitest';
import {
  decodeHook,
  hookTiming,
  initialHook,
  heartbeat,
  decisionAllowed,
} from '../../automation/hooks.js';
import { example } from '../durable/harness.js';
const event = {
  source: 'aws.autoscaling',
  'detail-type': 'EC2 Instance-terminate Lifecycle Action',
  account: example.account,
  region: example.region,
  detail: {
    AutoScalingGroupName: 'otel-example-ingress',
    LifecycleHookName: 'otel-example-terminate',
    EC2InstanceId: 'i-0123456789abcdef0',
    LifecycleTransition: 'autoscaling:EC2_INSTANCE_TERMINATING',
    LifecycleActionToken: '00000000-0000-4000-8000-000000000042',
  },
};
it('rejects wrong account, origin, group, role, hook, token and transition', () => {
  expect(decodeHook(example, event).role).toBe('ingress');
  for (const patch of [
    { region: 'eu-west-1' },
    { account: '999922223333' },
    { source: 'aws.ec2' },
    { 'detail-type': 'EC2 Instance-launch Lifecycle Action' },
  ])
    expect(() => decodeHook(example, { ...event, ...patch })).toThrow();
  for (const patch of [
    { AutoScalingGroupName: 'otel-other-ingress' },
    { LifecycleHookName: 'otel-example-launch' },
    { LifecycleTransition: 'autoscaling:EC2_INSTANCE_LAUNCHING' },
    { LifecycleActionToken: '' },
  ])
    expect(() =>
      decodeHook(example, { ...event, detail: { ...event.detail, ...patch } }),
    ).toThrow();
});
it('keeps lifecycle tokens out of control records and never stretches the original deadline', () => {
  const evidence = decodeHook(example, event);
  const row = initialHook(evidence, 'sealed-attempt', 100);
  expect(JSON.stringify(row)).not.toContain(event.detail.LifecycleActionToken);
  const updated = heartbeat(row, 130);
  expect(updated.deadline).toBe(row.deadline);
  expect(updated.lastHeartbeat).toBe(130);
  expect(hookTiming(updated, 170)).toBe('DUE');
  expect(hookTiming(updated, 191)).toBe('MISSED');
  expect(() => heartbeat(updated, 191)).toThrow('HEARTBEAT_LOST');
  expect(() => heartbeat(updated, row.deadline + 1)).toThrow('HOOK_EXPIRED');
});
it('only accepts a matching durable drain verdict before release to Auto Scaling', () => {
  const row = initialHook(decodeHook(example, event), 'attempt', 100);
  const verdict = {
    attemptId: 'attempt',
    instanceId: event.detail.EC2InstanceId,
    decision: 'CONTINUE' as const,
    gate: 'DRAINED' as const,
    at: 110,
    digest: '1'.repeat(64),
  };
  expect(() => decisionAllowed(row, verdict, 120)).not.toThrow();
  for (const change of [
    { gate: 'LOCAL_READY' as const },
    { instanceId: 'wrong' },
    { attemptId: 'stale' },
    { at: 80 },
  ]) {
    expect(() => decisionAllowed(row, { ...verdict, ...change }, 120)).toThrow();
  }
  expect(() => decisionAllowed(row, verdict, 200)).toThrow();
});
