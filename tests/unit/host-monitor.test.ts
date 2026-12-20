import { expect, it } from 'vitest';
import type { StartPermit, UnitInspection } from '../../scripts/ubuntu/contract.js';
import { bootUnits, roleServices } from '../../scripts/ubuntu/units.js';
import { metricData } from '../../scripts/ubuntu/telemetry.js';
import { boundedTransition } from '../../scripts/ubuntu/supervisor.js';

const identity = {
  unit: 'collector' as const,
  bootId: 'boot',
  invocationId: 'invocation',
  startId: 'start',
  revision: 'r0042',
  graphDigest: '1'.repeat(64),
  challenge: '2'.repeat(64),
};
const permit: StartPermit = {
  ...identity,
  instanceId: 'i-example',
  state: 'STARTING',
  operationId: 'rollout',
  hostGeneration: 3,
  routeGeneration: 1,
  routes: ['main'],
  expiresAt: 200,
};
const starting: UnitInspection = { state: 'UNKNOWN', slot: permit, invocationId: 'invocation' };
const stopping: StartPermit = {
  ...permit,
  state: 'STOPPING',
  processStart: 'proc',
  stopRequestedAt: 300,
  stopExpiresAt: 390,
};
const exiting: UnitInspection = {
  state: 'RUNNING',
  slot: stopping,
  ready: true,
  invocationId: 'invocation',
  processStart: 'proc',
  startId: identity.startId,
  runningRevision: identity.revision,
  runningGraphDigest: identity.graphDigest,
};

it('keeps an authenticated pre-exec or slow listener startup fenced until the original deadline', () => {
  for (const at of [90, 175, 199])
    expect(boundedTransition(permit, starting, identity, 'i-example', at)).toBe('STARTING');
  for (const at of [0, 200, 201])
    expect(boundedTransition(permit, starting, identity, 'i-example', at)).toBeUndefined();
  for (const change of [
    { instanceId: 'other' },
    { bootId: 'other' },
    { revision: 'r0041' },
    { graphDigest: 'x' },
    { startId: 'other' },
    { state: 'RUNNING' as const },
  ])
    expect(
      boundedTransition({ ...permit, ...change }, starting, identity, 'i-example', 175),
    ).toBeUndefined();
  expect(
    boundedTransition(permit, { ...starting, invocationId: 'other' }, identity, 'i-example', 175),
  ).toBeUndefined();
});

it('accepts only a bounded stop of the drained process while the SSM command is pending', () => {
  expect(boundedTransition(stopping, exiting, identity, 'i-example', 372)).toBe('STOPPING');
  for (const change of [
    { stopExpiresAt: 0 },
    { stopExpiresAt: 391 },
    { stopRequestedAt: 376 },
    { processStart: 'other' },
    { invocationId: 'other' },
  ])
    expect(
      boundedTransition({ ...stopping, ...change }, exiting, identity, 'i-example', 372),
    ).toBeUndefined();
  expect(boundedTransition(stopping, exiting, identity, 'i-example', 390)).toBeUndefined();
  expect(
    boundedTransition(stopping, { ...exiting, slot: permit }, identity, 'i-example', 372),
  ).toBeUndefined();
});

it('does not collapse missing health or unobserved journal evidence into a journal verdict', () => {
  const delta = { critical: 0, retryable: 0, unauthorized: 0, gaps: 0 };
  for (const role of ['ebs-ingress', 'wal-replay'] as const) {
    const failed = { healthy: false, capacity: false };
    const unknown = metricData('example', role, delta, failed);
    expect(unknown.map(({ MetricName }) => MetricName)).toEqual(['ObservabilityGaps']);
    const gap = metricData('example', role, delta, { ...failed, journalGap: true });
    expect(gap.find(({ MetricName }) => MetricName === 'JournalGaps')?.Value).toBe(1);
  }
});

it('separates synchronous monitor checks from the IPC services that acknowledge sends', () => {
  for (const role of ['msk-egress', 'wal-replay'] as const) {
    const units = bootUnits(role);
    expect(roleServices[role]).toContain('otel-monitor.service');
    expect(units['otel-monitor.service']).toContain(' monitor\n');
    expect(units['otel-observe-sender.service']).toContain(' observe-sender\n');
    expect(units['otel-admission.service']).toBeUndefined();
  }
  for (const role of ['msk-ingress', 'ebs-ingress'] as const)
    expect(roleServices[role]).not.toContain('otel-monitor.service');
});
