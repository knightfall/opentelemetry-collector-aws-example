import { appendFileSync, existsSync, lstatSync, renameSync } from 'node:fs';
import type { MetricDatum } from '@aws-sdk/client-cloudwatch';
import type { HostCloud } from './cloud.js';
import type { DrainFacts, HostRole } from './contract.js';
import type { MetricWindow } from './monitor.js';
import { now, stateRoot } from './system.js';

type EventCode =
  | 'BOOT'
  | 'STAGED'
  | 'BLOCKED'
  | 'STARTED'
  | 'STOPPED'
  | 'ARMED'
  | 'SUSPENDED'
  | 'PROBE'
  | 'MONITOR_GAP'
  | 'MONITOR_RECOVERED'
  | 'FORWARDER_GAP'
  | 'DELIVERY_GAP'
  | 'EXIT';
export function event(code: EventCode) {
  const path = stateRoot + '/events.log';
  if (existsSync(path)) {
    const st = lstatSync(path);
    if (!st.isFile() || st.uid !== 0 || st.nlink !== 1 || st.mode & 0o077)
      throw new Error('EVENT_LOG');
    if (st.size >= 16 << 20) renameSync(path, path + '.1');
  }
  appendFileSync(path, JSON.stringify({ time: new Date().toISOString(), code }) + '\n', {
    mode: 0o600,
  });
}
type Sample = {
  measurements?: Omit<DrainFacts, 'activeConnections'>;
  certificateDays?: number;
  healthy: boolean;
  journalGap?: boolean;
  capacity: boolean;
  rate?: number;
};
export class InputRate {
  private previous: { time: number; generation: string; count: number } | undefined;
  sample(generation: string | undefined, count: number | null | undefined, time: number) {
    const prior = this.previous;
    if (!generation || count == null || !Number.isSafeInteger(count) || count < 0) {
      this.previous = undefined;
      return;
    }
    this.previous = { time, generation, count };
    if (
      !prior ||
      prior.generation !== generation ||
      count <= prior.count ||
      time - prior.time < 60 ||
      time - prior.time > 66
    )
      return;
    return (count - prior.count) / (time - prior.time);
  }
}
export function metricData(
  deploymentId: string,
  role: HostRole,
  delta: ReturnType<MetricWindow['deltas']>,
  sample: Sample,
): MetricDatum[] {
  const data: MetricDatum[] = [];
  const fleet = role === 'wal-replay' ? 'replay' : role === 'msk-egress' ? 'egress' : 'ingress';
  const add = (MetricName: string, Value: number, extra: Record<string, string> = {}) => {
    if (!Number.isFinite(Value) || Value < 0) throw new Error('INVALID_MEASUREMENT');
    data.push({
      MetricName,
      Value,
      ...(MetricName === 'InputItemsPerSecond' && { Unit: 'Count/Second' as const }),
      Dimensions: Object.entries({ DeploymentId: deploymentId, ...extra }).map(([Name, Value]) => ({
        Name,
        Value,
      })),
    });
  };
  const queues = sample.measurements?.queues ?? [];
  const observedErrors =
    sample.healthy &&
    sample.journalGap === false &&
    delta.gaps === 0 &&
    sample.measurements?.refused != null &&
    queues.length > 0 &&
    queues.every((queue) => queue.failures !== null);
  // A positive observation still matters during a partial outage. Zero
  // requires continuous evidence from every expected failure path.
  if (observedErrors || delta.critical) add('CriticalDeliveryErrors', delta.critical);
  if (observedErrors || delta.retryable) add('RetryableDeliveryErrors', delta.retryable);
  if (observedErrors || delta.unauthorized) add('UnauthorizedDelivery', delta.unauthorized);
  add('ObservabilityGaps', Math.max(delta.gaps, observedErrors ? 0 : 1));
  if ((role === 'ebs-ingress' || role === 'wal-replay') && sample.journalGap !== undefined)
    add('JournalGaps', sample.journalGap ? 1 : 0);
  if (sample.certificateDays !== undefined)
    add('CertificateDaysRemaining', Math.max(0, sample.certificateDays));
  if (role === 'ebs-ingress' && sample.measurements)
    add('CapacityPressure', sample.capacity ? 1 : 0, { Fleet: fleet });
  if (fleet !== 'replay' && sample.rate !== undefined && sample.rate > 0)
    add('InputItemsPerSecond', sample.rate, { Fleet: fleet });
  let max = 0;
  let observed = 0;
  for (const queue of queues) {
    const labels = { Role: role, Destination: queue.destination, Signal: queue.signal };
    if (queue.pendingBytes !== null && queue.capacityBytes !== null && queue.capacityBytes > 0) {
      add('QueueBytes', queue.pendingBytes, labels);
      add('QueueCapacityBytes', queue.capacityBytes, labels);
      max = Math.max(max, (100 * queue.pendingBytes) / queue.capacityBytes);
      observed++;
    }
    if (queue.inFlight !== null) add('InFlightRequests', queue.inFlight, labels);
  }
  const fill = (q: (typeof queues)[number]) => (100 * q.pendingBytes!) / q.capacityBytes!;
  if (observed && observed === queues.length) {
    add('QueueUtilizationPercent', max);
    // A maximum alone can conceal simultaneous pressure on a second queue.
    add('PressuredQueues', queues.filter((q) => fill(q) >= 85).length);
  }
  if (role === 'ebs-ingress' || role === 'msk-egress') {
    for (const Destination of ['main', 'a', 'b'] as const) {
      const group = queues.filter((q) => q.destination === Destination);
      const labels = { Role: role, Destination };
      const retries =
        Destination === 'main' ? 0 : Destination === 'a' ? delta.retryA : delta.retryB;
      const covered =
        observedErrors &&
        group.length === 3 &&
        new Set(group.map((q) => q.signal)).size === 3 &&
        group.every((q) => q.inFlight !== null);
      if (retries || (covered && retries !== undefined))
        add('RetryableDeliveryErrors', retries, labels);
      if (covered && role === 'ebs-ingress' && observed === queues.length) {
        add('QueueUtilizationPercent', Math.max(...group.map(fill)), labels);
        add('PressuredQueues', group.filter((q) => fill(q) >= 85).length, labels);
      }
    }
  }
  return data;
}
export class Publisher {
  private sent = 0;
  private busy = false;
  private readonly inputRate = new InputRate();
  constructor(private readonly cloud: HostCloud) {}
  observe(sample: Sample, window?: MetricWindow) {
    if (this.busy || now() - this.sent < 60) return;
    this.busy = true;
    this.sent = now();
    const delta = window?.deltas() ?? { critical: 0, retryable: 0, unauthorized: 0, gaps: 0 };
    const rate = this.inputRate.sample(
      window?.continuous ? window.generation : undefined,
      sample.measurements?.accepted,
      this.sent,
    );
    const data = metricData(this.cloud.cfg.deploymentId, this.cloud.cfg.role, delta, {
      ...sample,
      ...(rate !== undefined && { rate }),
    });
    void this.cloud
      .report(data)
      .then(
        () => window?.exported(delta),
        () => {
          this.sent = now() - 45;
          event('MONITOR_GAP');
        },
      )
      .finally(() => {
        this.busy = false;
      });
  }
}
