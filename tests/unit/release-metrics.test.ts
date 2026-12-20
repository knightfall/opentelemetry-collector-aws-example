import { expect, it } from 'vitest';
import { MetricWindow } from '../../scripts/ubuntu/monitor.js';
import { metricData } from '../../scripts/ubuntu/telemetry.js';
import { ForwarderMetrics } from '../../collector/forwarder/metrics.js';
import { failure } from '../../collector/forwarder/relay.js';

const routes = ['main', 'a', 'b'] as const;
const scrape = (second: number, mode: 'ebs-ingress' | 'msk-egress', full: 'a' | 'b') =>
  [
    'otelcol_process_uptime ' + second,
    ...(mode === 'msk-egress'
      ? []
      : routes.flatMap((route) =>
          ['logs', 'metrics', 'traces'].flatMap((signal) => {
            const exporter = route === 'main' ? 'clickhouse/main' : 'otlp_http/' + route;
            const labels = '{exporter="' + exporter + '",data_type="' + signal + '"}';
            return [
              'otelcol_exporter_queue_size' +
                labels +
                ' ' +
                (route === full && signal === 'logs' ? 91 : 1),
              'otelcol_exporter_queue_capacity' + labels + ' 100',
            ];
          }),
        )),
  ].join('\n');
const idle = { verified: true, idleStart: true, noAdmissions: true, noAttempts: true };

for (const role of ['ebs-ingress', 'msk-egress'] as const)
  it.each(['a', 'b'] as const)(
    'preserves explicit retry identity while reporting ' + role + ' aggregate failures for %s',
    (destination) => {
      const metrics = new ForwarderMetrics();
      const window = new MetricWindow('fresh', role, routes);
      window.sample(scrape(1, role, destination), '', 100, idle);
      metrics.start(destination, 'logs')({ ...failure(503, 'retryable'), upstreamStatus: 503 });
      const measurements = window.sample(scrape(2, role, destination), metrics.render(), 101, idle);
      const sample = { measurements, healthy: true, capacity: false, journalGap: false };
      const deltas = window.deltas();
      const data = metricData('example', role, deltas, sample);
      const value = (name: string, route?: string) =>
        data.find(
          (m) =>
            m.MetricName === name &&
            (route
              ? m.Dimensions?.some((d) => d.Name === 'Destination' && d.Value === route) &&
                m.Dimensions.some((d) => d.Name === 'Role' && d.Value === role)
              : m.Dimensions?.length === 1),
        )?.Value;
      expect(value('RetryableDeliveryErrors')).toBe(1);
      for (const route of routes) {
        expect(value('RetryableDeliveryErrors', route)).toBe(route === destination ? 1 : 0);
        if (role === 'ebs-ingress') {
          expect(value('QueueUtilizationPercent', route)).toBe(route === destination ? 91 : 1);
          expect(value('PressuredQueues', route)).toBe(route === destination ? 1 : 0);
        }
      }
      if (role === 'ebs-ingress') expect(value('PressuredQueues')).toBe(1);
      metrics.start(destination, 'logs')(failure(503, 'network'));
      metrics.start(destination, 'traces')({ ...failure(401, 'retryable'), upstreamStatus: 401 });
      window.sample(scrape(3, role, destination), metrics.render(), 102, idle);
      window.exported(deltas);
      const next = metricData('example', role, window.deltas(), sample).filter(
        (m) => m.MetricName === 'RetryableDeliveryErrors',
      );
      expect(next.find((m) => m.Dimensions?.length === 1)?.Value).toBe(2);
      expect(next.filter((m) => m.Dimensions?.length === 3).every((m) => m.Value === 0)).toBe(true);
      const unknown = metricData('example', role, window.deltas(), { ...sample, journalGap: true });
      expect(
        unknown.some(
          (m) =>
            m.MetricName === 'RetryableDeliveryErrors' &&
            m.Dimensions?.length === 3 &&
            m.Value === 0,
        ),
      ).toBe(false);
    },
  );
