import type { Signal } from '../../lib/configuration/schema.js';
import type { RelayResponse } from './relay.js';

// Every label comes from a finite set, never a URL, a remote message or an inbound header.
export class ForwarderMetrics {
  private readonly samples = new Map<string, number>();

  private increment(metric: string, labels: string, value: number) {
    const key = 'otel_forwarder_' + metric + '{' + labels + '}';
    this.samples.set(key, (this.samples.get(key) ?? 0) + value);
  }
  start(role: 'a' | 'b', signal: Signal) {
    const labels = `destination="${role}",signal="${signal}"`;
    const begin = performance.now();
    this.increment('in_flight', labels, 1);
    return (result: RelayResponse) => {
      this.increment('in_flight', labels, -1);
      this.increment(
        'requests_total',
        labels + `,outcome="${result.outcome}",status="${result.upstreamStatus ?? 0}"`,
        1,
      );
      this.increment('rejected_items_total', labels, result.rejected);
      if (['unknown', 'network'].includes(result.outcome))
        this.increment('ambiguous_total', labels, 1);
      if (result.outcome === 'unknown') this.increment('malformed_replies_total', labels, 1);
      if (result.outcome === 'partial') this.increment('partial_replies_total', labels, 1);
      if (result.outcome === 'authentication' || result.outcome === 'tls')
        this.increment(result.outcome + '_failures_total', labels, 1);
      this.increment('request_duration_seconds_count', labels, 1);
      this.increment('request_duration_seconds_sum', labels, (performance.now() - begin) / 1000);
    };
  }
  render() {
    return Array.from(this.samples, ([series, value]) => series + ' ' + value + '\n').join('');
  }
}
