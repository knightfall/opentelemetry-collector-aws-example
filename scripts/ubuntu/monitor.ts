import { queueId } from '../../collector/render/routes.js';
import { requireProof } from './authority.js';
import { checkActivity, type Activity } from './activity.js';
import type { Destination, DrainFacts, HostRole, QueueEvidence, Signal } from './contract.js';
import { atomic, run, stateRoot, systemctl, walPath } from './system.js';

export function cloudWatchConfig(
  deploymentId: string,
  role: HostRole,
  volumeId?: string,
  region?: string,
) {
  requireProof(/^[a-z0-9][a-z0-9-]{0,62}$/.test(deploymentId), 'DEPLOYMENT');
  if (volumeId !== undefined)
    requireProof(
      /^vol-[a-f0-9]{17}$/.test(volumeId) && (role === 'ebs-ingress' || role === 'wal-replay'),
      'METRIC_SCOPE',
    );
  const fleet = role === 'wal-replay' ? 'replay' : role === 'msk-egress' ? 'egress' : 'ingress';
  return {
    agent: { metrics_collection_interval: 60, run_as_user: 'root', ...(region && { region }) },
    metrics: {
      namespace: 'CWAgent',
      append_dimensions: { InstanceId: '${aws:InstanceId}' },
      metrics_collected: {
        mem: { measurement: ['mem_available_percent', 'mem_used_percent'] },
        cpu: { measurement: ['cpu_usage_idle', 'cpu_usage_iowait'], totalcpu: true },
        ...(volumeId && {
          disk: {
            resources: [walPath],
            measurement: ['used_percent', 'free', 'total'],
            metrics_collection_interval: 60,
            drop_device: false,
            append_dimensions: { VolumeId: volumeId },
          },
        }),
      },
    },
    logs: {
      logs_collected: {
        files: {
          collect_list: [
            {
              file_path: stateRoot + '/events.log',
              log_group_name: '/otel/' + deploymentId + '/' + fleet,
              log_stream_name: '{instance_id}',
              timezone: 'UTC',
            },
          ],
        },
      },
    },
  };
}
export function applyAgent(
  deploymentId: string,
  role: HostRole,
  volumeId?: string,
  region?: string,
): void {
  const base = '/opt/aws/amazon-cloudwatch-agent';
  const path = base + '/etc/amazon-cloudwatch-agent.json';
  atomic(path, JSON.stringify(cloudWatchConfig(deploymentId, role, volumeId, region)), 0o600);
  run(
    base + '/bin/amazon-cloudwatch-agent-ctl',
    ['-a', 'fetch-config', '-m', 'ec2', '-s', '-c', 'file:' + path],
    { timeout: 60000 },
  );
  requireProof(
    systemctl('is-active', 'amazon-cloudwatch-agent.service') === 'active',
    'AGENT_DOWN',
  );
}

export function activeConnections(text: string): number {
  if (!text.trim()) return 0;
  let count = 0;
  for (const line of text.trim().split('\n')) {
    const [state, , , address] = line.trim().split(/\s+/);
    requireProof(state && address && /:(4317|4318)$/.test(address), 'SOCKET_SAMPLE');
    if (!['LISTEN', 'TIME-WAIT', 'TIME_WAIT'].includes(state)) count++;
  }
  return count;
}
export function countConnections(): number {
  return activeConnections(run('/usr/bin/ss', ['-Hant', '( sport = :4317 or sport = :4318 )']));
}

type Row = { key: string; labels: Record<string, string>; value: number };
function parseMetrics(text: string): Row[] {
  requireProof(text.length > 0 && text.length <= 4 << 20, 'METRICS_UNAVAILABLE');
  const result: Row[] = [];
  const known = new Set<string>();
  for (const line of text.split('\n')) {
    if (!line.startsWith('otelcol_')) continue;
    const m = /^(otelcol_[\w]+)(?:\{(.*)\})?\s+([^\s]+)(?:\s+\d+)?$/.exec(line);
    requireProof(m?.[1] && m[3], 'INVALID_METRIC');
    const value = Number(m[3]);
    const labels: Record<string, string> = Object.create(null);
    for (const label of (m[2] ?? '').matchAll(/([a-zA-Z_]\w*)=("(?:[^"\\]|\\.)*")/g)) {
      requireProof(label[1] && label[2] && !Object.hasOwn(labels, label[1]), 'DUPLICATE_LABEL');
      labels[label[1]] = JSON.parse(label[2]);
    }
    const identity = JSON.stringify([m[1], Object.entries(labels).sort()]);
    requireProof(!known.has(identity), 'DUPLICATE_SERIES');
    known.add(identity);
    result.push({ key: m[1], labels, value });
  }
  return result;
}
const suffix = { logs: 'log_records', traces: 'spans', metrics: 'metric_points' };
const signals: Signal[] = ['logs', 'traces', 'metrics'];
type Baseline = {
  // Kept by the continuous supervisor. An idle path needs independent zero-admission
  // evidence for the very same generation before any lazy counter can be inferred.
  idle: readonly string[];
  seen: Set<string>;
};
export function readMetrics(
  text: string,
  role: HostRole,
  routes: readonly Destination[],
  baseline?: Baseline,
  replayQueues?: readonly string[],
): Omit<DrainFacts, 'activeConnections'> {
  const rows = parseMetrics(text);
  const replay = role === 'wal-replay';
  const enabled = (dest: Destination, signal: Signal) =>
    !replay || replayQueues?.includes(queueId(dest, signal));
  const activeSignals = signals.filter((signal) => routes.some((d) => enabled(d, signal)));
  if (replay)
    requireProof(
      replayQueues?.length &&
        routes.every((d) => activeSignals.some((s) => enabled(d, s))) &&
        new Set(replayQueues).size === replayQueues.length &&
        replayQueues.every((id) =>
          routes.some((d) => activeSignals.some((s) => id === queueId(d, s))),
        ),
      'INVALID_REPLAY_SET',
    );
  const uptime = rows.filter((r) => r.key === 'otelcol_process_uptime');
  requireProof(
    uptime.length === 1 && uptime[0] && Number.isFinite(uptime[0].value) && uptime[0].value >= 0,
    'MISSING_UPTIME',
  );
  const get = (key: string, match: Record<string, string>, lazy = false) => {
    const id = JSON.stringify([key, match]);
    const series = rows.filter(
      (row) =>
        row.key === key &&
        Object.entries(match).every(([name, value]) => row.labels[name] === value),
    );
    if (!series.length) {
      requireProof(!baseline?.seen.has(id), 'MISSING_SERIES');
      return lazy && baseline?.idle.includes(id) ? 0 : null;
    }
    if (!series.every((item) => Number.isSafeInteger(item.value) && item.value >= 0)) return null;
    baseline?.seen.add(id);
    return series.reduce((sum, r) => sum + r.value, 0);
  };
  const total = (values: (number | null)[]) =>
    values.some((v) => v === null) ? null : values.reduce<number>((sum, v) => sum + (v ?? 0), 0);
  const counters = (type: 'accepted' | 'refused') =>
    total(
      activeSignals.flatMap((signal) =>
        role === 'msk-egress'
          ? routes.map((destination) =>
              get(
                'otelcol_receiver_' + type + '_' + suffix[signal],
                { receiver: 'kafka/' + destination + '_' + signal },
                true,
              ),
            )
          : (replay ? ['http'] : ['grpc', 'http']).map((transport) =>
              get(
                'otelcol_receiver_' + type + '_' + suffix[signal],
                { receiver: 'otlp', transport },
                true,
              ),
            ),
      ),
    );
  const persistent = role === 'ebs-ingress' || role === 'wal-replay';
  const producer = role === 'msk-ingress';
  const targets: readonly Destination[] = producer ? ['main'] : routes;
  const queues: QueueEvidence[] = targets.flatMap((destination) =>
    signals
      .filter((s) => enabled(destination, s))
      .map((signal) => {
        const exporter = producer
          ? 'kafka/msk'
          : destination === 'main'
            ? 'clickhouse/main'
            : 'otlp_http/' + destination;
        const labels = { exporter, data_type: signal };
        const send = get('otelcol_exporter_send_failed_' + suffix[signal], { exporter }, true);
        const enqueue = persistent
          ? get('otelcol_exporter_enqueue_failed_' + suffix[signal], { exporter }, true)
          : 0;
        return {
          destination,
          signal,
          pendingBytes: persistent ? get('otelcol_exporter_queue_size', labels) : null,
          capacityBytes: persistent ? get('otelcol_exporter_queue_capacity', labels) : null,
          inFlight: get('otelcol_exporter_in_flight_requests', labels, true),
          failures: total([send, enqueue]),
        };
      }),
  );
  if (replay) {
    requireProof(
      rows.every(
        (row) => !/^otelcol_receiver_(accepted|refused)_/.test(row.key) || row.value === 0,
      ),
      'UNEXPECTED_REPLAY_TRAFFIC',
    );
    const gauges = rows.filter((row) =>
      ['otelcol_exporter_queue_size', 'otelcol_exporter_queue_capacity'].includes(row.key),
    );
    requireProof(
      gauges.length === queues.length * 2 &&
        gauges.every((row) =>
          queues.some(
            (q) =>
              row.labels.exporter ===
                (q.destination === 'main' ? 'clickhouse/main' : 'otlp_http/' + q.destination) &&
              row.labels.data_type === q.signal,
          ),
        ),
      'UNEXPECTED_REPLAY_QUEUE',
    );
  }
  return {
    uptime: uptime[0].value,
    accepted: counters('accepted'),
    refused: counters('refused'),
    queues,
  };
}

type Coverage = {
  verified: boolean;
  idleStart: boolean;
  noAttempts: boolean;
  noAdmissions: boolean;
  paths?: Activity;
};
type Measurements = Omit<DrainFacts, 'activeConnections'>;
type Delta = {
  critical: number;
  retryable: number;
  unauthorized: number;
  gaps: number;
  retryA?: number;
  retryB?: number;
};

function idlePaths(role: HostRole, routes: readonly Destination[], coverage: Coverage) {
  const list: string[] = [];
  const key = (metric: string, labels: Record<string, string>) =>
    list.push(JSON.stringify([metric, labels]));
  const producer = role === 'msk-ingress';
  const paths = coverage.paths;
  for (const signal of signals) {
    const kafka = role === 'msk-egress';
    for (const source of kafka ? routes : ['grpc', 'http'])
      for (const type of ['accepted', 'refused'] as const) {
        const idle = paths ? !paths[type].includes(source + '/' + signal) : coverage.noAdmissions;
        if (idle)
          key(
            'otelcol_receiver_' + type + '_' + suffix[signal],
            kafka
              ? { receiver: 'kafka/' + source + '_' + signal }
              : { receiver: 'otlp', transport: source },
          );
      }
    for (const dest of producer ? ['main'] : routes) {
      const exporter = producer
        ? 'kafka/msk'
        : dest === 'main'
          ? 'clickhouse/main'
          : 'otlp_http/' + dest;
      const path = dest + '/' + signal;
      if (paths ? !paths.sendFailed.includes(path) : coverage.noAttempts)
        key('otelcol_exporter_send_failed_' + suffix[signal], { exporter });
      if (paths ? !paths.enqueueFailed.includes(path) : coverage.noAttempts)
        key('otelcol_exporter_enqueue_failed_' + suffix[signal], { exporter });
      if (
        paths
          ? (paths.open[path] ?? 0) === 0 && !paths.sendFailed.includes(path)
          : coverage.noAttempts
      )
        key('otelcol_exporter_in_flight_requests', { exporter, data_type: signal });
    }
  }
  return list;
}

type ForwarderRow = { key: string; value: number; outcome?: string; destination?: 'a' | 'b' };
function forwarderCounters(input: string): ForwarderRow[] {
  const result: ForwarderRow[] = [];
  for (const line of input.split('\n')) {
    if (!line.trim() || line.startsWith('#')) continue;
    const match = /^(otel_forwarder_[a-z_]+\{[^}]+\}) (\S+)$/.exec(line);
    const value = Number(match?.[2]);
    requireProof(match?.[1] && Number.isFinite(value) && value >= 0, 'FORWARDER_METRICS');
    if (!match[1].startsWith('otel_forwarder_requests_total{')) continue;
    const outcome = /,outcome="([a-z_]+)"/.exec(match[1])?.[1];
    requireProof(outcome && Number.isSafeInteger(value), 'FORWARDER_OUTCOME');
    // Only the exact bounded labels emitted by ForwarderMetrics can explain
    // a route-specific failure. Unrecognized series remain in the total.
    const destination =
      /^otel_forwarder_requests_total\{destination="([ab])",signal="(?:logs|traces|metrics)",outcome="retryable",status="(?:408|429|502|503|504)"\}$/.exec(
        match[1],
      )?.[1];
    result.push({
      key: match[1],
      value,
      outcome,
      ...(destination === 'a' || destination === 'b' ? { destination } : {}),
    });
  }
  return result;
}

// A window belongs to exactly one process. Once broken it never silently
// restarts, even if a later scrape succeeds or all counters become zero.
export class MetricWindow {
  private readonly seen = new Set<string>();
  private counters = new Map<string, number>();
  private paths: Activity | undefined;
  private uptime = 0;
  private lastAt = 0;
  private firstAt = 0;
  private invalid = false;
  private changes: Required<Delta> = {
    critical: 0,
    retryable: 0,
    unauthorized: 0,
    gaps: 0,
    retryA: 0,
    retryB: 0,
  };
  constructor(
    readonly generation: string,
    private readonly role: HostRole,
    private readonly routes: readonly Destination[],
    private readonly replayQueues?: readonly string[],
  ) {}
  gap() {
    this.invalid = true;
    this.changes.gaps++;
  }
  get continuous() {
    return !!this.firstAt && !this.invalid;
  }
  get baseline() {
    return {
      generation: this.generation,
      firstAt: this.firstAt,
      lastAt: this.lastAt,
      appeared: [...this.seen],
      continuous: this.continuous,
    };
  }
  deltas(): Delta {
    return { ...this.changes };
  }
  exported(delta: Delta) {
    for (const key of Object.keys(delta) as (keyof Delta)[])
      this.changes[key] = Math.max(0, this.changes[key] - (delta[key] ?? 0));
  }
  sample(
    text: string,
    forwarder: string | undefined,
    time: number,
    coverage: Coverage,
  ): Measurements {
    try {
      if (
        !coverage.verified ||
        (!this.firstAt && !coverage.idleStart) ||
        (this.lastAt && (time < this.lastAt || time - this.lastAt > 6))
      )
        this.gap();
      const first = !this.firstAt;
      checkActivity(this.paths, coverage.paths);
      this.paths = coverage.paths && structuredClone(coverage.paths);
      const metrics = readMetrics(
        text,
        this.role,
        this.routes,
        {
          idle: this.invalid ? [] : idlePaths(this.role, this.routes, coverage),
          seen: this.seen,
        },
        this.replayQueues,
      );
      requireProof(metrics.uptime !== null && metrics.uptime >= this.uptime, 'UPTIME_RESET');
      this.uptime = metrics.uptime;
      const rows = parseMetrics(text).filter((row) =>
        /^otelcol_(receiver_(accepted|refused)|exporter_(send_failed|enqueue_failed))_/.test(
          row.key,
        ),
      );
      const counters: ForwarderRow[] = rows.map((row) => ({
        key: row.key + JSON.stringify(Object.entries(row.labels).sort()),
        value: row.value,
      }));
      if (forwarder === undefined) this.changes.gaps++;
      else counters.push(...forwarderCounters(forwarder));
      const current = new Map<string, number>();
      for (const row of counters) {
        requireProof(
          !current.has(row.key) && Number.isSafeInteger(row.value) && row.value >= 0,
          'BAD_COUNTER',
        );
        current.set(row.key, row.value);
        const prior = this.counters.get(row.key) ?? 0;
        requireProof(row.value >= prior, 'COUNTER_RESET');
        if (first && row.value > 0) this.gap();
        const delta = row.value - prior;
        if (row.outcome === 'authentication') this.changes.unauthorized += delta;
        if (row.outcome) {
          if (['network', 'retryable'].includes(row.outcome)) {
            this.changes.retryable += delta;
            if (row.destination && this.routes.includes(row.destination))
              this.changes[row.destination === 'a' ? 'retryA' : 'retryB'] += delta;
          } else if (row.outcome !== 'accepted') this.changes.critical += delta;
        } else if (
          row.key.startsWith('otelcol_exporter_') ||
          row.key.startsWith('otelcol_receiver_refused_')
        )
          this.changes.critical += delta;
      }
      for (const [key, value] of this.counters) {
        if (forwarder === undefined && key.startsWith('otel_forwarder_')) current.set(key, value);
        else requireProof(current.has(key), 'MISSING_COUNTER');
      }
      if (this.role === 'ebs-ingress' || this.role === 'wal-replay')
        requireProof(
          metrics.queues.every(
            (q) => q.pendingBytes !== null && q.capacityBytes !== null && q.capacityBytes > 0,
          ),
          'MISSING_QUEUE',
        );
      this.firstAt ||= time;
      this.lastAt = time;
      this.counters = current;
      if (this.invalid)
        return readMetrics(text, this.role, this.routes, undefined, this.replayQueues);
      return metrics;
    } catch {
      this.gap();
      throw new Error('SCRAPE_GAP');
    }
  }
}
