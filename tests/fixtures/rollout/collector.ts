import { randomUUID } from 'node:crypto';
import { hash } from '../../../automation/contracts.js';
import { renderEbs } from '../../../collector/render/ebs.js';
import { asYaml, parseGraph } from '../../../collector/render/graph.js';
import { ingressPipelines } from '../../../collector/render/receiver.js';
import { signals } from '../../../lib/configuration/schema.js';
import { activity, intake } from '../../../scripts/ubuntu/activity.js';
import type { HostInspection, StartPermit } from '../../../scripts/ubuntu/contract.js';
import { MetricWindow } from '../../../scripts/ubuntu/monitor.js';
import type { LocalRun } from '../local.js';
import type { Recorder } from '../recorders.js';
import { serve, settingsFor } from '../services.js';
import type { Traffic } from '../traffic.js';
import type { TrafficRouter } from './listener.js';

export const nextId = () => randomUUID().replaceAll('-', '');
export const now = () => Math.floor(Date.now() / 1000);
const base = 'i-00000000000000001';
export async function warm(client: Traffic) {
  for (const signal of signals)
    for (const transport of ['grpc', 'http-protobuf'] as const)
      if ((await client.send(signal, nextId(), transport)) !== 'accepted')
        throw new Error('Warmup failed');
}

// Use the rendered persistent OTLP queue and both ingress transports. A and B are
// independent stand-ins for the required main sink in the two isolated scenarios.
export function fixtureGraph(role: 'a' | 'b', revision: string) {
  const { settings, buffer } = settingsFor('ebs', role === 'a' ? '10' : '01');
  const graph = parseGraph(renderEbs(settings, buffer));
  const exporter = 'otlp_http/' + role;
  delete graph.receivers['otlp/probe'];
  graph.exporters = { [exporter]: graph.exporters[exporter]! };
  graph.service.pipelines = ingressPipelines([exporter], false);
  const queue = graph.exporters[exporter]!.sending_queue as { queue_size: number };
  queue.queue_size = (revision === 'r0041' ? 8 : 16) * 1024 * 1024;
  return asYaml(graph);
}
export async function startCollector(
  run: LocalRun,
  role: 'a' | 'b',
  revision: string,
  name: string,
  instanceId = base,
) {
  const yaml = fixtureGraph(role, revision);
  const actor = await serve(run, yaml, { wal: run.folder('fixture-' + role + '-' + name) });
  const p: StartPermit = {
    instanceId,
    unit: 'collector',
    startId: nextId(),
    state: 'RUNNING',
    operationId: 'rollout',
    hostGeneration: 1,
    routeGeneration: 1,
    bootId: nextId(),
    challenge: hash('used'),
    revision,
    graphDigest: hash(yaml),
    invocationId: nextId(),
    processStart: String(Date.now()),
    routes: ['main'],
    expiresAt: now() + 900,
    volumeId: 'vol-11111111111111111',
    filesystemUuid: nextId(),
    queueGeneration: 1,
  };
  return { ...actor, p };
}
export type Worker = Awaited<ReturnType<typeof startCollector>>;
export class Observer {
  private readonly paths = activity();
  private readonly metrics: MetricWindow;
  constructor(
    readonly host: Worker,
    readonly router: TrafficRouter,
    readonly sink: Recorder,
  ) {
    this.metrics = new MetricWindow(host.p.startId, 'ebs-ingress', [sink.role]);
  }
  async sample(): Promise<HostInspection> {
    const { host, sink, router } = this;
    host.process.alive();
    const [raw, forwarder] = await Promise.all([
      host.metrics(),
      fetch('http://127.0.0.1:8889/metrics', { signal: AbortSignal.timeout(2000) }).then((r) =>
        r.text(),
      ),
    ]);
    const sampledAt = now(),
      p = host.p;
    const relevant = forwarder
      .split('\n')
      .filter((row) => row.includes('destination="' + sink.role + '"'));
    const count = (signal: string) =>
      Number(
        relevant
          .find(
            (line) =>
              line.startsWith('otel_forwarder_in_flight{') &&
              line.includes('signal="' + signal + '"'),
          )
          ?.split(' ')
          .at(-1) ?? 0,
      );
    for (const signal of signals) {
      if (sink.attempts.some((x) => x.signal === signal)) intake(this.paths, 'accepted', signal);
      this.paths.open[sink.role + '/' + signal] = count(signal);
    }
    const active = this.metrics.sample(raw, relevant.join('\n'), sampledAt, {
      verified: true,
      idleStart: true,
      noAdmissions: !sink.attempts.length,
      noAttempts: !sink.attempts.length,
      paths: this.paths,
    });
    if (!this.metrics.continuous) throw new Error('Monitoring gap');
    const queues = active.queues.map((q) => ({
      ...q,
      destination: 'main' as const,
      inFlight: count(q.signal) > 0 ? count(q.signal) : q.inFlight,
    }));
    return {
      sampledAt,
      bootId: p.bootId,
      collector: {
        state: 'RUNNING',
        runningRevision: p.revision,
        installedRevision: p.revision,
        ready: true,
        startId: p.startId,
        invocationId: p.invocationId!,
        processStart: p.processStart!,
        runningGraphDigest: p.graphDigest,
        runningRoutes: ['main'],
      },
      forwarder: { state: 'RUNNING' },
      drain: { ...active, activeConnections: router.count(host), queues },
    };
  }
}
