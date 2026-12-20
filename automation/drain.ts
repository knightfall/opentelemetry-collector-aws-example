import { isDeepStrictEqual } from 'node:util';
import {
  DescribeTargetHealthCommand,
  ElasticLoadBalancingV2Client,
} from '@aws-sdk/client-elastic-load-balancing-v2';
import type {
  HostInspection,
  StartPermit,
  SenderEvidence,
  Destination,
  QueueEvidence,
} from '../scripts/ubuntu/contract.js';
import { bounded, config, env, type Scope } from './aws.js';
import { canonical, hash, requireEvidence } from './contracts.js';

export type Health = { id: string; port: number; state: string; reason?: string };
export function targetsProven(targets: Health[], id: string, ready: boolean) {
  return (
    targets.length === 2 &&
    [4317, 4318].every((port) =>
      targets.some(
        (t) =>
          t.id === id &&
          t.port === port &&
          (ready
            ? t.state === 'healthy'
            : t.state === 'unused' && t.reason === 'Target.NotRegistered'),
      ),
    )
  );
}
let loadBalancer: ElasticLoadBalancingV2Client | undefined;
export async function targets(s: Scope, id: string, ready: boolean) {
  const client = (loadBalancer ??= new ElasticLoadBalancingV2Client(config(s)));
  const groups = env('TARGET_GROUP_ARNS').split(',');
  const prefix =
    'arn:' + s.partition + ':elasticloadbalancing:' + s.region + ':' + s.account + ':targetgroup/';
  requireEvidence(
    groups.length === 2 && new Set(groups).size === 2 && groups.every((g) => g.startsWith(prefix)),
    'TARGET_GROUP_MISMATCH',
  );
  const observed = await Promise.all(
    groups.map(async (TargetGroupArn) => {
      const data = await client.send(
        new DescribeTargetHealthCommand({ TargetGroupArn, Targets: [{ Id: id }] }),
        bounded(),
      );
      const host = data.TargetHealthDescriptions?.[0];
      requireEvidence(
        data.TargetHealthDescriptions?.length === 1 &&
          host?.Target?.Id === id &&
          host.Target.Port &&
          host.TargetHealth?.State,
        'TARGET_UNKNOWN',
      );
      return {
        id,
        port: host.Target.Port,
        state: host.TargetHealth.State,
        ...(host.TargetHealth.Reason ? { reason: host.TargetHealth.Reason } : {}),
      };
    }),
  );
  return targetsProven(observed, id, ready);
}

function senderSettled(p: StartPermit, s: SenderEvidence | undefined, sealed: boolean) {
  requireEvidence(
    s &&
      s.generation === p.invocationId &&
      s.startId === p.startId &&
      s.handshake &&
      (!sealed || s.sealed) &&
      !s.gap &&
      s.sequence > 0 &&
      s.unknown === 0 &&
      s.outstanding === 0 &&
      s.oldestUnsettledSeconds === 0 &&
      s.admitted === s.acknowledged + s.rejected,
    'SENDER_UNSETTLED',
  );
  return s;
}
export function sameProcess(p: StartPermit, x: HostInspection) {
  const c = x[p.unit];
  requireEvidence(
    x.bootId === p.bootId &&
      c.startId === p.startId &&
      c.state === 'RUNNING' &&
      c.runningRevision === p.revision &&
      c.invocationId &&
      c.invocationId === p.invocationId &&
      (p.pid === undefined || c.pid === p.pid) &&
      c.processStart &&
      c.processStart === p.processStart &&
      (c.runningGraphDigest ?? c.graphDigest) === p.graphDigest &&
      isDeepStrictEqual([...(c.runningRoutes ?? c.routes ?? [])].sort(), [...p.routes].sort()),
    'PROCESS_CHANGED',
  );
}
export function exited(x: HostInspection, p: StartPermit, senderRequired: boolean) {
  const c = x[p.unit];
  requireEvidence(
    p.bootId === x.bootId &&
      c.state === 'STOPPED' &&
      c.cleanExit === true &&
      c.queuedJob === false &&
      !c.pid &&
      c.lastStoppedRevision === p.revision &&
      !c.runningRevision &&
      c.listeners?.length === 0,
    'EXIT_UNVERIFIED',
  );
  if (senderRequired) senderSettled(p, x.drain?.sender, true);
}
const coordinate = (q: QueueEvidence) => q.destination + '/' + q.signal;
export function ingressWindow(
  mode: Scope['mode'],
  p: StartPermit,
  observations: HostInspection[],
  park: readonly Destination[],
  now: number,
) {
  const last = observations.at(-1);
  requireEvidence(
    last &&
      observations.length === 3 &&
      last.sampledAt <= now + 3 &&
      last.sampledAt >= now - 15 &&
      p.unit === 'collector' &&
      p.routes.includes('main') &&
      new Set(p.routes).size === p.routes.length,
    'DRAIN_WINDOW',
  );
  requireEvidence(
    (mode === 'ebs' || !park.length) &&
      !park.includes('main') &&
      park.every((r) => p.routes.includes(r)),
    'INVALID_PARK',
  );
  const expected = (mode === 'ebs' ? p.routes : ['main']).flatMap((route) =>
    ['logs', 'traces', 'metrics'].map((signal) => route + '/' + signal),
  );
  let previous: HostInspection | undefined;
  const parked = new Set<Destination>();
  for (const sample of observations) {
    sameProcess(p, sample);
    const current = sample.drain;
    const before = previous?.drain;
    requireEvidence(
      current &&
        current.activeConnections === 0 &&
        current.accepted !== null &&
        current.refused !== null &&
        current.uptime !== null &&
        current.queues.length === expected.length &&
        new Set(current.queues.map(coordinate)).size === expected.length,
      'MISSING_DRAIN_SAMPLE',
    );
    if (before && previous) {
      requireEvidence(
        sample.sampledAt - previous.sampledAt >= 10 &&
          sample.sampledAt - previous.sampledAt <= 60 &&
          before.uptime !== null &&
          current.uptime > before.uptime &&
          current.accepted === before.accepted &&
          current.refused === before.refused,
        'DRAIN_BUSY',
      );
    }
    if (mode === 'msk') {
      const sender = senderSettled(p, current.sender, false);
      if (before?.sender)
        requireEvidence(
          sender.sequence >= before.sender.sequence &&
            sender.admitted === before.sender.admitted &&
            sender.rejected === before.sender.rejected &&
            sender.refused === before.sender.refused,
          'PRODUCER_BUSY',
        );
    }
    for (const q of current.queues) {
      requireEvidence(
        expected.includes(coordinate(q)) &&
          q.failures !== null &&
          q.inFlight !== null &&
          Number.isSafeInteger(q.inFlight) &&
          (q.inFlight === 0 || (q.inFlight > 0 && park.includes(q.destination))),
        'QUEUE_UNOBSERVED',
      );
      if (mode === 'ebs') {
        requireEvidence(
          q.capacityBytes !== null &&
            q.capacityBytes > 0 &&
            q.pendingBytes !== null &&
            q.pendingBytes >= 0 &&
            q.pendingBytes <= q.capacityBytes,
          'QUEUE_UNKNOWN',
        );
        if (q.pendingBytes > 0 || q.inFlight > 0) {
          requireEvidence(park.includes(q.destination), 'QUEUE_NOT_EMPTY');
          if (sample === last) parked.add(q.destination);
        }
      }
      const prior = before?.queues.find((other) => coordinate(other) === coordinate(q));
      if (before)
        requireEvidence(
          prior &&
            prior.capacityBytes === q.capacityBytes &&
            (park.includes(q.destination) || prior.failures === q.failures),
          'EXPORT_FAILED',
        );
    }
    previous = sample;
  }
  return {
    parked: [...parked].sort(),
    times: observations.map((s) => s.sampledAt),
    gateDigest: hash(canonical([p.instanceId, p.startId, p.revision, observations])),
  };
}
