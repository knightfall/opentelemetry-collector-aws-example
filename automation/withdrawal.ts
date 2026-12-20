import type { Destination, Routes, StartPermit } from '../scripts/ubuntu/contract.js';
import { groupIds } from '../lib/msk-groups.js';
import { group } from './admission.js';
import { clock, invokeControl } from './aws.js';
import { Blocked, canonical, deployment, hash, requireEvidence } from './contracts.js';
import type { GroupRow } from './dispositions.js';
import { assertWithdrawal, kafkaSample, validateOffsets, type KafkaSample } from './kafka.js';
import { currentUnit, pendingKey, routeKey, type Rollout } from './registry.js';
import type { Run } from './runtime.js';
import { check, put, required } from './store.js';

export { groupIds, signals } from '../lib/msk-groups.js';

export function boundMembers(
  rows: GroupRow[],
  assignments: Pick<KafkaSample['partitions'][number], 'partition' | 'memberId'>[],
  members: string[],
  peers: StartPermit[],
  route: Destination,
  now: number,
) {
  const found = new Map<string, string>();
  for (const assignment of assignments) {
    const row = rows.find((r) => r.partition === assignment.partition);
    const p = peers.find((peer) => peer.instanceId === row?.ownerInstanceId);
    const member = assignment.memberId;
    requireEvidence(
      member &&
        members.includes(member) &&
        row &&
        row.memberId === member &&
        row.ownerVerifiedAt &&
        row.ownerVerifiedAt >= now - 90 &&
        row.ownerVerifiedAt <= now &&
        (row.ownerEpoch ?? 0) > 0 &&
        p &&
        p.state === 'RUNNING' &&
        p.unit === 'collector' &&
        p.invocationId &&
        p.processStart &&
        p.startId === row.ownerStartId &&
        p.routes.includes(route) &&
        (!found.has(member) || found.get(member) === p.instanceId),
      'OWNER_NOT_VERIFIED',
    );
    found.set(member, p.instanceId);
  }
  requireEvidence(
    found.size === members.length && new Set(found.values()).size === found.size,
    'UNKNOWN_MEMBER',
  );
  return found;
}
type Cohort = { group: string; route: Destination };
type Before = {
  group: string;
  route: Destination;
  departing: string;
  generation: number;
  closing: boolean;
  digest: string;
};
export async function probe(w: Run, name: string, now: number) {
  const request = { schemaVersion: 1, deploymentId: w.s.id, group: name };
  const parsed = kafkaSample.safeParse(await invokeControl(w.s, 'observeKafka', request));
  requireEvidence(
    parsed.success &&
      parsed.data.group === name &&
      parsed.data.deploymentId === w.s.id &&
      parsed.data.observedAt >= now - 15,
    'BROKER_UNAVAILABLE',
  );
  return parsed.data;
}
export async function rowsFor(w: Run, name: string) {
  return w.db.list<GroupRow>('DEPLOY#' + w.s.id, 'GROUP#' + name + '#');
}
// A fresh observer read binds each member to the last independently authenticated grant.
// Knowing that the departing instance is absent from the ASG is insufficient.
async function verified(
  w: Run,
  { group: name, route }: Cohort,
  now: number,
  expected?: Before,
  departing?: string,
) {
  const [view, policy, pending, rows, sample] = await Promise.all([
    group(w.s, 'egress'),
    required<Routes>(w.db, routeKey(w.s.id)),
    w.db.get<Rollout>(pendingKey(w.s.id)),
    rowsFor(w, name),
    probe(w, name, now),
  ]);
  const generation = policy.value.routeGeneration;
  const closing = policy.value.phase === 'CLOSING' && !!pending.value?.disabled.includes(route);
  requireEvidence(
    (closing || policy.value.allowed.includes(route)) &&
      (!expected || (expected.generation === generation && expected.closing === closing)),
    'ROUTE_CHANGED',
  );
  const baseline = rows.map((r) => r.value);
  const at = Math.max(now, clock());
  validateOffsets(sample, baseline, at);
  const groupHosts =
    view.Instances?.filter(
      (h) =>
        h.InstanceId &&
        (h.InstanceId === departing ||
          (h.LifecycleState === 'InService' && h.HealthStatus === 'Healthy')),
    ) ?? [];
  const peers = await Promise.all(
    groupHosts.map((h) => currentUnit(w.db, w.s.id, h.InstanceId!, 'collector')),
  );
  const mapped =
    sample.state === 'Empty'
      ? new Map<string, string>()
      : boundMembers(
          baseline,
          sample.partitions,
          sample.members,
          peers.filter((p) => p !== null),
          route,
          at,
        );
  if (sample.state === 'Empty')
    requireEvidence(
      closing &&
        baseline.every(
          (r) =>
            !r.memberId &&
            !r.ownerInstanceId &&
            (r.lastSealedEpoch ?? 0) > 0 &&
            (r.observedAt ?? 0) >= at - 90,
        ),
      'UNSEALED_MEMBER',
    );
  if (expected) requireEvidence(!mapped.has(expected.departing), 'MEMBER_STILL_ACTIVE');
  const positions = sample.partitions.map((p) => [
    p.partition,
    p.memberId ?? null,
    p.committedNextOffset,
  ]);
  return { sample, baseline, generation, closing, mapped, digest: hash(canonical(positions)) };
}

export async function captureAssignments(w: Run, p: StartPermit, deadline: number) {
  const results: Before[] = [];
  for (const c of groupIds(w.s.id, p.routes)) {
    results.push(
      await w.read(
        'identify-assignment',
        async (now) => {
          const { mapped, digest, generation, closing } = await verified(
            w,
            c,
            now,
            undefined,
            p.instanceId,
          );
          const departing = [...mapped.entries()].find(([, id]) => id === p.instanceId)?.[0];
          requireEvidence(departing, 'NO_ASSIGNMENT');
          return { group: c.group, route: c.route, departing, generation, closing, digest };
        },
        deadline,
      ),
    );
  }
  return results;
}
const retryable = new Set([
  'BROKER_UNAVAILABLE',
  'MEMBER_STILL_ACTIVE',
  'UNSEALED_MEMBER',
  'OWNER_NOT_VERIFIED',
  'ASSIGNMENT_UNSTABLE',
  'ASSIGNMENT_CHANGED',
  'NO_HANDOFF_PROGRESS',
  'BROKER_STALE',
  'UNKNOWN_MEMBER',
  'CONFLICT',
]);
async function afterExit(w: Run, before: Before, now: number) {
  try {
    const { sample, mapped } = await verified(w, before, now, before);
    return { sample, owners: [...mapped].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)) };
  } catch (e) {
    if (e instanceof Blocked && retryable.has(e.code)) return null;
    throw e;
  }
}
// Keep the two complete samples outside durable history (up to 256 partitions).
// The checkpoint contains only a reference and the digest of the immutable observation.
export async function proveWithdrawal(
  w: Run,
  assignments: Before[],
  p: StartPermit,
  deadline: number,
) {
  const digests: string[] = [];
  for (const before of assignments) {
    let complete = false;
    for (let poll = 0; poll < 90 && w.at + 10 < deadline; poll++) {
      const key = deployment(
        w.s.id,
        'HANDOFF#' + w.ref.operationId + '#' + p.startId + '#' + before.group + '#' + poll,
      );
      type Pair = NonNullable<Awaited<ReturnType<typeof afterExit>>>;
      const first = await w.read(
        'sample-handoff',
        async (now) => {
          const previous = await w.db.get<Pair>(key);
          if (previous.value) return hash(canonical(previous.value));
          const value = await afterExit(w, before, now);
          if (!value) return null;
          await w.db.write([put(previous, value)]);
          return hash(canonical(value));
        },
        deadline,
      );
      await w.wait(10, deadline);
      if (!first) continue;
      const result = await w.read(
        'verify-handoff',
        async (now) => {
          const prior = await required<Pair>(w.db, key);
          requireEvidence(hash(canonical(prior.value)) === first, 'HANDOFF_CHANGED');
          const last = await afterExit(w, before, now);
          if (!last || canonical(last.owners) !== canonical(prior.value.owners)) return null;
          const a = prior.value.sample;
          const reference = a.partitions.map((part) => ({
            deploymentId: a.deploymentId,
            clusterArn: a.clusterArn,
            group: a.group,
            topic: a.topic,
            topicId: a.topicId,
            partition: part.partition,
            expectedNextOffset: part.committedNextOffset!,
            routeGeneration: before.generation,
            established: true,
          }));
          try {
            const at = Math.max(now, clock());
            assertWithdrawal(
              a,
              last.sample,
              reference,
              before.departing,
              new Set(last.owners.map(([m]) => m)),
              before.closing && last.sample.state === 'Empty',
              at,
              before.closing,
            );
          } catch (e) {
            if (e instanceof Blocked && retryable.has(e.code)) return null;
            throw e;
          }
          const receipt = await w.db.get<{ digest: string }>(
            deployment(w.s.id, 'WITHDRAWN#' + p.startId + '#' + before.group),
          );
          const digest = hash(canonical([before, first, last]));
          if (receipt.value) return receipt.value.digest;
          const routes = await required<Routes>(w.db, routeKey(w.s.id));
          requireEvidence(routes.value.routeGeneration === before.generation, 'ROUTE_CHANGED');
          await w.db.write([
            check(routes),
            check(prior),
            put(receipt, { digest, before, first, after: last, at: now }),
          ]);
          return digest;
        },
        deadline,
      );
      if (result) {
        digests.push(result);
        complete = true;
        break;
      }
    }
    requireEvidence(complete, 'WITHDRAWAL_TIMEOUT');
  }
  return hash(canonical(digests));
}

export async function verifyRetainedOffsets(w: Run, p: StartPermit, now: number) {
  const policy = await required<Routes>(w.db, routeKey(w.s.id));
  const routes = [...new Set([...p.routes, ...policy.value.allowed])];
  requireEvidence(routes.includes('main'), 'MISSING_BROKER_ROUTES');
  await Promise.all(
    groupIds(w.s.id, routes).map(async (cohort) => {
      const observation = await verified(w, cohort, now);
      requireEvidence(
        ![...observation.mapped.values()].includes(p.instanceId) &&
          observation.baseline.every((row) => row.ownerInstanceId !== p.instanceId),
        'MEMBER_STILL_ACTIVE',
      );
    }),
  );
}
