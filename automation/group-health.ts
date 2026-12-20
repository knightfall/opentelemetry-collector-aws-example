import type { Destination, Routes, StartPermit } from '../scripts/ubuntu/contract.js';
import { group } from './admission.js';
import { clock } from './aws.js';
import { Blocked, canonical, hash, requireEvidence } from './contracts.js';
import { validateOffsets } from './kafka.js';
import { currentUnit, routeKey } from './registry.js';
import type { Run } from './runtime.js';
import { required } from './store.js';
import { boundMembers, groupIds, probe, rowsFor } from './withdrawal.js';

export async function groupProof(
  w: Run,
  c: { group: string; route: Destination },
  now: number,
  p?: StartPermit,
) {
  const [fleet, policy, sample, rows] = await Promise.all([
    group(w.s, 'egress'),
    required<Routes>(w.db, routeKey(w.s.id)),
    probe(w, c.group, now),
    rowsFor(w, c.group),
  ]);
  requireEvidence(policy.value.allowed.includes(c.route), 'ROUTE_CLOSED');
  if (sample.state !== 'Stable') return null;
  const ids =
    fleet.Instances?.filter(
      (i) =>
        i.InstanceId &&
        (i.LifecycleState === 'Pending:Wait' ||
          (i.LifecycleState === 'InService' && i.HealthStatus === 'Healthy') ||
          (i.InstanceId === p?.instanceId && i.LifecycleState === 'Standby')),
    ).map((i) => i.InstanceId!) ?? [];
  const peers = await Promise.all(ids.map((id) => currentUnit(w.db, w.s.id, id, 'collector')));
  const at = Math.max(now, clock());
  const baseline = rows.map((r) => r.value);
  validateOffsets(sample, baseline, at);
  const mapped = boundMembers(
    baseline,
    sample.partitions,
    sample.members,
    peers.filter((m) => m !== null),
    c.route,
    at,
  );
  if (
    p &&
    (![...mapped.values()].includes(p.instanceId) ||
      !peers.some((peer) => peer?.instanceId === p.instanceId && peer.startId === p.startId))
  )
    return null;
  return {
    at: sample.observedAt,
    identity: hash(
      canonical([
        sample.group,
        sample.clusterArn,
        sample.topicId,
        policy.value.routeGeneration,
        sample.partitions.map((part) => part.memberId),
      ]),
    ),
    positions: sample.partitions.map(
      (part) => [part.committedNextOffset!, part.logEndOffset] as const,
    ),
  };
}
export async function readyGroups(w: Run, p: StartPermit, limit: number) {
  for (const c of groupIds(w.s.id, p.routes)) {
    let ready = false;
    for (let i = 0; i < 60 && w.at < limit; i++) {
      ready = await w.read(
        'verify-assigned-member',
        async (now) => {
          try {
            return !!(await groupProof(w, c, now, p));
          } catch (err) {
            if (
              err instanceof Blocked &&
              [
                'OWNER_NOT_VERIFIED',
                'BROKER_UNAVAILABLE',
                'BROKER_STALE',
                'UNKNOWN_MEMBER',
              ].includes(err.code)
            )
              return false;
            throw err;
          }
        },
        limit,
      );
      if (ready) break;
      await w.wait(10, limit);
    }
    requireEvidence(ready, 'MEMBERSHIP_UNPROVEN');
  }
}
