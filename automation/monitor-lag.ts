import { offsetRetentionMinutes } from '../lib/constructs/broker-policy.js';
import type { Routes } from '../scripts/ubuntu/contract.js';
import type { Installed } from './configureInventory.js';
import { joiningGuards, priorSeal } from './broker-joining.js';
import { deployment, requireEvidence } from './contracts.js';
import { groupKey, type GroupRow } from './dispositions.js';
import { decimalOffset } from './partition.js';
import { check, put, type Snapshot, type Store } from './store.js';

type Position = {
  next: string;
  end: string;
  lag: number;
  advancedAt?: number;
  waitingSince?: number;
  since?: number;
  boundary: string;
  boundaryAt: number;
};
type Trend = {
  clusterArn: string;
  topicId: string;
  at: number;
  enabled: boolean;
  routeGeneration: number;
  empty: boolean;
  emptySince?: number;
  positions: Position[];
};

// A closing reader can settle work after the last nonempty lag sweep.
// Bind this one transition to the exact pre-freeze trend and verified seal.
function finalCommit(row: GroupRow, prior: Snapshot<Trend>, generation: number) {
  const receipt = row.closure,
    previous = prior.value;
  return (
    receipt &&
    previous &&
    prior.stamp &&
    priorSeal(row) &&
    receipt.lagStamp === prior.stamp &&
    receipt.epoch === row.lastSealedEpoch &&
    receipt.offset === row.expectedNextOffset &&
    Number.isSafeInteger(receipt.at) &&
    receipt.at >= previous.at &&
    Number.isSafeInteger(receipt.routeGeneration) &&
    receipt.routeGeneration > 0 &&
    receipt.routeGeneration < generation &&
    (previous.enabled
      ? previous.routeGeneration === receipt.routeGeneration - 1
      : previous.routeGeneration === receipt.routeGeneration)
  );
}

// The earliest possible append of the first outstanding record can be bounded
// by an older end offset. Keep that observation until the commit crosses it.
// Never turn the timestamp of a first positive lag sample into a known age.
function position(row: GroupRow, enabled: boolean, at: number, previous?: Position): Position {
  const { expectedNextOffset: next, logStartOffset: start, logEndOffset: end } = row;
  requireEvidence(
    start &&
      end &&
      [start, end, next].every((n) => decimalOffset.safeParse(n).success) &&
      BigInt(start) <= BigInt(next) &&
      BigInt(next) <= BigInt(end) &&
      (!previous || (BigInt(next) >= BigInt(previous.next) && BigInt(end) >= BigInt(previous.end))),
    'INVALID_POSITION',
  );
  const lag = Number(BigInt(end) - BigInt(next));
  requireEvidence(Number.isSafeInteger(lag), 'LAG_OVERFLOW');
  const advanced = previous && BigInt(next) > BigInt(previous.next);
  const advancedAt = advanced ? at : previous?.advancedAt;
  const crossed = previous && BigInt(next) >= BigInt(previous.boundary);
  const since = crossed ? previous.boundaryAt : previous?.since;
  return {
    next,
    end,
    lag,
    ...(advancedAt !== undefined && { advancedAt }),
    ...(enabled && lag > 0 && { waitingSince: advanced ? at : (previous?.waitingSince ?? at) }),
    ...(lag > 0 && since !== undefined && { since }),
    ...(previous && !crossed
      ? { boundary: previous.boundary, boundaryAt: previous.boundaryAt }
      : { boundary: end, boundaryAt: at }),
  };
}

export async function progress(
  db: Store,
  installed: Installed,
  route: Snapshot<Routes>,
  group: string,
  allowed: boolean,
  observedLag: number,
  now: () => number,
) {
  const { id, buffer, clusterArn } = installed;
  requireEvidence(
    buffer.durability === 'msk' &&
      Number.isSafeInteger(buffer.retentionMs) &&
      buffer.retentionMs > 0 &&
      clusterArn &&
      route.value &&
      Number.isSafeInteger(route.value.routeGeneration) &&
      route.value.routeGeneration > 0,
    'INVALID_BROKER_POLICY',
  );
  const [prior, rows] = await Promise.all([
    db.get<Trend>(deployment(id, 'BROKER_LAG#' + group)),
    db.list<GroupRow>('DEPLOY#' + id, 'GROUP#' + group + '#', buffer.partitions),
  ]);
  rows.sort((a, b) => a.value.partition - b.value.partition);
  const first = rows[0]?.value;
  const at = first?.observedAt,
    measuredAt = now();
  const previous = prior.value;
  requireEvidence(
    first &&
      first.topicId &&
      at &&
      at <= measuredAt &&
      measuredAt - at <= 15 &&
      rows.length === buffer.partitions &&
      (!previous ||
        (previous.positions.length === rows.length &&
          previous.at <= at &&
          previous.clusterArn === clusterArn &&
          previous.topicId === first.topicId)),
    'STALE_BROKER_PROOF',
  );
  const destination = route.value.allowed.find((r) => group.startsWith(id + '.' + r + '.'));
  const joining =
    allowed && destination && destination !== 'main' && rows.every(({ value }) => !value.memberId);
  const restoring = joining && destination && route.value.ingress.includes(destination);
  const guards =
    joining && destination
      ? await joiningGuards(
          db,
          installed,
          route.value,
          destination,
          at,
          measuredAt,
          Math.max(...rows.map(({ value }) => value.closure?.at ?? 0)),
        )
      : [];
  const enabled = allowed && !joining;
  const generation = route.value.routeGeneration;
  const positions = rows.map(({ key, value: r }, i) => {
    requireEvidence(
      groupKey(r).sk === key.sk &&
        r.partition === i &&
        r.established &&
        r.deploymentId === id &&
        r.observedAt === at &&
        r.group === group &&
        r.clusterArn === clusterArn &&
        r.topicId === first.topicId &&
        r.topic === id + '.' + group.split('.')[2],
      'PARTITION_SCOPE',
    );
    if (enabled)
      requireEvidence(
        r.ownerVerifiedAt === at &&
          r.memberId &&
          r.ownerInstanceId &&
          r.ownerStartId &&
          r.ownerEpoch &&
          r.ownerEpoch > 0 &&
          !r.frozen,
        'MISSING_OWNER',
      );
    else if (joining) {
      requireEvidence(
        !r.memberId &&
          !r.ownerInstanceId &&
          !r.ownerStartId &&
          !r.ownerEpoch &&
          !r.ownerVerifiedAt &&
          r.lastSealedEpoch !== undefined &&
          (priorSeal(r) || (!restoring && r.lastSealedEpoch === 0 && !r.hadOwner && r.createdBy)) &&
          (((r.frozen || restoring) && r.routeGeneration === generation - 1) ||
            (!r.frozen &&
              r.routeGeneration === generation &&
              r.joiningOffset === r.expectedNextOffset &&
              r.lastSealedEpoch === r.joiningEpoch)) &&
          !(previous?.enabled && previous.routeGeneration === generation) &&
          (!previous ||
            previous.positions[i]?.next === r.expectedNextOffset ||
            (previous.empty === false &&
              ((restoring &&
                previous.routeGeneration === generation - (previous.enabled ? 2 : 1)) ||
                finalCommit(r, prior, generation)))),
        'JOIN_UNSEALED',
      );
    } else if (r.frozen || (installed.phase === 'serving' && route.value?.phase === 'OPEN'))
      requireEvidence(
        r.frozen && !r.memberId && !r.ownerInstanceId && r.lastSealedEpoch !== undefined,
        'FROZEN_GROUP_OPEN',
      );
    return position(r, enabled, at, previous?.positions[i]);
  });
  const lag = positions.reduce((sum, p) => sum + p.lag, 0);
  requireEvidence(lag === observedLag && Number.isSafeInteger(lag), 'INCONSISTENT_LAG');
  const empty = rows.every(({ value }) => !value.memberId);
  // An unobserved historic closure has no reliable start. Only a confirmed
  // previous membership or an authenticated seed can anchor this timer.
  const established = rows.map(({ value }) => value.establishedAt);
  const seeded = established.every(
    (t) => t !== undefined && Number.isSafeInteger(t) && t > 0 && t <= at,
  )
    ? Math.min(...established.map((t) => t!))
    : undefined;
  const emptySince = empty
    ? previous?.empty
      ? previous.emptySince
      : (previous?.at ?? seeded)
    : undefined;
  const trend: Trend = {
    at,
    enabled,
    clusterArn,
    topicId: first.topicId,
    routeGeneration: route.value.routeGeneration,
    empty,
    positions,
    ...(emptySince !== undefined && { emptySince }),
  };
  await db.write([check(route), ...guards, put(prior, trend)]);
  const windowSeconds = Math.floor(buffer.retentionMs / 1000);
  const exposure = positions.flatMap((p) =>
    p.since !== undefined ? [Math.max(0, windowSeconds - (at - p.since))] : [],
  );
  const unknown =
    positions.filter((p) => p.lag > 0 && p.since === undefined).length +
    Number(empty && emptySince === undefined);
  const offsetWindow = offsetRetentionMinutes * 60;
  const offsetRunway =
    emptySince === undefined ? undefined : Math.max(0, offsetWindow - (at - emptySince));
  const risk =
    exposure.filter((t) => t <= windowSeconds / 4).length +
    Number(offsetRunway !== undefined && offsetRunway <= offsetWindow / 4);
  return {
    enabled,
    lag,
    change:
      previous?.enabled === enabled
        ? lag - previous.positions.reduce((sum, p) => sum + p.lag, 0)
        : undefined,
    worst: Math.max(...positions.map((p) => p.lag)),
    stalled: positions.filter((p) => p.waitingSince !== undefined && at - p.waitingSince >= 180)
      .length,
    atRisk: risk,
    unknown,
    dataRunway: exposure.length ? Math.min(...exposure) : undefined,
    offsetRunway,
  };
}

export function aggregate(groups: Awaited<ReturnType<typeof progress>>[]) {
  const active = groups.filter((g) => g.enabled);
  const retained = groups.filter((g) => !g.enabled);
  const lag = active.reduce((v, g) => v + g.lag, 0),
    retainedLag = retained.reduce((v, g) => v + g.lag, 0);
  const data = groups.flatMap((g) => (g.dataRunway === undefined ? [] : [g.dataRunway]));
  const offsets = groups.flatMap((g) => (g.offsetRunway === undefined ? [] : [g.offsetRunway]));
  const unknown = groups.reduce((n, g) => n + g.unknown, 0);
  requireEvidence(Number.isSafeInteger(lag + retainedLag), 'LAG_OVERFLOW');
  return {
    ...(active.length && { lag }),
    ...(retained.length && { retainedLag }),
    ...(active.length &&
      active.every((g) => g.change !== undefined) && {
        lagChange: active.reduce((n, g) => n + g.change!, 0),
      }),
    ...(data.length && !unknown && { dataRunway: Math.min(...data) }),
    ...(offsets.length && !unknown && { offsetRunway: Math.min(...offsets) }),
    worst: Math.max(...groups.map((g) => g.worst)),
    stalled: groups.reduce((n, g) => n + g.stalled, 0),
    atRisk: groups.reduce((n, g) => n + g.atRisk, 0),
    unknown,
  };
}
