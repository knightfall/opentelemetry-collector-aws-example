import { z } from 'zod';
import { MAX_MSK_PARTITIONS, groupIds } from '../lib/msk-groups.js';
import type { Routes } from '../scripts/ubuntu/contract.js';
import { type Scope } from './aws.js';
import { inventoryOf } from './configureInventory.js';
import { deployment, requireEvidence } from './contracts.js';
import { groupKey, type GroupRow } from './dispositions.js';
import { groupRequest } from './kafka.js';
import { visit } from './monitor-guard.js';
import { aggregate, progress } from './monitor-lag.js';
import { provisionedGroups } from './msk-inventory.js';
import type { Store } from './store.js';

export const assignment = groupRequest
  .omit({ schemaVersion: true })
  .extend({ kind: z.literal('assignment'), partition: z.int().min(0).lt(MAX_MSK_PARTITIONS) });
type Assignment = z.infer<typeof assignment>;
type Observe = (
  group: string,
  partition?: number,
) => Promise<{ lag: number; gaps: number; superseded?: number }>;

export async function checkAssignment(s: Scope, db: Store, input: Assignment, observe: Observe) {
  requireEvidence(
    s.mode === 'msk' && input.deploymentId === s.id && input.group.startsWith(s.id + '.'),
    'INVALID_ASSIGNMENT',
  );
  const inventory = await inventoryOf(db, s);
  requireEvidence(
    inventory.buffer.durability === 'msk' &&
      input.partition >= 0 &&
      input.partition < inventory.buffer.partitions &&
      provisionedGroups(inventory).some(({ group }) => group === input.group),
    'INVALID_ASSIGNMENT',
  );
  const assigned = await db.get<GroupRow>(
    deployment(s.id, 'GROUP#' + input.group + '#' + input.partition),
  );
  requireEvidence(
    assigned.value?.established &&
      assigned.value.deploymentId === s.id &&
      assigned.value.partition === input.partition &&
      assigned.value.group === input.group,
    'UNKNOWN_PARTITION',
  );
  return observe(input.group, input.partition);
}

export async function brokerSweep(s: Scope, db: Store, observe: Observe, now: () => number) {
  const installed = await inventoryOf(db, s);
  requireEvidence(s.mode === 'msk' && installed.buffer.durability === 'msk', 'WRONG_MODE');
  const count = installed.buffer.partitions;
  const provisioned = new Set(provisionedGroups(installed).map(({ group }) => group));
  const [entries, route] = await Promise.all([
    db.list<GroupRow>('DEPLOY#' + s.id, 'GROUP#', provisioned.size * MAX_MSK_PARTITIONS),
    db.get<Routes>(deployment(s.id, 'ROUTES')),
  ]);
  const active = new Set<string>();
  if (installed.phase === 'serving') {
    requireEvidence(route.value && route.value.allowed.includes('main'), 'UNKNOWN_ROUTES');
    for (const { group } of groupIds(s.id, route.value.allowed)) {
      requireEvidence(provisioned.has(group), 'UNKNOWN_ROUTES');
      active.add(group);
    }
  }
  const groups = new Map<string, GroupRow[]>();
  for (const { key, value: r } of entries) {
    requireEvidence(
      groupKey(r).sk === key.sk && r.deploymentId === s.id && provisioned.has(r.group),
      'UNKNOWN_GROUP',
    );
    if (!r.established) continue;
    const rows = groups.get(r.group) ?? [];
    rows.push(r);
    groups.set(r.group, rows);
  }
  // All provisioned groups must exist after bootstrap, including frozen routes.
  // During first use, monitor only those that already have a stored position.
  const targets = installed.phase === 'serving' ? [...provisioned] : [...groups.keys()];
  let gaps = 0,
    superseded = 0;
  const samples: Awaited<ReturnType<typeof progress>>[] = [];
  const failures = await visit(
    targets,
    async (group) => {
      const rows = groups.get(group);
      requireEvidence(
        rows &&
          rows.length === count &&
          new Set(rows.map((r) => r.partition)).size === count &&
          rows.every((r) => r.partition >= 0 && r.partition < count),
        'GROUP_INCOMPLETE',
      );
      const result = await observe(group);
      const skipped = result.superseded ?? 0;
      requireEvidence(
        Number.isSafeInteger(result.lag) &&
          result.lag >= 0 &&
          Number.isSafeInteger(result.gaps) &&
          result.gaps >= 0 &&
          Number.isSafeInteger(skipped) &&
          skipped >= 0 &&
          skipped <= count,
        'UNVERIFIED_LAG',
      );
      gaps += result.gaps;
      superseded += skipped;
      if (result.gaps || skipped) return;
      samples.push(await progress(db, installed, route, group, active.has(group), result.lag, now));
    },
    3,
  );
  gaps += failures;
  if ((await db.get(route.key)).stamp !== route.stamp) gaps++;
  return {
    groups: targets.length,
    gaps,
    ...(superseded ? { superseded } : {}),
    ...(!gaps && !superseded && samples.length ? aggregate(samples) : {}),
  };
}

// Omit unknown series. In particular an absent reader is never a zero-length backlog.
export function brokerMetrics(r: Awaited<ReturnType<typeof brokerSweep>>): Record<string, number> {
  // A delayed sweep cannot attest that a more recent sweep saw no gaps.
  if (r.superseded && !r.gaps) return {};
  return {
    BrokerObservationGaps: r.gaps,
    ...(r.retainedLag !== undefined && { BrokerRetainedLagRecords: r.retainedLag }),
    ...(r.lagChange !== undefined && { BrokerLagChange: r.lagChange }),
    ...(r.stalled !== undefined && { BrokerStalledPartitions: r.stalled }),
    ...(r.atRisk !== undefined && { BrokerRetentionAtRisk: r.atRisk }),
    ...(r.unknown !== undefined && { BrokerRetentionUnknown: r.unknown }),
    ...(r.worst !== undefined && { BrokerWorstPartition: r.worst }),
    ...(r.dataRunway !== undefined && { BrokerDataRunwaySeconds: r.dataRunway }),
    ...(r.offsetRunway !== undefined && { BrokerOffsetRunwaySeconds: r.offsetRunway }),
  };
}
