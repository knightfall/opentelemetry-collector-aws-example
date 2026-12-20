import { S3Client } from '@aws-sdk/client-s3';
import { z } from 'zod';
import { mskRoles, signals } from '../lib/msk-groups.js';
import type { Destination, Routes } from '../scripts/ubuntu/contract.js';
import { s3Objects } from '../lib/releases/aws.js';
import { strictJson, verifyObject, type ObjectRef } from '../lib/releases/manifest.js';
import { clock, config, env, invokeControl } from './aws.js';
import { closingReceipt, priorSeal, reversingClose } from './broker-joining.js';
import type { Installed } from './configureInventory.js';
import {
  canonical,
  deployment,
  hash,
  operation,
  requireEvidence,
  type DeploymentRequest,
} from './contracts.js';
import { groupKey, type GroupRow } from './dispositions.js';
import { groupProof } from './group-health.js';
import { initialRequest, validateOffsets, type KafkaSample } from './kafka.js';
import { provisionedGroups } from './msk-inventory.js';
import { pendingKey, routeKey, type Rollout } from './registry.js';
import type { Run } from './runtime.js';
import { check, put, required } from './store.js';
import { groupIds, probe, rowsFor } from './withdrawal.js';

const initialGroup = initialRequest.pick({ group: true, topicId: true, partitions: true });
type InitialGroup = z.infer<typeof initialGroup>;
const provenance = z.strictObject({
  schemaVersion: z.literal(1),
  deploymentId: z.string(),
  account: z.string(),
  region: z.string(),
  clusterArn: z.string(),
  revision: z.string(),
  expiresAt: z.int().positive(),
  groups: z
    .array(initialGroup)
    .min(signals.length)
    .max(mskRoles.length * signals.length),
});
export function verifyProvenance(s: Installed, revision: string, value: unknown, now: number) {
  const parsed = provenance.safeParse(value);
  requireEvidence(
    s.mode === 'msk' && s.buffer.durability === 'msk' && parsed.success,
    'OFFSET_APPROVAL',
  );
  const a = parsed.data;
  requireEvidence(
    a.deploymentId === s.id &&
      a.account === s.account &&
      a.region === s.region &&
      a.revision === revision &&
      a.expiresAt > now &&
      a.clusterArn === s.clusterArn,
    'OFFSET_SCOPE',
  );
  const ids = new Map<string, string>();
  const count = s.buffer.partitions;
  const groups = provisionedGroups(s);
  requireEvidence(a.groups.length === groups.length, 'OFFSET_INVENTORY');
  return groups.map(({ group, signal }) => {
    const g = a.groups.find((x) => x.group === group);
    requireEvidence(
      g &&
        g.partitions.length === count &&
        g.partitions.every((p, i) => p.partition === i) &&
        (!ids.has(signal) || ids.get(signal) === g.topicId),
      'OFFSET_INVENTORY',
    );
    ids.set(signal, g.topicId);
    requireEvidence(new Set(ids.values()).size === ids.size, 'ALIASED_TOPIC');
    return g;
  });
}
function idle(s: Installed, seed: InitialGroup, sample: KafkaSample, now: number) {
  requireEvidence(
    sample.observedAt >= now - 15 &&
      sample.observedAt <= now &&
      sample.members.length === 0 &&
      sample.group === seed.group &&
      sample.deploymentId === s.id &&
      sample.clusterArn === s.clusterArn &&
      sample.topicId === seed.topicId &&
      sample.topic === s.id + '.' + seed.group.split('.')[2] &&
      sample.partitions.length === seed.partitions.length &&
      sample.partitions.every(
        (p, i) =>
          !p.memberId &&
          p.partition === i &&
          seed.partitions[i]?.partition === i &&
          p.logStartOffset === seed.partitions[i]?.start &&
          BigInt(p.logEndOffset) >= BigInt(p.logStartOffset),
      ),
    'INITIAL_POSITION_MISMATCH',
  );
}
export function requireInitial(s: Installed, seed: InitialGroup, sample: KafkaSample, now: number) {
  idle(s, seed, sample, now);
  requireEvidence(
    ['Dead', 'Empty'].includes(sample.state) &&
      sample.partitions.every((p) => p.committedNextOffset === null),
    'NOT_FIRST_USE',
  );
}
export function confirmSeed(s: Installed, seed: InitialGroup, sample: KafkaSample, now: number) {
  idle(s, seed, sample, now);
  requireEvidence(
    sample.state === 'Empty' &&
      sample.partitions.every(
        (p) => p.committedNextOffset === null || p.committedNextOffset === p.logStartOffset,
      ),
    'INITIAL_COMMIT_CHANGED',
  );
  return sample.partitions.filter((p) => p.committedNextOffset === null).map((p) => p.partition);
}
async function initialState(
  w: Run,
  s: Installed,
  r: DeploymentRequest,
  proof: ObjectRef,
  name: string,
  now: number,
) {
  requireEvidence(proof.key.startsWith('approvals/offsets/'), 'OFFSET_APPROVAL');
  const store = s3Objects(env('ARTIFACT_BUCKET'), new S3Client(config(w.s)));
  const bytes = await store.get(proof);
  verifyObject(proof, bytes);
  const value = strictJson(bytes, 512 * 1024);
  const seed = verifyProvenance(s, r.revision, value, now).find((g) => g.group === name);
  requireEvidence(seed, 'MISSING_GROUP');
  return { seed, expiresAt: provenance.parse(value).expiresAt };
}

export async function seedGroups(
  w: Run,
  s: Installed,
  r: DeploymentRequest,
  proof: ObjectRef,
  generation: number,
  eligible: Destination[],
) {
  requireEvidence(
    r.strategy === 'bootstrap' && !r.expectedRevision && s.buffer.durability === 'msk',
    'SEED_FORBIDDEN',
  );
  const groups = provisionedGroups(s);
  requireEvidence(
    s.id === w.s.id &&
      eligible.includes('main') &&
      eligible.every((r) => groups.some((c) => c.route === r)),
    'MSK_DESTINATIONS',
  );
  for (const c of groups) {
    const { seed, expiresAt } = await w.read('resolve-initial-positions', (now) =>
      initialState(w, s, r, proof, c.group, now),
    );
    const approval = operation(w.ref, 'OFFSET_SEED#' + c.group);
    let missing = seed.partitions;
    for (let attempt = 0; attempt < 3 && missing.length; attempt++) {
      const request = {
        schemaVersion: 1,
        deploymentId: s.id,
        operationId: w.ref.operationId,
        ...seed,
        partitions: missing,
      };
      const outcome = await w.effect<{ missing: number[]; observedAt: number; ends: string[] }>({
        id: 'establish-' + c.group + '-' + attempt,
        verb: 'initialize-offsets',
        parameters: request,
        interval: 5,
        seconds: 60,
        guard: async (now) => {
          const [pending, block, previous, positions, workers, sample] = await Promise.all([
            required<Rollout>(w.db, pendingKey(s.id)),
            w.db.get(deployment(s.id, 'BLOCK')),
            w.db.get<{ proof: string }>(approval),
            rowsFor(w, c.group),
            w.db.list('DEPLOY#' + s.id, 'SLOT#'),
            probe(w, c.group, now),
          ]);
          requireEvidence(
            !block.value &&
              pending.value.operationId === r.operationId &&
              pending.value.grantsState === 'OPEN' &&
              !pending.value.overrideEnabled &&
              !positions.length &&
              !workers.length &&
              now < expiresAt,
            'ALREADY_ESTABLISHED',
          );
          const guards = [check(block), check(pending)];
          const seal = {
            requestDigest: hash(canonical(request)),
            expiresAt: Math.min(expiresAt, now + 60),
          };
          if (attempt === 0) {
            requireEvidence(!previous.value, 'SEED_REUSED');
            requireInitial(s, seed, sample, Math.max(now, clock()));
            guards.push(
              put(previous, { proof: proof.sha256, initial: sample, issuedAt: now, ...seal }),
            );
          } else {
            const pendingOffsets = confirmSeed(s, seed, sample, Math.max(now, clock()));
            requireEvidence(
              previous.value?.proof === proof.sha256 &&
                canonical(pendingOffsets) === canonical(missing.map((p) => p.partition)),
              'PARTIAL_CONFLICT',
            );
            guards.push(put(previous, { ...previous.value, ...seal }));
          }
          return guards;
        },
        issue: async () => {
          const ack = await invokeControl(w.s, 'initializeOffsets', request);
          return ack && typeof ack === 'object' && 'group' in ack && ack.group === c.group
            ? c.group
            : undefined;
        },
        observe: async (_id, now, since) => {
          const sample = await probe(w, c.group, now);
          if (sample.state === 'Dead' && !sample.members.length) return { state: 'waiting' };
          const missing = confirmSeed(s, seed, sample, Math.max(clock(), now));
          if (missing.length && now - since < 15) return { state: 'waiting' };
          return {
            state: 'verified',
            result: {
              missing,
              observedAt: sample.observedAt,
              ends: sample.partitions.map((p) => p.logEndOffset),
            },
          };
        },
      });
      missing = seed.partitions.filter((p) => outcome.missing.includes(p.partition));
      requireEvidence(missing.length < request.partitions.length, 'SEED_UNRESOLVED');
      if (missing.length) continue;
      for (let i = 0; i < seed.partitions.length; i += 64) {
        const batchStart = i;
        await w.change('establish-watermarks', async () => {
          const policy = await required<Routes>(w.db, routeKey(s.id));
          requireEvidence(policy.value.routeGeneration === generation, 'SEED_FENCED');
          const changes = await Promise.all(
            seed.partitions.slice(batchStart, batchStart + 64).map(async (p) => {
              const value: GroupRow = {
                deploymentId: s.id,
                clusterArn: s.clusterArn!,
                group: c.group,
                topic: s.id + '.' + c.signal,
                topicId: seed.topicId,
                partition: p.partition,
                routeGeneration: generation,
                established: true,
                expectedNextOffset: p.start,
                logStartOffset: p.start,
                logEndOffset: outcome.ends[p.partition]!,
                observedAt: outcome.observedAt,
                createdBy: r.operationId,
                establishedAt: outcome.observedAt,
                frozen: !eligible.includes(c.route),
                lastSealedEpoch: 0,
              };
              const existing = await w.db.get<GroupRow>(groupKey(value));
              requireEvidence(
                !existing.value ||
                  (existing.value.createdBy === r.operationId &&
                    existing.value.topicId === value.topicId &&
                    existing.value.expectedNextOffset === value.expectedNextOffset),
                'SEED_ALREADY_CHANGED',
              );
              return existing.value ? check(existing) : put(existing, value);
            }),
          );
          return [check(policy), ...changes];
        });
      }
    }
    requireEvidence(!missing.length, 'PARTIAL_INITIALIZATION');
  }
}
type Progress = NonNullable<Awaited<ReturnType<typeof groupProof>>>;
export function advanced(a: Progress, b: Progress, now: number) {
  return (
    a.identity === b.identity &&
    b.at - a.at >= 10 &&
    b.at >= now - 15 &&
    b.at <= now &&
    a.positions.length > 0 &&
    a.positions.length === b.positions.length &&
    a.positions.every(([from, end], i) => {
      const [to, high] = b.positions[i]!;
      return (
        BigInt(to) >= BigInt(from) &&
        BigInt(high) >= BigInt(end) &&
        BigInt(to) <= BigInt(high) &&
        (from === end || BigInt(to) > BigInt(from))
      );
    })
  );
}
export async function proveDelivery(w: Run, routes: readonly Destination[]) {
  const limit = Math.min(w.deadline, w.at + 600);
  for (const c of groupIds(w.s.id, routes)) {
    let previous: Progress | null = null;
    let ready = false;
    for (let i = 0; i < 36 && w.at < limit; i++) {
      const next = await w.read('active-progress', (now) => groupProof(w, c, now), limit);
      if (previous && next && advanced(previous, next, w.at)) {
        ready = true;
        break;
      }
      previous = next;
      await w.wait(10, limit);
    }
    requireEvidence(ready, 'PROGRESS_UNVERIFIED');
  }
}

// An abandoned first enable can roll back before any assignment was granted.
// Such a partition may keep its original seed but cannot certify a final commit.
function unusedSeed(r: GroupRow) {
  return (
    !!r.createdBy &&
    r.established &&
    r.lastSealedEpoch === 0 &&
    !r.hadOwner &&
    !r.closure &&
    r.logStartOffset === r.expectedNextOffset &&
    r.memberId === undefined &&
    r.ownerInstanceId === undefined &&
    r.ownerStartId === undefined &&
    r.ownerEpoch === undefined &&
    r.ownerVerifiedAt === undefined
  );
}

function sealDigest(rows: GroupRow[], allowUnused: boolean) {
  requireEvidence(
    rows.every((r) => priorSeal(r) || (allowUnused && unusedSeed(r))),
    'POSITION_NOT_SEALED',
  );
  return hash(
    canonical(rows.map((r) => [r.topicId, r.partition, r.expectedNextOffset, r.lastSealedEpoch])),
  );
}

export async function reconcilePositions(
  w: Run,
  inventory: Installed,
  policy: Routes,
  closed: readonly Destination[],
  allowActive = true,
  withdrawing: readonly Destination[] = [],
) {
  const groups = provisionedGroups(inventory);
  requireEvidence(
    inventory.id === w.s.id &&
      policy.allowed.includes('main') &&
      [...policy.allowed, ...policy.ingress, ...closed, ...withdrawing].every((r) =>
        groups.some((c) => c.route === r),
      ),
    'MSK_DESTINATIONS',
  );
  const digests: string[] = [];
  for (const c of groups) {
    const closing = closed.includes(c.route);
    const freezing = !policy.allowed.includes(c.route) && !withdrawing.includes(c.route);
    const allowUnused = !policy.ingress.includes(c.route);
    let closure: { at: number; digest: string } | undefined;
    if (closing && freezing) {
      const a = await w.read('closing-position', async (now) => {
        const sample = await probe(w, c.group, now);
        requireEvidence(
          sample.state === 'Empty' && !sample.members.length,
          'CLOSING_MEMBER_REMAINS',
        );
        const validated = validateOffsets(
          sample,
          (await rowsFor(w, c.group)).map((r) => r.value),
          Math.max(now, clock()),
        );
        return { at: sample.observedAt, digest: sealDigest(validated, allowUnused) };
      });
      await w.wait(10);
      closure = await w.read('verify-frozen-position', async (now) => {
        const b = await probe(w, c.group, now);
        const validated = validateOffsets(
          b,
          (await rowsFor(w, c.group)).map((r) => r.value),
          Math.max(now, clock()),
        );
        requireEvidence(
          b.state === 'Empty' &&
            b.observedAt - a.at >= 10 &&
            a.digest === sealDigest(validated, allowUnused),
          'CLOSING_COMMIT_CHANGED',
        );
        return { at: b.observedAt, digest: a.digest };
      });
    }
    const summary = await w.read('check-group-bounds', async (now) => {
      const [sample, prior] = await Promise.all([probe(w, c.group, now), rowsFor(w, c.group)]);
      const rows = prior.map((r) => r.value);
      const validated = validateOffsets(sample, rows, Math.max(now, clock()));
      if (!allowActive || freezing || rows.some((r) => r.frozen))
        requireEvidence(
          sample.state === 'Empty' &&
            validated.every(
              (r, i) =>
                r.expectedNextOffset ===
                rows.find((old) => old.partition === i)?.expectedNextOffset,
            ) &&
            rows.every((r) => r.lastSealedEpoch !== undefined && !r.memberId && !r.ownerInstanceId),
          'POSITION_NOT_SEALED',
        );
      return {
        count: rows.length,
        digest: hash(
          canonical(validated.map((r) => [r.topicId, r.partition, r.expectedNextOffset])),
        ),
      };
    });
    for (let i = 0; i < summary.count; i += 48) {
      const start = i;
      await w.change('roll-offset-generation', async (now) => {
        const [rows, route, sample] = await Promise.all([
          rowsFor(w, c.group),
          required<Routes>(w.db, routeKey(w.s.id)),
          probe(w, c.group, now),
        ]);
        requireEvidence(
          route.value.routeGeneration === policy.routeGeneration && rows.length === summary.count,
          'POSITION_GENERATION',
        );
        const changes = [check(route)];
        let restoring = false;
        if (
          sample.state === 'Empty' &&
          c.route !== 'main' &&
          policy.ingress.includes(c.route) &&
          policy.allowed.includes(c.route)
        ) {
          const pending = await required<Rollout>(w.db, pendingKey(w.s.id));
          if (
            pending.value.phase === 'COMPENSATING' &&
            reversingClose(pending.value, policy, c.route)
          ) {
            requireEvidence(
              w.input.kind === 'deploy' &&
                pending.value.operationId === w.ref.operationId &&
                pending.value.grantsState === 'OPEN' &&
                (pending.value.joining?.expiresAt ?? 0) > now &&
                !sample.members.length &&
                rows.every(
                  ({ value: r }) =>
                    priorSeal(r) &&
                    (r.routeGeneration === policy.routeGeneration - 1 ||
                      (r.routeGeneration === policy.routeGeneration &&
                        r.joiningEpoch === r.lastSealedEpoch &&
                        r.joiningOffset === r.expectedNextOffset)),
                ),
              'OFFSET_UNCERTAIN',
            );
            restoring = true;
            changes.push(
              check(pending),
              await closingReceipt(w.db, w.input.request, pending.value, policy),
            );
          }
        }
        const current = validateOffsets(
          sample,
          rows.map((r) => r.value),
          Math.max(now, clock()),
        );
        // Carry the first certified close across the subsequent ingress switch.
        // Only the exact lag row present at that close can predate a last commit.
        if (closure)
          requireEvidence(
            sample.state === 'Empty' &&
              sample.observedAt >= closure.at &&
              sealDigest(current, allowUnused) === closure.digest,
            'CLOSING_COMMIT_CHANGED',
          );
        const lag =
          closure && policy.phase === 'CLOSING'
            ? await w.db.get(deployment(w.s.id, 'BROKER_LAG#' + c.group))
            : undefined;
        if (lag) changes.push(check(lag));
        for (const row of rows.filter(
          (r) => r.value.partition >= start && r.value.partition < start + 48,
        )) {
          const r = row.value;
          if (freezing || r.frozen || restoring) {
            requireEvidence(
              sample.state === 'Empty' &&
                !r.ownerInstanceId &&
                !r.memberId &&
                r.lastSealedEpoch !== undefined &&
                current[r.partition]?.expectedNextOffset === r.expectedNextOffset,
              'OFFSET_UNCERTAIN',
            );
          }
          const next = { ...r, routeGeneration: policy.routeGeneration, frozen: freezing };
          if (closure && lag && !r.frozen) {
            requireEvidence(
              r.routeGeneration === policy.routeGeneration &&
                r.lastSealedEpoch !== undefined &&
                (priorSeal(r) || (allowUnused && unusedSeed(r))),
              'OFFSET_UNCERTAIN',
            );
            if (r.lastSealedEpoch > 0)
              next.closure = {
                routeGeneration: policy.routeGeneration,
                epoch: r.lastSealedEpoch,
                offset: r.expectedNextOffset,
                at: closure.at,
                lagStamp: lag.stamp,
              };
          }
          if (restoring) {
            requireEvidence(r.lastSealedEpoch !== undefined, 'OFFSET_UNCERTAIN');
            next.joiningEpoch = r.lastSealedEpoch;
            next.joiningOffset = r.expectedNextOffset;
          } else if (freezing || policy.ingress.includes(c.route)) {
            delete next.joiningEpoch;
            delete next.joiningOffset;
          } else if (r.frozen && policy.allowed.includes(c.route)) {
            // The original seal can cover only the first wait for an owner.
            requireEvidence(r.lastSealedEpoch !== undefined, 'OFFSET_UNCERTAIN');
            next.joiningEpoch = r.lastSealedEpoch;
            next.joiningOffset = r.expectedNextOffset;
          }
          changes.push(put(row, next));
        }
        return changes;
      });
    }
    digests.push(summary.digest);
  }
  await w.change('commit-broker-baseline', async (now) => {
    const [route, prior] = await Promise.all([
      required<Routes>(w.db, routeKey(w.s.id)),
      w.db.get<{ routeGeneration: number }>(deployment(w.s.id, 'BROKER_BASELINE')),
    ]);
    requireEvidence(
      route.value.routeGeneration === policy.routeGeneration &&
        (!prior.value || prior.value.routeGeneration <= policy.routeGeneration),
      'BASELINE_FENCED',
    );
    return [
      check(route),
      put(prior, {
        routeGeneration: policy.routeGeneration,
        baseline: hash(canonical(digests)),
        at: now,
      }),
    ];
  });
}
