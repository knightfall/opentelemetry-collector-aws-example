import { PutParameterCommand } from '@aws-sdk/client-ssm';
import type { ManifestRef } from '../lib/releases/manifest.js';
import { confirmedPointer, verifyTransition, type Pointer } from '../lib/releases/promote.js';
import type { Routes } from '../scripts/ubuntu/contract.js';
import { activePath, pointer } from './admission.js';
import { bounded } from './aws.js';
import { deployment, operation, requireEvidence } from './contracts.js';
import { pendingKey, routeKey, type Rollout } from './registry.js';
import type { Run } from './runtime.js';
import { systems } from './ssm.js';
import { check, put, required, type Change } from './store.js';

export async function readPointer(w: Run): Promise<Pointer | null> {
  const live = await pointer(w.s, w.db);
  return live ? { manifest: live.release.candidate, version: live.version } : null;
}
export async function publishPointer(
  w: Run,
  base: Pointer | null,
  candidate: ManifestRef,
  generation: number,
  convergence: string,
) {
  const owner = w.lease('ROLLOUT');
  const parameters = {
    Name: activePath(w.s.id),
    Type: 'String' as const,
    Value: JSON.stringify(candidate),
    Overwrite: base !== null,
  };
  const gate = async (
    phase: 'CONVERGED' | 'PROMOTING',
    now: number,
    next?: 'PROMOTING' | 'PUBLISHED',
  ): Promise<Change[]> => {
    const [pending, policy, incident] = await Promise.all([
      required<Rollout>(w.db, pendingKey(w.s.id)),
      required<Routes>(w.db, routeKey(w.s.id)),
      w.db.get(deployment(w.s.id, 'BLOCK')),
    ]);
    const p = pending.value;
    requireEvidence(
      w.row.workflow === 'deployConfiguration' &&
        !w.row.parent &&
        !incident.value &&
        p.operationId === w.ref.operationId &&
        p.generation === owner.generation &&
        p.grantsState === 'OPEN' &&
        !p.granted?.length &&
        !p.overrideEnabled &&
        p.phase === phase &&
        p.revision === candidate.revision &&
        !p.rollback &&
        (!p.validUntil || p.validUntil > now + 60) &&
        policy.value.phase === 'OPEN' &&
        policy.value.routeGeneration === generation &&
        /^[a-f0-9]{64}$/.test(convergence),
      'PROMOTION_FENCED',
    );
    if (next !== 'PUBLISHED') verifyTransition(base, await readPointer(w), p.expectedRevision);
    const result = [check(policy), check(incident)];
    if (next) {
      result.push(
        put(pending, {
          ...p,
          phase: next,
          convergence,
          promotingVersion: (base?.version ?? 0) + 1,
        }),
      );
      if (next === 'PUBLISHED') {
        const key = operation(w.ref, 'PUBLICATION');
        const audit = await w.db.get(key);
        requireEvidence(!audit.value, 'PUBLICATION_REPEATED');
        result.push(
          put(audit, {
            base,
            candidate,
            convergence,
            generation,
            version: (base?.version ?? 0) + 1,
            publishedAt: now,
          }),
        );
      }
    } else result.push(check(pending));
    return result;
  };
  return w.effect<{ version: number }>({
    id: 'publish-pointer',
    verb: 'publish-active',
    parameters,
    interval: 5,
    seconds: 60,
    prepare: (now) => gate('CONVERGED', now, 'PROMOTING'),
    guard: (now) => gate('PROMOTING', now),
    issue: async () => {
      const result = await systems(w.s).send(new PutParameterCommand(parameters), bounded());
      return result.Version?.toString();
    },
    observe: async (id) => {
      const version = confirmedPointer(base, candidate, await readPointer(w), id);
      return version ? { state: 'verified', result: { version } } : { state: 'waiting' };
    },
    commit: (_value, now) => gate('PROMOTING', now, 'PUBLISHED'),
  });
}
