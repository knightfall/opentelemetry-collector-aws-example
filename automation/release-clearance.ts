import { isDeepStrictEqual } from 'node:util';
import type { ManifestRef } from '../lib/releases/manifest.js';
import type { Pointer } from '../lib/releases/promote.js';
import { releaseFor } from './admission.js';
import { operation, requireEvidence } from './contracts.js';
import type { Deployment } from './deployment-state.js';
import { gate, sameRoutes, sealed } from './fences.js';
import { held } from './leases.js';
import type { Rollout } from './registry.js';
import type { Removal } from './release-evidence.js';
import type { Run } from './runtime.js';
import { check, put, required } from './store.js';

type ReturnApproval = { base: Pointer; candidate: ManifestRef; generation: number };
type Capture = ReturnApproval & { rollbackRevision: string; validUntil: number };

// Persist a one-way decision before reserving reverse capacity. Child work
// still needs a fresh per-fleet rollback grant under the same lease.
export async function authorizeReturn(w: Run, d: Deployment) {
  const { base, candidate } = d.target;
  requireEvidence(base && w.input.kind === 'deploy' && !w.row.parent, 'REVERSAL_DENIED');
  await w.change('authorize-return', async (now) => {
    const [{ block, pending, p }, original, decision, lock] = await Promise.all([
      gate(w),
      required<Capture>(w.db, operation(w.ref, 'ORIGINAL')),
      w.db.get<ReturnApproval>(operation(w.ref, 'RETURN_APPROVAL')),
      held(w.db, w.lease('ROLLOUT'), now, 60),
    ]);
    const value = { base, candidate: candidate.candidate, generation: p.generation };
    requireEvidence(
      !p.rollback &&
        !p.overrideEnabled &&
        !p.granted?.length &&
        !lock.value.outstanding?.length &&
        (decision.value
          ? p.phase === 'RETURN_AUTHORIZED'
          : ['COMPENSATING', 'RECONCILING', 'INGRESS_READY'].includes(p.phase)) &&
        p.revision === candidate.candidate.revision &&
        p.originalVersion === base.version &&
        p.expectedRevision === base.manifest.revision &&
        candidate.rollbackRevision === base.manifest.revision &&
        original.value.rollbackRevision === base.manifest.revision &&
        original.value.generation === p.generation &&
        original.value.validUntil === p.validUntil &&
        original.value.validUntil > now + 60 &&
        isDeepStrictEqual(original.value.base, base) &&
        isDeepStrictEqual(original.value.candidate, candidate.candidate) &&
        (!decision.value || isDeepStrictEqual(decision.value, value)),
      'UNCERTAIN_RELEASE',
    );
    return decision.value
      ? []
      : [
          check(block),
          put(pending, sealed(p, 'RETURN_AUTHORIZED')),
          check(original),
          put(decision, value),
        ];
  });
}

export async function approvedRemoval(w: Run, p: Rollout, now: number): Promise<Removal> {
  const input = w.input;
  requireEvidence(
    (input.kind === 'deploy' || input.kind === 'update' || input.kind === 'refresh') &&
      input.request.expectedRevision &&
      input.request.strategy !== 'bootstrap' &&
      input.request.operationId === w.ref.operationId &&
      input.request.deploymentId === w.s.id &&
      p.operationId === w.ref.operationId &&
      p.generation === w.lease('ROLLOUT').generation &&
      p.strategy === input.request.strategy &&
      p.expectedRevision === input.request.expectedRevision &&
      p.validUntil &&
      p.validUntil > now + 60 &&
      p.originalVersion,
    'RELEASE_ALARM',
  );
  const [prior, candidate, decision] = await Promise.all([
    releaseFor(w.s, w.db, input.request.expectedRevision),
    releaseFor(w.s, w.db, input.request.revision),
    w.db.get<ReturnApproval>(operation(w.ref, 'RETURN_APPROVAL')),
  ]);
  const returning = !!decision.value;
  const from = p.rollback ? candidate : prior;
  const to = p.rollback ? prior : candidate;
  requireEvidence(
    (!p.rollback || returning) &&
      (p.rollback || returning === ['RETURN_AUTHORIZED', 'RESERVING_REVERSE'].includes(p.phase)) &&
      (input.kind === 'deploy' ||
        (input.rollback === returning && input.rollback === !!p.rollback)) &&
      candidate.expectedRevision === prior.candidate.revision &&
      candidate.rollbackRevision === prior.candidate.revision &&
      candidate.approvalExpiresAt >= p.validUntil &&
      candidate.strategy === p.strategy &&
      p.revision === to.candidate.revision &&
      sameRoutes(p.previousRoutes ?? [], from.eligible) &&
      sameRoutes(p.approved, to.eligible) &&
      sameRoutes(
        p.disabled,
        from.eligible.filter((r) => !to.eligible.includes(r)),
      ) &&
      (!returning ||
        isDeepStrictEqual(decision.value, {
          base: { manifest: prior.candidate, version: p.originalVersion },
          candidate: candidate.candidate,
          generation: p.generation,
        })),
    'RELEASE_ALARM',
  );
  // A normal change may only subtract one route. Compensation can restore
  // exactly the predecessor, including a route disabled by this candidate.
  const source = returning ? candidate.eligible : prior.eligible;
  const target = returning ? prior.eligible : candidate.eligible;
  const removed = source.filter((r) => !target.includes(r));
  const continuing = source.filter((r) => target.includes(r));
  const route = removed[0];
  requireEvidence(
    removed.length === 1 &&
      (route === 'a' || route === 'b') &&
      continuing.includes('main') &&
      continuing.every(
        (r) => prior.destinations[r] && prior.destinations[r] === candidate.destinations[r],
      ) &&
      (['listener', ...continuing] as const).every(
        (r) =>
          prior.credentialRefs?.[r] &&
          prior.credentialVersions?.[r] &&
          prior.credentialRefs[r] === candidate.credentialRefs?.[r] &&
          prior.credentialVersions[r] === candidate.credentialVersions?.[r],
      ) &&
      (returning || sameRoutes(continuing, target)),
    'RELEASE_ALARM',
  );
  return { route, continuing };
}
