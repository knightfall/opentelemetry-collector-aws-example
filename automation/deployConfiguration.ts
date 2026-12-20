import { isDeepStrictEqual } from 'node:util';
import { planRevision, verifyTransition } from '../lib/releases/promote.js';
import type { Routes } from '../scripts/ubuntu/contract.js';
import { authorizeReturn } from './release-clearance.js';
import { healthy, releaseHealth } from './release-health.js';
import { Blocked, deployment, requireEvidence, type Outcome } from './contracts.js';
import {
  deploymentPlan,
  finishRollout,
  initialRollout,
  openRollout,
  type Deployment,
} from './deployment-state.js';
import {
  changeFleet,
  inspectFleets,
  planFor,
  reserveFleets,
  reserveReturn,
  type ForwardState,
} from './deployment-fleets.js';
import { advance, gate, sealed } from './fences.js';
import { stableFleet } from './fleet-state.js';
import { proveDelivery, reconcilePositions, seedGroups } from './offsets.js';
import { publishPointer, readPointer } from './promotion.js';
import { pendingKey, routeKey } from './registry.js';
import { durable, type Run } from './runtime.js';
import { capacity } from './standby.js';
import { required } from './store.js';

type ChangePlan = ReturnType<typeof planRevision>;
async function verifyBase(w: Run, d: Deployment) {
  const { base } = d.target;
  await w.read('check-predecessor', async () => {
    const [pointer, { p }] = await Promise.all([readPointer(w), gate(w)]);
    verifyTransition(base, pointer, d.request.expectedRevision);
    requireEvidence(
      p.inventoryDigest === d.target.inventory.digest &&
        p.originalVersion === base?.version &&
        !p.granted?.length &&
        !p.overrideEnabled,
      'UNRESOLVED_GRANT',
    );
    return true;
  });
}
async function switchRoles(
  w: Run,
  d: Deployment,
  plans: ChangePlan,
  state: ForwardState,
  reverse: boolean,
) {
  const { first, final, disabled } = plans;
  const bootstrap = d.request.strategy === 'bootstrap';
  const { qualifiedUntil } = d.target;
  if (w.s.mode === 'msk')
    await reconcilePositions(w, d.target.inventory, first, [], !bootstrap, disabled);
  for (const fleet of d.fleets) {
    await verifyBase(w, d);
    await changeFleet(w, d, fleet, state, reverse);
    if (!reverse && state.partial) return;
    if (fleet.role === 'egress') {
      // No producer may adopt new flags until every forbidden group is empty,
      // its committed position is frozen, and continuing groups are advancing.
      await reconcilePositions(w, d.target.inventory, first, disabled);
      await proveDelivery(w, first.allowed);
      if (final.routeGeneration !== first.routeGeneration) {
        await advance(
          w,
          reverse ? 'reverse-ingress' : 'open-ingress',
          (p) => sealed(p, 'INGRESS_READY'),
          final,
          qualifiedUntil,
        );
        await reconcilePositions(w, d.target.inventory, final, disabled);
      }
    }
  }
}

async function returnToPrevious(w: Run, d: Deployment, state: ForwardState): Promise<Outcome> {
  const { base, current, candidate, qualifiedUntil } = d.target;
  requireEvidence(
    current && base && candidate.rollbackRevision === base.manifest.revision,
    'REVERSAL_DENIED',
  );
  await verifyBase(w, d);
  requireEvidence(state.completed.length || state.partial, 'UNCERTAIN_RELEASE');
  await authorizeReturn(w, d);
  const policy = await w.read(
    'verify-return-fence',
    async () => (await required<Routes>(w.db, routeKey(w.s.id))).value,
  );
  let retiring: 'a' | 'b' | void;
  // A return needs new evidence under the same lease. Never assume a
  // lingering alarm is explained by the change merely because it followed it.
  for (let i = 0; ; i++) {
    try {
      retiring = await releaseHealth(w);
      if (retiring && w.s.mode === 'msk')
        await proveDelivery(
          w,
          candidate.eligible.filter((r) => current.eligible.includes(r)),
        );
      break;
    } catch (error) {
      if (!(error instanceof Blocked && error.code === 'RELEASE_ALARM') || i >= 20) throw error;
      await w.wait(15);
    }
  }
  await reserveReturn(w, d, state, retiring || undefined);
  const plans = planRevision(w.s.mode, policy, current.eligible);
  await verifyBase(w, d);
  await advance(
    w,
    'return-policy',
    (p) => ({
      ...sealed(p, 'COMPENSATING'),
      rollback: true,
      revision: current.candidate.revision,
      previousRoutes: candidate.eligible,
      approved: current.eligible,
      disabled: plans.disabled,
    }),
    plans.first,
    qualifiedUntil,
  );
  await switchRoles(w, d, plans, state, true);
  const digest = await inspectFleets(w, d, current, 'restored');
  await releaseHealth(w);
  await advance(w, 'rollback-complete', (p) => sealed(p, 'RESTORED'));
  await finishRollout(w, plans.final, base, digest, true);
  return {
    ...w.success('ROLLED_BACK', current.candidate.revision),
    status: 'FAILED',
    reasonCode: 'CANDIDATE_REVERTED',
  };
}
async function noChange(w: Run, d: Deployment) {
  const { base, policy, candidate } = d.target;
  requireEvidence(base && policy, 'UNKNOWN_RELEASE');
  await inspectFleets(w, d, candidate, 'unchanged');
  await w.read('verify-noop', async () => {
    const [live, active, block, pending] = await Promise.all([
      required<Routes>(w.db, routeKey(w.s.id)),
      readPointer(w),
      w.db.get(deployment(w.s.id, 'BLOCK')),
      w.db.get(pendingKey(w.s.id)),
      healthy(w.s, d.target.inventory.phase === 'serving'),
    ]);
    requireEvidence(
      !block.value &&
        !pending.value &&
        isDeepStrictEqual(live.value, policy) &&
        isDeepStrictEqual(base, active),
      'NOOP_UNVERIFIED',
    );
    return true;
  });
  return w.success('CONVERGED', candidate.candidate.revision, true);
}

async function prepare(w: Run, d: Deployment, plans: ChangePlan) {
  const { candidate, current, qualifiedUntil, inventory } = d.target;
  const { first, disabled } = plans;
  const proposed = initialRollout(d, w.lease('ROLLOUT').generation, disabled);
  try {
    const retiring = await releaseHealth(w, !!current, proposed);
    if (current) await inspectFleets(w, d, current, 'preflight', false, retiring || undefined);
    // Resolve all artifacts before opening a fence. Host inspection can take
    // minutes, so sample again immediately before committing the proposal.
    for (const f of d.fleets) await planFor(w, candidate, f.role);
    const latest = await releaseHealth(w, !!current, proposed);
    requireEvidence(!latest || latest === retiring, 'RELEASE_ALARM');
  } catch (error) {
    if (error instanceof Blocked) await w.unlockAll();
    throw error;
  }
  await openRollout(w, d, first, disabled);
  if (current) {
    await reserveFleets(w, d);
    await verifyBase(w, d);
    await advance(w, 'close-old-routes', (p) => sealed(p, 'FENCED'), first, qualifiedUntil);
  } else if (w.s.mode === 'msk') {
    requireEvidence(candidate.initialMsk, 'NO_INITIAL_POSITIONS');
    await seedGroups(
      w,
      inventory,
      d.request,
      candidate.initialMsk,
      first.routeGeneration,
      candidate.eligible,
    );
  }
}
async function publish(w: Run, d: Deployment, policy: Routes, digest: string) {
  const { base, candidate, inventory } = d.target;
  await verifyBase(w, d);
  await advance(w, 'converged', (p) => sealed(p, 'CONVERGED'));
  const pointer = await publishPointer(
    w,
    base,
    candidate.candidate,
    policy.routeGeneration,
    digest,
  );
  if (!base) {
    for (const f of d.fleets) {
      const config = inventory.fleets[f.role]!;
      const live = await stableFleet(w, f.role);
      await capacity(w, live, config.desired, 'minimum', config.min);
    }
  }
  const after = await inspectFleets(w, d, candidate, 'committed');
  await releaseHealth(w, !!base);
  await finishRollout(
    w,
    policy,
    { manifest: candidate.candidate, version: pointer.version },
    after,
  );
  return w.success('PUBLISHED', candidate.candidate.revision);
}

export async function deploy(w: Run) {
  const input = w.input;
  requireEvidence(
    input.kind === 'deploy' &&
      !w.row.parent &&
      !w.leases.length &&
      input.request.operationId === w.ref.operationId &&
      input.request.deploymentId === w.s.id,
    'INVALID_DEPLOYMENT',
  );
  await w.lock('ROLLOUT', 'deployment');
  let deployment: Deployment;
  try {
    deployment = await deploymentPlan(w, input.request);
  } catch (error) {
    // Admission cannot change the fleet. Do not strand its lease on stale inputs.
    if (error instanceof Blocked) await w.unlock();
    throw error;
  }
  const d = deployment;
  if (d.target.noop) return noChange(w, d);
  const plans = planRevision(w.s.mode, d.target.policy, d.target.candidate.eligible);
  await prepare(w, d, plans);
  const state: ForwardState = { completed: [] };
  let digest: string;
  try {
    await switchRoles(w, d, plans, state, false);
    if (state.partial) return returnToPrevious(w, d, state);
    digest = await inspectFleets(w, d, d.target.candidate, 'final', !d.target.base);
    await releaseHealth(w, !!d.target.base);
  } catch (error) {
    if (
      error instanceof Blocked &&
      d.target.current &&
      state.completed.length > 0 &&
      ['RELEASE_ALARM', 'PROGRESS_UNVERIFIED'].includes(error.code)
    )
      return returnToPrevious(w, d, state);
    throw error;
  }
  return publish(w, d, plans.final, digest);
}
export const handler = durable('deployConfiguration', deploy);
