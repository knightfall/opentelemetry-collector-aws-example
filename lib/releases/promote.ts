import { isDeepStrictEqual } from 'node:util';
import type { Routes, Destination } from '../../scripts/ubuntu/contract.js';
import { requireEvidence, type DeploymentRequest } from '../../automation/contracts.js';
import type { ManifestRef } from './manifest.js';
export type Pointer = { manifest: ManifestRef; version: number };
export function verifyTransition(
  original: Pointer | null,
  live: Pointer | null,
  predecessor: string | null,
) {
  requireEvidence(
    isDeepStrictEqual(live, original) && (original?.manifest.revision ?? null) === predecessor,
    'POINTER_CHANGED',
  );
}
export function confirmedPointer(
  original: Pointer | null,
  candidate: ManifestRef,
  live: Pointer | null,
  ack?: string,
) {
  const expected = (original?.version ?? 0) + 1;
  requireEvidence(!ack || ack === String(expected), 'UNEXPECTED_PARAMETER_VERSION');
  if (isDeepStrictEqual(original, live)) return null;
  requireEvidence(
    live?.version === expected && isDeepStrictEqual(live.manifest, candidate),
    'PUBLICATION_CONFLICT',
  );
  return expected;
}
export function planRevision(
  mode: 'msk' | 'ebs',
  previous: Routes | null,
  eligible: readonly Destination[],
) {
  const allowed = (['main', 'a', 'b'] as const).filter((r) => eligible.includes(r));
  requireEvidence(
    allowed.includes('main') &&
      eligible.length === allowed.length &&
      (!previous || (previous.allowed.includes('main') && previous.routeGeneration > 0)),
    'ROUTE_PLAN',
  );
  const disabled = previous?.allowed.filter((r) => !allowed.includes(r)) ?? [];
  const separate =
    mode === 'msk' &&
    (!previous ||
      disabled.length > 0 ||
      !isDeepStrictEqual([...previous.ingress].sort(), [...allowed].sort()));
  const first: Routes = {
    phase: disabled.length && mode === 'msk' ? 'CLOSING' : 'OPEN',
    allowed,
    ingress: separate ? (previous?.ingress ?? []) : allowed,
    routeGeneration: (previous?.routeGeneration ?? 0) + 1,
  };
  const final: Routes = separate
    ? { ...first, phase: 'OPEN', ingress: allowed, routeGeneration: first.routeGeneration + 1 }
    : first;
  return { first, final, disabled };
}
export function projectWindow(
  strategy: DeploymentRequest['strategy'],
  hosts: number,
  parkable: boolean,
) {
  requireEvidence(Number.isSafeInteger(hosts) && hosts > 0 && hosts <= 100, 'UNBOUNDED_INVENTORY');
  // Budget worst-case waits per host, including every 15s poll and short lease work.
  // A compensating child has a separate history, but must fit the original business window.
  const original =
    strategy === 'bootstrap'
      ? 1200
      : 600 + 240 + 900 + 90 + 300 + 600 + 180 + 300 + (parkable ? 1800 : 0);
  const spares = strategy === 'ssm' ? 3 * (600 + 240 + 900 + 90) : 0;
  const duration = 1200 + 2 * (original * hosts + spares);
  const operations = 1200 + hosts * (strategy === 'ssm' ? 1600 : 1100) + Math.ceil(duration / 30);
  requireEvidence(duration < 24 * 3600 * 0.9 && operations < 18000, 'ROLLOUT_BUDGET');
  return { duration, operations };
}
