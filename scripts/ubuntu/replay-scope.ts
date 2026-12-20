import { queueId, roles } from '../../collector/render/routes.js';
import { signals } from '../../lib/configuration/schema.js';
import { requireProof } from './authority.js';
import type { Destination, Recovery, Signal } from './contract.js';

// Pin what currentPermit verified before installation. Short leases can
// renew between ARM and HELLO, but the retained bytes and proof cannot.
export function replayOrigin(r: Recovery) {
  requireProof(
    Number.isSafeInteger(r.recoveryGeneration) &&
      r.recoveryGeneration > 0 &&
      Number.isSafeInteger(r.routeGeneration) &&
      r.routeGeneration > 0,
    'REPLAY_SESSION',
  );
  return {
    operationId: r.operationId,
    routeGeneration: r.routeGeneration,
    recoveryGeneration: r.recoveryGeneration,
    sourceVolumeId: r.sourceVolumeId,
    sourceWriter: { ...r.sourceWriter },
    snapshotId: r.snapshotId,
    inspectionVolumeId: r.inspectionVolumeId,
    inspectionDigest: r.inspectionDigest,
    readerDigest: r.readerDigest,
    ...(r.deliveryProofDigest !== undefined && { deliveryProofDigest: r.deliveryProofDigest }),
    ...(r.reconciledDigest !== undefined && { reconciledDigest: r.reconciledDigest }),
  };
}

// The generation identifies the queue contents, independently of the
// short-lived volume lease or the Collector invocation.
export function requireQueueGeneration(expected: number | undefined, observed: number | undefined) {
  requireProof(
    expected !== undefined &&
      Number.isSafeInteger(expected) &&
      expected > 0 &&
      expected === observed,
    'QUEUE_GENERATION',
  );
}

// Replay grants authorize individual historical queues. A list of routes
// alone would permit every signal on every selected destination.
export function streamPermission(
  replay: boolean,
  routes: readonly Destination[],
  replayQueues?: readonly string[],
): (route: Destination, signal: Signal) => boolean {
  if (!replay) {
    requireProof(replayQueues === undefined, 'UNEXPECTED_REPLAY_SET');
    return (route) => routes.includes(route);
  }
  requireProof(
    Array.isArray(routes) &&
      routes.length > 0 &&
      routes.length <= roles.length &&
      new Set(routes).size === routes.length &&
      routes.every((route) => roles.includes(route)) &&
      Array.isArray(replayQueues) &&
      replayQueues.length > 0 &&
      replayQueues.length <= routes.length * signals.length,
    'INVALID_REPLAY_SET',
  );
  const allowed = new Set(replayQueues);
  requireProof(
    allowed.size === replayQueues.length &&
      routes.every((route) => signals.some((signal) => allowed.has(queueId(route, signal)))) &&
      [...allowed].every((id) =>
        routes.some((route) => signals.some((signal) => id === queueId(route, signal))),
      ),
    'INVALID_REPLAY_SET',
  );
  return (route, signal) => allowed.has(queueId(route, signal));
}
