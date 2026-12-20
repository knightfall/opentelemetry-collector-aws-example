import { queueId, roles } from '../../collector/render/routes.js';
import { signals } from '../../lib/configuration/schema.js';
import { requireProof } from './authority.js';
import type { Destination, Signal } from './contract.js';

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
