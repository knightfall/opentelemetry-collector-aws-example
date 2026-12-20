import { requireProof } from './authority.js';
import type { Destination, Signal } from './contract.js';

// Cumulative, non-payload path evidence from synchronous hooks. Keys come
// only from closed protocol, route and signal enums. An absent transport
// makes both client transports potentially active for that signal.
export type Activity = {
  accepted: string[];
  refused: string[];
  sendFailed: string[];
  enqueueFailed: string[];
  open: Record<string, number>;
};

export function activity(): Activity {
  return { accepted: [], refused: [], sendFailed: [], enqueueFailed: [], open: {} };
}

export function mark(list: string[], path: string) {
  if (!list.includes(path)) list.push(path);
}
export function intake(
  paths: Activity,
  type: 'accepted' | 'refused',
  signal: Signal,
  transport?: 'http' | 'grpc' | 'probe' | Destination,
) {
  for (const source of transport ? [transport] : ['http', 'grpc'])
    mark(paths[type], source + '/' + signal);
}
export function unsettled(paths: Activity, path: string, change: number) {
  const count = (paths.open[path] ?? 0) + change;
  requireProof(Number.isSafeInteger(count) && count >= 0, 'ACTIVITY_COUNT');
  paths.open[path] = count;
}

// A path once touched in a process cannot become never-used later. Open
// counts may go down, but the presence of the path itself must be monotonic.
export function checkActivity(prior: Activity | undefined, current: Activity | undefined) {
  if (!prior) return;
  requireProof(
    current &&
      (['accepted', 'refused', 'sendFailed', 'enqueueFailed'] as const).every((kind) =>
        prior[kind].every((key) => current[kind].includes(key)),
      ) &&
      Object.keys(prior.open).every((key) => Object.hasOwn(current.open, key)),
    'ACTIVITY_GAP',
  );
}
