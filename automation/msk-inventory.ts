import { isDeepStrictEqual } from 'node:util';
import { groupIds, mskRoles } from '../lib/msk-groups.js';
import { destinationsSchema, strictJson, type ReleaseManifest } from '../lib/releases/manifest.js';
import type { Destination } from '../scripts/ubuntu/contract.js';
import { env } from './aws.js';
import { requireEvidence } from './contracts.js';

type Destinations = ReleaseManifest['destinations'];
type Binding = { id: string; mskDestinations?: Destinations };

function destinations(value: unknown): Destinations {
  const parsed = destinationsSchema.safeParse(value);
  requireEvidence(parsed.success, 'MSK_DESTINATIONS');
  const ids = Object.values(parsed.data);
  requireEvidence(new Set(ids).size === ids.length, 'MSK_DESTINATIONS');
  return parsed.data;
}

// The same CDK route list supplies IAM group grants and this immutable inventory.
// An eligible subset cannot tell a parked route from an unprovisioned one.
export function brokerDestinations() {
  return destinations(strictJson(Buffer.from(env('MSK_DESTINATIONS')), 1024));
}

export function provisionedGroups(s: Binding) {
  const ids = destinations(s.mskDestinations);
  return groupIds(
    s.id,
    mskRoles.filter((r) => ids[r]),
  );
}

export function requireMskBinding(
  s: Binding,
  release: { destinations: Destinations; eligible: readonly Destination[] },
) {
  const ids = destinations(s.mskDestinations);
  requireEvidence(
    isDeepStrictEqual(ids, release.destinations) &&
      release.eligible.includes('main') &&
      release.eligible.every((r) => ids[r]),
    'MSK_DESTINATIONS',
  );
}
