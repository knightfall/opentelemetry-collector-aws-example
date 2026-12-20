import type { Role, Settings } from '../configuration/schema.js';
import type { ReleaseManifest } from './manifest.js';

export type Eligibility = Pick<
  ReleaseManifest,
  'revision' | 'deploymentId' | 'durability' | 'destinations' | 'eligible'
>;
export type RawHeader = { key: string; value: Uint8Array };
export type RouteFlag = '0' | '1';

// The release manifest and producer metadata must encode the same decision.
// Provisioned but disabled bindings retain their immutable destination IDs.
export function routeProjection(settings: Settings) {
  const { clickhouse, otlpUrl, otlpHeaders } = settings.exporters;
  const eligible = {
    main: true as const,
    a: otlpUrl?.enabled ?? false,
    b: otlpHeaders?.enabled ?? false,
  };
  const destinations = {
    main: clickhouse.destinationId,
    ...(otlpUrl && { a: otlpUrl.destinationId }),
    ...(otlpHeaders && { b: otlpHeaders.destinationId }),
  };
  const a: RouteFlag = eligible.a ? '1' : '0';
  const b: RouteFlag = eligible.b ? '1' : '0';
  return {
    eligible,
    destinations,
    headers: { 'otelcol.route.a': a, 'otelcol.route.b': b },
    variant: `${a}${b}` as const,
  };
}

export function assertCompatible(previous: Eligibility, next: Eligibility) {
  if (previous.deploymentId !== next.deploymentId || previous.durability !== next.durability) {
    throw new Error('Unexpected deployment for backlog');
  }
  for (const role of ['main', 'a', 'b'] as const) {
    if (previous.destinations[role] && previous.destinations[role] !== next.destinations[role]) {
      throw new Error('Quarantine backlog before changing destinationId');
    }
  }
}

export function decideReplay(
  role: Role,
  admitted: Eligibility,
  current: Eligibility,
): 'EXCLUDE' | 'PARK' | 'DELIVER' {
  assertCompatible(admitted, current);
  const original = admitted.eligible[role];
  const active = current.eligible[role];
  if (
    typeof original !== 'boolean' ||
    typeof active !== 'boolean' ||
    (original && !admitted.destinations[role]) ||
    (active && !current.destinations[role])
  ) {
    throw new Error('Unknown admission evidence');
  }
  if (!original) return 'EXCLUDE';
  return active ? 'DELIVER' : 'PARK';
}

// Do this on the ordered wire pairs, before the SDK or metadata layer coalesces duplicate keys.
export function readRouteHeaders(headers: readonly RawHeader[]): Record<'a' | 'b', RouteFlag> {
  const found: Partial<Record<'a' | 'b', RouteFlag>> = {};
  if (headers.length !== 2) throw new Error('Unexpected Kafka headers');
  for (const { key, value } of headers) {
    const role = key === 'otelcol.route.a' ? 'a' : key === 'otelcol.route.b' ? 'b' : undefined;
    if (
      !role ||
      found[role] ||
      !(value instanceof Uint8Array) ||
      value.length !== 1 ||
      (value[0] !== 48 && value[0] !== 49)
    )
      throw new Error('Malformed route evidence');
    found[role] = value[0] === 48 ? '0' : '1';
  }
  if (!found.a || !found.b) throw new Error('Incomplete route evidence');
  return { a: found.a, b: found.b };
}
