import { validateSettings } from '../../lib/configuration/resolve.js';
import {
  signals,
  validate,
  type Role,
  type Settings,
  type Signal,
} from '../../lib/configuration/schema.js';
import {
  assertCompatible,
  routeProjection,
  type Eligibility,
} from '../../lib/releases/eligibility.js';
import { bindingsFor, revisionSchema } from '../../lib/releases/manifest.js';
import { clickHouseExporter, delivery } from './clickhouse.js';
import type { ComponentMap } from './receiver.js';

export const exporterIds = { main: 'clickhouse/main', a: 'otlp_http/a', b: 'otlp_http/b' } as const;
export const roles = ['main', 'a', 'b'] as const;
export function queueId(role: Role, signal: Signal) {
  return 'exporter_' + exporterIds[role].replace('/', '_') + '_' + signal;
}
export function groupId(deploymentId: string, role: Role, signal: Signal) {
  return [deploymentId, role, signal].join('.');
}
export function enabledRoles(s: Settings): Role[] {
  const { eligible } = routeProjection(s);
  return roles.filter((role) => eligible[role]);
}

export function resolveRoutes(settings: Settings, revision: string, previous?: Eligibility) {
  const s = validateSettings(settings);
  const { eligible, destinations, headers, variant } = routeProjection(s);
  const enabled = roles.filter((role) => eligible[role]);
  const state = {
    revision: validate(revisionSchema, revision, 'revision'),
    deploymentId: s.deploymentId,
    durability: s.durability,
    destinations,
    eligible,
  };
  if (previous) assertCompatible(previous, state);
  const parked = roles.filter((id) => previous?.eligible[id] && !eligible[id]);
  return {
    ...state,
    variant,
    headers,
    exporterIds: enabled.map((id) => exporterIds[id]),
    bindings: bindingsFor(s, eligible.a, eligible.b),
    parked,
    queues:
      s.durability === 'ebs'
        ? enabled.flatMap((role) => signals.map((signal) => queueId(role, signal)))
        : [],
    groups:
      s.durability === 'msk'
        ? enabled.flatMap((role) => signals.map((signal) => groupId(s.deploymentId, role, signal)))
        : [],
  };
}

export function exportersFor(settings: Settings, queueBytes?: number): ComponentMap {
  const exporters: ComponentMap = {};
  for (const role of enabledRoles(settings)) {
    exporters[exporterIds[role]] =
      role === 'main'
        ? clickHouseExporter(settings, queueBytes)
        : {
            endpoint: 'http://127.0.0.1:' + (role === 'a' ? '14318' : '14319'),
            encoding: 'proto',
            compression: 'gzip',
            ...delivery(queueBytes),
          };
  }
  return exporters;
}
