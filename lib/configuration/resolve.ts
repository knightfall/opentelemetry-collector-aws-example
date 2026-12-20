import { isDeepStrictEqual } from 'node:util';
import { parseDocument } from 'yaml';
import { z } from 'zod';
import { configurationSchema, identifier, validate, type Settings } from './schema.js';

const flag = z.enum(['true', 'false']).optional();
export const releaseOverridesSchema = z.strictObject({
  otlpUrlEnabled: flag,
  otlpHeadersEnabled: flag,
  strategy: z.enum(['ssm', 'instance-refresh']).optional(),
});
export const overrideKeys = releaseOverridesSchema.keyof().options;
type OverrideInputs = Partial<Record<keyof z.input<typeof releaseOverridesSchema>, string>>;
export type ResolveOptions = {
  context?: OverrideInputs;
  flags?: OverrideInputs;
  active?: { revision: string; settings: Settings };
  expectedRevision?: string | null;
  live?: boolean;
};

function readSettings(source: string): Settings {
  if (Buffer.byteLength(source) > 256 * 1024) throw new Error('Invalid environment size');
  let value: unknown;
  try {
    const document = parseDocument(source, { uniqueKeys: true, prettyErrors: false });
    if (document.errors.length || document.warnings.length) throw new Error();
    value = document.toJS({ maxAliasCount: 0 });
  } catch {
    throw new Error('Invalid environment YAML or duplicate key');
  }
  return validate(configurationSchema, value, 'environment');
}

export function validateSettings(input: Settings, live = false): Settings {
  const s = validate(configurationSchema, input, 'environment');
  const { listener, network, exporters, env } = s;
  const { clickhouse: main, otlpUrl: a, otlpHeaders: b } = exporters;
  if (
    live &&
    (s.sizing.measurementRef === 'fixture-only' ||
      main.schemaGuardRef.includes('fixture') ||
      listener.fqdn.endsWith('.invalid') ||
      s.routes.some((r) => r.allowedHost.endsWith('.invalid')))
  ) {
    throw new Error('Real sizing.measurementRef, endpoint and schema evidence required');
  }
  for (const fleet of [s.compute, ...(s.durability === 'msk' ? [s.egress] : [])]) {
    if (fleet.desired < fleet.min || fleet.desired >= fleet.max)
      throw new Error('Invalid fleet.desired');
  }
  if (s.durability === 'msk' && s.egress.max > s.msk.partitionsPerSignal)
    throw new Error('MSK egress fleet exceeds available partitions');
  if (network.kind === 'import') {
    if (s.durability === 'msk' && !network.broker) throw new Error('NETWORK_AZ_MISMATCH broker');
    for (const selection of [network.app, network.broker]) {
      if (
        selection &&
        (new Set(selection.map((n) => n.availabilityZone)).size !== 3 ||
          new Set(selection.map((n) => n.subnetId)).size !== 3 ||
          selection.some((n) => !n.availabilityZone.startsWith(env.region)))
      ) {
        throw new Error('NETWORK_AZ_MISMATCH subnets');
      }
    }
  }
  if (!listener.allowedCidrs.length && !listener.allowedSecurityGroupIds.length) {
    throw new Error('Invalid listener.allowedCidrs');
  }
  const secrets = [listener.tlsSecretArn, main.secretArn, b?.headersSecretArn];
  const keys = [listener.tlsKmsKeyArn, main.kmsKeyArn, a?.kmsKeyArn, b?.kmsKeyArn];
  if (s.durability === 'ebs') {
    const evidence = s.evidence;
    if (
      (network.kind === 'create') !== (evidence.endpointId === null) ||
      evidence.host !== `${evidence.apiId}.execute-api.${env.region}.amazonaws.com`
    ) {
      throw new Error('Invalid evidence.host or endpointId');
    }
    secrets.push(s.markerVerifier.secretArn);
    keys.push(s.markerVerifier.kmsKeyArn);
  }
  if (
    new Set(secrets).size !== secrets.length ||
    [...secrets, ...keys, s.operations.alarmTopicArn].some(
      (arn) => arn && !arn.includes(`:${env.region}:${env.account}:`),
    )
  ) {
    throw new Error('Invalid ARN ownership or shared secret');
  }
  if (a?.endpointParameter === `/otel/${s.deploymentId}/active`)
    throw new Error('Invalid endpointParameter');
  const roles = { main, a, b };
  if (
    s.routes.length !== Object.values(roles).filter(Boolean).length ||
    new Set(s.routes.map((r) => r.role)).size !== s.routes.length ||
    new Set(s.routes.map((r) => r.destinationId)).size !== s.routes.length
  ) {
    throw new Error('Invalid routes or duplicate destinationId');
  }
  for (const r of s.routes) {
    if (
      roles[r.role]?.destinationId !== r.destinationId ||
      (!r.allowedCidrs.length && !r.targetSecurityGroupIds.length) ||
      (r.path === 'filtered-egress' && network.kind === 'create' && network.nat === 'none')
    ) {
      throw new Error(`Invalid routes.${r.role}.destinationId or network policy`);
    }
    if (s.sizing.destinationEncodingFactors[r.role] === undefined)
      throw new Error('Missing sizing.destinationEncodingFactors');
    if (
      r.role === 'main' &&
      (!('trust' in r) || r.port !== 9440 || main.endpoint !== `tcp://${r.allowedHost}:9440`)
    ) {
      throw new Error('Invalid clickhouse.endpoint or trust');
    }
    if (r.role === 'b' && b) {
      if (!URL.canParse(b.endpoint)) throw new Error('Invalid otlpHeaders.endpoint');
      const url = new URL(b.endpoint);
      if (
        url.hostname !== r.allowedHost ||
        Number(url.port || 443) !== r.port ||
        /\/v1\/(traces|metrics|logs)\/?$/.test(url.pathname) ||
        /\/\.{1,2}(?:\/|$)/.test(b.endpoint)
      ) {
        throw new Error('Invalid otlpHeaders.endpoint');
      }
    }
  }
  return s;
}

// SSM may rotate an approved selector and change switches, never the referenced resource or storage.
function infrastructure(s: Settings) {
  const { clickhouse, otlpUrl, otlpHeaders } = s.exporters;
  return {
    ...s,
    deployment: { ...s.deployment, strategy: undefined },
    listener: { ...s.listener, tlsSecretVersionId: undefined },
    exporters: {
      clickhouse: { ...clickhouse, secretVersionId: undefined },
      otlpUrl: otlpUrl && { ...otlpUrl, enabled: undefined, parameterVersion: undefined },
      otlpHeaders: otlpHeaders && {
        ...otlpHeaders,
        enabled: undefined,
        headersSecretVersionId: undefined,
      },
    },
  };
}

export function resolveConfig(source: string, options: ResolveOptions = {}): Settings {
  const s = validateSettings(readSettings(source), options.live);
  const active = options.active;
  if (
    (options.expectedRevision ?? null) !== (active?.revision ?? null) ||
    (active && !identifier.safeParse(active.revision).success)
  )
    throw new Error('Stale or missing expectedRevision');
  const context = validate(releaseOverridesSchema, options.context ?? {}, 'context');
  const flags = validate(releaseOverridesSchema, options.flags ?? {}, 'flags');
  for (const name of overrideKeys) {
    if (context[name] !== undefined && flags[name] !== undefined && context[name] !== flags[name]) {
      throw new Error(`Override conflict for ${name}`);
    }
  }
  s.deployment.strategy = context.strategy ?? flags.strategy ?? s.deployment.strategy;
  const prior = active && validateSettings(active.settings, options.live);
  if (prior) {
    if (
      prior.deploymentId !== s.deploymentId ||
      prior.durability !== s.durability ||
      !isDeepStrictEqual(prior.env, s.env)
    ) {
      throw new Error('Separate deployment required');
    }
    // Every MSK group needs a seeded offset, an IAM grant and continuous lag coverage.
    if (s.durability === 'msk' && prior.routes.length !== s.routes.length) {
      throw new Error('Changing MSK destination groups requires a separate deployment');
    }
    for (const route of prior.routes) {
      if (!s.routes.some((r) => r.role === route.role && r.destinationId === route.destinationId)) {
        throw new Error('Incompatible destinationId requires backlog disposition');
      }
    }
    if (
      s.deployment.strategy === 'ssm' &&
      !isDeepStrictEqual(infrastructure(prior), infrastructure(s))
    ) {
      throw new Error('SSM incompatible infrastructure change');
    }
  }
  for (const name of ['otlpUrl', 'otlpHeaders'] as const) {
    const key = `${name}Enabled` as const;
    const override = context[key] ?? flags[key];
    const binding = s.exporters[name];
    const enabled =
      override !== undefined
        ? override === 'true'
        : (prior?.exporters[name]?.enabled ?? binding?.enabled);
    if (enabled && !binding) throw new Error(`GRANT_REQUIRED ${name}`);
    if (binding) binding.enabled = enabled ?? false;
  }
  return s;
}
