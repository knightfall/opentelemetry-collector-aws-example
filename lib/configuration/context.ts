import type { IConstruct } from 'constructs';
import {
  overrideKeys,
  releaseOverridesSchema,
  resolveConfig,
  type ResolveOptions,
} from './resolve.js';
import { validate, type Settings } from './schema.js';

export type ReleaseOverrides = NonNullable<ResolveOptions['flags']>;

/** Combine reviewed plan settings with direct arguments, retaining only supplied keys. */
export function combineOverrides(...sources: unknown[]): ReleaseOverrides {
  const result: ReleaseOverrides = {};
  for (const input of sources) {
    if (input === undefined) continue;
    const source = validate(releaseOverridesSchema, input, 'release override');
    for (const key of overrideKeys) {
      const value = source[key];
      if (value === undefined) continue;
      if (result[key] !== undefined && result[key] !== value)
        throw new Error('Override conflict for ' + key);
      result[key] = value;
    }
  }
  return result;
}

/** Read only release controls. A shared application can have arbitrary unrelated CDK context. */
export function readReleaseContext(scope: IConstruct): ReleaseOverrides {
  return combineOverrides(
    Object.fromEntries(overrideKeys.map((key) => [key, scope.node.tryGetContext(key)])),
  );
}

/** Resolve an existing CDK scope without reading credentials, deployed state or the process arguments. */
export function resolveCdkConfig(
  scope: IConstruct,
  source: string,
  options: ResolveOptions = {},
): Settings {
  return resolveConfig(source, {
    ...options,
    context: combineOverrides(readReleaseContext(scope), options.context),
  });
}

/** The preview deliberately omits all endpoints, references, version selectors and grants. */
export function releasePreview(settings: Settings) {
  return {
    eligible: {
      main: true as const,
      a: settings.exporters.otlpUrl?.enabled ?? false,
      b: settings.exporters.otlpHeaders?.enabled ?? false,
    },
    strategy: settings.deployment.strategy,
  };
}
