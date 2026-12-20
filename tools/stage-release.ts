import { S3Client } from '@aws-sdk/client-s3';
import { GetCallerIdentityCommand, STSClient } from '@aws-sdk/client-sts';
import { defaultProvider } from '@aws-sdk/credential-provider-node';
import { names } from '../lib/constructs/names.js';
import { combineOverrides, type ReleaseOverrides } from '../lib/configuration/context.js';
import type { Settings } from '../lib/configuration/schema.js';
import { s3Objects } from '../lib/releases/aws.js';
import { localReleaseStore, previewPackage, stagePackage } from '../lib/releases/package.js';
import { validateGraphs } from './validate-graphs.js';

async function publisher(settings: Settings, requestedBucket: string) {
  const { bucket, partition, prefix } = names(settings);
  if (requestedBucket !== bucket || partition !== 'aws')
    throw new Error('Incorrect deployment bucket');
  const { region, account } = settings.env;
  // Resolve the session once so the identity checked here is also the S3 caller.
  const config = {
    region,
    credentials: await defaultProvider()(),
    ignoreConfiguredEndpointUrls: true,
  };
  const sts = new STSClient(config);
  try {
    const identity = await sts.send(new GetCallerIdentityCommand({}));
    const role = 'arn:aws:sts::' + account + ':assumed-role/' + prefix + '-publisher/';
    if (
      identity.Account !== account ||
      !identity.Arn?.startsWith(role) ||
      !identity.Arn.slice(role.length)
    )
      throw new Error('Incorrect publisher role');
  } finally {
    sts.destroy();
  }
  const client = new S3Client(config);
  return { client, store: s3Objects(bucket, client, account) };
}

const options = new Map<string, keyof ReleaseOverrides>([
  ['--otlp-url-enabled', 'otlpUrlEnabled'],
  ['--otlpUrlEnabled', 'otlpUrlEnabled'],
  ['--otlp-headers-enabled', 'otlpHeadersEnabled'],
  ['--otlpHeadersEnabled', 'otlpHeadersEnabled'],
  ['--strategy', 'strategy'],
]);

function parseFlags(args: readonly string[]): ReleaseOverrides {
  const flags: ReleaseOverrides = {};
  for (let i = 0; i < args.length; i++) {
    const arg = args[i]!;
    const split = arg.indexOf('=');
    const key = options.get(split < 0 ? arg : arg.slice(0, split));
    if (!key || Object.hasOwn(flags, key)) throw new Error('Unknown or duplicate release flag');
    const value = split < 0 ? args[++i] : arg.slice(split + 1);
    if (!value || value.startsWith('--')) throw new Error('Explicit release value required');
    flags[key] = value;
  }
  return combineOverrides(flags);
}

type StageInput = { folder: string; flags: ReleaseOverrides } & (
  { mode: '--preview' } | { mode: '--local' | '--publish'; target: string }
);
export function stageArguments(args: readonly string[]): StageInput {
  const [folder, mode, target] = args;
  if (!folder || folder.startsWith('-')) throw new Error('Expected input directory');
  if (mode === '--preview') return { folder, mode, flags: parseFlags(args.slice(2)) };
  if ((mode !== '--local' && mode !== '--publish') || !target || target.startsWith('-'))
    throw new Error('Expected explicit staging destination');
  return { folder, mode, target, flags: parseFlags(args.slice(3)) };
}
export async function stageCommand(args: readonly string[]) {
  const command = stageArguments(args);
  const { folder, flags } = command;
  if (command.mode === '--preview') return previewPackage(folder, { flags });
  const { target } = command;
  const live = command.mode === '--publish';
  let client: S3Client | undefined;
  const destination = async (settings: Settings) => {
    if (!live) return localReleaseStore(target);
    const publication = await publisher(settings, target);
    client = publication.client;
    return publication.store;
  };
  try {
    return await stagePackage(folder, destination, { live, flags, validateGraphs });
  } finally {
    client?.destroy();
  }
}

if (import.meta.main) {
  try {
    const request = await stageCommand(process.argv.slice(2));
    process.stdout.write(JSON.stringify(request) + '\n');
  } catch {
    process.stderr.write(
      'Staging failed. Expected INPUT and --preview, --local OUTPUT or --publish BUCKET. Check --otlp-url-enabled, --otlp-headers-enabled, --strategy, predecessor, inventory, lock and publisher binding.\n',
    );
    process.exitCode = 1;
  }
}
