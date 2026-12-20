import { createHash } from 'node:crypto';
import { hostVerbs, parseHostAction, type HostAction, type HostVerb } from '../ubuntu/contract.js';

const names: Record<HostVerb, string> = {
  stage: 'StageRevision',
  inspect: 'InspectCollector',
  stop: 'StopCollector',
  activate: 'ActivateRevision',
  'grow-wal': 'GrowWal',
  'unmount-wal': 'UnmountWal',
  'inspect-wal-copy': 'InspectWalCopy',
  'replay-wal': 'ReplayWal',
};
const identifier = '^[a-z0-9][a-z0-9-]{0,95}$';
const positive = '^[1-9][0-9]{0,15}$';
const revision = '^r[0-9]{4,32}$';
const volume = '^vol-[a-f0-9]{17}$';
const patterns = {
  OperationId: identifier,
  ActionId: identifier,
  HostGeneration: positive,
  ExpectedRevision: revision,
  Revision: revision,
  VolumeId: volume,
  VolumeGeneration: positive,
  FilesystemUuid: '^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$',
  TargetGiB: '^[1-9][0-9]{0,4}$',
  SnapshotId: '^snap-[a-f0-9]{17}$',
  SourceVolumeId: volume,
};
function sha(value: string) {
  return createHash('sha256').update(value).digest('hex');
}

function definition(deploymentId: string, verb: HostVerb) {
  const params: (keyof typeof patterns)[] = ['OperationId', 'ActionId', 'HostGeneration'];
  if (verb !== 'inspect') params.push('ExpectedRevision');
  if (verb === 'stage' || verb === 'activate') params.push('Revision');
  if (['grow-wal', 'unmount-wal', 'inspect-wal-copy', 'replay-wal'].includes(verb)) {
    params.push('VolumeId', 'VolumeGeneration', 'FilesystemUuid');
  }
  if (verb === 'grow-wal') params.push('TargetGiB');
  if (verb === 'inspect-wal-copy') params.push('SnapshotId', 'SourceVolumeId');
  const stringParameter = { type: 'String', interpolationType: 'ENV_VAR' };
  const parameters: Record<
    string,
    typeof stringParameter & { allowedValues?: string[]; allowedPattern?: string }
  > = {
    DeploymentId: { ...stringParameter, allowedValues: [deploymentId] },
  };
  for (const key of params) parameters[key] = { ...stringParameter, allowedPattern: patterns[key] };
  const content = {
    schemaVersion: '2.2',
    description: 'Control an enrolled OpenTelemetry host using ' + verb,
    parameters,
    mainSteps: [
      {
        action: 'aws:runShellScript',
        name: 'control',
        precondition: { StringEquals: ['platformType', 'Linux'] },
        inputs: {
          timeoutSeconds: '120',
          runCommand: ['exec /usr/local/sbin/otel-control ' + verb],
        },
      },
    ] as const,
  };
  return {
    name: 'otel-' + deploymentId + '-' + names[verb] + '-v3',
    sha256: sha(JSON.stringify(content)),
    content,
  };
}

/** Treat names as immutable. Compare the registered service digest before dispatch. */
export function documents(deploymentId: string) {
  if (!/^[a-z][a-z0-9-]{0,30}$/.test(deploymentId)) throw new Error('INVALID_DEPLOYMENT');
  return Object.fromEntries(
    hostVerbs.map((verb) => [verb, definition(deploymentId, verb)]),
  ) as Record<HostVerb, ReturnType<typeof definition>>;
}

export function commandParameters(action: HostAction) {
  const env: Record<string, string> = {};
  for (const name of Object.keys(definition(action.deploymentId, action.verb).content.parameters)) {
    const key = (name.charAt(0).toLowerCase() + name.slice(1)) as keyof HostAction;
    const value = action[key];
    if (value === undefined) throw new Error('MISSING_' + name);
    env['SSM_' + name] = String(value);
  }
  parseHostAction(action.verb, env);
  return Object.fromEntries(Object.entries(env).map(([k, v]) => [k.slice(4), [v]]));
}

export function commandComment(operationId: string, actionId: string) {
  const comment = operationId + '/' + actionId;
  return comment.length > 100 ? 'otel-' + sha(comment) : comment;
}
