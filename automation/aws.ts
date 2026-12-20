import { AsyncLocalStorage } from 'node:async_hooks';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import {
  LambdaClient,
  InvokeCommand,
  GetDurableExecutionCommand,
  ListDurableExecutionsByFunctionCommand,
} from '@aws-sdk/client-lambda';
import type { Handler } from '../lib/constructs/functions.js';
import { MAX_MSK_OBSERVATION_BYTES } from '../lib/msk-groups.js';
import { strictJson } from '../lib/releases/manifest.js';
import { Blocked, operationSchema, requireEvidence, type Account } from './contracts.js';
import { functionArn, type Dispatch, type Target } from './dispatch.js';
import { DynamoStore, type Store } from './store.js';

export type LambdaIdentity = { invokedFunctionArn: string };
export type Scope = Account & { partition: string; id: string; mode: 'ebs' | 'msk' };
export const clock = () => Math.floor(Date.now() / 1000);
export function env(name: string): string {
  const value = process.env[name];
  requireEvidence(value && !/[\n\r]/.test(value), 'MISSING_SETTING');
  return value;
}
export function scope(ctx: LambdaIdentity, name: Handler): Scope {
  const match =
    /^arn:(aws(?:-[a-z]+)*):lambda:([a-z0-9-]+):([0-9]{12}):function:([a-zA-Z0-9_-]+):(live|[1-9][0-9]*)$/.exec(
      ctx.invokedFunctionArn,
    );
  const id = env('DEPLOYMENT_ID'),
    mode = env('MODE'),
    region = env('AWS_REGION');
  requireEvidence(
    match?.[1] &&
      match[2] === region &&
      match[3] &&
      match[4] === 'otel-' + id + '-' + name &&
      operationSchema.shape.deploymentId.safeParse(id).success &&
      (mode === 'ebs' || mode === 'msk'),
    'INVALID_SCOPE',
  );
  return { id, mode, region, account: match[3], partition: match[1] };
}
export const config = (s: Scope) => ({
  region: s.region,
  maxAttempts: 1,
  requestHandler: { connectionTimeout: 1500, requestTimeout: 4800, throwOnRequestTimeout: true },
});
export const stepBudget = new AsyncLocalStorage<number>();
export function bounded() {
  const left = (stepBudget.getStore() ?? Infinity) - Date.now();
  requireEvidence(left > 250, 'STEP_LIMIT');
  return { abortSignal: AbortSignal.timeout(Math.min(left, 5000)) };
}
let documentClient: DynamoDBDocumentClient | undefined;
export function ledger(s: Scope, dispositions = false): Store {
  const table = env(dispositions ? 'DISPOSITION_TABLE' : 'CONTROL_TABLE');
  requireEvidence(
    table === 'otel-' + s.id + (dispositions ? '-dispositions' : '-control'),
    'WRONG_TABLE',
  );
  documentClient ??= DynamoDBDocumentClient.from(new DynamoDBClient(config(s)));
  return new DynamoStore(
    documentClient,
    table,
    dispositions ? 'offset' : 'sk',
    bounded,
    dispositions ? 'otel-' + s.id + '-control' : undefined,
  );
}
let client: LambdaClient | undefined;
const lambda = (s: Scope) => (client ??= new LambdaClient(config(s)));

export function matchesExecution(target: Target, arn: string) {
  const prefix = target.functionArn.replace(/:live$/, ':');
  if (!arn.startsWith(prefix)) return false;
  const parts = arn.slice(prefix.length).split('/');
  return (
    parts.length === 4 &&
    /^[1-9][0-9]*$/.test(parts[0] ?? '') &&
    parts[1] === 'durable-execution' &&
    /^[a-zA-Z0-9_-]+$/.test(parts[2] ?? '') &&
    /^[a-zA-Z0-9_-]+$/.test(parts[3] ?? '')
  );
}
export function dispatcher(s: Scope, db: Store = ledger(s)): Dispatch {
  return {
    ...s,
    db,
    async start(command) {
      const result = await lambda(s).send(
        new InvokeCommand({
          FunctionName: command.functionArn,
          InvocationType: 'Event',
          DurableExecutionName: command.executionName,
          Payload: new TextEncoder().encode(command.payload),
        }),
        bounded(),
      );
      requireEvidence(
        (result.StatusCode === 202 || result.StatusCode === 200) &&
          !result.FunctionError &&
          result.DurableExecutionArn &&
          matchesExecution(command, result.DurableExecutionArn),
        'NAMED_START_UNKNOWN',
      );
      return result.DurableExecutionArn;
    },
  };
}

// Lookup is only a hint. A missing result cannot establish that Invoke failed,
// and every candidate needs an independent GetDurableExecution before use.
export async function findNamedExecution(s: Scope, target: Target): Promise<string | undefined> {
  const markers = new Set<string>();
  let marker: string | undefined;
  let found: string | undefined;
  for (let page = 0; page < 5; page++) {
    const result = await lambda(s).send(
      new ListDurableExecutionsByFunctionCommand({
        FunctionName: target.functionArn.replace(/:live$/, ''),
        DurableExecutionName: target.executionName,
        MaxItems: 2,
        ...(marker ? { Marker: marker } : {}),
      }),
      bounded(),
    );
    requireEvidence(Array.isArray(result.DurableExecutions), 'EXECUTION_INCOMPLETE');
    for (const item of result.DurableExecutions) {
      const arn = item.DurableExecutionArn;
      requireEvidence(
        !found &&
          arn &&
          matchesExecution(target, arn) &&
          item.DurableExecutionName === target.executionName &&
          (item.FunctionArn === arn.split('/')[0] || item.FunctionArn === target.functionArn),
        'EXECUTION_IDENTITY',
      );
      found = arn;
    }
    marker = result.NextMarker;
    if (marker === undefined) return found;
    requireEvidence(marker && !markers.has(marker), 'EXECUTION_INCOMPLETE');
    markers.add(marker);
  }
  throw new Blocked('EXECUTION_INCOMPLETE');
}

export async function serviceStatus(s: Scope, arn: string, target?: Target) {
  if (target) requireEvidence(matchesExecution(target, arn), 'EXECUTION_SCOPE');
  const result = await lambda(s).send(
    new GetDurableExecutionCommand({
      DurableExecutionArn: arn,
      IncludeExecutionData: false,
    }),
    bounded(),
  );
  requireEvidence(result.DurableExecutionArn === arn && result.Status, 'EXECUTION_UNKNOWN');
  if (target)
    requireEvidence(
      result.DurableExecutionName === target.executionName &&
        (result.FunctionArn === arn.split('/')[0] || result.FunctionArn === target.functionArn),
      'EXECUTION_IDENTITY',
    );
  return result.Status;
}

export async function invokeControl(s: Scope, name: Handler, request: object) {
  const result = await lambda(s).send(
    new InvokeCommand({
      FunctionName: functionArn(s, s.id, name),
      InvocationType: 'RequestResponse',
      Payload: new TextEncoder().encode(JSON.stringify(request)),
    }),
    bounded(),
  );
  requireEvidence(
    result.StatusCode === 200 && !result.FunctionError && result.Payload,
    'CONTROL_UNAVAILABLE',
  );
  return strictJson(result.Payload, name === 'observeKafka' ? MAX_MSK_OBSERVATION_BYTES : 96000);
}

export async function sanitized<T>(body: () => Promise<T>): Promise<T> {
  try {
    return await body();
  } catch (error) {
    // Raw SDK exceptions can include secret values in nested causes.
    // eslint-disable-next-line preserve-caught-error -- never serialize the original SDK failure
    throw new Error(error instanceof Blocked ? error.code : 'CONTROL_FAILED');
  }
}

export async function wake(s: Scope, name: Handler, request: object) {
  const result = await lambda(s).send(
    new InvokeCommand({
      FunctionName: functionArn(s, s.id, name),
      InvocationType: 'Event',
      Payload: new TextEncoder().encode(JSON.stringify(request)),
    }),
    bounded(),
  );
  requireEvidence(result.StatusCode === 202 && !result.FunctionError, 'WAKE_UNAVAILABLE');
}
