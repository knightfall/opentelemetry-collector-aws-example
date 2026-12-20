import { createHash } from 'node:crypto';
import { z } from 'zod';
import type { Workflow } from '../lib/types.js';
import type { Destination } from '../scripts/ubuntu/contract.js';

/** Only public reason codes, never service responses, are sent to durable history. */
export class Blocked extends Error {
  constructor(readonly code: string) {
    super(code);
  }
}
export function requireEvidence(value: unknown, reason: string): asserts value {
  if (!value) throw new Blocked(reason);
}

export const hash = (s: string | Uint8Array) => createHash('sha256').update(s).digest('hex');
export function canonical(value: unknown): string {
  return JSON.stringify(value, (_key: string, v: unknown): unknown => {
    if (!v || typeof v !== 'object' || Array.isArray(v)) return v;
    return Object.fromEntries(Object.entries(v).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
  });
}
export const identifier = z.string().regex(/^[a-z0-9][a-z0-9-]{0,95}$/);
export const revision = z.string().regex(/^r\d{4,32}$/);
export const instanceId = z.string().regex(/^i-[0-9a-f]{17}$/);
export const volumeId = z.string().regex(/^vol-[0-9a-f]{17}$/);
export const operationSchema = z.strictObject({
  schemaVersion: z.literal(1),
  deploymentId: z.string().regex(/^[a-z][a-z0-9-]{0,30}$/),
  operationId: identifier,
});
export const workSchema = operationSchema.extend({
  workId: identifier,
  attempt: z.number().int().positive(),
});
const requestSchema = operationSchema.extend({
  expectedRevision: revision.nullable(),
  revision,
  strategy: z.enum(['bootstrap', 'ssm', 'instance-refresh']),
});
export type DeploymentRequest = z.infer<typeof requestSchema>;
export type WorkRef = z.infer<typeof workSchema>;
export type Account = { account: string; region: string };
export type Role = 'ingress' | 'egress';
export type Route = Destination;
export type Identity = Pick<WorkRef, 'deploymentId' | 'operationId'>;
export type Receipt = {
  operationId: string;
  executionArn: string;
  disposition: 'ACCEPTED' | 'JOINED';
};
export type Outcome = {
  operationId: string;
  workId: string;
  status: 'SUCCEEDED' | 'NO_OP' | 'BLOCKED' | 'FAILED';
  phase: string;
  reasonCode?: string;
  observedRevision?: string;
};
export type WorkflowInput =
  | { kind: 'deploy'; request: DeploymentRequest }
  | {
      kind: 'update' | 'refresh';
      role: Role;
      request: DeploymentRequest;
      variant: string;
      rollback: boolean;
    }
  | { kind: 'launch'; instanceId: string; role: Role; hookAttempt: string }
  | {
      kind: 'drain';
      instanceId: string;
      role: Role;
      hookAttempt?: string;
      disposal?: { approvalId: string; priorAttemptId: string };
      parked: Route[];
      targetRevision?: string;
    }
  | { kind: 'grow'; instanceId: string; volumeId: string; mappingGeneration: number }
  | {
      kind: 'extend';
      instanceId: string;
      volumeId: string;
      mappingGeneration: number;
      startId: string;
      growthOperationId: string;
      hostGeneration: number;
      target: number;
      through: number;
    }
  | {
      kind: 'replace-standby';
      drainWorkId?: string;
      instanceId: string;
      volumeId: string;
      revision: string;
      bootId: string;
    }
  | { kind: 'preserve'; volumeId: string; instanceId: string }
  | { kind: 'recover'; volumeId: string; approvalId: string };
export type WorkPhase = 'PREPARED' | 'DISPATCHED' | 'RUNNING' | 'BLOCKED' | 'FAILED' | 'SUCCEEDED';
export type WorkRow = WorkRef & {
  phase: WorkPhase;
  workflow: Workflow;
  deadline: number;
  updatedAt: number;
  functionArn: string;
  executionName: string;
  payload: string;
  executionArn?: string;
  input: WorkflowInput;
  previousAttempt?: number;
  parent?: WorkRef;
  parentLeases?: LeaseRef[];
  outcome?: Outcome;
  progress?: string;
};
export type OperationRow = Identity & {
  phase: WorkPhase;
  attempt: number;
  fingerprint: string;
  deadline: number;
  request: WorkflowInput;
  startedAt: number;
  updatedAt: number;
  outcome?: Outcome;
};
export type LeaseRef = WorkRef & { resource: string; claimId: string; generation: number };

export function parseDeployment(input: unknown, scope: string) {
  const result = requestSchema.safeParse(input);
  requireEvidence(result.success, 'INVALID_DEPLOYMENT');
  const request = result.data;
  requireEvidence(
    request.deploymentId === scope &&
      (request.strategy === 'bootstrap') === (request.expectedRevision === null) &&
      request.expectedRevision !== request.revision,
    'INVALID_PREDECESSOR',
  );
  return request;
}
export function parseWork(input: unknown, scope: string) {
  const result = workSchema.safeParse(input);
  requireEvidence(result.success && result.data.deploymentId === scope, 'INVALID_WORK');
  return result.data;
}

export function nameFor(env: Account, workflow: Workflow, work: WorkRef) {
  return hash(
    JSON.stringify([
      env.account,
      env.region,
      work.deploymentId,
      workflow,
      work.operationId,
      work.workId,
      work.attempt,
    ]),
  );
}

export const deployment = (id: string, sk: string) => ({ pk: 'DEPLOY#' + id, sk });
export const operation = (ref: Identity, sk: string) => ({
  pk: 'OP#' + ref.deploymentId + '#' + ref.operationId,
  sk,
});
export const workKey = (ref: WorkRef) => operation(ref, 'WORK#' + ref.workId + '#' + ref.attempt);
export const operationKey = (ref: Identity) =>
  deployment(ref.deploymentId, 'OP#' + ref.operationId);
export const releaseKey = (id: string, rev: string) => ({ pk: 'RELEASE#' + id, sk: 'REV#' + rev });
export const isTerminal = (phase: WorkPhase) =>
  phase === 'SUCCEEDED' || phase === 'FAILED' || phase === 'BLOCKED';
