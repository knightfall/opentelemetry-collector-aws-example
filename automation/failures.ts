import { isDeepStrictEqual } from 'node:util';
import { z } from 'zod';
import { matchesExecution, type Scope } from './aws.js';
import {
  Blocked,
  identifier,
  isTerminal,
  nameFor,
  operation,
  operationKey,
  requireEvidence,
  workKey,
  workSchema,
  type OperationRow,
  type WorkRef,
  type WorkRow,
} from './contracts.js';
import { functionArn, reference } from './dispatch.js';
import { enabledWorkflows } from './monitor-work.js';
import type { Store } from './store.js';

const effect = z.object({
  operationId: identifier,
  workId: identifier,
  attempt: z.int().positive(),
  actionId: identifier,
  fingerprint: z.string().regex(/^[a-f0-9]{64}$/),
  phase: z.enum(['PREPARED', 'ISSUING', 'OBSERVING', 'VERIFIED', 'FAILED', 'BLOCKED']),
});
const observation = effect.extend({
  observedAt: z.int().positive(),
  result: z.enum(['CONFIRMED', 'UNKNOWN']),
});
const invocation = z.object({
  requestContext: z.object({
    functionArn: z.string(),
    condition: z.enum(['EventAgeExceeded', 'RetriesExhausted']),
  }),
  requestPayload: workSchema,
});
const terminal = z.object({
  source: z.literal('aws.lambda'),
  'detail-type': z.literal('Durable Execution Status Change'),
  account: z.string(),
  region: z.string(),
  detail: z.object({
    functionArn: z.string(),
    durableExecutionArn: z.string(),
    durableExecutionName: z.string(),
    status: z.enum(['FAILED', 'STOPPED', 'TIMED_OUT', 'SUCCEEDED']),
  }),
});
export type FailureInspection = {
  db: Pick<Store, 'get' | 'list'>;
  now: () => number;
  status: (arn: string) => Promise<{ name: string; executionArn: string; status: string }>;
  inspect: (action: z.infer<typeof effect>) => Promise<unknown>;
};
type Evidence = { queueArn: string; work: WorkRef; body: unknown };

function verifyChannel(s: Scope, input: Evidence, w: WorkRow, arn: string, status: string) {
  const prefix = ['arn', s.partition, 'sqs', s.region, s.account, 'otel-' + s.id + '-'].join(':');
  const version = arn.split('/')[0];
  if (input.queueArn === prefix + 'delivery-failures') {
    const event = terminal.safeParse(input.body);
    requireEvidence(
      event.success &&
        event.data.account === s.account &&
        event.data.region === s.region &&
        event.data.detail.functionArn === version &&
        event.data.detail.durableExecutionArn === arn &&
        event.data.detail.durableExecutionName === w.executionName &&
        event.data.detail.status === status,
      'FAILURE_DELIVERY',
    );
    return 'delivery';
  }
  const event = invocation.safeParse(input.body);
  requireEvidence(
    input.queueArn === prefix + 'execution-failures' &&
      event.success &&
      [w.functionArn, version].includes(event.data.requestContext.functionArn) &&
      isDeepStrictEqual(event.data.requestPayload, input.work),
    'FAILURE_EXECUTION',
  );
  return 'execution';
}

// Diagnostic only. A queue entry is an untrusted correlation hint. Read every
// service result and physical effect again. No raw event or response is returned.
export async function reviewFailure(s: Scope, input: Evidence, api: FailureInspection) {
  try {
    const parsed = workSchema.safeParse(input.work);
    requireEvidence(parsed.success && parsed.data.deploymentId === s.id, 'FAILURE_REFERENCE');
    const ref = parsed.data,
      db = api.db;
    const [work, op] = await Promise.all([
      db.get<WorkRow>(workKey(ref)),
      db.get<OperationRow>(operationKey(ref)),
    ]);
    const w = work.value,
      o = op.value;
    requireEvidence(
      w?.executionArn &&
        work.stamp &&
        op.stamp &&
        o?.attempt === ref.attempt &&
        o.deploymentId === s.id &&
        o.operationId === ref.operationId &&
        enabledWorkflows(s).includes(w.workflow) &&
        isDeepStrictEqual(reference(w, w.workId, w.attempt), ref) &&
        w.functionArn === functionArn(s, s.id, w.workflow) &&
        w.executionName === nameFor(s, w.workflow, ref) &&
        w.payload === JSON.stringify(reference(ref, ref.workId, ref.attempt)) &&
        matchesExecution(w, w.executionArn),
      'FAILURE_WORK',
    );
    const service = await api.status(w.executionArn);
    requireEvidence(
      service.executionArn === w.executionArn &&
        service.name === w.executionName &&
        ['FAILED', 'STOPPED', 'TIMED_OUT', 'SUCCEEDED'].includes(service.status),
      'FAILURE_SERVICE',
    );
    const channel = verifyChannel(s, input, w, w.executionArn, service.status);
    const read = () => db.list(operation(ref, '').pk, 'ACTION#', 2048);
    const actions = await read();
    let preserve = !isTerminal(w.phase) || !isTerminal(o.phase);
    const times: number[] = [];
    for (const { key, value, stamp } of actions) {
      const row = effect.safeParse(value);
      requireEvidence(
        row.success &&
          row.data.operationId === ref.operationId &&
          row.data.attempt <= ref.attempt &&
          key.sk === 'ACTION#' + row.data.actionId &&
          stamp,
        'FAILURE_ACTION',
      );
      try {
        const checked = observation.safeParse(await api.inspect({ ...row.data }));
        if (!checked.success) {
          preserve = true;
          continue;
        }
        const { observedAt, result, ...subject } = checked.data;
        if (
          result !== 'CONFIRMED' ||
          row.data.phase !== 'VERIFIED' ||
          !isDeepStrictEqual(subject, row.data)
        )
          preserve = true;
        times.push(observedAt);
      } catch {
        preserve = true;
      }
    }
    const [again, latest, current] = await Promise.all([read(), db.get(op.key), db.get(work.key)]);
    const at = api.now();
    if (
      latest.stamp !== op.stamp ||
      current.stamp !== work.stamp ||
      actions.length !== again.length ||
      !actions.every((a, i) => a.key.sk === again[i]?.key.sk && a.stamp === again[i]?.stamp) ||
      !Number.isSafeInteger(at) ||
      times.some((t) => t > at || at - t > 15)
    )
      preserve = true;
    return {
      channel,
      operationId: ref.operationId,
      workId: ref.workId,
      attempt: ref.attempt,
      workflow: w.workflow,
      status: service.status,
      effects: actions.length,
      disposition: preserve ? 'PRESERVE' : 'REVIEW_ONLY',
    };
  } catch (error) {
    if (error instanceof Blocked && /^FAILURE_[A-Z_]+$/.test(error.code)) throw error;
    throw new Blocked('FAILURE_INSPECTION_UNAVAILABLE');
  }
}
