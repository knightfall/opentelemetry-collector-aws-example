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
import { childKey, childReceipt, functionArn, reference } from './dispatch.js';
import { enabledWorkflows, validateWork } from './monitor-work.js';
import type { Present, Store } from './store.js';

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
const finished = new Set(['FAILED', 'STOPPED', 'TIMED_OUT', 'SUCCEEDED']);

async function inventory(db: FailureInspection['db'], ref: WorkRef) {
  const pk = operation(ref, '').pk;
  const [workers, children] = await Promise.all([
    db.list<WorkRow>(pk, 'WORK#', 512),
    db.list(pk, 'CHILD#' + ref.attempt + '#', 512),
  ]);
  return {
    workers: workers.filter(
      (r) => r.value.attempt >= ref.attempt || String(r.key.sk).endsWith('#' + ref.attempt),
    ),
    children,
  };
}

function unchanged(before: Present<unknown>[], after: Present<unknown>[]) {
  return (
    before.length === after.length &&
    before.every(
      (row, i) =>
        row.key.pk === after[i]?.key.pk &&
        row.key.sk === after[i]?.key.sk &&
        row.stamp &&
        row.stamp === after[i]?.stamp,
    )
  );
}

function connected(w: WorkRow, workers: Map<string, Present<WorkRow>>) {
  let current = w;
  const seen = new Set<string>();
  while (current.parent) {
    const parent = workers.get(current.parent.workId)?.value;
    if (
      !parent ||
      seen.has(current.workId) ||
      !isDeepStrictEqual(reference(parent, parent.workId, parent.attempt), current.parent)
    )
      return false;
    seen.add(current.workId);
    current = parent;
  }
  return current.workId === 'root';
}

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
    const before = await inventory(db, ref);
    const service = await api.status(w.executionArn);
    requireEvidence(
      service.executionArn === w.executionArn &&
        service.name === w.executionName &&
        finished.has(service.status),
      'FAILURE_SERVICE',
    );
    const channel = verifyChannel(s, input, w, w.executionArn, service.status);
    const read = () => db.list(operation(ref, '').pk, 'ACTION#', 2048);
    const actions = await read();
    const workers = new Map(before.workers.map((row) => [row.value.workId, row]));
    const children = new Map(before.children.map((row) => [row.key.sk, row]));
    let preserve =
      !isTerminal(o.phase) ||
      workers.get(ref.workId)?.stamp !== work.stamp ||
      !workers.has('root') ||
      workers.size !== before.workers.length ||
      before.children.length !== workers.size - 1;
    for (const member of before.workers) {
      try {
        validateWork(s, o, member);
        const other = member.value;
        if (!member.stamp || !other.executionArn || !connected(other, workers)) {
          preserve = true;
          continue;
        }
        if (other.workId !== 'root') {
          const receipt = children.get(childKey(other).sk);
          if (!receipt?.stamp || !isDeepStrictEqual(receipt.value, childReceipt(other)))
            preserve = true;
        }
        const actual = other.workId === ref.workId ? service : await api.status(other.executionArn);
        if (
          !isTerminal(other.phase) ||
          other.outcome?.operationId !== other.operationId ||
          other.outcome.workId !== other.workId ||
          actual.executionArn !== other.executionArn ||
          actual.name !== other.executionName ||
          !finished.has(actual.status)
        )
          preserve = true;
      } catch {
        preserve = true;
      }
    }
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
      if (row.data.attempt === ref.attempt && !workers.has(row.data.workId)) preserve = true;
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
    const [again, latest, current, after] = await Promise.all([
      read(),
      db.get(op.key),
      db.get(work.key),
      inventory(db, ref),
    ]);
    const at = api.now();
    if (
      latest.stamp !== op.stamp ||
      current.stamp !== work.stamp ||
      !unchanged(actions, again) ||
      !unchanged(before.workers, after.workers) ||
      !unchanged(before.children, after.children) ||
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
      workers: workers.size,
      disposition: preserve ? 'PRESERVE' : 'REVIEW_ONLY',
    };
  } catch (error) {
    if (error instanceof Blocked && /^FAILURE_[A-Z_]+$/.test(error.code)) throw error;
    throw new Blocked('FAILURE_INSPECTION_UNAVAILABLE');
  }
}
