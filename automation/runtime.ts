import { isDeepStrictEqual } from 'node:util';
import { withDurableExecution } from '@aws/durable-execution-sdk-js';
import type { Workflow } from '../lib/types.js';
import type { Pending } from '../scripts/ubuntu/contract.js';
import {
  dispatcher,
  invokeControl,
  ledger,
  matchesExecution,
  scope,
  serviceStatus,
  type Scope,
} from './aws.js';
import {
  Blocked,
  deployment,
  hash,
  isTerminal,
  operationKey,
  parseWork,
  requireEvidence,
  workKey,
  type WorkRef,
  type OperationRow,
  type WorkRow,
  type WorkflowInput,
  type Outcome,
  type LeaseRef,
} from './contracts.js';
import { createChild, reference } from './dispatch.js';
import { History, reason } from './history.js';
import { begin, issue, observe, settle, type PreparedHost, type Effect } from './intents.js';
import { active, held, guardLeases, renew, release, reserve, acquire } from './leases.js';
import { put, required, check, type Store, type Change } from './store.js';

import type { EffectKind } from './effect-kinds.js';

export type Flow = (work: Run) => Promise<Outcome>;
export type Verdict<T> =
  | { state: 'waiting' }
  | { state: 'verified'; result: T }
  | { state: 'blocked' | 'failed'; code: string };
export type External<T extends object> = {
  id: string;
  verb: EffectKind;
  parameters: object;
  host?: PreparedHost;
  interval: number;
  seconds: number;
  deadline?: number;
  prepare?: (now: number) => Promise<Change[]>;
  guard?: (now: number) => Promise<Change[]>;
  issue: (now: number) => Promise<string | undefined>;
  observe: (serviceId: string | undefined, now: number, issuedAt: number) => Promise<Verdict<T>>;
  commit?: (result: T, now: number) => Promise<Change[]>;
};

async function enter(
  s: Scope,
  db: Store,
  ref: WorkRef,
  workflow: Workflow,
  executionArn: string,
  now: number,
) {
  const [op, row] = await Promise.all([
    required<OperationRow>(db, operationKey(ref)),
    required<WorkRow>(db, workKey(ref)),
  ]);
  const w = row.value;
  requireEvidence(
    w.workflow === workflow &&
      w.payload === JSON.stringify(ref) &&
      (w.executionArn === executionArn || (!w.executionArn && matchesExecution(w, executionArn))),
    'EXECUTION_MISMATCH',
  );
  if (!w.executionArn)
    requireEvidence(
      (await serviceStatus(s, executionArn, w)) === 'RUNNING',
      'EXECUTION_NOT_ACTIVE',
    );
  if (w.outcome && isTerminal(w.phase)) return w;
  requireEvidence(
    op.value.phase === 'RUNNING' &&
      op.value.attempt === ref.attempt &&
      !isTerminal(w.phase) &&
      Math.min(op.value.deadline, w.deadline) > now,
    'WORK_FENCED',
  );
  const guards = [check(op)];
  if (w.parent) {
    const parent = await required<WorkRow>(db, workKey(w.parent));
    requireEvidence(
      parent.value.phase === 'RUNNING' && parent.value.deadline > now,
      'PARENT_FENCED',
    );
    guards.push(check(parent), ...(await guardLeases(db, w.parentLeases ?? [], now)));
  }
  const running: WorkRow = { ...w, phase: 'RUNNING', updatedAt: now, executionArn };
  await db.write([...guards, put(row, running)]);
  return running;
}

async function finish(
  db: Store,
  ref: WorkRef,
  executionArn: string,
  proposed: Outcome,
  now: number,
) {
  const [op, row] = await Promise.all([
    required<OperationRow>(db, operationKey(ref)),
    required<WorkRow>(db, workKey(ref)),
  ]);
  const work = row.value;
  requireEvidence(work.executionArn === executionArn, 'EXECUTION_MISMATCH');
  if (work.outcome && isTerminal(work.phase)) return work.outcome;
  requireEvidence(
    op.value.attempt === ref.attempt && work.phase === 'RUNNING' && op.value.phase === 'RUNNING',
    'WORK_FENCED',
  );
  const outcome: Outcome =
    now < Math.min(work.deadline, op.value.deadline)
      ? proposed
      : { ...proposed, status: 'BLOCKED', phase: 'EXPIRED', reasonCode: 'DEADLINE_EXCEEDED' };
  const ok = outcome.status === 'SUCCEEDED' || outcome.status === 'NO_OP';
  const update = { phase: ok ? 'SUCCEEDED' : outcome.status, outcome, updatedAt: now };
  const changes: Change[] = [put(row, { ...work, ...update })];
  if (work.parent) {
    changes.push(check(op));
    if (ok) {
      const parent = await required<WorkRow>(db, workKey(work.parent));
      requireEvidence(
        parent.value.phase === 'RUNNING' && parent.value.deadline > now,
        'PARENT_FENCED',
      );
      changes.push(check(parent), ...(await guardLeases(db, work.parentLeases ?? [], now, 0)));
    }
  } else if (ok && outcome.phase === 'HANDOFF_REQUESTED') {
    requireEvidence(
      work.workflow === 'recoverWalVolume' &&
        work.input.kind === 'recover' &&
        work.workId === 'root',
      'INVALID_HANDOFF',
    );
    changes.push(put(op, { ...op.value, outcome, updatedAt: now, phase: 'RUNNING' }));
  } else changes.push(put(op, { ...op.value, ...update }));
  if (!ok) {
    const pending = await db.get<Pending>(deployment(ref.deploymentId, 'PENDING'));
    if (
      pending.value?.grantsState === 'OPEN' &&
      (pending.value.operationId === ref.operationId ||
        work.input.kind === 'launch' ||
        work.input.kind === 'drain')
    ) {
      changes.push(
        put(pending, {
          ...pending.value,
          grantsState: 'BLOCKED',
          grantGeneration: pending.value.grantGeneration + 1,
          phase: 'BLOCKED',
          reasonCode: outcome.reasonCode ?? 'UNRESOLVED',
        }),
      );
    }
  }
  await db.write(changes);
  return outcome;
}

export class Run {
  readonly ref: WorkRef;
  readonly leases: LeaseRef[];
  readonly owned: LeaseRef[] = [];
  readonly deadline: number;
  readonly input: WorkflowInput;
  private lastMaintenance = 0;
  private releasing: LeaseRef | undefined;
  private lastHeartbeat = 0;
  private hookAttempt: string | undefined;
  private hookFinished = false;
  private phase = 'STARTING';
  private readonly started: number;

  constructor(
    readonly h: History,
    readonly s: Scope,
    readonly db: Store,
    readonly row: WorkRow,
  ) {
    this.ref = reference(row, row.workId, row.attempt);
    this.leases = [...(row.parentLeases ?? [])];
    this.deadline = row.deadline;
    this.input = row.input;
    this.started = h.at;
    if (this.input.kind === 'launch' || (this.input.kind === 'drain' && !this.input.disposal))
      this.hookAttempt = this.input.hookAttempt;
    h.before = (now) => this.service(now);
  }
  private async service(now: number) {
    requireEvidence(this.deadline > now, 'DEADLINE_EXCEEDED');
    if (this.hookAttempt && !this.hookFinished && now - this.lastHeartbeat >= 9) {
      const ack = await invokeControl(this.s, 'hook', {
        kind: 'heartbeat',
        deploymentId: this.s.id,
        attemptId: this.hookAttempt,
      });
      requireEvidence(
        ack && typeof ack === 'object' && 'accepted' in ack && ack.accepted === true,
        'HEARTBEAT_FAILED',
      );
      this.lastHeartbeat = now;
    }
    if (now - this.lastMaintenance >= 40) {
      const state = await active(this.db, this.ref, now);
      await guardLeases(this.db, this.row.parentLeases ?? [], now, 0);
      // Release validates the exact receipt or live claim itself. Its checkpoint
      // may be missing even though the next owner has already taken the lock.
      for (const l of this.owned) if (l !== this.releasing) await renew(this.db, l, now);
      await this.db.write([
        put(state.work, { ...state.work.value, updatedAt: now, progress: this.phase }),
      ]);
      this.lastMaintenance = now;
    }
  }
  armDisposalHook() {
    requireEvidence(
      this.input.kind === 'drain' &&
        this.input.disposal &&
        this.input.hookAttempt === this.ref.operationId &&
        !this.hookAttempt,
      'INVALID_DISPOSAL_HOOK',
    );
    this.hookAttempt = this.ref.operationId;
  }
  hookSettled() {
    this.hookFinished = true;
  }
  id(label: string) {
    return (
      label
        .toLowerCase()
        .replace(/[^a-z0-9-]/g, '-')
        .slice(0, 34) +
      '-' +
      hash(
        JSON.stringify([this.s.id, this.ref.operationId, this.ref.workId, this.ref.attempt, label]),
      ).slice(0, 32)
    );
  }
  get at() {
    return this.h.at || this.started;
  }
  success(phase: string, observedRevision?: string, noOp = false): Outcome {
    return {
      operationId: this.ref.operationId,
      workId: this.ref.workId,
      status: noOp ? 'NO_OP' : 'SUCCEEDED',
      phase,
      ...(observedRevision ? { observedRevision } : {}),
    };
  }
  read<T>(name: string, fn: (now: number) => Promise<T>, limit = this.deadline) {
    this.phase = name;
    return this.h.read(name, fn, Math.min(this.deadline, limit));
  }
  write<T>(name: string, fn: (now: number) => Promise<T>, limit = this.deadline) {
    this.phase = name;
    return this.h.write(name, fn, Math.min(this.deadline, limit));
  }
  async change(name: string, make: (now: number) => Promise<Change[]>, limit = this.deadline) {
    return this.read(
      name,
      async (now) => {
        const { guards } = await active(this.db, this.ref, now);
        const conditions = await guardLeases(this.db, this.leases, now);
        const changes = await make(now);
        if (changes.length) await this.db.write([...guards, ...conditions, ...changes]);
        // Keep the distinction between a new transition and a check-only
        // replay in durable history for callers that need fresh observations.
        return changes.some((change) => change.after !== undefined);
      },
      limit,
    );
  }
  async wait(seconds: number, limit = this.deadline) {
    requireEvidence(this.at + seconds < Math.min(limit, this.deadline), 'DEADLINE_EXCEEDED');
    requireEvidence(
      seconds <= 30 || (!this.leases.length && !this.hookAttempt),
      'RENEWAL_REQUIRED',
    );
    if (this.hookAttempt && !this.hookFinished)
      requireEvidence(seconds <= 15, 'HEARTBEAT_REQUIRED');
    await this.h.pause('poll', seconds);
  }
  lease(resource: string) {
    const l = this.leases.find((l) => l.resource === resource);
    requireEvidence(l, 'LEASE_MISSING');
    return l;
  }
  async lock(resource: string, label: string) {
    requireEvidence(!this.leases.some((l) => l.resource === resource), 'ALREADY_OWNED');
    const claim = this.id('lock-' + label);
    const plan = await this.read('reserve', (now) =>
      reserve(this.db, this.ref, resource, claim, now, [...this.leases]),
    );
    const l = await this.read('acquire', (now) => acquire(this.db, plan, now));
    this.leases.push(l);
    this.owned.push(l);
    return l;
  }
  async unlock(complete?: (now: number) => Promise<Change[]>) {
    const l = this.owned.at(-1);
    requireEvidence(l && l === this.leases.at(-1), 'LOCK_ORDER');
    if (complete)
      requireEvidence(
        l.resource === 'ROLLOUT' &&
          this.owned.length === 1 &&
          this.row.workflow === 'deployConfiguration',
        'NOT_DEPLOYER',
      );
    this.releasing = l;
    try {
      await this.read('release', (now) =>
        release(
          this.db,
          l,
          now,
          complete ? () => complete(now) : undefined,
          this.leases.slice(0, -1),
        ),
      );
    } finally {
      this.releasing = undefined;
    }
    this.leases.pop();
    this.owned.pop();
  }
  async unlockAll() {
    while (this.owned.length) await this.unlock();
  }

  // The only RPC that may change the resource occurs after the ISSUING transaction.
  // A replay of that step can inspect the change but cannot issue a second one.
  async effect<T extends object>(spec: External<T>): Promise<T> {
    const { id, verb, parameters } = spec;
    const effect: Effect = {
      actionId: this.id(id),
      verb,
      parameters,
      leases: [...this.leases],
      ...(spec.host ? { host: spec.host } : {}),
    };
    const intent = await this.read('prepare-' + verb, async (now) => {
      const action = await begin(this.db, this.ref, effect, now, () => spec.prepare?.(now));
      return {
        createdAt: action.createdAt,
        phase: action.phase,
        serviceId: action.serviceId ?? null,
        result: action.result ?? null,
      };
    });
    if (intent.phase === 'VERIFIED') {
      requireEvidence(intent.result, 'NO_RESULT');
      return intent.result as T;
    }
    requireEvidence(intent.phase !== 'FAILED' && intent.phase !== 'BLOCKED', 'ACTION_TERMINAL');
    // Leave a bounded step for a fenced terminal record. The observation
    // deadline never grants another issue or extends the original work.
    const until = Math.min(
      this.deadline - 20,
      spec.deadline ?? Infinity,
      intent.createdAt + spec.seconds,
    );
    // Test the cutoff only on new writes. A replay after the poll window
    // may still read an exact committed receipt or close an uncertain claim.
    const inWindow = (now: number) => requireEvidence(now < until, 'DEADLINE_EXCEEDED');
    // Claim and service call must share a step. A checkpointed "claimed"
    // boolean would allow replay to repeat the mutation. Retry only the
    // conditional claim, with fresh work, leases and service preconditions.
    const outcome = await this.read('issue-' + verb, async (now) => {
      const claimed = await issue(this.db, this.ref, effect, now, () => {
        inWindow(now);
        return spec.guard?.(now);
      });
      if (!claimed) {
        const old = await begin(this.db, this.ref, effect, now);
        return { id: old.serviceId ?? null, denied: false };
      }
      let serviceId: string | undefined;
      try {
        serviceId = await spec.issue(now);
      } catch (error) {
        // All other ambiguous errors go to readback. Never persist exceptions or RPC bodies.
        return { id: null, denied: reason(error, false) === 'ACCESS_DENIED' };
      }
      return { id: serviceId ?? null, denied: false };
    });
    // A conflict recording an acknowledgement must never re-enter the RPC.
    const serviceId = outcome.id ?? undefined;
    if (serviceId)
      await this.read('record-' + verb, (now) =>
        observe(this.db, this.ref, effect, now, serviceId),
      );
    let code = outcome.denied ? 'ACCESS_DENIED' : 'POLL_BUDGET_EXHAUSTED';
    let provenFailure = outcome.denied;
    const maxPolls = Math.ceil(spec.seconds / spec.interval);
    try {
      for (let poll = 0; poll < maxPolls && !outcome.denied && this.at < until; poll++) {
        const verified = await this.read(
          'observe-' + verb,
          (now) => spec.observe(serviceId, now, intent.createdAt),
          until,
        );
        if (this.at >= until) break;
        if (verified.state === 'waiting') {
          if (poll + 1 === maxPolls || this.at + spec.interval >= until) break;
          await this.wait(spec.interval, until);
          continue;
        }
        if (verified.state === 'verified') {
          await this.read('verify-' + verb, async (now) =>
            settle(this.db, this.ref, effect, now, 'VERIFIED', verified.result, () => {
              inWindow(now);
              return spec.commit?.(verified.result, now);
            }),
          );
          return verified.result;
        }
        provenFailure = verified.state === 'failed';
        code = verified.code;
        break;
      }
    } catch (error) {
      if (!(error instanceof Blocked)) throw error;
      if (error.code !== 'DEADLINE_EXCEEDED') code = error.code;
    }
    await this.read('block-' + verb, (now) =>
      settle(this.db, this.ref, effect, now, provenFailure ? 'FAILED' : 'BLOCKED', { code }),
    );
    throw new Blocked(code);
  }

  async child(id: string, workflow: Workflow, input: WorkflowInput, seconds: number) {
    const target = await this.read('child-dispatch', (now) =>
      createChild(
        dispatcher(this.s, this.db),
        this.ref,
        [...this.leases],
        id,
        workflow,
        input,
        now,
      ),
    );
    const deadline = Math.min(
      this.deadline,
      this.at + seconds,
      input.kind === 'extend' ? input.through : Infinity,
    );
    for (let i = 0; i < Math.ceil(seconds / 15); i++) {
      const latest = await this.read(
        'child-status',
        async (now) => {
          const load = async () => {
            const { value } = await required<WorkRow>(this.db, workKey(target.ref));
            requireEvidence(
              value.executionArn === target.executionArn &&
                value.workflow === workflow &&
                isDeepStrictEqual(reference(value, value.workId, value.attempt), target.ref) &&
                isDeepStrictEqual(value.parent, this.ref) &&
                isDeepStrictEqual(value.input, input) &&
                isDeepStrictEqual(value.parentLeases, this.leases),
              'CHILD_IDENTITY',
            );
            return value;
          };
          const before = await load();
          const service = await serviceStatus(this.s, target.executionArn, before);
          requireEvidence(service === 'RUNNING' || service === 'SUCCEEDED', 'CHILD_FAILED');
          await guardLeases(this.db, this.leases, now);
          if (service === 'RUNNING') return null;
          // Lambda can finish between the two reads. Only checkpoint a terminal
          // observation after reading the child's final consistent ledger row.
          const after = await load();
          requireEvidence(
            before.functionArn === after.functionArn &&
              before.executionName === after.executionName &&
              after.outcome?.workId === target.ref.workId &&
              after.outcome.operationId === target.ref.operationId,
            'CHILD_IDENTITY',
          );
          return { phase: after.phase, result: after.outcome };
        },
        deadline,
      );
      if (latest) {
        requireEvidence(
          latest.phase === 'SUCCEEDED' &&
            latest.result &&
            ['SUCCEEDED', 'NO_OP'].includes(latest.result.status),
          'CHILD_BLOCKED',
        );
        return latest.result;
      }
      await this.wait(15, deadline);
    }
    throw new Blocked('CHILD_DEADLINE');
  }
}

export async function execute(
  history: History,
  s: Scope,
  db: Store,
  ref: WorkRef,
  workflow: Workflow,
  arn: string,
  flow: Flow,
) {
  const row = await history.read('enter', (now) => enter(s, db, ref, workflow, arn, now));
  if (row.outcome && isTerminal(row.phase)) return row.outcome;
  const run = new Run(history, s, db, row);
  let outcome: Outcome;
  try {
    outcome = await flow(run);
    if (['SUCCEEDED', 'NO_OP'].includes(outcome.status)) {
      for (const l of run.owned)
        await run.read('confirm-fence', async (now) => {
          requireEvidence(
            !(await held(db, l, now)).value.outstanding?.length,
            'OUTSTANDING_ACTION',
          );
          return true;
        });
      await run.unlockAll();
    }
  } catch (error) {
    if (!(error instanceof Blocked)) throw error;
    outcome = {
      operationId: ref.operationId,
      workId: ref.workId,
      status: 'BLOCKED',
      phase: 'PRESERVED',
      reasonCode: reason(error),
    };
  }
  return history.perform(
    'finish',
    (now) => finish(db, ref, arn, outcome, now),
    true,
    Infinity,
    true,
  );
}

export function durable(workflow: Workflow, flow: Flow) {
  return withDurableExecution<unknown, Outcome>(
    async (event, ctx) => {
      const s = scope(ctx.lambdaContext, workflow);
      const ref = parseWork(event, s.id);
      return execute(
        new History(ctx),
        s,
        ledger(s),
        ref,
        workflow,
        ctx.executionContext.durableExecutionArn,
        flow,
      );
    },
    { defaultRetryStrategy: () => ({ shouldRetry: false }) },
  );
}
