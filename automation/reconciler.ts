import { z } from 'zod';
import { admit } from './admission.js';
import {
  clock,
  dispatcher,
  findNamedExecution,
  invokeControl,
  ledger,
  matchesExecution,
  sanitized,
  scope,
  serviceStatus,
  stepBudget,
  type LambdaIdentity,
  type Scope,
} from './aws.js';
import { reconcileGroup } from './broker-reconcile.js';
import { Blocked, requireEvidence } from './contracts.js';
import { disposalRequest, requestDisposal } from './disposal-approval.js';
import { functionArn } from './dispatch.js';
import { emit } from './metrics.js';
import { assignment, brokerSweep, checkAssignment, brokerMetrics } from './monitor-broker.js';
import { sweep } from './monitor-guard.js';
import { recoveryRequest, requestRecovery } from './monitor-recovery.js';
import { reconcileWal, validateStorageRetry, walServices, type WalApi } from './monitor-wal.js';
import { enabledWorkflows, reconcileWork, type WorkServices } from './monitor-work.js';

const bridge = z.object({ account: z.string(), region: z.string(), time: z.iso.datetime() });
const complete = bridge.extend({
  source: z.literal('aws.lambda'),
  'detail-type': z.literal('Durable Execution Status Change'),
  detail: z.object({
    functionArn: z.string(),
    durableExecutionArn: z.string(),
    durableExecutionName: z.string().regex(/^[a-f0-9]{64}$/),
    status: z.enum(['FAILED', 'SUCCEEDED', 'TIMED_OUT', 'STOPPED']),
  }),
});
const pressure = bridge.extend({
  source: z.literal('aws.cloudwatch'),
  'detail-type': z.literal('CloudWatch Alarm State Change'),
  resources: z.tuple([z.string()]),
  detail: z.object({ alarmName: z.string(), state: z.object({ value: z.literal('ALARM') }) }),
});
const trigger = z.union([sweep, assignment, recoveryRequest, disposalRequest, complete, pressure]);
export function parseTrigger(s: Scope, event: unknown, now: number) {
  const result = trigger.safeParse(event);
  requireEvidence(result.success, 'INVALID_TRIGGER');
  const e = result.data;
  if ('kind' in e) {
    requireEvidence(
      e.deploymentId === s.id &&
        (e.kind === 'sweep' ||
          e.kind === 'dispose' ||
          (e.kind === 'recover'
            ? s.mode === 'ebs'
            : s.mode === 'msk' && e.group.startsWith(s.id + '.'))),
      'WRONG_DEPLOYMENT',
    );
    return e;
  }
  const age = now - Math.floor(Date.parse(e.time) / 1000);
  requireEvidence(
    e.account === s.account && e.region === s.region && age >= -5 && age <= 300,
    'EVENT_SCOPE',
  );
  if (e.source === 'aws.lambda') {
    const d = e.detail;
    const valid = enabledWorkflows(s).some((name) => {
      const arn = functionArn(s, s.id, name);
      return (
        d.functionArn === d.durableExecutionArn.split('/')[0] &&
        matchesExecution(
          {
            functionArn: arn,
            executionName: d.durableExecutionName,
            payload: '',
          },
          d.durableExecutionArn,
        )
      );
    });
    requireEvidence(valid, 'INVALID_EXECUTION_EVENT');
    return { kind: 'execution' as const, arn: d.durableExecutionArn, name: d.durableExecutionName };
  }
  const { alarmName } = e.detail;
  const arn = ['arn', s.partition, 'cloudwatch', s.region, s.account, 'alarm', alarmName].join(':');
  const prefix = 'otel-' + s.id + '-wal-';
  const m =
    /^(vol-[0-9a-f]{17})-g([1-9][0-9]*)-(warning|growth|critical|missing-disk_(used_percent|total|free))$/.exec(
      alarmName.slice(prefix.length),
    );
  requireEvidence(
    s.mode === 'ebs' &&
      e.resources[0] === arn &&
      alarmName.startsWith(prefix) &&
      m?.[1] &&
      Number.isSafeInteger(Number(m[2])),
    'ALARM_SCOPE',
  );
  return { kind: 'pressure' as const, volumeId: m[1], generation: Number(m[2]) };
}

export async function fullSweep(s: Scope, work: WorkServices, mode: () => Promise<void>) {
  // A broker outage cannot hide a stopped deployment, and a stale lease cannot hide a
  // filling WAL. Keep independent checks active under the same invocation deadline.
  const checks = await Promise.allSettled([reconcileWork(s, work), mode()]);
  const failed = checks.some((check) => check.status === 'rejected');
  await work.metric({ ReconciliationSuccess: failed ? 0 : 1 });
  requireEvidence(!failed, 'SWEEP_INCOMPLETE');
  return { checked: true };
}

async function run(s: Scope, raw: unknown) {
  const event = parseTrigger(s, raw, clock());
  const db = ledger(s),
    dispatch = dispatcher(s, db);
  if (event.kind === 'dispose') return requestDisposal(s, dispatch, event, clock);
  if (event.kind === 'recover') return requestRecovery(s, dispatch, event, clock);
  const observe = (group: string, partition?: number) =>
    reconcileGroup(s, ledger(s, true), group, clock(), partition);
  if (event.kind === 'assignment') {
    const result = await checkAssignment(s, db, event, observe);
    if (result.gaps) await emit(s, { BrokerObservationGaps: result.gaps });
    return { gaps: result.gaps };
  }
  let api: WalApi | undefined;
  const wal = () => (api ??= walServices(s, clock));
  const work: WorkServices = {
    dispatch,
    async dispatchDeployment(request) {
      await admit(s, db, request, clock());
      return invokeControl(s, 'dispatchDeployment', request);
    },
    now: clock,
    status: (arn, target) => serviceStatus(s, arn, target),
    lookup: (target) => findNamedExecution(s, target),
    validateStorage: (w) => validateStorageRetry(s, db, wal(), w, work.status),
    metric: (values, dims) => emit(s, values, dims),
  };
  if (event.kind === 'execution') return reconcileWork(s, work, event);
  if (event.kind === 'pressure') {
    const result = await reconcileWal(s, dispatch, wal(), event);
    if (result.WalAlarmGaps) await emit(s, { WalAlarmGaps: result.WalAlarmGaps });
    return result;
  }
  return fullSweep(s, work, async () => {
    if (s.mode === 'ebs') {
      const result = await reconcileWal(s, dispatch, wal());
      await emit(s, result);
      requireEvidence(!result.WalAlarmGaps, 'DISK_COVERAGE_UNKNOWN');
    } else {
      const result = await brokerSweep(s, db, observe, clock);
      const metrics = brokerMetrics(result);
      if (Object.keys(metrics).length) await emit(s, metrics);
      if (result.lag !== undefined)
        await emit(s, { BrokerLagRecords: result.lag }, { Fleet: 'egress' });
      requireEvidence(!result.gaps, 'GROUP_COVERAGE_UNKNOWN');
    }
  });
}

export function handler(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'reconciler');
    try {
      return await stepBudget.run(Date.now() + 50000, () => run(s, event));
    } catch (error) {
      if (error instanceof Blocked) throw error;
      throw new Blocked('RECONCILIATION_UNKNOWN');
    }
  });
}
