import { z } from 'zod';
import { invokeControl, type Scope } from './aws.js';
import {
  deployment,
  identifier,
  instanceId,
  operationSchema,
  requireEvidence,
  type Role,
} from './contracts.js';
import type { Run } from './runtime.js';
import { put, required } from './store.js';

export const kind = z.enum(['launch', 'terminate']);
export type HookKind = z.infer<typeof kind>;
const selector = operationSchema
  .pick({ deploymentId: true })
  .extend({ instanceId, role: z.enum(['ingress', 'egress']), transition: kind });
export const discoverRequest = selector.extend({ kind: z.literal('discover') });
export const actionRequest = operationSchema
  .pick({ deploymentId: true })
  .extend({ kind: z.enum(['heartbeat', 'complete']), attemptId: identifier });
export type HookSelector = z.infer<typeof selector>;
export type WatchInventory = { ids: string[]; observedAt: number; states?: Record<string, string> };
export type Hook = HookSelector & {
  attemptId: string;
  startedAt: number;
  deadline: number;
  firstHeartbeat?: number;
  lastHeartbeat: number;
  maxGap: number;
  phase: 'WAITING' | 'COMPLETING' | 'ACKNOWLEDGED' | 'ABANDONED' | 'MISSED';
  decision?: 'CONTINUE' | 'ABANDON';
  completingAt?: number;
  completedAt?: number;
  verified?: boolean;
};
export type Decision = {
  attemptId: string;
  instanceId: string;
  decision: 'CONTINUE' | 'ABANDON';
  gate: 'LOCAL_READY' | 'DRAINED' | 'PRESERVE';
  digest: string;
  at: number;
};
export const hookKey = (s: HookSelector) =>
  deployment(s.deploymentId, 'HOOK#' + s.instanceId + '#' + s.transition);
export const decisionKey = (s: Scope, id: string) => deployment(s.id, 'HOOK_DECISION#' + id);

export function hookNames(id: string, role: Role, transition: HookKind) {
  const prefix = 'otel-' + id;
  return {
    AutoScalingGroupName: prefix + '-' + role,
    LifecycleHookName: prefix + (role === 'egress' ? '-egress' : '') + '-' + transition,
    LifecycleTransition:
      'autoscaling:EC2_INSTANCE_' + (transition === 'launch' ? 'LAUNCHING' : 'TERMINATING'),
    state: transition === 'launch' ? 'Pending:Wait' : 'Terminating:Wait',
  };
}

const bridge = z.object({
  source: z.literal('aws.autoscaling'),
  account: z.string(),
  region: z.string(),
  'detail-type': z.string(),
  time: z.iso.datetime().optional(),
  detail: z.object({
    AutoScalingGroupName: z.string(),
    LifecycleHookName: z.string(),
    EC2InstanceId: instanceId,
    LifecycleActionToken: z.string().regex(/^[a-fA-F0-9-]{36}$/),
    LifecycleTransition: z.string(),
  }),
});
export function decodeHook(s: Scope, event: unknown) {
  const request = bridge.safeParse(event);
  requireEvidence(
    request.success && request.data.account === s.account && request.data.region === s.region,
    'EVENT_SOURCE',
  );
  const d = request.data.detail;
  const role = d.AutoScalingGroupName.endsWith('-egress') ? 'egress' : 'ingress';
  const transition = d.LifecycleTransition.endsWith('_LAUNCHING') ? 'launch' : 'terminate';
  const expected = hookNames(s.id, role, transition);
  requireEvidence(
    (role === 'ingress' || s.mode === 'msk') &&
      d.AutoScalingGroupName === expected.AutoScalingGroupName &&
      d.LifecycleHookName === expected.LifecycleHookName &&
      d.LifecycleTransition === expected.LifecycleTransition &&
      request.data['detail-type'] === 'EC2 Instance-' + transition + ' Lifecycle Action',
    'HOOK_IDENTITY',
  );
  return {
    deploymentId: s.id,
    role,
    transition,
    instanceId: d.EC2InstanceId,
    token: d.LifecycleActionToken,
    ...(request.data.time ? { issuedAt: Math.floor(Date.parse(request.data.time) / 1000) } : {}),
  } as const;
}
export function initialHook(e: HookSelector, attemptId: string, now: number): Hook {
  return {
    deploymentId: e.deploymentId,
    role: e.role,
    transition: e.transition,
    instanceId: e.instanceId,
    attemptId,
    startedAt: now,
    deadline: now + (e.transition === 'launch' ? 1800 : 1500),
    lastHeartbeat: now,
    maxGap: 0,
    phase: 'WAITING',
  };
}
export function hookTiming(h: Hook, now: number) {
  return now >= h.deadline
    ? 'EXPIRED'
    : now - h.lastHeartbeat > 60 || h.maxGap > 60
      ? 'MISSED'
      : now - h.lastHeartbeat >= 30
        ? 'DUE'
        : 'CURRENT';
}
export function heartbeat(h: Hook, now: number): Hook {
  requireEvidence(now < h.deadline, 'HOOK_EXPIRED');
  requireEvidence(now >= h.lastHeartbeat && hookTiming(h, now) !== 'MISSED', 'HEARTBEAT_LOST');
  return { ...h, lastHeartbeat: now, maxGap: Math.max(h.maxGap, now - h.lastHeartbeat) };
}
export function decisionAllowed(h: Hook, d: Decision, now: number) {
  requireEvidence(
    d.attemptId === h.attemptId &&
      d.instanceId === h.instanceId &&
      d.at >= h.startedAt &&
      d.at <= now &&
      /^[a-f0-9]{64}$/.test(d.digest) &&
      (!h.decision || h.decision === d.decision),
    'HOOK_VERDICT_MISMATCH',
  );
  if (d.decision === 'ABANDON') {
    requireEvidence(d.gate === 'PRESERVE', 'INVALID_ABANDON');
    return;
  }
  requireEvidence(
    now < h.deadline &&
      now - h.lastHeartbeat <= 60 &&
      h.maxGap <= 60 &&
      d.gate === (h.transition === 'launch' ? 'LOCAL_READY' : 'DRAINED'),
    'HOOK_NOT_SAFE',
  );
}

export async function completeHook(w: Run, gate: Decision['gate'], digest: string) {
  const input = w.input;
  requireEvidence(
    (input.kind === 'launch' || input.kind === 'drain') && input.hookAttempt,
    'NO_HOOK',
  );
  const attemptId = input.hookAttempt,
    instance = input.instanceId;
  const key = hookKey({
    deploymentId: w.s.id,
    instanceId: instance,
    role: input.role,
    transition: input.kind === 'launch' ? 'launch' : 'terminate',
  });
  await w.change('authorize-hook', async (now) => {
    const h = await required<Hook>(w.db, key);
    const pending = await w.db.get<Decision>(decisionKey(w.s, attemptId));
    const decision: Decision = {
      attemptId,
      instanceId: instance,
      decision: gate === 'PRESERVE' ? 'ABANDON' : 'CONTINUE',
      gate,
      digest,
      at: now,
    };
    decisionAllowed(h.value, decision, now);
    requireEvidence(
      h.value.phase === 'WAITING' && h.value.attemptId === w.ref.operationId,
      'STALE_HOOK',
    );
    if (pending.value) {
      requireEvidence(
        pending.value.digest === digest && pending.value.decision === decision.decision,
        'HOOK_CONFLICT',
      );
      return [];
    }
    return [{ before: h }, put(pending, decision)];
  });
  await w.write('complete-hook', async () => {
    const result = await invokeControl(w.s, 'hook', {
      kind: 'complete',
      deploymentId: w.s.id,
      attemptId,
    });
    requireEvidence(
      result && typeof result === 'object' && 'accepted' in result && result.accepted === true,
      'HOOK_UNKNOWN',
    );
    return true;
  });
  w.hookSettled();
}
