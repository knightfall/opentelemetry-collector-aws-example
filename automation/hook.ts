import { KMSClient, EncryptCommand, DecryptCommand } from '@aws-sdk/client-kms';
import {
  DescribeAutoScalingInstancesCommand,
  DescribeLifecycleHooksCommand,
  RecordLifecycleActionHeartbeatCommand,
  CompleteLifecycleActionCommand,
} from '@aws-sdk/client-auto-scaling';
import { confirmedMachine } from './compute.js';
import { fleet, group } from './admission.js';
import {
  bounded,
  clock,
  config,
  dispatcher,
  env,
  ledger,
  sanitized,
  scope,
  type LambdaIdentity,
  type Scope,
} from './aws.js';
import {
  deployment,
  hash,
  operationKey,
  requireEvidence,
  type OperationRow,
  type Route,
} from './contracts.js';
import { accept } from './dispatch.js';
import {
  actionRequest,
  decodeHook,
  decisionAllowed,
  decisionKey,
  discoverRequest,
  heartbeat,
  hookKey,
  hookNames,
  initialHook,
  type Hook,
  type HookSelector,
  type WatchInventory,
  type Decision,
} from './hooks.js';
import { fence } from './monitor-guard.js';
import { check, put, required, type Store } from './store.js';

type Sealed = HookSelector & {
  attemptId: string;
  encrypted?: string;
  fingerprint?: string;
  retiredAt?: number;
};
const sealedKey = (s: Scope, attempt: string) => ({
  pk: 'HOOKTOKEN#' + s.id,
  sk: 'ATTEMPT#' + attempt,
});
const encryption = (s: Scope, id: string) => ({
  KeyId: env('HOOK_KEY_ARN'),
  EncryptionContext: { DeploymentId: s.id, AttemptId: id },
});
async function protect(s: Scope, id: string, token: string) {
  const kms = new KMSClient(config(s));
  const result = await kms.send(
    new EncryptCommand({ ...encryption(s, id), Plaintext: Buffer.from(token, 'utf8') }),
    bounded(),
  );
  requireEvidence(
    result.CiphertextBlob && result.KeyId === env('HOOK_KEY_ARN'),
    'TOKEN_ENCRYPTION',
  );
  return Buffer.from(result.CiphertextBlob).toString('base64');
}
async function recover(s: Scope, secret: Sealed) {
  requireEvidence(!secret.retiredAt, 'RETIRED_TOKEN');
  if (!secret.encrypted) return;
  const kms = new KMSClient(config(s));
  const result = await kms.send(
    new DecryptCommand({
      ...encryption(s, secret.attemptId),
      CiphertextBlob: Buffer.from(secret.encrypted, 'base64'),
    }),
    bounded(),
  );
  requireEvidence(
    result.Plaintext &&
      result.KeyId === env('HOOK_KEY_ARN') &&
      hash(result.Plaintext) === secret.fingerprint,
    'TOKEN_BINDING',
  );
  return Buffer.from(result.Plaintext).toString('utf8');
}

async function waitState(s: Scope, selector: HookSelector) {
  const expected = hookNames(s.id, selector.role, selector.transition);
  const { AutoScalingGroupName, LifecycleHookName } = expected;
  const [asg, live, configuration] = await Promise.all([
    group(s, selector.role),
    fleet(s).send(
      new DescribeAutoScalingInstancesCommand({ InstanceIds: [selector.instanceId] }),
      bounded(),
    ),
    fleet(s).send(new DescribeLifecycleHooksCommand({ AutoScalingGroupName }), bounded()),
  ]);
  const hooks = configuration.LifecycleHooks?.filter(
    (h) => h.LifecycleTransition === expected.LifecycleTransition,
  );
  const hook = hooks?.[0];
  const node = live.AutoScalingInstances?.[0];
  requireEvidence(
    hooks?.length === 1 &&
      hook?.LifecycleHookName === LifecycleHookName &&
      hook.AutoScalingGroupName === AutoScalingGroupName &&
      hook.DefaultResult === 'ABANDON' &&
      hook.HeartbeatTimeout === 300 &&
      asg.InstanceLifecyclePolicy?.RetentionTriggers?.TerminateHookAbandon === 'retain',
    'HOOK_CONFIG',
  );
  requireEvidence(
    live.AutoScalingInstances?.length === 1 &&
      node?.InstanceId === selector.instanceId &&
      node.AutoScalingGroupName === AutoScalingGroupName &&
      node.LifecycleState === expected.state &&
      asg.Instances?.some(
        (i) => i.InstanceId === selector.instanceId && i.LifecycleState === expected.state,
      ),
    'NOT_WAITING',
  );
  return { AutoScalingGroupName, LifecycleHookName };
}
async function target(s: Scope, selector: HookSelector, token?: string) {
  const names = await waitState(s, selector);
  return {
    ...names,
    ...(token ? { LifecycleActionToken: token } : { InstanceId: selector.instanceId }),
  };
}
async function beat(s: Scope, selector: HookSelector, token?: string) {
  const request = await target(s, selector, token);
  await fleet(s).send(new RecordLifecycleActionHeartbeatCommand(request), bounded());
  return clock();
}

async function discoveryBound(s: Scope, db: Store, selector: HookSelector, now: number) {
  const { value: prior } = await db.get<WatchInventory>(deployment(s.id, 'WATCH#' + selector.role));
  const state = prior?.states?.[selector.instanceId];
  requireEvidence(
    prior?.states &&
      Number.isSafeInteger(prior.observedAt) &&
      prior.observedAt <= now &&
      now - prior.observedAt <= 60 &&
      (selector.transition === 'terminate'
        ? state === 'InService' || state === 'Standby'
        : !state && !prior.ids.includes(selector.instanceId)),
    'HOOK_START_UNKNOWN',
  );
  return prior.observedAt;
}

async function register(
  s: Scope,
  db: Store,
  selector: HookSelector,
  token?: string,
  issuedAt?: number,
) {
  const current = await db.get<Hook>(hookKey(selector));
  const existing = current.value;
  const fp = token ? hash(token) : undefined;
  if (existing) {
    const sealed = await required<Sealed>(db, sealedKey(s, existing.attemptId));
    requireEvidence(
      !fp || !sealed.value.fingerprint || fp === sealed.value.fingerprint,
      'HOOK_TOKEN_MISMATCH',
    );
  }
  const received = clock();
  requireEvidence(issuedAt === undefined || issuedAt <= received + 5, 'STALE_EVENT');
  const origin = Math.min(
    received,
    issuedAt ?? existing?.startedAt ?? (await discoveryBound(s, db, selector, received)),
    existing?.startedAt ?? received,
  );
  const attemptId =
    existing?.attemptId ??
    'hook-' + hash(JSON.stringify([s.id, selector.instanceId, selector.transition, fp ?? origin]));
  const stored = await db.get<Sealed>(sealedKey(s, attemptId));
  const initial = initialHook(selector, attemptId, origin);
  const priorHook = existing ?? initial;
  const base: Hook = {
    ...priorHook,
    startedAt: origin,
    deadline: Math.min(priorHook.deadline, initial.deadline),
    maxGap: Math.max(
      priorHook.maxGap,
      (priorHook.firstHeartbeat ?? priorHook.lastHeartbeat) - origin,
    ),
  };
  const expired =
    base.maxGap > 60 ||
    (base.phase === 'WAITING' && (received - base.lastHeartbeat > 60 || received >= base.deadline));
  if (!expired && base.phase !== 'WAITING') {
    if (existing && origin < existing.startedAt) await db.write([put(current, base)]);
    return { accepted: base.phase === 'ACKNOWLEDGED', attemptId };
  }
  // A late event must leave a durable, non-authorizing receipt even if AWS has
  // expired the wait. Discovery cannot start a fresh clock for the same attempt.
  const now = expired ? received : await beat(s, selector, token);
  const maxGap = Math.max(base.maxGap, base.phase === 'WAITING' ? now - base.lastHeartbeat : 0);
  if (expired || maxGap > 60 || now >= base.deadline) {
    const missed: Hook = { ...base, phase: 'MISSED', verified: false, maxGap };
    const changes = [put(current, missed)];
    if (!stored.value)
      changes.push(
        put(stored, { ...selector, attemptId, retiredAt: now, ...(fp ? { fingerprint: fp } : {}) }),
      );
    await db.write(changes);
    await fence(db, s.id, {
      at: now,
      reasonCode: 'HEARTBEAT_LOST',
      instanceId: selector.instanceId,
      operationId: attemptId,
    });
    return { accepted: false, attemptId };
  }
  const hook = heartbeat({ ...base, firstHeartbeat: base.firstHeartbeat ?? now }, now);
  const changes = [put(current, hook)];
  if (!existing || (token && !stored.value?.encrypted)) {
    requireEvidence(
      !stored.value || (stored.value.attemptId === attemptId && !stored.value.retiredAt),
      'HOOK_TOKEN_MISMATCH',
    );
    const secret: Sealed = {
      deploymentId: s.id,
      instanceId: selector.instanceId,
      role: selector.role,
      transition: selector.transition,
      attemptId,
      ...(token ? { encrypted: await protect(s, attemptId, token), fingerprint: hash(token) } : {}),
    };
    changes.push(put(stored, secret));
  }
  const parked = await db.get<{ disabled?: Route[] }>(deployment(s.id, 'PENDING'));
  const previous = await db.get<{ parked: Route[] }>(deployment(s.id, 'HOOK_PLAN#' + attemptId));
  const plan = previous.value ?? {
    parked:
      selector.transition === 'terminate' && s.mode === 'ebs' ? (parked.value?.disabled ?? []) : [],
  };
  if (!previous.value) changes.push(check(parked), put(previous, plan));
  await db.write(changes);
  const ref = { deploymentId: s.id, operationId: attemptId };
  const { instanceId, role, transition } = selector;
  const identity = { instanceId, role, hookAttempt: attemptId };
  const receipt =
    transition === 'launch'
      ? await accept(
          dispatcher(s, db),
          ref,
          'refreshCollectors',
          { kind: 'launch', ...identity },
          now,
        )
      : await accept(
          dispatcher(s, db),
          ref,
          'drainCollector',
          { kind: 'drain', ...identity, parked: plan.parked },
          now,
        );
  return { accepted: true, attemptId, disposition: receipt.disposition };
}

async function acceptedByService(s: Scope, h: Hook) {
  const [g, live] = await Promise.all([
    group(s, h.role),
    fleet(s).send(
      new DescribeAutoScalingInstancesCommand({ InstanceIds: [h.instanceId] }),
      bounded(),
    ),
  ]);
  const members = g.Instances?.filter((n) => n.InstanceId === h.instanceId);
  const nodes = live.AutoScalingInstances;
  if (
    !members ||
    !nodes ||
    live.NextToken ||
    g.InstanceLifecyclePolicy?.RetentionTriggers?.TerminateHookAbandon !== 'retain'
  )
    return false;
  if (h.transition === 'terminate' && h.decision === 'CONTINUE')
    return (
      members.length === 0 &&
      nodes.length === 0 &&
      confirmedMachine(s, h.instanceId, h.role, 'terminated')
    );
  const state = h.decision === 'ABANDON' ? 'Terminating:Retained' : 'InService';
  if (h.transition === 'launch' && h.decision === 'ABANDON') return false;
  return (
    members.length === 1 &&
    nodes.length === 1 &&
    nodes[0]?.InstanceId === h.instanceId &&
    nodes[0].AutoScalingGroupName === g.AutoScalingGroupName &&
    [members[0], nodes[0]].every(
      (n) =>
        n?.LifecycleState === state && (h.decision === 'ABANDON' || n.HealthStatus === 'Healthy'),
    ) &&
    (h.decision === 'ABANDON' || confirmedMachine(s, h.instanceId, h.role, 'running'))
  );
}

async function action(
  s: Scope,
  db: Store,
  attemptId: string,
  kind: 'complete' | 'heartbeat' | 'reconcile',
) {
  const secret = await required<Sealed>(db, sealedKey(s, attemptId));
  const current = await required<Hook>(db, hookKey(secret.value));
  const h = current.value;
  requireEvidence(
    h.attemptId === attemptId && h.deploymentId === s.id && secret.value.deploymentId === s.id,
    'STALE_HOOK',
  );
  if (h.phase === 'ACKNOWLEDGED' || h.phase === 'ABANDONED')
    return { accepted: kind !== 'heartbeat', attemptId };
  const reconciling = kind === 'reconcile';
  requireEvidence(h.phase === (reconciling ? 'COMPLETING' : 'WAITING'), 'HOOK_ALREADY_CLAIMED');
  if (kind === 'heartbeat') {
    const updated = heartbeat(h, await beat(s, h, await recover(s, secret.value)));
    await db.write([check(secret), put(current, updated)]);
    return { accepted: true, attemptId };
  }
  const [proof, op] = await Promise.all([
    required<Decision>(db, decisionKey(s, attemptId)),
    required<OperationRow>(db, operationKey({ deploymentId: s.id, operationId: attemptId })),
  ]);
  requireEvidence(
    op.value.phase === 'RUNNING' && op.value.deadline > clock(),
    'HOOK_OPERATION_FENCED',
  );
  decisionAllowed(h, proof.value, clock());
  const { decision } = proof.value;
  if (reconciling) {
    requireEvidence(
      h.decision === decision && h.completingAt && clock() - h.completingAt <= 30,
      'HOOK_SUPERSEDED',
    );
    if (!(await acceptedByService(s, h))) return { accepted: false, attemptId };
  } else {
    const request = await target(s, h, await recover(s, secret.value));
    const claiming: Hook = { ...h, phase: 'COMPLETING', decision, completingAt: clock() };
    decisionAllowed(h, proof.value, clock());
    await db.write([check(op), check(secret), check(proof), put(current, claiming)]);
    await fleet(s).send(
      new CompleteLifecycleActionCommand({ ...request, LifecycleActionResult: decision }),
      bounded(),
    );
  }
  const latest = await required<Hook>(db, hookKey(h));
  requireEvidence(
    latest.value.phase === 'COMPLETING' &&
      latest.value.attemptId === attemptId &&
      latest.value.decision === decision &&
      latest.value.completingAt &&
      latest.value.completingAt >= proof.value.at &&
      clock() - latest.value.completingAt <= 30,
    'HOOK_SUPERSEDED',
  );
  const completedAt = clock();
  decisionAllowed(latest.value, proof.value, completedAt);
  const retired: Sealed = {
    deploymentId: s.id,
    attemptId,
    instanceId: h.instanceId,
    role: h.role,
    transition: h.transition,
    retiredAt: completedAt,
  };
  await db.write([
    check(op),
    check(proof),
    put(latest, {
      ...latest.value,
      phase: decision === 'CONTINUE' ? 'ACKNOWLEDGED' : 'ABANDONED',
      completedAt,
    }),
    put(secret, retired),
  ]);
  return { accepted: true, attemptId };
}

export function handler(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'hook'),
      db = ledger(s);
    const internal = actionRequest.safeParse(event);
    if (internal.success) {
      requireEvidence(internal.data.deploymentId === s.id, 'WRONG_DEPLOYMENT');
      return action(s, db, internal.data.attemptId, internal.data.kind);
    }
    const found = discoverRequest.safeParse(event);
    if (found.success) {
      requireEvidence(found.data.deploymentId === s.id, 'WRONG_DEPLOYMENT');
      return register(s, db, found.data);
    }
    const { token, issuedAt, ...selector } = decodeHook(s, event);
    return register(s, db, selector, token, issuedAt);
  });
}
