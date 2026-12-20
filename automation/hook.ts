import { KMSClient, EncryptCommand, DecryptCommand } from '@aws-sdk/client-kms';
import {
  DescribeAutoScalingInstancesCommand,
  DescribeLifecycleHooksCommand,
  RecordLifecycleActionHeartbeatCommand,
  CompleteLifecycleActionCommand,
} from '@aws-sdk/client-auto-scaling';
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
  type Decision,
} from './hooks.js';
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
    if (existing.phase !== 'WAITING')
      return { accepted: existing.phase === 'ACKNOWLEDGED', attemptId: existing.attemptId };
  }
  const received = clock();
  requireEvidence(
    issuedAt === undefined || (issuedAt <= received + 5 && issuedAt > received - 300),
    'STALE_EVENT',
  );
  const now = await beat(s, selector, token);
  const attemptId =
    existing?.attemptId ??
    'hook-' + hash(JSON.stringify([s.id, selector.instanceId, selector.transition, fp ?? now]));
  const stored = await db.get<Sealed>(sealedKey(s, attemptId));
  const hook = heartbeat(
    existing ?? initialHook(selector, attemptId, Math.min(issuedAt ?? now, now)),
    now,
  );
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
  const previous = await db.get<{ parked: Route[] }>(deployment(s.id, 'HOOK_PLAN#' + attemptId));
  // A hook cannot request parking on behalf of the fleet. The drain worker
  // holds the host lease and derives eligible routes from its actual writer
  // and the current pending plan. Preserve an existing dispatch on redelivery.
  const plan = previous.value ?? { parked: [] };
  if (!previous.value) changes.push(put(previous, plan));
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

async function action(s: Scope, db: Store, attemptId: string, complete: boolean) {
  const secret = await required<Sealed>(db, sealedKey(s, attemptId));
  const current = await required<Hook>(db, hookKey(secret.value));
  const h = current.value;
  requireEvidence(
    h.attemptId === attemptId && h.deploymentId === s.id && secret.value.deploymentId === s.id,
    'STALE_HOOK',
  );
  if (h.phase === 'ACKNOWLEDGED' || h.phase === 'ABANDONED')
    return { accepted: complete, attemptId };
  requireEvidence(h.phase === 'WAITING', 'HOOK_ALREADY_CLAIMED');
  const token = await recover(s, secret.value);
  if (!complete) {
    const updated = heartbeat(h, await beat(s, h, token));
    await db.write([check(secret), put(current, updated)]);
    return { accepted: true, attemptId };
  }
  const [proof, op, request] = await Promise.all([
    required<Decision>(db, decisionKey(s, attemptId)),
    required<OperationRow>(db, operationKey({ deploymentId: s.id, operationId: attemptId })),
    target(s, h, token),
  ]);
  requireEvidence(
    op.value.phase === 'RUNNING' && op.value.deadline > clock(),
    'HOOK_OPERATION_FENCED',
  );
  decisionAllowed(h, proof.value, clock());
  const { decision } = proof.value;
  const claiming: Hook = { ...h, phase: 'COMPLETING', decision };
  await db.write([check(op), check(secret), check(proof), put(current, claiming)]);
  // On a lost reply the watchdog must verify the service's disposition. No blind reissue.
  await fleet(s).send(
    new CompleteLifecycleActionCommand({ ...request, LifecycleActionResult: decision }),
    bounded(),
  );
  const latest = await required<Hook>(db, hookKey(h));
  requireEvidence(
    latest.value.phase === 'COMPLETING' && latest.value.attemptId === attemptId,
    'HOOK_SUPERSEDED',
  );
  const completedAt = clock();
  const retired: Sealed = {
    deploymentId: s.id,
    attemptId,
    instanceId: h.instanceId,
    role: h.role,
    transition: h.transition,
    retiredAt: completedAt,
  };
  await db.write([
    put(latest, {
      ...claiming,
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
      return action(s, db, internal.data.attemptId, internal.data.kind === 'complete');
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
