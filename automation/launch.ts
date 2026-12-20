import { isDeepStrictEqual } from 'node:util';
import type { Destination, Routes, StartPermit } from '../scripts/ubuntu/contract.js';
import { group, pointer } from './admission.js';
import { inspectInstance, type InstanceView } from './compute.js';
import { inventoryOf, type Installed } from './configureInventory.js';
import { requireMskBinding } from './msk-inventory.js';
import { Blocked, canonical, deployment, hash, requireEvidence, type Role } from './contracts.js';
import { targets } from './drain.js';
import { enrollVolume, preparedHost, publishEnrollment, type Enrollment } from './enrollment.js';
import { registerHost } from './grants.js';
import { completeHook } from './hooks.js';
import { requireQualified } from './qualification.js';
import {
  currentUnit,
  grantKey,
  pendingKey,
  routeKey,
  type GrantRecord,
  type Rollout,
} from './registry.js';
import type { Run } from './runtime.js';
import { selectVariant, startPlan, startUnits } from './start.js';
import { required } from './store.js';
import { readyGroups } from './group-health.js';

export type Template = { id: string; version: number };
export type Active = { revision: string; eligible: readonly Destination[] };
export function selectLaunch(
  node: InstanceView,
  role: Role,
  installed: Installed,
  live: Template,
  routes: Routes,
  active: Active | null,
  pending?: Rollout,
) {
  const fleet = installed.fleets[role];
  const policy = installed.policies.find((p) => p.role === installed.mode + '-' + role);
  const old = policy?.previousTemplate;
  requireEvidence(
    node.state === 'running' &&
      node.fleet === role &&
      fleet &&
      policy &&
      policy.availabilityZones.includes(node.az) &&
      fleet.templateId === node.templateId &&
      (node.templateVersion === fleet.version
        ? node.amiId === fleet.amiId
        : old?.id === node.templateId &&
          old.version === node.templateVersion &&
          old.amiId === node.amiId) &&
      !!node.wal === (installed.mode === 'ebs'),
    'UNAPPROVED_TEMPLATE',
  );
  if (pending) {
    requireEvidence(
      pending.grantsState === 'OPEN' &&
        pending.inventoryDigest === installed.digest &&
        pending.overrideEnabled &&
        (pending.strategy !== 'ssm' ||
          (pending.phase === 'RESERVING' && pending.targetRevision === active?.revision) ||
          (pending.phase === 'RESERVING_REVERSE' &&
            pending.targetRevision === pending.revision &&
            !pending.rollback)) &&
        pending.role === role &&
        pending.targetTemplate === node.templateId &&
        pending.targetVersion === node.templateVersion &&
        (active
          ? pending.expectedRevision === active.revision
          : pending.expectedRevision === null && pending.strategy === 'bootstrap'),
      'PENDING_OVERRIDE_DENIED',
    );
    return {
      revision: pending.targetRevision ?? pending.revision,
      pending: pending.operationId,
      ...(role === 'egress' ? { variant: pending.variant ?? selectVariant(routes.allowed) } : {}),
    };
  }
  requireEvidence(
    active &&
      routes.phase === 'OPEN' &&
      live.id === node.templateId &&
      live.version === node.templateVersion &&
      isDeepStrictEqual([...routes.allowed].sort(), [...active.eligible].sort()) &&
      isDeepStrictEqual([...routes.ingress].sort(), [...active.eligible].sort()),
    'INACTIVE_LAUNCH',
  );
  return {
    revision: active.revision,
    ...(role === 'egress' ? { variant: selectVariant(active.eligible) } : {}),
  };
}
async function resolveLaunch(w: Run, id: string, role: Role) {
  return w.read('select-launch', async () => {
    const [installed, policy, active, pending, live, node, block] = await Promise.all([
      inventoryOf(w.db, w.s),
      required<Routes>(w.db, routeKey(w.s.id)),
      pointer(w.s, w.db),
      w.db.get<Rollout>(pendingKey(w.s.id)),
      group(w.s, role),
      inspectInstance(w.s, id, role, 'launch'),
      w.db.get(deployment(w.s.id, 'BLOCK')),
    ]);
    requireQualified(installed.policies);
    if (w.s.mode === 'msk' && active) requireMskBinding(installed, active.release);
    const instance = live.Instances?.find((i) => i.InstanceId === id);
    requireEvidence(
      !block.value &&
        instance?.LifecycleState === 'Pending:Wait' &&
        instance.LaunchTemplate?.LaunchTemplateId === node.templateId &&
        instance.LaunchTemplate.Version === String(node.templateVersion) &&
        live.LaunchTemplate?.LaunchTemplateId &&
        /^[1-9][0-9]*$/.test(live.LaunchTemplate.Version ?? ''),
      'NO_LAUNCH_HOOK',
    );
    const choice = selectLaunch(
      node,
      role,
      installed,
      { id: live.LaunchTemplate.LaunchTemplateId, version: Number(live.LaunchTemplate.Version) },
      policy.value,
      active
        ? { revision: active.release.candidate.revision, eligible: active.release.eligible }
        : null,
      pending.value,
    );
    // A concurrent launch on the approved predecessor must enroll the disk
    // from that numbered template, even when the candidate has a larger WAL.
    const prior = installed.policies.find((p) => p.role === 'ebs-ingress')?.previousTemplate;
    const buffer =
      installed.buffer.durability === 'ebs' && prior?.version === node.templateVersion
        ? { ...installed.buffer, ...prior.capacity.wal }
        : installed.buffer;
    return { choice, node, generation: policy.value.routeGeneration, buffer };
  });
}
async function waitForGrant(w: Run, e: Enrollment, role: Role, op?: string) {
  for (let i = 0; i < 120; i++) {
    const approved = await w.read(
      'check-launch-approval',
      async (now) => {
        const [pending, policy, block] = await Promise.all([
          w.db.get<Rollout>(pendingKey(w.s.id)),
          required<Routes>(w.db, routeKey(w.s.id)),
          w.db.get(deployment(w.s.id, 'BLOCK')),
        ]);
        requireEvidence(
          !block.value &&
            pending.value?.operationId === op &&
            policy.value.routeGeneration === e.routeGeneration,
          'LAUNCH_CHANGED',
        );
        if (!op) return true;
        requireEvidence(pending.value?.grantsState === 'OPEN', 'NEW_STARTS_BLOCKED');
        const key = grantKey(w.s.id, op, e.instanceId, role);
        const grant = await w.db.get<GrantRecord>(key);
        if (!grant.value) return false;
        requireEvidence(
          grant.value.phase === 'APPROVED' &&
            grant.value.launchAttempt === w.ref.operationId &&
            grant.value.grantGeneration === pending.value.grantGeneration &&
            grant.value.expiresAt > now,
          'GRANT_CHANGED',
        );
        return true;
      },
      e.expiresAt,
    );
    if (approved) return;
    await w.wait(5, e.expiresAt);
  }
  throw new Blocked('APPROVAL_TIMEOUT');
}
export async function confirmedServing(w: Run, p: StartPermit, role: Role, limit: number) {
  for (let i = 0; i < 60; i++) {
    const ready = await w.read(
      'check-registration',
      async () => {
        const [g, unit, block] = await Promise.all([
          group(w.s, role),
          currentUnit(w.db, w.s.id, p.instanceId, 'collector'),
          w.db.get(deployment(w.s.id, 'BLOCK')),
        ]);
        requireEvidence(
          !block.value &&
            unit?.state === 'RUNNING' &&
            unit.startId === p.startId &&
            unit.revision === p.revision &&
            unit.bootId === p.bootId,
          'START_INTERRUPTED',
        );
        const instance = g.Instances?.find((i) => i.InstanceId === p.instanceId);
        return (
          instance?.LifecycleState === 'InService' &&
          instance.HealthStatus === 'Healthy' &&
          (role === 'egress' || targets(w.s, p.instanceId, true))
        );
      },
      limit,
    );
    if (ready) return;
    await w.wait(10, limit);
  }
  throw new Blocked('REGISTRATION_TIMEOUT');
}

export async function launch(w: Run) {
  const input = w.input;
  requireEvidence(
    input.kind === 'launch' &&
      input.hookAttempt === w.ref.operationId &&
      !w.row.parent &&
      !w.leases.length,
    'INVALID_LAUNCH',
  );
  const { instanceId: id, role } = input;
  let completed = false;
  try {
    const deadline = w.at + 600;
    await w.lock('HOST#' + id, 'launch');
    const { choice, node, generation, buffer } = await resolveLaunch(w, id, role);
    const plan = await startPlan(w, role, choice.revision, choice.variant);
    let times;
    if (node.wal) {
      requireEvidence(buffer.durability === 'ebs', 'INVALID_WAL');
      await w.lock('WAL#' + node.wal, 'new');
      times = await enrollVolume(
        w,
        node,
        { size: buffer.walGiB, iops: buffer.iops, throughput: buffer.throughputMiBps },
        node.launchedAt,
      );
    }
    const e = await publishEnrollment(w, node, role, plan, generation, times);
    const x = await preparedHost(w, e, role, plan);
    await waitForGrant(w, e, role, 'pending' in choice ? choice.pending : undefined);
    const p = await startUnits(w, id, role, plan, x, 'launch', 'launch');
    if (role === 'egress') await readyGroups(w, p, deadline);
    requireEvidence(w.at < deadline, 'LAUNCH_TIMEOUT');
    await registerHost(w, p, role);
    await completeHook(
      w,
      'LOCAL_READY',
      hash(canonical([id, p.startId, p.bootId, p.revision, p.routeGeneration])),
    );
    completed = true;
    await confirmedServing(w, p, role, w.at + 600);
    return w.success('REGISTERED', p.revision);
  } catch (e) {
    if (!completed && e instanceof Blocked)
      await completeHook(w, 'PRESERVE', hash(canonical([w.ref, e.code])));
    throw e;
  }
}
