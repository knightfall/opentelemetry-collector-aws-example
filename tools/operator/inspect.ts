import { ExecutionStatus } from '@aws-sdk/client-lambda';
import { z } from 'zod';
import { matchesExecution } from '../../automation/aws.js';
import {
  canonical,
  deployment,
  identifier,
  instanceId,
  nameFor,
  operation,
  operationKey,
  releaseKey,
  requireEvidence,
  revision,
  volumeId,
  workKey,
  workSchema,
} from '../../automation/contracts.js';
import { functionArn } from '../../automation/dispatch.js';
import { slotKey, startKey } from '../../automation/registry.js';
import type { Store } from '../../automation/store.js';
import { manifestRefSchema } from '../../lib/releases/manifest.js';
import { resolved } from './changes.js';
import { target, type Target } from './drill.js';

/** Keep mutations out of the diagnostic dependency surface, including in tests. */
export interface Evidence {
  db: Pick<Store, 'get' | 'list'>;
  alarms(): Promise<unknown>;
  active(): Promise<unknown>;
  execution(arn: string, target: { functionArn: string; executionName: string }): Promise<unknown>;
  fleet(group: string): Promise<unknown>;
  targets(arn: string): Promise<unknown>;
  volumes(ids: string[]): Promise<unknown>;
}

const stamp = z.int().positive();
const digest = z.string().regex(/^[0-9a-f]{64}$/);
const code = z.string().regex(/^[A-Z][A-Z0-9_]{0,95}$/);
const operationId = identifier;
const role = z.enum(['ingress', 'egress']);
const route = z
  .array(z.enum(['main', 'a', 'b']))
  .max(3)
  .refine((v) => new Set(v).size === v.length);
const fleetBinding = z.object({
  group: identifier,
  templateId: z.string().regex(/^lt-[0-9a-f]{17}$/),
  version: stamp,
});
const inventory = z.object({
  id: target.shape.deploymentId,
  region: target.shape.region,
  account: target.shape.account,
  partition: z.enum(['aws', 'aws-cn', 'aws-us-gov']),
  mode: z.enum(['ebs', 'msk']),
  phase: z.enum(['empty', 'serving']),
  digest,
  fleets: z.object({ ingress: fleetBinding, egress: fleetBinding.optional() }),
  targetGroups: z.array(z.string().max(256)).length(2),
});
const pending = z.object({
  operationId,
  phase: code,
  expectedRevision: revision.nullable(),
  revision,
  grantsState: z.enum(['OPEN', 'BLOCKED']),
  grantGeneration: stamp,
  strategy: z.enum(['bootstrap', 'ssm', 'instance-refresh']),
  rollback: z.boolean().optional(),
  reasonCode: code.optional(),
});
const routes = z.object({
  routeGeneration: stamp,
  phase: z.enum(['OPEN', 'CLOSING', 'CLOSED']),
  allowed: route,
  ingress: route,
});
const incident = z.object({
  reasonCode: code,
  at: stamp,
  instanceId: instanceId.optional(),
  operationId: operationId.optional(),
});
const slot = z.object({
  instanceId,
  unit: z.enum(['collector', 'forwarder']),
  startId: identifier,
  state: z.enum(['STARTING', 'RUNNING', 'REVOKED', 'STOPPING', 'STOPPED', 'ABORTED']),
});
const permit = slot.extend({
  revision,
  routes: route,
  operationId,
  volumeId: volumeId.optional(),
  markerVerdict: z.enum(['PASS', 'FAIL']).optional(),
});
const az = z.string().regex(/^[a-z][a-z0-9-]{2,31}$/);
const disk = z.object({
  volumeId,
  owner: instanceId,
  az,
  disposition: code,
  revision: revision.optional(),
  parked: route.optional(),
  protectedBy: operationId.optional(),
  sourceVolumeId: volumeId.optional(),
  snapshotId: z
    .string()
    .regex(/^snap-[a-f0-9]{17}$/)
    .optional(),
  purpose: z.enum(['INSPECT', 'REPLAY']).optional(),
  uuid: z.uuid().optional(),
  startId: identifier.optional(),
  growth: z
    .object({ operationId, size: stamp, target: stamp, phase: code, startedAt: stamp })
    .optional(),
});
const label = z.string().regex(/^[a-zA-Z][a-zA-Z0-9_.:-]{0,63}$/);
const template = z.object({
  LaunchTemplateId: fleetBinding.shape.templateId,
  Version: z.string().regex(/^[1-9]\d{0,15}$/),
});
const group = z.object({
  AutoScalingGroupName: identifier,
  LaunchTemplate: template,
  TargetGroupARNs: z.array(z.string().max(256)).max(2).optional(),
  DesiredCapacity: z.int().nonnegative(),
  MinSize: z.int().nonnegative(),
  MaxSize: stamp,
  SuspendedProcesses: z.array(z.object({ ProcessName: label })).optional(),
  Instances: z
    .array(
      z.object({
        InstanceId: instanceId,
        AvailabilityZone: az,
        LifecycleState: label,
        HealthStatus: label,
        LaunchTemplate: template.optional(),
      }),
    )
    .max(512),
});
const health = z
  .array(
    z.object({
      Target: z.object({ Id: instanceId, Port: z.union([z.literal(4317), z.literal(4318)]) }),
      TargetHealth: z.object({ State: label, Reason: label.optional() }),
    }),
  )
  .max(512);
const volume = z.object({
  VolumeId: volumeId,
  AvailabilityZone: az,
  State: label,
  Size: stamp,
  Encrypted: z.boolean(),
  Attachments: z.array(
    z.object({ InstanceId: instanceId, State: label, DeleteOnTermination: z.boolean() }),
  ),
});
const physical = z.object({
  volumes: z.array(
    volume.extend({ Tags: z.array(z.object({ Key: z.string(), Value: z.string() })) }),
  ),
  modifications: z.array(
    z.object({
      VolumeId: volumeId,
      OriginalSize: stamp,
      TargetSize: stamp,
      ModificationState: label,
      Progress: z.int().min(0).max(100).optional(),
    }),
  ),
});

async function batch<T, U>(input: T[], inspect: (row: T) => Promise<U>) {
  const output: U[] = [];
  for (let i = 0; i < input.length; i += 4)
    output.push(...(await Promise.all(input.slice(i, i + 4).map(inspect))));
  return output;
}
function observations() {
  const gaps = new Set<string>();
  async function observe<T>(gap: string, read: () => Promise<T>) {
    try {
      return await read();
    } catch {
      gaps.add(gap);
      return null;
    }
  }
  return { gaps, observe };
}

export async function status(scope: Target, api: Evidence) {
  const env = resolved(scope);
  const { deploymentId: id, account, region, partition } = env;
  const consoleHost =
    partition === 'aws-cn'
      ? 'console.amazonaws.cn'
      : partition === 'aws-us-gov'
        ? 'console.amazonaws-us-gov.com'
        : 'console.aws.amazon.com';
  const dashboardUrl =
    'https://' +
    consoleHost +
    '/cloudwatch/home?region=' +
    region +
    '#dashboards:name=otel-' +
    id +
    '-operations';
  const { gaps, observe } = observations();
  const get = async (sk: string) => (await api.db.get(deployment(id, sk))).value;
  const info = inventory.parse(await get('INVENTORY'));
  const tgPrefix =
    'arn:' + partition + ':elasticloadbalancing:' + region + ':' + account + ':targetgroup/';
  requireEvidence(
    info.id === id &&
      info.account === account &&
      info.region === region &&
      info.partition === partition &&
      info.fleets.ingress.group === 'otel-' + id + '-ingress' &&
      (info.mode === 'msk'
        ? info.fleets.egress?.group === 'otel-' + id + '-egress'
        : !info.fleets.egress) &&
      new Set(info.targetGroups).size === 2 &&
      info.targetGroups.every(
        (group) =>
          group.startsWith(tgPrefix) &&
          /^[A-Za-z0-9-]{1,32}\/[a-f0-9]{16}$/.test(group.slice(tgPrefix.length)),
      ),
    'INVENTORY_SCOPE',
  );
  const active = await observe('ACTIVE_UNVERIFIED', async () => {
    const pointer = manifestRefSchema.parse(await api.active());
    const row = await api.db.get(releaseKey(id, pointer.revision));
    const registered = z.object({ candidate: manifestRefSchema }).parse(row.value);
    requireEvidence(canonical(registered.candidate) === canonical(pointer), 'ACTIVE_MISMATCH');
    return { revision: pointer.revision, sha256: pointer.sha256 };
  });
  const [rollout, policy, block] = await Promise.all([
    observe('PENDING_UNKNOWN', async () => pending.optional().parse(await get('PENDING')) ?? null),
    observe('ROUTES_UNKNOWN', async () => routes.parse(await get('ROUTES'))),
    observe('FENCE_UNKNOWN', async () => incident.optional().parse(await get('BLOCK')) ?? null),
  ]);
  const pk = 'DEPLOY#' + id;
  const alarms = await observe('ALARMS_UNAVAILABLE', async () => {
    const views = z
      .array(
        z.object({
          AlarmName: z
            .string()
            .regex(/^[a-zA-Z0-9_-]{1,255}$/)
            .startsWith('otel-' + id + '-'),
          StateValue: z.enum(['OK', 'ALARM', 'INSUFFICIENT_DATA']),
          ActionsEnabled: z.boolean(),
        }),
      )
      .min(1)
      .max(3300)
      .parse(await api.alarms());
    requireEvidence(new Set(views.map((v) => v.AlarmName)).size === views.length, 'ALARM_CONFLICT');
    if (views.some((v) => v.StateValue === 'INSUFFICIENT_DATA' || !v.ActionsEnabled))
      gaps.add('ALARM_COVERAGE');
    return views;
  });
  const slots = await observe('SLOTS_UNAVAILABLE', () => api.db.list(pk, 'SLOT#'));
  const starts = (
    await batch(slots ?? [], async (row) =>
      observe('START_UNRESOLVED', async () => {
        const s = slot.parse(row.value);
        requireEvidence(row.key.sk === slotKey(id, s.instanceId, s.unit).sk, 'SLOT_MISMATCH');
        const p = permit.parse((await api.db.get(startKey(id, s.instanceId, s.startId))).value);
        requireEvidence(canonical(slot.parse(p)) === canonical(s), 'STALE_SLOT');
        if (active && p.revision !== active.revision) gaps.add('MIXED_REVISIONS');
        return p;
      }),
    )
  ).filter((p) => p !== null);
  const fleets = await batch(
    Object.values(info.fleets).filter((fleet) => fleet !== undefined),
    async (binding) =>
      observe('FLEET_UNAVAILABLE', async () => {
        const fleet = group.parse(await api.fleet(binding.group));
        const expectedTargets =
          binding.group === info.fleets.ingress.group ? info.targetGroups : [];
        requireEvidence(
          fleet.AutoScalingGroupName === binding.group &&
            fleet.LaunchTemplate.LaunchTemplateId === binding.templateId &&
            canonical((fleet.TargetGroupARNs ?? []).slice().sort()) ===
              canonical(expectedTargets.slice().sort()) &&
            new Set(fleet.Instances.map((m) => m.InstanceId)).size === fleet.Instances.length,
          'FLEET_MISMATCH',
        );
        if (fleet.LaunchTemplate.Version !== String(binding.version)) gaps.add('TEMPLATE_DRIFT');
        for (const member of fleet.Instances) {
          if (
            member.LaunchTemplate?.LaunchTemplateId !== binding.templateId ||
            member.LaunchTemplate.Version !== String(binding.version)
          )
            gaps.add('MIXED_TEMPLATES');
          if (
            member.LifecycleState === 'InService' &&
            !starts.some(
              (s) =>
                s.instanceId === member.InstanceId &&
                s.unit === 'collector' &&
                s.state === 'RUNNING',
            )
          )
            gaps.add('SERVING_START_MISSING');
        }
        return { binding, observed: fleet };
      }),
  );
  const ingress = fleets.find(
    (fleet) => fleet?.binding.group === info.fleets.ingress.group,
  )?.observed;
  const targets = await batch(info.targetGroups, async (arn) =>
    observe('TARGETS_UNAVAILABLE', async () => {
      requireEvidence(ingress, 'TARGETS_UNBOUND');
      const observed = health.parse(await api.targets(arn));
      if (
        new Set(observed.map((entry) => entry.Target.Id)).size !== observed.length ||
        new Set(observed.map((entry) => entry.Target.Port)).size > 1 ||
        observed.some(
          (entry) => !ingress.Instances.some((member) => member.InstanceId === entry.Target.Id),
        )
      )
        gaps.add('TARGET_DRIFT');
      for (const member of ingress.Instances) {
        if (
          member.LifecycleState === 'InService' &&
          !observed.some(
            (entry) =>
              entry.Target.Id === member.InstanceId && entry.TargetHealth.State === 'healthy',
          )
        )
          gaps.add('TARGET_NOT_HEALTHY');
      }
      return { group: arn.slice(tgPrefix.length), observed };
    }),
  );
  if (
    ingress?.Instances.some((m) => m.LifecycleState === 'InService') &&
    new Set(targets.flatMap((view) => view?.observed.map((entry) => entry.Target.Port) ?? []))
      .size !== 2
  )
    gaps.add('TARGET_PORT_MISSING');
  const wal = await observe('WAL_UNAVAILABLE', async () => {
    if (info.mode === 'msk') return [];
    const rows = await api.db.list(pk, 'WAL#');
    return rows.map((row) => {
      const d = disk.parse(row.value);
      requireEvidence(
        row.key.sk === 'WAL#' + d.volumeId && d.az.startsWith(region),
        'WAL_MISMATCH',
      );
      return d;
    });
  });
  const disks = [];
  for (let i = 0; wal && i < wal.length; i += 100) {
    const ids = wal.slice(i, i + 100).map((d) => d.volumeId);
    const observed = await observe('VOLUMES_UNAVAILABLE', async () => {
      const result = physical.parse(await api.volumes(ids));
      requireEvidence(
        ids.every((id) => result.volumes.filter((v) => v.VolumeId === id).length === 1) &&
          result.volumes.every(
            (v) =>
              ids.includes(v.VolumeId) &&
              v.Tags.some((t) => t.Key === 'DeploymentId' && t.Value === id),
          ) &&
          result.modifications.every((m) => ids.includes(m.VolumeId)),
        'FOREIGN_VOLUME',
      );
      return result.volumes.map((v) => {
        const record = wal.find((d) => d.volumeId === v.VolumeId);
        if (
          !v.Encrypted ||
          record?.az !== v.AvailabilityZone ||
          v.Attachments.length > 1 ||
          v.Attachments.some(
            (attachment) =>
              attachment.DeleteOnTermination || attachment.InstanceId !== record?.owner,
          )
        )
          gaps.add('VOLUME_DRIFT');
        const changes = result.modifications.filter((m) => m.VolumeId === v.VolumeId);
        if (changes.length > 1) gaps.add('MODIFICATION_CONFLICT');
        return { ...volume.parse(v), modification: changes.length === 1 ? changes[0] : null };
      });
    });
    if (observed) disks.push(...observed);
  }
  return {
    authority: 'READ_ONLY',
    ...env,
    mode: info.mode,
    phase: info.phase,
    inventoryDigest: info.digest,
    dashboardUrl,
    alarms,
    active,
    rollout,
    policy,
    block,
    starts,
    fleets,
    targets,
    wal: wal ?? [],
    disks,
    gaps: [...gaps].sort(),
  };
}

const phase = z.enum(['PREPARED', 'DISPATCHED', 'RUNNING', 'BLOCKED', 'FAILED', 'SUCCEEDED']);
const record = z.object({
  deploymentId: target.shape.deploymentId,
  operationId,
  attempt: stamp,
  phase,
  startedAt: stamp,
  deadline: stamp,
  updatedAt: stamp,
  outcome: z
    .object({ status: code, reasonCode: code.optional(), observedRevision: revision.optional() })
    .optional(),
});
const job = z.object({
  ...workSchema.shape,
  phase,
  deadline: stamp,
  updatedAt: stamp,
  workflow: z.enum([
    'deployConfiguration',
    'updateCollectors',
    'refreshCollectors',
    'drainCollector',
    'expandWalVolume',
    'recoverWalVolume',
  ]),
  functionArn: z.string().max(512),
  executionName: digest,
  executionArn: z.string().max(2048).optional(),
  input: z.object({
    kind: identifier,
    disposal: z.strictObject({ approvalId: identifier, priorAttemptId: identifier }).optional(),
    instanceId: instanceId.optional(),
    volumeId: volumeId.optional(),
    role: role.optional(),
  }),
  outcome: record.shape.outcome,
});
const effect = z.object({
  operationId,
  workId: identifier,
  attempt: stamp,
  actionId: identifier,
  verb: label,
  createdAt: stamp,
  expiresAt: stamp,
  phase: z.enum(['PREPARED', 'ISSUING', 'OBSERVING', 'VERIFIED', 'FAILED', 'BLOCKED']),
});
const disposalReceipt = z.object({
  approvalId: identifier,
  priorAttemptId: identifier,
  instanceId,
  role,
  operationId,
  phase: z.literal('DISPOSED'),
  activityId: identifier,
  desiredCapacity: z.int().min(3),
  disposedAt: stamp,
});
const disposalHook = z.object({
  attemptId: identifier,
  instanceId,
  transition: z.literal('terminate'),
  role,
  disposalOf: identifier,
  phase: z.literal('ACKNOWLEDGED'),
  decision: z.literal('CONTINUE'),
  verified: z.literal(true),
});
const drain = z.object({
  instanceId,
  operationId,
  revision,
  role,
  startId: identifier,
  at: stamp,
  gateDigest: digest,
  disposition: z.enum(['PARKED', 'CLEAN_EMPTY', 'WITHDRAWN', 'PRODUCER_SETTLED']),
  volumeId: volumeId.optional(),
  journalDigest: digest.optional(),
  handoffDigest: digest.optional(),
});
const exit = z.object({ startId: identifier, at: stamp, gateDigest: digest, operationId, digest });

export async function workflow(scope: Target, id: string, api: Evidence) {
  const env = resolved(scope);
  const identity = { deploymentId: scope.deploymentId, operationId: identifier.parse(id) };
  const { gaps, observe } = observations();
  const op = record.parse((await api.db.get(operationKey(identity))).value);
  requireEvidence(
    op.deploymentId === identity.deploymentId && op.operationId === id,
    'OPERATION_SCOPE',
  );
  const pk = operation(identity, '').pk;
  const jobs = await api.db.list(pk, 'WORK#');
  const actions = (await api.db.list(pk, 'ACTION#', 2048)).map((row) => {
    const action = effect.parse(row.value);
    requireEvidence(
      action.operationId === id && row.key.sk === 'ACTION#' + action.actionId,
      'ACTION_SCOPE',
    );
    if (['ISSUING', 'OBSERVING', 'BLOCKED'].includes(action.phase)) gaps.add('ACTION_UNRESOLVED');
    const commandId = action.verb.startsWith('ssm-')
      ? z.object({ serviceId: z.uuid().optional() }).parse(row.value).serviceId
      : undefined;
    return { ...action, ...(commandId && { commandId }) };
  });
  const work = await batch(jobs, async (row) => {
    const w = job.parse(row.value);
    const expected = functionArn(env, identity.deploymentId, w.workflow);
    requireEvidence(
      w.deploymentId === identity.deploymentId &&
        w.operationId === id &&
        row.key.sk === workKey(w).sk &&
        w.functionArn === expected &&
        w.executionName === nameFor(scope, w.workflow, w) &&
        (!w.executionArn || matchesExecution({ ...w, payload: '' }, w.executionArn)),
      'FOREIGN_EXECUTION',
    );
    const arn = w.executionArn;
    if (!arn) gaps.add('EXECUTION_UNBOUND');
    const service = arn
      ? await observe('EXECUTION_UNAVAILABLE', async () =>
          z.enum(ExecutionStatus).parse(
            await api.execution(arn, {
              functionArn: expected,
              executionName: w.executionName,
            }),
          ),
        )
      : null;
    if (
      service &&
      ((service === 'SUCCEEDED') !== (w.phase === 'SUCCEEDED') ||
        (['FAILED', 'TIMED_OUT', 'STOPPED', 'PAUSED', 'PAUSING', 'DELETING'].includes(service) &&
          w.phase === 'RUNNING'))
    )
      gaps.add('EXECUTION_DIVERGED');
    const { input, ...fields } = w;
    const host = input.instanceId;
    const evidence = input.disposal
      ? await observe('DISPOSAL_UNVERIFIED', async () => {
          const request = input.disposal;
          requireEvidence(
            request &&
              input.kind === 'drain' &&
              w.workflow === 'drainCollector' &&
              w.workId === 'root' &&
              host &&
              service === 'SUCCEEDED' &&
              w.phase === 'SUCCEEDED' &&
              z.object({ input: z.object({ hookAttempt: identifier }) }).parse(row.value).input
                .hookAttempt === id,
            'DISPOSAL_BINDING',
          );
          const d = disposalReceipt.parse(
            (await api.db.get(deployment(w.deploymentId, 'DISPOSAL#' + host))).value,
          );
          const h = disposalHook.parse(
            (await api.db.get(deployment(w.deploymentId, 'HOOK#' + host + '#terminate'))).value,
          );
          requireEvidence(
            d.instanceId === host &&
              d.operationId === id &&
              d.role === input.role &&
              d.approvalId === request.approvalId &&
              d.priorAttemptId === request.priorAttemptId &&
              h.attemptId === id &&
              h.instanceId === host &&
              h.disposalOf === request.priorAttemptId &&
              h.role === input.role,
            'DISPOSAL_SCOPE',
          );
          return { disposal: d };
        })
      : input.kind === 'drain' && host
        ? await observe('DRAIN_UNVERIFIED', async () => {
            const hook = z
              .object({ input: z.object({ hookAttempt: identifier.optional() }) })
              .parse(row.value).input.hookAttempt;
            requireEvidence(
              w.workflow === 'drainCollector' &&
                input.role &&
                (w.workId === 'root' ? hook === id : !hook),
              'DRAIN_BINDING',
            );
            // A standby child has a separate receipt even when the same host
            // participates again in an automatic rollback.
            const key = 'DRAIN#' + host + '#' + id + (hook ? '' : '#' + w.workId);
            const d = drain.parse((await api.db.get(deployment(w.deploymentId, key))).value);
            const e = exit.parse(
              (await api.db.get(deployment(w.deploymentId, 'EXIT#' + host + '#' + d.startId)))
                .value,
            );
            requireEvidence(
              d.instanceId === host &&
                d.operationId === id &&
                d.role === input.role &&
                e.operationId === id &&
                e.startId === d.startId &&
                e.at <= d.at &&
                e.gateDigest === d.gateDigest,
              'DRAIN_SCOPE',
            );
            return { drain: d, exit: e };
          })
        : null;
    return { ...fields, subject: input, service, evidence };
  });
  if (!work.some((w) => w.attempt === op.attempt && w.workId === 'root')) gaps.add('ROOT_MISSING');
  return { authority: 'READ_ONLY', ...env, operation: op, work, actions, gaps: [...gaps].sort() };
}
