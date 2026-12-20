import { isDeepStrictEqual } from 'node:util';
import { z } from 'zod';
import {
  DescribeInstancesCommand,
  type DescribeInstancesCommandInput,
  type DescribeInstancesResult,
  type Filter,
  type Instance,
} from '@aws-sdk/client-ec2';
import { matchesNetwork } from '../scripts/ubuntu/network.js';
import { compute, instanceView, tag } from './compute.js';
import { workerTags, type RecoveryLaunch } from './recovery-launch.js';
import type { Worker } from './recovery-state.js';
import type { Action } from './intents.js';
import { visit } from './monitor-guard.js';
import {
  deployment,
  identifier,
  instanceId,
  operation,
  operationKey,
  type OperationRow,
  workKey,
  type WorkRow,
  operationSchema,
  requireEvidence,
  volumeId,
} from './contracts.js';
import { bounded, type Scope } from './aws.js';
import {
  validateRecovery,
  recoveryApprovalKey,
  type RecoveryApproval,
} from './recovery-approval.js';
import { accept, reference, type Dispatch } from './dispatch.js';
import { required, type Store } from './store.js';

export const recoveryRequest = operationSchema.extend({
  kind: z.literal('recover'),
  volumeId,
  approvalId: identifier,
});
export type RecoveryRequest = z.infer<typeof recoveryRequest>;

export async function approval(s: Scope, db: Store, req: RecoveryRequest, now: number) {
  const { value: a } = await required<RecoveryApproval>(
    db,
    recoveryApprovalKey(req.deploymentId, req.approvalId),
    'RECOVERY_NOT_APPROVED',
  );
  const { document, ...proof } = a;
  validateRecovery(
    s,
    { kind: 'recover', deploymentId: s.id, schemaVersion: 1, approvalId: req.approvalId, document },
    proof,
    now,
  );
  requireEvidence(
    a.approvalId === req.approvalId &&
      a.operationId === req.operationId &&
      a.volumeId === req.volumeId &&
      Number.isSafeInteger(a.expiresAt) &&
      a.expiresAt > now,
    'RECOVERY_NOT_APPROVED',
  );
  return a.expiresAt;
}

export async function requestRecovery(s: Scope, d: Dispatch, input: unknown, now: () => number) {
  const parsed = recoveryRequest.safeParse(input);
  requireEvidence(
    s.mode === 'ebs' && parsed.success && parsed.data.deploymentId === s.id,
    'INVALID_RECOVERY',
  );
  const request = parsed.data;
  const authorize = () => approval(s, d.db, request, now());
  const through = await authorize();
  return accept(
    d,
    request,
    'recoverWalVolume',
    {
      kind: 'recover',
      volumeId: request.volumeId,
      approvalId: request.approvalId,
    },
    now(),
    async () => {
      await authorize();
    },
    through,
  );
}

export type RecoveryPage = (
  input: DescribeInstancesCommandInput,
) => Promise<Pick<DescribeInstancesResult, 'Reservations' | 'NextToken'>>;
type Host = { owner: string | undefined; node: Instance };
const validId = (id?: string): id is string => instanceId.safeParse(id).success;
const validToken = (token?: string): token is string =>
  typeof token === 'string' && /^[0-9a-f]{64}$/.test(token);

// Search independently. Tags can change, and zonal idempotency allows the
// same token to identify more than one instance across the Region.
async function discover(s: Scope, tokens: string[], page: RecoveryPage) {
  const hosts = new Map<string, Host[]>();
  const scans: Filter[][] = [
    [
      { Name: 'tag:DeploymentId', Values: [s.id] },
      { Name: 'tag:Fleet', Values: ['replay'] },
    ],
  ];
  for (let i = 0; i < tokens.length; i += 100)
    scans.push([{ Name: 'client-token', Values: tokens.slice(i, i + 100) }]);
  let malformed = false;
  const failures = await visit(scans, async (Filters) => {
    let cursor: string | undefined;
    const seen = new Set<string>(),
      ids = new Set<string>();
    do {
      const response = await page({
        Filters,
        MaxResults: 100,
        ...(cursor ? { NextToken: cursor } : {}),
      });
      requireEvidence(response.Reservations, 'RECOVERY_DISCOVERY_INCOMPLETE');
      for (const reservation of response.Reservations) {
        if (!reservation.Instances?.length) malformed = true;
        for (const node of reservation.Instances ?? []) {
          const id = node.InstanceId;
          if (!validId(id) || ids.has(id)) {
            malformed = true;
            continue;
          }
          ids.add(id);
          requireEvidence(hosts.has(id) || hosts.size < 1024, 'INVENTORY_LIMIT');
          const records = hosts.get(id) ?? [];
          records.push({ owner: reservation.OwnerId, node });
          hosts.set(id, records);
        }
      }
      cursor = response.NextToken;
      if (cursor) {
        requireEvidence(!seen.has(cursor) && seen.size < 32, 'RECOVERY_DISCOVERY_INCOMPLETE');
        seen.add(cursor);
      }
    } while (cursor);
  });
  return { hosts, incomplete: failures > 0 || malformed };
}

function matchesWorker(s: Scope, w: Worker, { owner, node }: Host) {
  if (owner !== s.account || node.ClientToken !== w.launchToken) return false;
  try {
    const actual = instanceView(s, w.instanceId, node, 'replay', owner);
    return (
      actual.state === 'running' &&
      actual.az === w.az &&
      actual.amiId === w.ami &&
      actual.templateId === w.templateId &&
      actual.templateVersion === w.templateVersion &&
      actual.root !== w.sourceVolumeId &&
      actual.wal !== w.sourceVolumeId &&
      (w.phase !== 'HELD' || (!actual.wal && node.BlockDeviceMappings?.length === 1)) &&
      matchesNetwork(node, {
        instanceProfileArn: w.profile,
        securityGroupId: w.group,
        subnetIds: [w.subnet],
      }) &&
      Object.entries(workerTags(s.id, w.operationId, w.generation)).every(
        ([k, v]) => tag(node.Tags, k) === v,
      )
    );
  } catch {
    return false;
  }
}

function registered(s: Scope, w: Worker, l: RecoveryLaunch, now: number) {
  return (
    l.deploymentId === s.id &&
    l.phase === 'REGISTERED' &&
    l.instanceId === w.instanceId &&
    l.owner !== w.instanceId &&
    validId(l.owner) &&
    l.operationId === w.operationId &&
    l.approvalId === w.approvalId &&
    l.workId === w.workId &&
    l.attempt === 1 &&
    w.attempt >= l.attempt &&
    l.sourceVolumeId === w.sourceVolumeId &&
    l.snapshotId === w.snapshotId &&
    l.az === w.az &&
    validToken(l.launchToken) &&
    l.launchToken === w.launchToken &&
    l.templateId === w.templateId &&
    l.templateVersion === w.templateVersion &&
    l.generation === w.generation &&
    l.ami === w.ami &&
    l.group === w.group &&
    l.profile === w.profile &&
    l.subnet === w.subnet &&
    Number.isSafeInteger(l.issuedAt) &&
    l.issuedAt > 0 &&
    l.issuedAt <= now + 5
  );
}

// A hard failure may strand a fully registered worker before the controller
// writes its HELD projection. A live EC2 instance alone cannot prove ownership.
async function activeOwner(s: Scope, db: Store, w: Worker, now: number) {
  if (
    !identifier.safeParse(w.operationId).success ||
    w.workId !== 'root' ||
    !Number.isSafeInteger(w.attempt) ||
    w.attempt < 1
  )
    return false;
  const op = (
    await db.get<OperationRow>(operationKey({ deploymentId: s.id, operationId: w.operationId }))
  ).value;
  if (!(
    op?.phase === 'RUNNING' &&
    op.deploymentId === s.id &&
    op.operationId === w.operationId &&
    Number.isSafeInteger(op.deadline) &&
    op.deadline > now &&
    op.request?.kind === 'recover' &&
    op.request.approvalId === w.approvalId &&
    op.request.volumeId === w.sourceVolumeId
  ))
    return false;
  if (op.attempt === w.attempt) return true;
  if (op.attempt !== w.attempt + 1 || !['INSPECTING', 'REPLAY_MOUNTED', 'OPEN'].includes(w.phase))
    return false;
  // resumeHandoff atomically advances the operation and clears its outcome.
  // Only the linked work records carry the handoff proof during adoption.
  const read = async (attempt: number) => {
    const ref = reference(op, w.workId, attempt);
    const { value: row } = await required<WorkRow>(db, workKey(ref));
    requireEvidence(
      row.attempt === attempt &&
        row.operationId === op.operationId &&
        row.deploymentId === s.id &&
        row.workId === w.workId &&
        row.workflow === 'recoverWalVolume' &&
        !row.parent &&
        row.deadline === op.deadline &&
        isDeepStrictEqual(row.input, op.request),
      'WORKER_HANDOFF',
    );
    return row;
  };
  const [previous, next] = await Promise.all([read(w.attempt), read(op.attempt)]);
  return (
    previous.phase === 'SUCCEEDED' &&
    !!previous.executionArn &&
    previous.outcome?.status === 'SUCCEEDED' &&
    previous.outcome.phase === 'HANDOFF_REQUESTED' &&
    previous.outcome.operationId === w.operationId &&
    previous.outcome.workId === w.workId &&
    next.previousAttempt === w.attempt &&
    ['PREPARED', 'DISPATCHED', 'RUNNING'].includes(next.phase)
  );
}

function accounted(w: Worker, now: number) {
  if (w.phase === 'HELD')
    return (
      w.authorized === false &&
      w.billable === true &&
      w.cleanupRequired === true &&
      !!w.heldAt &&
      w.heldAt <= now &&
      (w.result === 'PARKED' || w.result === 'CLEARED')
    );
  return (
    w.authorized === true &&
    Number.isSafeInteger(w.expiresAt) &&
    w.expiresAt > now &&
    [
      'PREPARING',
      'INSPECTING',
      'INSPECTED',
      'PREPARE_MOUNT',
      'REPLAY_MOUNTED',
      'REPLAY_READY',
      'OPEN',
      'STOPPED',
    ].includes(w.phase)
  );
}

// A positive RunInstances reply can have reached the action journal before
// placement or registration failed. Preserve that ID even during an EC2 outage.
async function acknowledged(s: Scope, db: Store, launch: RecoveryLaunch) {
  if (
    !identifier.safeParse(launch.operationId).success ||
    !identifier.safeParse(launch.actionId).success
  )
    return;
  const { value: a } = await db.get<Action>(
    operation({ deploymentId: s.id, operationId: launch.operationId }, 'ACTION#' + launch.actionId),
  );
  if (
    a?.operationId === launch.operationId &&
    a.workId === launch.workId &&
    a.attempt === launch.attempt &&
    a.actionId === launch.actionId &&
    a.verb === 'run-recovery' &&
    (a.parameters as { ClientToken?: string })?.ClientToken === launch.launchToken &&
    validId(a.serviceId)
  )
    return a.serviceId;
}

// Read only. Discovering an unregistered machine never creates a worker,
// changes its isolation or grants permission to delete any resource.
export async function recoveryInventory(
  s: Scope,
  db: Store,
  now: number,
  page: RecoveryPage = (input) => compute(s).send(new DescribeInstancesCommand(input), bounded()),
) {
  const pk = deployment(s.id, '').pk;
  const [rows, launches] = await Promise.all([
    db.list<Worker>(pk, 'RECOVERY#', 1024),
    db.list<RecoveryLaunch>(pk, 'RECOVERY_LAUNCH#', 1024),
  ]);
  const tokens = new Set(
    [...rows, ...launches].map(({ value }) => value.launchToken).filter(validToken),
  );
  const { hosts, incomplete } = await discover(s, [...tokens], page);
  const held = new Set<string>(),
    unresolved = new Set<string>();
  const workers = new Map<string, Worker>();
  const candidates = new Map<string, Set<string>>();
  function add(token: string | undefined, id: string) {
    if (!validToken(token)) return;
    const ids = candidates.get(token) ?? new Set<string>();
    ids.add(id);
    candidates.set(token, ids);
  }
  for (const { key, value: w } of rows) {
    const identified = validId(w.instanceId) && key.sk === 'RECOVERY#' + w.instanceId;
    const id = identified ? w.instanceId : String(key.sk);
    if (w.phase === 'HELD') held.add(id);
    if (!identified || !accounted(w, now)) unresolved.add(id);
    if (identified) {
      workers.set(id, w);
      add(w.launchToken, id);
    }
  }
  for (const [id, observations] of hosts) {
    for (const { node } of observations) add(node.ClientToken, id);
    if (!workers.has(id)) {
      held.add(id);
      unresolved.add(id);
    }
  }
  const gaps = await visit(launches, async ({ value: l }) => {
    if (validId(l.instanceId)) add(l.launchToken, l.instanceId);
    if (l.phase === 'ISSUING') {
      const serviceId = await acknowledged(s, db, l);
      if (serviceId) add(l.launchToken, serviceId);
    }
  });
  const confirmed = new Set<string>();
  for (const { key, value: l } of launches) {
    const ids =
      candidates.get(l.launchToken) ?? new Set(validId(l.instanceId) ? [l.instanceId] : []);
    if (!ids.size) unresolved.add(String(key.sk));
    for (const id of ids) {
      const worker = workers.get(id);
      if (!worker) held.add(id);
      if (
        ids.size === 1 &&
        worker &&
        key.sk === 'RECOVERY_LAUNCH#' + l.operationId &&
        registered(s, worker, l, now) &&
        hosts.get(id)?.every((host) => matchesWorker(s, worker, host))
      )
        confirmed.add(id);
      else unresolved.add(id);
    }
  }
  for (const id of workers.keys()) if (!confirmed.has(id)) unresolved.add(id);
  const ownerGaps = await visit([...workers], async ([id, worker]) => {
    if (worker.phase === 'HELD' || unresolved.has(id)) return;
    // Count a failed read for this specific host as unresolved as well.
    unresolved.add(id);
    if (await activeOwner(s, db, worker, now)) unresolved.delete(id);
  });
  return {
    HeldRecoveryHosts: held.size,
    UnresolvedRecoveryHosts: Math.max(unresolved.size, incomplete || gaps || ownerGaps ? 1 : 0),
  };
}
