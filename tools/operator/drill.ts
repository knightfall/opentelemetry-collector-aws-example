import { z } from 'zod';
import { decimalOffset } from '../../automation/partition.js';
import {
  identifier,
  instanceId,
  operationSchema,
  revision,
  volumeId,
} from '../../automation/contracts.js';

export const target = z.strictObject({
  deploymentId: operationSchema.shape.deploymentId,
  account: z.string().regex(/^[0-9]{12}$/),
  region: z.string().regex(/^[a-z]{2}(?:-[a-z0-9]+)+-[1-9][0-9]*$/),
});
export type Target = z.infer<typeof target>;
const route = z.enum(['main', 'a', 'b']);
const signal = z.enum(['logs', 'metrics', 'traces']);
const timestamp = z.int().positive().max(4102444800);
const rate = z.number().finite().nonnegative().nullable();
const capacity = z.strictObject({
  sampledAt: timestamp,
  availableBytes: z.int().nonnegative(),
  bytesPerSecond: rate,
});
const window = z.discriminatedUnion('kind', [
  capacity.extend({ kind: z.literal('filesystem'), volumeId }),
  capacity.extend({ kind: z.literal('queue'), volumeId, route, signal }),
  capacity.extend({
    kind: z.literal('broker'),
    brokerId: z.int().nonnegative(),
    replicasHealthy: z.boolean().nullable(),
  }),
  z.strictObject({
    kind: z.literal('retention'),
    sampledAt: timestamp,
    route,
    signal,
    partition: z.int().nonnegative(),
    retentionSeconds: z.int().positive(),
    oldestAgeSeconds: z.int().nonnegative().nullable(),
  }),
]);
type Window = z.infer<typeof window>;
const operationId = identifier;
const symptom = z.discriminatedUnion('kind', [
  z.strictObject({
    kind: z.literal('rollout'),
    operationId,
    targetRevision: revision,
    failedHealthChecks: z.int().positive(),
  }),
  z.strictObject({
    kind: z.literal('retained'),
    volumeId,
    disposition: z.enum(['RETAINED', 'PARKED', 'OPEN']),
  }),
  z.strictObject({
    kind: z.literal('modification'),
    volumeId,
    reason: z.enum(['CAP', 'QUOTA', 'FAILED', 'UNKNOWN']),
  }),
  z.strictObject({ kind: z.literal('unreachable'), instanceId }),
  z.strictObject({
    kind: z.literal('offset'),
    route,
    signal,
    partition: z.int().nonnegative(),
    committedNext: decimalOffset,
    logStart: decimalOffset,
    logEnd: decimalOffset,
    paused: z.boolean(),
    delivery: z.enum(['unknown', 'partial', 'permanent', 'retryable']).optional(),
  }),
  z.strictObject({
    kind: z.literal('interrupted'),
    operationId,
    actionId: identifier,
    phase: z.enum(['ISSUING', 'OBSERVING', 'BLOCKED']),
  }),
  z.strictObject({
    kind: z.literal('reversal'),
    otherDeployment: target.shape.deploymentId,
    cohort: identifier,
  }),
  z.strictObject({ kind: z.literal('authentication'), route }),
  z.strictObject({
    kind: z.literal('delivery'),
    route,
    signal,
    classification: z.enum(['retryable', 'permanent', 'partial', 'unknown']),
  }),
]);
const alert = target.extend({
  schemaVersion: z.literal(1),
  mode: z.enum(['ebs', 'msk']),
  fleet: z.enum(['ingress', 'egress', 'replay', 'deployment']),
  revision,
  asOf: timestamp,
  symptom,
  windows: z.array(window).max(1024),
});
const label = (w: Window) =>
  w.kind === 'broker'
    ? 'broker/' + w.brokerId
    : w.kind === 'filesystem'
      ? w.volumeId
      : w.kind === 'queue'
        ? [w.volumeId, w.route, w.signal].join('/')
        : [w.route, w.signal, w.partition].join('/');
function remaining(w: Window, at: number) {
  const age = at - w.sampledAt;
  if (age < 0 || age > 120) return;
  const seconds =
    w.kind === 'retention'
      ? w.oldestAgeSeconds === null
        ? undefined
        : w.retentionSeconds - w.oldestAgeSeconds
      : w.availableBytes === 0
        ? 0
        : w.bytesPerSecond
          ? Math.floor(w.availableBytes / w.bytesPerSecond)
          : undefined;
  if (seconds === undefined || !Number.isSafeInteger(seconds)) return;
  return { kind: w.kind, resource: label(w), seconds: Math.max(0, seconds - age) };
}
function advice(s: z.infer<typeof symptom>) {
  switch (s.kind) {
    case 'modification':
      return {
        resource: s.volumeId,
        section: 'recover-wal-headroom',
        escalate: 'Storage and service owners',
        stop: 'Hold growth until the attachment, existing request and quota are reconciled. Preserve the mounted WAL.',
        recovery:
          'Verify the cloud modification, device size, XFS geometry and fresh per-volume headroom.',
      };
    case 'retained':
      return {
        resource: s.volumeId,
        section: 'recover-a-retained-queue',
        escalate: 'Recovery and data owners',
        stop: 'Keep the original detached or isolated. Preserve its recovery claim until writer fencing and snapshot retention are proven.',
        recovery:
          'Inspect a disposable copy, reconcile eligible items and receipts, then use a distinct authorized replay clone.',
      };
    case 'unreachable':
      return {
        resource: s.instanceId,
        section: 'restore-ingestion',
        escalate: 'Fleet and incident owners',
        stop: 'An unreachable host cannot prove exit. Preserve the original storage and avoid a second writer.',
        recovery:
          'Verify both target groups, private TLS, durable intake and receipts on healthy capacity across zones.',
      };
    case 'rollout':
      return {
        resource: s.operationId,
        section: 'recover-a-deployment',
        escalate: 'Deployment owner',
        stop: 'Pause promotion and further replacements until mixed revisions, start permits and parked work are inventoried.',
        recovery:
          'Prove a compatible authorized revision, fresh target health and delivery before resuming the rollout.',
      };
    case 'offset':
      return {
        resource: [s.route, s.signal, s.partition].join('/'),
        section: 'restore-msk-delivery',
        escalate: 'Streaming, service and destination owners',
        stop:
          BigInt(s.committedNext) < BigInt(s.logStart) || BigInt(s.committedNext) > BigInt(s.logEnd)
            ? 'Offset outside retained history. Escalate potential loss and preserve the last valid evidence.'
            : 'Hold this partition on an ambiguous assignment or record outcome. Never reset the group to clear lag.',
        recovery:
          'Reconcile destination receipts, group, topic ID, epoch, committed next offset and retained history. Verify approved correction and forward progress without a reset.',
      };
    case 'interrupted':
      return {
        resource: s.operationId + '/' + s.actionId,
        section: 'reconcile-automation',
        escalate: 'Automation owner',
        stop: 'Preserve the original operation ID. A lost response cannot prove failure or authorize another external request.',
        recovery:
          'Match the command or execution to its journal, reobserve the actual effect and verify terminal evidence.',
      };
    case 'reversal':
      return {
        resource: s.cohort,
        section: 'recover-a-deployment',
        escalate: 'Migration and data owners',
        stop: 'Pause cohort moves. Keep each deployment and its buffer available to the owner of previously accepted work.',
        recovery:
          'Verify routing per cohort, reverse only migrated producers and reconcile both acceptance intervals independently.',
      };
    case 'authentication':
      return {
        resource: s.route,
        section: 'rotate-credentials',
        escalate: 'Security and destination owners',
        stop: 'Preserve backlog and quarantine compromised versions. Do not restore a revoked secret during rollback.',
        recovery:
          'Verify identity, canary receipts and absence of use of the revoked credential after the rollout.',
      };
    case 'delivery':
      return {
        resource: s.route + '/' + s.signal,
        section: 'isolate-a-destination',
        escalate: 'Destination owner',
        stop:
          s.route === 'main'
            ? 'Keep main selected and preserve pending work during backend remediation.'
            : 'Any eligibility change needs an approved revision. Preserve previously eligible backlog.',
        recovery:
          'Verify independent receipts, positive catch-up capacity and exclusions for the disabled interval.',
      };
  }
}
export function diagnose(input: unknown) {
  const a = alert.parse(input);
  const { account, region, deploymentId, mode, revision, symptom: s, windows } = a;
  if (
    (mode === 'ebs' &&
      (a.fleet === 'egress' ||
        s.kind === 'offset' ||
        windows.some((w) => w.kind === 'retention' || w.kind === 'broker'))) ||
    (mode === 'msk' &&
      (a.fleet === 'replay' ||
        ['retained', 'modification'].includes(s.kind) ||
        windows.some((w) => w.kind !== 'retention' && w.kind !== 'broker'))) ||
    (s.kind === 'reversal' && s.otherDeployment === deploymentId) ||
    (s.kind === 'offset' && BigInt(s.logStart) > BigInt(s.logEnd)) ||
    new Set(windows.map((w) => w.kind + ':' + label(w))).size !== windows.length
  )
    throw new Error('INCONSISTENT_ALERT');
  const known = windows
    .map((w) => remaining(w, a.asOf))
    .filter((w) => w !== undefined)
    .sort((a, b) => a.seconds - b.seconds);
  const replicationRisk = windows.some((w) => w.kind === 'broker' && w.replicasHealthy !== true);
  const complete =
    known.length === windows.length &&
    (mode === 'msk'
      ? !replicationRisk &&
        known.some((w) => w.kind === 'broker') &&
        known.some((w) => w.kind === 'retention') &&
        (s.kind !== 'offset' ||
          known.some(
            (w) =>
              w.kind === 'retention' && w.resource === [s.route, s.signal, s.partition].join('/'),
          ))
      : known.some((w) => w.kind === 'filesystem') &&
        known.some((w) => w.kind === 'queue') &&
        (!('volumeId' in s) ||
          known.some((w) => w.kind === 'filesystem' && w.resource === s.volumeId)) &&
        windows.every(
          (w) =>
            w.kind !== 'queue' ||
            known.some((other) => other.kind === 'filesystem' && other.resource === w.volumeId),
        ));
  const output = advice(s);
  const command = 'operationId' in s ? 'workflow' : 'status';
  const inspect =
    'npm run operator -- ' +
    command +
    ' --account ' +
    account +
    ' --region ' +
    region +
    ' --deployment ' +
    deploymentId +
    ('operationId' in s ? ' --operation ' + s.operationId : '');
  return {
    authority: 'READ_ONLY' as const,
    account,
    region,
    deploymentId,
    mode,
    fleet: a.fleet,
    revision,
    asOf: a.asOf,
    ...output,
    inspect,
    sectionUrl: 'docs/runbooks/operations.md#' + output.section,
    scope: 'SUPPLIED_WINDOWS_ONLY',
    replicationRisk,
    coverage: complete ? 'COMPLETE' : 'INCOMPLETE',
    ...(s.kind === 'offset' && {
      position: {
        paused: s.paused,
        ...(s.delivery && { delivery: s.delivery }),
        nextAboveStart: String(BigInt(s.committedNext) - BigInt(s.logStart)),
        nextBehindEnd: String(BigInt(s.logEnd) - BigInt(s.committedNext)),
      },
    }),
    known,
    shortestKnown: known[0] ?? null,
    unknown: windows.filter((w) => !remaining(w, a.asOf)).map(label),
  };
}
