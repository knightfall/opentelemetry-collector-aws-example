import { z } from 'zod';
import { digest, identifier } from '../lib/configuration/schema.js';
import {
  allowedFault,
  coversFaults,
  fingerprint,
  inventoryKind,
  type Plan,
} from './sandbox-plan.js';

const stageSchema = z.enum(['start', 'ready', 'V19', 'V20', 'V21', 'V22', 'finish', 'abort']);
export type Stage = z.infer<typeof stageSchema>;
const resource = z.strictObject({ id: digest, kind: inventoryKind });
const hold = z.strictObject({
  id: digest,
  owner: identifier,
  reason: identifier,
  costCents: z.int().nonnegative(),
  disposeAfter: z.iso.datetime(),
  authorization: digest,
});
const removal = z.strictObject({ id: digest, proof: digest });
const observation = z.strictObject({
  name: identifier,
  status: z.enum(['passed', 'failed', 'blocked', 'unverified']),
  sha256: digest,
});
export const receiptSchema = z.strictObject({
  plan: digest,
  prior: digest,
  stage: stageSchema,
  at: z.iso.datetime(),
  inventory: z.array(resource),
  surveyed: z.array(inventoryKind),
  costCents: z.int().nonnegative(),
  remainingCents: z.int().nonnegative(),
  checks: z.array(observation),
  faults: z.array(digest),
  retained: z.array(hold),
  removed: z.array(removal),
});
export type Receipt = z.infer<typeof receiptSchema>;
export const recordSchema = z.strictObject({
  receipt: receiptSchema,
  signature: z.base64(),
  observedAt: z.iso.datetime(),
  issues: z.array(identifier),
  taggedInventory: digest,
  session: digest,
  probe: digest.nullable(),
});
export type RecordEntry = z.infer<typeof recordSchema>;

export function transition(plan: Plan, history: Stage[], next: Stage) {
  const stages: Stage[] = ['start', 'ready', ...plan.scenarios, 'finish'];
  if (
    history.some((step, i) => step !== stages[i]) ||
    history.length >= stages.length ||
    (next !== stages[history.length] && !(next === 'abort' && history.length > 0))
  )
    throw new Error('Invalid sandbox stage transition');
  return next;
}

/** These are independently attested observations. A positive AWS control-plane read does not prove a drill. */
export function requiredChecks(plan: Plan, stage: Stage) {
  switch (stage) {
    case 'start':
      return [
        'baseline-inventory',
        'quotas',
        'clean-diff',
        'independent-stop',
        'funding',
        'private-receivers',
      ];
    case 'ready':
      return [
        'deployment-order',
        'deployment-tags',
        'tls-negative',
        'no-public-route',
        'ssm-managed',
        'armed-stop',
        'spend-caps',
        'synthetic-endpoints',
        ...(plan.scenarios.includes('V20') ? ['disposable-wal-authorization'] : []),
      ];
    case 'V19':
      return [
        'bootstrap-zero',
        'pointer-retry',
        'registration-idempotence',
        'wire-delivery',
        'negative-source',
        'zone-loss',
        'target-isolation',
        'alarms-delivered',
        'hook-isolation',
        'mixed-ledger-deny',
        'ssm-immutable',
        'metadata-firewall',
        'no-nat-endpoints',
        'identity-denials',
        'dispatcher-boundary',
        ...(plan.mode === 'ebs'
          ? ['journal-isolation', 'marker-verifier', 'replacement-enrollment', 'quota-readback']
          : ['disposition-identity', 'offset-denials', 'broker-refresh', 'independent-fleets']),
      ];
    case 'V20':
      return [
        'disposable-prefill',
        'stable-baseline',
        'sustained-threshold',
        'single-modification',
        'mount-uuid',
        'runway-and-cap',
        'protected-snapshot',
        'exclusive-replay',
        'clone-lineage',
        'historical-reader',
        'blocked-retirement',
        'abrupt-loss',
        'credential-rotation',
        'eligible-recovery',
        'fleet-restored',
      ];
    case 'V21':
      return [
        'initial-offsets',
        'idle-partitions',
        'second-bootstrap-denial',
        'role-denials',
        'observer-readback',
        'replication',
        'reassignment',
        'healthy-progress',
        'missing-lag',
        'retention-headroom',
        'eligible-catchup',
        'switch-both-paths',
        ...plan.faults.filter((f) => f.kind.startsWith('broker-')).map((f) => f.kind),
      ];
    case 'V22':
      return [
        'measured-profile',
        'start-occupancy',
        'preloaded-run',
        'outage-window',
        'continued-input',
        'restoration',
        'sender-ledger',
        'receiver-counters',
        plan.mode === 'ebs' ? 'wal-admissions' : 'kafka-appends',
        'delivery-ledger',
        'deadline',
        'billed-cost',
        'pressure-limits',
        'endurance-report',
      ];
    case 'finish':
    case 'abort':
      return [
        'traffic-stopped',
        'faults-stopped',
        'durable-reconciled',
        'positive-drain',
        'ending-inventory',
        'disposal-reviewed',
        'actual-cost',
      ];
  }
}
export function checkTerms(plan: Plan, stage: Stage, checks: Receipt['checks'], faults: string[]) {
  const expected = requiredChecks(plan, stage);
  const issues = expected.filter((name) => {
    const rows = checks.filter((r) => r.name === name);
    return rows.length !== 1 || rows[0]?.status !== 'passed';
  });
  if (checks.some((r) => !expected.includes(r.name))) issues.push('unexpected-observation');
  const approved = plan.faults.map(fingerprint);
  if (
    faults.some((id) => !approved.includes(id)) ||
    new Set(faults).size !== faults.length ||
    (!stage.startsWith('V') && faults.length)
  )
    issues.push('unapproved-fault');
  if (stage === 'V19' || stage === 'V20' || stage === 'V21' || stage === 'V22') {
    const selected = plan.faults.filter((f) => faults.includes(fingerprint(f)));
    if (!coversFaults(plan.mode, stage, selected)) issues.push('missing-fault-evidence');
    if (selected.some((f) => !allowedFault(stage, f))) issues.push('wrong-fault');
  }
  if (
    stage === 'V21' &&
    plan.faults.some((f) => f.kind.startsWith('broker-') && !faults.includes(fingerprint(f)))
  )
    issues.push('missing-broker-fault');
  return issues;
}

type Inventory = Receipt['inventory'];
export function reconcile(
  plan: Plan,
  now: number,
  history: Inventory[],
  ending: Inventory,
  retained: Receipt['retained'],
  removed: Receipt['removed'],
) {
  const issues = new Set<string>();
  const baseline = history[0];
  if (!baseline) throw new Error('Missing starting inventory');
  const before = new Map(baseline.map((i) => [i.id, i.kind]));
  const seen = new Map(history.flat().map((i) => [i.id, i.kind]));
  const current = new Map(ending.map((i) => [i.id, i.kind]));
  for (const [id, kind] of before) if (current.get(id) !== kind) issues.add('baseline-changed');
  for (const [id, kind] of current) {
    if (before.has(id)) continue;
    if (seen.get(id) !== kind) issues.add('unexpected-resource');
    if (retained.filter((item) => item.id === id).length !== 1) issues.add('unowned-resource');
  }
  for (const item of retained)
    if (!current.has(item.id) || before.has(item.id) || Date.parse(item.disposeAfter) <= now)
      issues.add('invalid-hold');
  if (retained.reduce((sum, r) => sum + r.costCents, 0) > plan.charges.retainedCents)
    issues.add('retention-over-budget');
  for (const id of seen.keys())
    if (!current.has(id) && removed.filter((r) => r.id === id).length !== 1)
      issues.add('missing-removal-proof');
  if (removed.some((r) => current.has(r.id) || !seen.has(r.id))) issues.add('invalid-removal');
  return [...issues];
}

export function checkReceipt(
  plan: Plan,
  now: number,
  history: RecordEntry[],
  r: Receipt,
  tagged?: string[],
) {
  const issues = checkTerms(plan, r.stage, r.checks, r.faults);
  const last = history.at(-1);
  if (
    r.plan !== fingerprint(plan) ||
    r.prior !== fingerprint(last ?? plan) ||
    Date.parse(r.at) > now ||
    Date.parse(r.at) < Date.parse(last?.observedAt ?? plan.startsAt)
  )
    throw new Error('Unbound or stale sandbox receipt');
  const closing = r.stage === 'finish' || r.stage === 'abort';
  if (r.stage !== 'abort' && last?.issues.length) throw new Error('Blocked run requires abort');
  if (!closing && Date.parse(plan.stopper.at) <= now) issues.push('expiry');
  if (!closing && (r.removed.length || r.retained.length)) issues.push('premature-cleanup');
  if (closing)
    issues.push(
      ...reconcile(
        plan,
        now,
        history.map((v) => v.receipt.inventory),
        r.inventory,
        r.retained,
        r.removed,
      ),
    );
  if (
    r.costCents < (last?.receipt.costCents ?? 0) ||
    r.costCents + r.remainingCents > plan.charges.maxCents ||
    (!closing && r.remainingCents < plan.charges.retainedCents) ||
    (closing && r.retained.reduce((n, x) => n + x.costCents, 0) > r.remainingCents)
  )
    issues.push('budget');
  const ids = new Set(r.inventory.map((v) => v.id));
  if (
    ids.size !== r.inventory.length ||
    tagged?.some((id) => !ids.has(id)) ||
    new Set(r.surveyed).size !== inventoryKind.options.length ||
    r.surveyed.length !== inventoryKind.options.length
  )
    issues.push('incomplete-inventory');
  if (r.stage === 'start' && tagged?.length) issues.push('deployment-id-in-use');
  const baseline = new Set(history[0]?.receipt.inventory.map((x) => x.id));
  if (r.stage !== 'start') {
    if ([...baseline].some((id) => !ids.has(id))) issues.push('baseline-changed');
    for (const kind of inventoryKind.options) {
      const count = r.inventory.filter((i) => i.kind === kind && !baseline.has(i.id)).length;
      if (
        count > plan.quotas.resources[kind] ||
        (kind === 'instances' && count > plan.quotas.maxInstances)
      )
        issues.push('resource-cap');
      if (
        !closing &&
        ((kind === 'stacks' && count !== 6) ||
          (kind === 'loadBalancers' && count !== 1) ||
          (kind === 'instances' && count < (plan.mode === 'ebs' ? 3 : 6)) ||
          (kind === 'brokers' && plan.mode === 'msk' && !count))
      )
        issues.push('missing-live-resources');
    }
    if (!closing && tagged?.length === 0) issues.push('missing-live-tags');
  }
  return [...new Set(issues)];
}
