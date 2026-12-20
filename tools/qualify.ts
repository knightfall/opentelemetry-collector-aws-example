import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { z } from 'zod';
import { strictJson } from '../lib/releases/manifest.js';
import { records, checkEvidence } from './sandbox-history.js';
import { authorizeLoad, validateBaseline } from './load.js';
import { validateCounters, validateSender } from './load-evidence.js';
import {
  enduranceReport,
  profileSchema,
  observationSchema,
  readObservations,
} from './capacity-report.js';
import { probeOtlp } from './load-otlp.js';
import { fingerprint, signed, type Plan } from './sandbox-plan.js';
import {
  approvedPlan,
  documentAt,
  evidenceAt,
  protectedContext,
  required,
} from './sandbox-preflight.js';
import { auditSession } from './sandbox-identity.js';
import { discover, serving } from './sandbox-probes.js';
import {
  checkReceipt,
  receiptSchema,
  recordSchema,
  transition,
  type Receipt,
  type RecordEntry,
  type Stage,
} from './sandbox-stages.js';

export function stageRequest(args: string[]): { stage: Stage; dir: string } {
  const [opt, action, phase, dir] = args;
  if (opt === '--live') {
    if (
      action === 'checkpoint' &&
      dir &&
      args.length === 4 &&
      (phase === 'ready' ||
        phase === 'V19' ||
        phase === 'V20' ||
        phase === 'V21' ||
        phase === 'V22')
    )
      return { stage: phase, dir };
    if (
      (action === 'start' || action === 'finish' || action === 'abort') &&
      phase &&
      args.length === 3
    )
      return { stage: action, dir: phase };
  }
  throw new Error('Expected an explicit, approved live stage');
}

function authorizedWal(
  dir: string,
  p: Plan,
  history: RecordEntry[],
  receipt: Receipt,
  key: string,
) {
  if (!p.scenarios.includes('V20') || !['V20', 'ready'].includes(receipt.stage)) return;
  const ready =
    receipt.stage === 'ready' ? receipt : history.find((v) => v.receipt.stage === 'ready')?.receipt;
  const digest = ready?.checks.find((c) => c.name === 'disposable-wal-authorization')?.sha256;
  if (!digest) throw new Error('Missing volume authorization');
  const raw = strictJson(evidenceAt(dir, digest));
  const permission = z
    .strictObject({
      plan: z.literal(fingerprint(p)),
      volumeId: z.string().regex(/^vol-[0-9a-f]{17}$/),
      uuid: z.uuid(),
      disposable: z.literal(true),
      originalGiB: z.literal(343),
      prefillPercent: z.literal(69),
      growthGiB: z.literal(515),
      maxGiB: z.literal(700),
      mount: z.literal('/var/lib/otelcol/wal'),
    })
    .parse(signed(raw, key));
  return { id: permission.volumeId, modified: receipt.stage === 'V20' };
}

/** Only the approved runner may enter this branch. No deployment, fault or disposal authority is used. */
async function run(dir: string, stage: Stage) {
  const closes = stage === 'finish' || stage === 'abort';
  const key = required('SANDBOX_APPROVER_SPKI');
  const p = approvedPlan(dir, protectedContext(), key, closes);
  const history = records(dir, p);
  transition(
    p,
    history.map((h) => h.receipt.stage),
    stage,
  );
  const envelope = z
    .strictObject({ signature: z.base64(), data: z.record(z.string(), z.unknown()) })
    .parse(documentAt(dir, stage));
  const receipt = receiptSchema.parse(signed(envelope, p.observerKey));
  if (receipt.stage !== stage) throw new Error('Incorrect observation stage');
  checkEvidence(dir, receipt);
  if (stage === 'V22') {
    const trial = receipt.checks.find((c) => c.name === 'endurance-report');
    if (!trial || !p.capacityProfile) throw new Error('Missing signed endurance record');
    const profile = profileSchema.parse(strictJson(evidenceAt(dir, p.capacityProfile)));
    const observed = observationSchema.parse(readObservations(evidenceAt(dir, trial.sha256)));
    const report = enduranceReport(profile, observed, p);
    const prior = history.at(-1);
    if (
      !prior ||
      Date.parse(report.startedAt) < Date.parse(prior.observedAt) ||
      Date.parse(report.finishedAt) > Date.parse(receipt.at) ||
      report.actualCostCents === null ||
      report.actualCostCents > receipt.costCents ||
      report.issues.length ||
      report.scope !== 'live'
    )
      throw new Error('Unverified V22 result');
    const ledger = receipt.checks.find((c) => c.name === 'sender-ledger');
    if (!ledger) throw new Error('Missing V22 sender ledger');
    const permit = authorizeLoad(
      documentAt(dir, 'load'),
      key,
      p,
      fingerprint(prior),
      profile,
      Date.parse(prior.observedAt),
    );
    const rawStart = documentAt(dir, 'load-start');
    const baseline = validateBaseline(
      rawStart,
      p,
      profile,
      permit,
      Date.parse(prior.observedAt),
      Date.parse(receipt.at),
    );
    if (
      receipt.checks.find((c) => c.name === 'start-occupancy')?.sha256 !== fingerprint(rawStart) ||
      baseline.startingBytes !== observed.startingBytes ||
      baseline.parkedBytes !== observed.parkedBytes
    )
      throw new Error('Inconsistent starting occupancy');
    validateCounters(p, profile, permit, observed, receipt.checks, receipt.faults);
    validateSender(p, profile, permit, evidenceAt(dir, ledger.sha256), report);
  }
  const wal = authorizedWal(dir, p, history, receipt, key);
  // Stop before STS on invalid active requests. A closing survey must still surface outstanding risks.
  const preliminary = checkReceipt(p, Date.now(), history, receipt);
  if (!closes && preliminary.length) throw new Error('Unsafe checkpoint');
  const { config, session } = await auditSession(p, closes);
  const tagged = await discover(p, config);
  const issues = checkReceipt(p, Date.now(), history, receipt, tagged);
  let probe: string | null = null;
  if (stage !== 'start' && !closes && !issues.length) {
    try {
      const verified = await serving(p, config, wal);
      const traffic =
        stage === 'ready' ? await probeOtlp(p, verified.dns, evidenceAt(dir, p.caSha256)) : null;
      probe = fingerprint({ nodes: verified.nodes, traffic });
    } catch {
      issues.push('probe-failed');
    }
  }
  const observedAt = new Date().toISOString();
  if (Date.parse(observedAt) >= Date.parse(closes ? p.cleanupBy : p.stopper.at))
    issues.push('expiry');
  const record = recordSchema.parse({
    receipt,
    signature: envelope.signature,
    observedAt,
    session,
    issues: [...new Set(issues)],
    taggedInventory: fingerprint(tagged),
    probe,
  });
  writeFileSync(
    join(dir, 'record-' + String(history.length).padStart(2, '0') + '.json'),
    JSON.stringify(record) + '\n',
    { mode: 0o600, flag: 'wx', flush: true },
  );
  const status = record.issues.length ? 'blocked' : stage === 'abort' ? 'aborted' : 'recorded';
  console.log(
    JSON.stringify({ status, stage, issues: record.issues, digest: fingerprint(record) }),
  );
  if (status !== 'recorded') process.exitCode = 1;
}
if (import.meta.main) {
  try {
    const { dir, stage } = stageRequest(process.argv.slice(2));
    await run(dir, stage);
  } catch {
    console.error(
      'Qualification blocked. Stop traffic and faults independently. Preserve the failed stage, audit cleanup and leave the live claim open.',
    );
    process.exitCode = 1;
  }
}
