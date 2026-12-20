import { readdirSync } from 'node:fs';
import { fingerprint, signed, type Plan } from './sandbox-plan.js';
import { documentAt, evidenceAt } from './sandbox-preflight.js';
import {
  transition,
  checkReceipt,
  recordSchema,
  type Stage,
  type Receipt,
  type RecordEntry,
} from './sandbox-stages.js';

export function verifyHistory(p: Plan, history: RecordEntry[]) {
  const prior: Stage[] = [];
  let previous: RecordEntry | undefined;
  for (const entry of history) {
    const { receipt, signature } = entry;
    transition(p, prior, receipt.stage);
    signed({ data: receipt, signature }, p.observerKey);
    const closes = receipt.stage === 'finish' || receipt.stage === 'abort';
    const signedIssues = checkReceipt(
      p,
      Date.parse(entry.observedAt),
      history.slice(0, prior.length),
      receipt,
    );
    if (
      signedIssues.some((issue) => !entry.issues.includes(issue)) ||
      (!entry.issues.length && !closes && receipt.stage !== 'start' && !entry.probe)
    )
      throw new Error('Unresolved signed observation or missing probe');
    if (
      receipt.plan !== fingerprint(p) ||
      receipt.prior !== fingerprint(previous ?? p) ||
      Date.parse(receipt.at) < Date.parse(previous?.observedAt ?? p.startsAt) ||
      Date.parse(entry.observedAt) < Date.parse(receipt.at) ||
      (previous?.issues.length && receipt.stage !== 'abort') ||
      (!closes &&
        Date.parse(entry.observedAt) >= Date.parse(p.stopper.at) &&
        !entry.issues.includes('expiry'))
    )
      throw new Error('Unbound stage history');
    prior.push(receipt.stage);
    previous = entry;
  }
}

export function records(dir: string, p: Plan) {
  const files = readdirSync(dir)
    .filter((f) => /^record-\d+\.json$/.test(f))
    .sort();
  if (files.length > p.scenarios.length + 3) throw new Error('Unexpected history length');
  const history = files.map((file, i) => {
    const key = 'record-' + String(i).padStart(2, '0');
    if (file !== key + '.json') throw new Error('Discontinuous records');
    const entry = recordSchema.parse(documentAt(dir, key));
    checkEvidence(dir, entry.receipt);
    return entry;
  });
  verifyHistory(p, history);
  return history;
}
export function checkEvidence(dir: string, r: Receipt) {
  for (const hash of [
    ...r.checks.map((c) => c.sha256),
    ...r.retained.map((x) => x.authorization),
    ...r.removed.map((x) => x.proof),
  ])
    evidenceAt(dir, hash);
}
