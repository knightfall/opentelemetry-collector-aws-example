import { openSync, readFileSync, closeSync, constants, fstatSync } from 'node:fs';
import { z } from 'zod';
import { digest } from '../lib/configuration/schema.js';
import { join } from 'node:path';
import { prepareProfile } from './capacity-report.js';
import { strictJson } from '../lib/releases/manifest.js';
import { fingerprint, preflight, sha256, signed, type Context, type Plan } from './sandbox-plan.js';

export function required(name: string) {
  const value = process.env[name];
  if (!value) throw new Error('Missing ' + name);
  return value;
}
export function protectedContext(now = Date.now()): Context {
  return {
    account: required('SANDBOX_ACCOUNT_ID'),
    region: required('AWS_REGION'),
    environment: required('SANDBOX_ENVIRONMENT'),
    auditRole: required('SANDBOX_AUDIT_ROLE_ARN'),
    deploymentId: required('SANDBOX_DEPLOYMENT_ID'),
    repository: required('GITHUB_REPOSITORY'),
    commit: required('GITHUB_SHA'),
    now,
  };
}

export function boundedFile(path: string, limit: number) {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const info = fstatSync(fd);
    if (!info.isFile() || !info.size || info.size > limit) throw new Error('Invalid evidence file');
    return readFileSync(fd);
  } finally {
    closeSync(fd);
  }
}

export function documentAt(dir: string, name: string) {
  return strictJson(boundedFile(join(dir, name + '.json'), 1024 * 1024));
}
export function evidenceAt(dir: string, expected: string) {
  if (!/^[a-f0-9]{64}$/.test(expected)) throw new Error('Invalid evidence digest');
  const bytes = boundedFile(join(dir, 'evidence', expected), 64 * 1024 * 1024);
  if (sha256(bytes) !== expected) throw new Error('Evidence digest mismatch');
  return bytes;
}

/** Local-only. The plan pins the reviewed CDK diff, measured costs, test reports and network CA. */
export function approvedPlan(dir: string, context: Context, key: string, cleanup = false): Plan {
  const approval = signed(documentAt(dir, 'approval'), key);
  const p = preflight(approval, context, cleanup);
  if (key === p.observerKey) throw new Error('Approval and observation must be independent');
  for (const hash of [
    p.resourcePlan,
    p.approvedDiff,
    p.cleanupPlan,
    p.buildDigest,
    p.caSha256,
    p.charges.estimate,
    p.charges.notification,
    p.quotas.enforcement,
  ])
    evidenceAt(dir, hash);
  for (const check of p.checks) {
    const evidence = z
      .strictObject({
        task: z.literal(check.task),
        commit: z.literal(p.commit),
        selected: z.literal(check.selected),
        passed: z.literal(check.selected),
        failed: z.literal(0),
        skipped: z.literal(0),
        report: digest,
      })
      .parse(strictJson(evidenceAt(dir, check.sha256)));
    evidenceAt(dir, evidence.report);
  }
  if (p.capacityProfile) prepareProfile(strictJson(evidenceAt(dir, p.capacityProfile)), p);
  return p;
}
if (import.meta.main) {
  try {
    const [dir, ...others] = process.argv.slice(2);
    if (!dir || others.length) throw new Error();
    const p = approvedPlan(dir, protectedContext(), required('SANDBOX_APPROVER_SPKI'));
    console.log(
      JSON.stringify({
        gate: 'offline-approved',
        plan: fingerprint(p),
        scenarios: p.scenarios,
        live: 'unverified',
      }),
    );
  } catch {
    console.error(
      'Sandbox refused before credential access. Check protected bindings, signature, evidence and caps.',
    );
    process.exitCode = 1;
  }
}
