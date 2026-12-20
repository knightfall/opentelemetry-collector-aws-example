import { z } from 'zod';
import { S3Client } from '@aws-sdk/client-s3';
import { requireRuntimeGuards } from '../collector/render/guards.js';
import { COLLECTOR_LOCK } from '../lib/releases/collector-lock.js';
import { s3Objects } from '../lib/releases/aws.js';
import { objectRefSchema, strictJson, verifyObject } from '../lib/releases/manifest.js';
import type { HostPolicy } from '../scripts/ubuntu/contract.js';
import { config, env, type Scope } from './aws.js';
import { Blocked, requireEvidence } from './contracts.js';

const qualification = z.strictObject({
  schemaVersion: z.literal(1),
  deploymentId: z.string(),
  account: z.string(),
  region: z.string(),
  reportDigest: z.string().regex(/^[0-9a-f]{64}$/),
  roles: z
    .array(
      z.strictObject({
        role: z.enum(['ebs-ingress', 'msk-ingress', 'msk-egress', 'wal-replay']),
        binarySha256: z.string().regex(/^[0-9a-f]{64}$/),
        expiresAt: z.int().positive(),
        verified: z.array(z.string().regex(/^[a-z0-9-]{1,64}$/)).max(32),
      }),
    )
    .max(2),
});
export function requireQualified(policies: HostPolicy[], excludeRecovery = true) {
  requireEvidence(policies.length === 2, 'INCOMPLETE_POLICY');
  for (const p of policies) {
    if (excludeRecovery && p.role === 'wal-replay') continue;
    try {
      const binary =
        p.role === 'wal-replay' && p.runtimeProof
          ? p.runtimeProof.binarySha256
          : COLLECTOR_LOCK.binarySha256;
      requireRuntimeGuards(p.role, binary, p.runtimeProof);
    } catch {
      throw new Blocked('COLLECTOR_NOT_QUALIFIED');
    }
  }
}

export async function attachQualification(s: Scope, policies: HostPolicy[]) {
  if (!process.env.QUALIFICATION_REF) return;
  const ref = objectRefSchema.parse(strictJson(Buffer.from(env('QUALIFICATION_REF'))));
  requireEvidence(ref.key.startsWith('approvals/qualification/'), 'UNTRUSTED_QUALIFICATION');
  const bytes = await s3Objects(env('ARTIFACT_BUCKET'), new S3Client(config(s))).get(ref);
  verifyObject(ref, bytes);
  const report = qualification.parse(strictJson(bytes, 32768));
  requireEvidence(
    report.deploymentId === s.id && report.account === s.account && report.region === s.region,
    'QUALIFICATION_SCOPE',
  );
  for (const policy of policies) {
    const ready = report.roles.filter((r) => r.role === policy.role);
    requireEvidence(ready.length === 1 && ready[0], 'INCOMPLETE_QUALIFICATION');
    policy.runtimeProof = ready[0];
  }
  requireQualified(policies, false);
}
