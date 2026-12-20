import { createHash, createPublicKey, verify } from 'node:crypto';
import { isIPv4 } from 'node:net';
import { z } from 'zod';
import { deploymentId, digest, hostname, identifier } from '../lib/configuration/schema.js';

// Validate all authority and evidence inputs locally, before any credential provider or network client exists.
const positive = z.int().positive();
const natural = z.int().nonnegative();
const account = z.string().regex(/^\d{12}$/);
const region = z.string().regex(/^[a-z]{2}-[a-z]+-[1-9]\d*$/);
const commit = z.string().regex(/^[0-9a-f]{40}$/);
const timestamp = z.iso.datetime({ precision: 0 });
const role = z.string().regex(/^arn:aws:iam::\d{12}:role\/[A-Za-z0-9+=,.@_-]{1,64}$/);
const scenario = z.enum(['V19', 'V20', 'V21', 'V22']);
const fault = z.discriminatedUnion('kind', [
  z.strictObject({ kind: z.literal('retryable-sink'), target: z.enum(['main', 'a', 'b']) }),
  z.strictObject({ kind: z.literal('launch-failure'), target: z.enum(['ingress', 'egress']) }),
  z.strictObject({
    kind: z.literal('zone-loss'),
    target: z.string().regex(/^[a-z]{2}-[a-z]+-\d[a-z]$/),
  }),
  z.strictObject({ kind: z.literal('negative-identity'), target: z.literal('disposable') }),
  z.strictObject({ kind: z.literal('wal-growth'), target: z.literal('disposable-wal') }),
  z.strictObject({ kind: z.literal('host-loss'), target: z.enum(['ingress', 'egress']) }),
  z.strictObject({ kind: z.literal('broker-connectivity'), target: z.literal('client') }),
  z.strictObject({ kind: z.literal('broker-interruption'), target: positive }),
]);
const localCheck = z.strictObject({
  task: z.enum(['T35', 'T36', 'T37', 'T46']),
  commit,
  status: z.literal('passed'),
  selected: positive,
  sha256: digest,
});
const inventoryKinds = [
  'stacks',
  'loadBalancers',
  'nat',
  'endpoints',
  'brokers',
  'volumes',
  'snapshots',
  'instances',
  'alarms',
  'logs',
  'versions',
  'keys',
  'other',
] as const;
export const inventoryKind = z.enum(inventoryKinds);
export const planSchema = z.strictObject({
  version: z.literal(1),
  runId: identifier,
  deploymentId,
  mode: z.enum(['ebs', 'msk']),
  account,
  region,
  commit,
  repository: z.string().regex(/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/),
  environment: identifier,
  auditRole: role,
  approvedBy: identifier,
  owner: identifier,
  cleanupOwner: identifier,
  startsAt: timestamp,
  expiresAt: timestamp,
  cleanupBy: timestamp,
  observerKey: z.base64(),
  isolatedAccount: z.literal(true),
  privateReceivers: z.literal(true),
  syntheticCredentials: z.literal(true),
  approvedDiff: digest,
  resourcePlan: digest,
  buildDigest: digest,
  cleanupPlan: digest,
  caSha256: digest,
  fqdn: hostname,
  cidrs: z.array(z.cidrv4()).min(1),
  scenarios: z.array(scenario).min(1),
  checks: z.array(localCheck),
  faults: z.array(fault).min(1),
  charges: z.strictObject({
    currency: z.string().regex(/^[A-Z]{3}$/),
    maxCents: positive,
    forecastCents: positive,
    retainedCents: positive,
    estimate: digest,
    notification: digest,
  }),
  quotas: z.strictObject({
    regionalSupport: z.literal(true),
    maxInstances: positive,
    maxWalGiB: natural,
    maxBrokerGiB: natural,
    maxConcurrentClones: natural,
    maxCloneAttempts: natural,
    snapshotProtectionHours: natural,
    maxRequestsPerSecond: positive,
    maxBytesPerSecond: positive,
    resources: z.record(inventoryKind, natural),
    enforcement: digest,
  }),
  capacityProfile: digest.optional(),
  msk: z.strictObject({ partitions: positive, retentionMs: positive }).optional(),
  stopper: z.strictObject({
    at: timestamp,
    name: identifier,
    group: identifier,
    roleArn: role,
    targetArn: z
      .string()
      .regex(/^arn:aws:lambda:[a-z0-9-]+:\d{12}:function:[A-Za-z0-9_-]+:[1-9]\d*$/),
    dlqArn: z.string().regex(/^arn:aws:sqs:[a-z0-9-]+:\d{12}:[A-Za-z0-9_-]+$/),
  }),
});

export type Plan = z.infer<typeof planSchema>;
export type Context = Pick<
  Plan,
  'account' | 'region' | 'commit' | 'deploymentId' | 'environment' | 'repository' | 'auditRole'
> & { now: number };
export type Scenario = z.infer<typeof scenario>;
export function sha256(data: string | Buffer) {
  return createHash('sha256').update(data).digest('hex');
}
// Every signer uses UTF-8 JSON, lexicographic object keys, ordered arrays and no whitespace.
export function canonical(value: unknown): string {
  const json = JSON.stringify(value, (_key, entry: unknown) => {
    if (entry === null || typeof entry !== 'object' || Array.isArray(entry)) return entry;
    return Object.fromEntries(
      Object.entries(entry).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
    );
  });
  if (json === undefined) throw new Error('Missing JSON value');
  return json;
}
export function fingerprint(value: unknown) {
  return sha256(canonical(value));
}

function publicKey(encoded: string) {
  const key = createPublicKey({ key: Buffer.from(encoded, 'base64'), type: 'spki', format: 'der' });
  if (
    key.asymmetricKeyType !== 'ed25519' ||
    key.export({ type: 'spki', format: 'der' }).toString('base64') !== encoded
  )
    throw new Error('Expected pinned Ed25519 approval key');
  return key;
}

/** Independent protected-environment key. Never accept a verification key from the signed envelope. */
export function signed(raw: unknown, key: string): unknown {
  const parsed = z
    .strictObject({ data: z.record(z.string(), z.unknown()), signature: z.base64() })
    .safeParse(raw);
  if (!parsed.success) throw new Error('Missing signed approval or observation');
  const { data, signature } = parsed.data;
  if (!verify(null, Buffer.from(canonical(data)), publicKey(key), Buffer.from(signature, 'base64')))
    throw new Error('Invalid approval signature');
  return data;
}

export function privateAddress(ip: string) {
  if (!isIPv4(ip)) return false;
  const [a, b] = ip.split('.').map(Number);
  return (
    a === 10 || (a === 172 && b !== undefined && b >= 16 && b <= 31) || (a === 192 && b === 168)
  );
}

export function safeRange(cidr: string) {
  const [ip, mask] = cidr.split('/');
  if (!ip || !privateAddress(ip)) return false;
  return Number(mask) >= (ip.startsWith('10.') ? 8 : ip.startsWith('172.') ? 12 : 16);
}

type Fault = Plan['faults'][number];
export function allowedFault(stage: Scenario, f: Fault) {
  switch (stage) {
    case 'V19':
      return ['launch-failure', 'zone-loss', 'negative-identity'].includes(f.kind);
    case 'V20':
      return (
        f.kind === 'wal-growth' ||
        f.kind === 'retryable-sink' ||
        (f.kind === 'host-loss' && f.target === 'ingress')
      );
    case 'V21':
      return (
        f.kind.startsWith('broker-') ||
        f.kind === 'retryable-sink' ||
        (f.kind === 'host-loss' && f.target === 'egress')
      );
    case 'V22':
      return f.kind === 'retryable-sink';
  }
}
export function coversFaults(mode: Plan['mode'], stage: Scenario, selected: Fault[]) {
  const has = (kind: Fault['kind'], target?: string) =>
    selected.some((f) => f.kind === kind && (!target || f.target === target));
  switch (stage) {
    case 'V19':
      return (
        has('launch-failure', 'ingress') &&
        (mode === 'ebs' || has('launch-failure', 'egress')) &&
        has('zone-loss') &&
        has('negative-identity')
      );
    case 'V20':
      return has('wal-growth') && has('host-loss', 'ingress') && has('retryable-sink');
    case 'V21':
      return has('host-loss', 'egress') && has('retryable-sink');
    case 'V22':
      return has('retryable-sink');
  }
}

export function preflight(input: unknown, context: Context, cleanup = false): Plan {
  const checked = planSchema.safeParse(input);
  if (!checked.success) throw new Error('Incomplete or invalid sandbox approval');
  const p = checked.data;
  publicKey(p.observerKey);
  for (const field of [
    'account',
    'region',
    'commit',
    'deploymentId',
    'repository',
    'environment',
    'auditRole',
  ] as const)
    if (p[field] !== context[field]) throw new Error('Unapproved ' + field);
  const { account, region, startsAt, expiresAt, cleanupBy, stopper, quotas, charges } = p;
  if (
    !Number.isSafeInteger(context.now) ||
    context.now < Date.parse(startsAt) ||
    Date.parse(startsAt) >= Date.parse(expiresAt) ||
    Date.parse(cleanupBy) <= Date.parse(expiresAt) ||
    Date.parse(stopper.at) + 60_000 > Date.parse(expiresAt) ||
    Date.parse(stopper.at) <= Date.parse(startsAt) ||
    context.now >= Date.parse(cleanup ? cleanupBy : stopper.at)
  )
    throw new Error('Expired or unopened sandbox window');
  if (
    !p.auditRole.startsWith('arn:aws:iam::' + account + ':role/') ||
    p.auditRole === stopper.roleArn ||
    !stopper.roleArn.startsWith('arn:aws:iam::' + account + ':role/') ||
    !stopper.targetArn.startsWith('arn:aws:lambda:' + region + ':' + account + ':function:') ||
    !stopper.dlqArn.startsWith('arn:aws:sqs:' + region + ':' + account + ':') ||
    /^(?:prod|production)$/i.test(p.environment) ||
    p.cidrs.some((c) => !safeRange(c))
  )
    throw new Error('Unapproved sandbox boundary');
  if (charges.forecastCents > charges.maxCents - charges.retainedCents)
    throw new Error('Insufficient sandbox budget');
  const ebs = p.mode === 'ebs';
  const required = new Set(['T35', ebs ? 'T36' : 'T37', 'T46']);
  for (const check of p.checks) {
    if (check.commit !== p.commit || !required.delete(check.task))
      throw new Error('Unrelated or duplicate local fault evidence');
  }
  if (required.size) throw new Error('Missing local fault evidence');
  if (ebs === !!p.msk) throw new Error('Invalid broker topic plan');
  if (new Set(p.scenarios).size !== p.scenarios.length || p.scenarios.includes(ebs ? 'V21' : 'V20'))
    throw new Error('Scenario does not apply to selected backend');
  if (
    quotas.maxInstances < (ebs ? 3 : 6) ||
    quotas.resources.instances < quotas.maxInstances ||
    quotas.resources.stacks < 6 ||
    quotas.resources.loadBalancers < 1 ||
    quotas.resources.keys < 1 ||
    quotas.resources.versions < 1 ||
    quotas.resources.alarms < 1 ||
    quotas.resources.logs < 1 ||
    (ebs
      ? !quotas.maxWalGiB || quotas.maxBrokerGiB !== 0 || !quotas.resources.volumes
      : !quotas.maxBrokerGiB || quotas.maxWalGiB !== 0 || !quotas.resources.brokers)
  )
    throw new Error('Missing resource caps');
  if (
    p.scenarios.includes('V20') &&
    (quotas.maxWalGiB !== 700 ||
      !quotas.maxConcurrentClones ||
      quotas.maxCloneAttempts < quotas.maxConcurrentClones ||
      !quotas.snapshotProtectionHours ||
      !quotas.resources.snapshots ||
      !p.faults.some((f) => f.kind === 'wal-growth'))
  )
    throw new Error('V20 protection, growth or clone limits missing');
  if (p.scenarios.includes('V22') !== !!p.capacityProfile)
    throw new Error('V22 requires an independently approved capacity profile');
  if (p.scenarios.includes('V22') && !p.faults.some((f) => f.kind === 'retryable-sink'))
    throw new Error('Missing V22 retryable fault target');
  if (new Set(p.faults.map(fingerprint)).size !== p.faults.length)
    throw new Error('Duplicate approved fault');
  if (
    p.scenarios.some((stage) => !coversFaults(p.mode, stage, p.faults)) ||
    p.faults.filter((f) => f.kind === 'broker-interruption').length > 1
  )
    throw new Error('Incomplete or ambiguous scenario authorization');
  for (const f of p.faults) {
    if (
      !p.scenarios.some((stage) => allowedFault(stage, f)) ||
      (f.kind === 'zone-loss' && f.target.slice(0, -1) !== region) ||
      (ebs && f.target === 'egress')
    )
      throw new Error('Unapproved fault target');
  }
  return p;
}
