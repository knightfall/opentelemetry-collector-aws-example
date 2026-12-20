import { generateKeyPairSync, sign, type KeyObject } from 'node:crypto';
import { canonical, sha256, type Plan, type Context } from '../../tools/sandbox-plan.js';
const authority = generateKeyPairSync('ed25519');
const observer = generateKeyPairSync('ed25519');
function spki(key: KeyObject) {
  return key.export({ format: 'der', type: 'spki' }).toString('base64');
}
function envelope(data: unknown, key: KeyObject) {
  return { data, signature: sign(null, Buffer.from(canonical(data)), key).toString('base64') };
}
export const signApproval = (data: unknown) => envelope(data, authority.privateKey);
export const signObservation = (data: unknown) => envelope(data, observer.privateKey);
export const fixtureDigest = sha256('fixture');
export function fixture(mode: 'ebs' | 'msk' = 'ebs') {
  const context: Context = {
    account: '111122223333',
    region: 'ap-southeast-2',
    environment: 'isolated-sandbox',
    commit: 'b'.repeat(40),
    repository: 'fixture/example',
    deploymentId: 'fixture-2026',
    auditRole: 'arn:aws:iam::111122223333:role/fixture-audit',
    now: Date.parse('2026-12-20T00:30:00Z'),
  };
  const { now, ...identity } = context;
  const ebs = mode === 'ebs';
  const d = fixtureDigest;
  const plan: Plan = {
    version: 1,
    ...identity,
    mode,
    runId: 'test-123',
    owner: 'fixture-owner',
    cleanupOwner: 'fixture-cleanup',
    observerKey: spki(observer.publicKey),
    approvedBy: 'test-approver',
    startsAt: new Date(now - 1800_000).toISOString().replace('.000Z', 'Z'),
    expiresAt: '2026-12-22T00:00:00Z',
    cleanupBy: '2026-12-23T00:00:00Z',
    isolatedAccount: true,
    privateReceivers: true,
    syntheticCredentials: true,
    approvedDiff: d,
    resourcePlan: d,
    buildDigest: d,
    cleanupPlan: d,
    caSha256: d,
    fqdn: 'collector.example.invalid',
    cidrs: ['10.90.0.0/16'],
    scenarios: ebs ? ['V19', 'V20'] : ['V19', 'V21'],
    checks: (['T35', ebs ? 'T36' : 'T37', 'T46'] as const).map((task) => ({
      task,
      commit: context.commit,
      status: 'passed',
      selected: 1,
      sha256: d,
    })),
    faults: [
      { kind: 'retryable-sink', target: 'a' },
      ebs
        ? { kind: 'wal-growth', target: 'disposable-wal' }
        : { kind: 'broker-connectivity', target: 'client' },
      { kind: 'host-loss', target: ebs ? 'ingress' : 'egress' },
      { kind: 'zone-loss', target: 'ap-southeast-2a' },
      { kind: 'negative-identity', target: 'disposable' },
      { kind: 'launch-failure', target: 'ingress' },
      ...(!ebs ? [{ kind: 'launch-failure', target: 'egress' } as const] : []),
    ],
    charges: {
      currency: 'USD',
      maxCents: 20000,
      forecastCents: 9000,
      retainedCents: 3500,
      estimate: d,
      notification: d,
    },
    quotas: {
      regionalSupport: true,
      maxInstances: 12,
      maxWalGiB: ebs ? 700 : 0,
      maxBrokerGiB: ebs ? 0 : 1000,
      maxConcurrentClones: 1,
      maxCloneAttempts: 2,
      snapshotProtectionHours: 720,
      maxRequestsPerSecond: 1000,
      maxBytesPerSecond: 2 ** 20,
      resources: {
        stacks: 6,
        loadBalancers: 1,
        nat: 3,
        endpoints: 12,
        brokers: 3,
        volumes: 32,
        snapshots: 8,
        instances: 12,
        alarms: 200,
        logs: 50,
        versions: 250,
        keys: 10,
        other: 500,
      },
      enforcement: d,
    },
    ...(!ebs && { msk: { partitions: 12, retentionMs: 172800000 } }),
    stopper: {
      at: '2026-12-21T23:58:00Z',
      name: 'fixture-stop',
      group: 'fixture',
      roleArn: 'arn:aws:iam::111122223333:role/fixture-expiry',
      targetArn: 'arn:aws:lambda:ap-southeast-2:111122223333:function:fixture-stop:3',
      dlqArn: 'arn:aws:sqs:ap-southeast-2:111122223333:fixture-dead-letters',
    },
  };
  return { plan, context, key: spki(authority.publicKey) };
}
