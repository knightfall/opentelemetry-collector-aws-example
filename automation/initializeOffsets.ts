import { STSClient, AssumeRoleCommand } from '@aws-sdk/client-sts';
import type { Admin } from '@platformatic/kafka';
import {
  bounded,
  config,
  env,
  sanitized,
  scope,
  clock,
  ledger,
  type LambdaIdentity,
  type Scope,
} from './aws.js';
import { brokerIdentity, connect, readGroup, validateGroup } from './broker.js';
import { hash, requireEvidence, operation, canonical, deployment } from './contracts.js';
import { required, type Store } from './store.js';
import type { Lock } from './leases.js';
import type { Rollout } from './registry.js';
import { initialRequest, type KafkaSample, type Seed } from './kafka.js';

export function eligibleInitialOffsets(sample: KafkaSample, seed: Seed) {
  requireEvidence(
    sample.group === seed.group &&
      sample.deploymentId === seed.deploymentId &&
      sample.topicId === seed.topicId &&
      (sample.state === 'Empty' || sample.state === 'Dead') &&
      sample.members.length === 0 &&
      new Set(seed.partitions.map((p) => p.partition)).size === seed.partitions.length,
    'NOT_IDLE',
  );
  requireEvidence(
    sample.partitions.every(
      (p) =>
        !p.memberId &&
        (p.committedNextOffset !== null ||
          seed.partitions.some((n) => n.partition === p.partition)),
    ),
    'UNAPPROVED_PARTITION',
  );
  return seed.partitions.flatMap((p) => {
    const live = sample.partitions.find((candidate) => candidate.partition === p.partition);
    requireEvidence(
      live &&
        p.start === live.logStartOffset &&
        BigInt(p.start) <= BigInt(live.logEndOffset) &&
        (live.committedNextOffset === null || live.committedNextOffset === p.start),
      'OFFSET_CONFLICT',
    );
    return live.committedNextOffset === null
      ? [{ partition: p.partition, offset: BigInt(p.start) }]
      : [];
  });
}

export async function initialize(
  sample: KafkaSample,
  seed: Seed,
  submit: (request: Parameters<Admin['alterConsumerGroupOffsets']>[0]) => Promise<void>,
) {
  const partitionOffsets = eligibleInitialOffsets(sample, seed);
  if (partitionOffsets.length)
    await submit({ groupId: seed.group, topics: [{ name: sample.topic, partitionOffsets }] });
  // Submission is not proof of establishment. Only the observer can verify readback.
  return {
    operationId: seed.operationId,
    group: seed.group,
    submitted: partitionOffsets.map((p) => p.partition),
  };
}

async function session(s: Scope, seed: Seed, cluster: string) {
  const group = cluster.replace(':cluster/', ':group/') + '/' + seed.group;
  const topic =
    cluster.replace(':cluster/', ':topic/') + '/' + s.id + '.' + seed.group.split('.')[2];
  const result = await new STSClient(config(s)).send(
    new AssumeRoleCommand({
      RoleArn: env('INITIALIZER_ROLE_ARN'),
      RoleSessionName: 'seed-' + hash(seed.operationId).slice(0, 32),
      DurationSeconds: 900,
      Policy: JSON.stringify({
        Version: '2012-10-17',
        Statement: [
          { Effect: 'Allow', Action: ['kafka-cluster:Connect'], Resource: cluster },
          {
            Effect: 'Allow',
            Action: ['kafka-cluster:DescribeTopic', 'kafka-cluster:ReadData'],
            Resource: topic,
          },
          {
            Effect: 'Allow',
            Action: ['kafka-cluster:DescribeGroup', 'kafka-cluster:AlterGroup'],
            Resource: group,
          },
        ],
      }),
    }),
    bounded(),
  );
  const c = result.Credentials;
  requireEvidence(c?.AccessKeyId && c.SecretAccessKey && c.SessionToken, 'NO_INITIALIZER');
  return {
    accessKeyId: c.AccessKeyId,
    secretAccessKey: c.SecretAccessKey,
    sessionToken: c.SessionToken,
  };
}
export async function authorizeSeed(db: Store, request: Seed, now: number) {
  const id = request.deploymentId;
  const [lock, pending, block, approval] = await Promise.all([
    required<Lock>(db, deployment(id, 'LOCK#ROLLOUT')),
    required<Rollout>(db, deployment(id, 'PENDING')),
    db.get(deployment(id, 'BLOCK')),
    required<{ proof: string; requestDigest: string; expiresAt: number }>(
      db,
      operation(request, 'OFFSET_SEED#' + request.group),
    ),
  ]);
  const p = pending.value;
  requireEvidence(
    !block.value &&
      p.strategy === 'bootstrap' &&
      p.operationId === request.operationId &&
      p.expectedRevision === null &&
      p.grantsState === 'OPEN' &&
      !p.overrideEnabled &&
      lock.value.owner === p.operationId &&
      lock.value.generation === p.generation &&
      (lock.value.expiresAt ?? 0) > now + 30 &&
      /^[a-f0-9]{64}$/.test(approval.value.proof) &&
      approval.value.requestDigest === hash(canonical(request)) &&
      approval.value.expiresAt > now &&
      approval.value.expiresAt <= now + 120,
    'UNAUTHORIZED_SEED',
  );
}
export function handler(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'initializeOffsets');
    const parsed = initialRequest.safeParse(event);
    requireEvidence(parsed.success, 'INVALID_SEED');
    const {
      operationId: _operationId,
      topicId: _topicId,
      partitions: _partitions,
      ...selection
    } = parsed.data;
    const group = validateGroup(s, selection);
    const { cluster } = brokerIdentity(s);
    const db = ledger(s);
    await authorizeSeed(db, parsed.data, clock());
    const credentials = await session(s, parsed.data, cluster);
    const admin = connect(s, async () => credentials);
    try {
      const sample = await readGroup(admin, s.id, cluster, group);
      await authorizeSeed(db, parsed.data, clock());
      return await initialize(sample, parsed.data, (request) =>
        admin.alterConsumerGroupOffsets(request),
      );
    } finally {
      await admin.close();
    }
  });
}
