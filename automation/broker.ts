import { Admin } from '@platformatic/kafka';
import { generateAuthTokenFromCredentialsProvider } from 'aws-msk-iam-sasl-signer-js';
import { defaultProvider } from '@aws-sdk/credential-provider-node';
import { MAX_MSK_PARTITIONS } from '../lib/msk-groups.js';
import { clock, env, type Scope } from './aws.js';
import { requireEvidence } from './contracts.js';
import { groupRequest, kafkaSample, type KafkaSample } from './kafka.js';
import { brokerDestinations, provisionedGroups } from './msk-inventory.js';

export function validateGroup(s: Scope, event: unknown) {
  const request = groupRequest.safeParse(event);
  requireEvidence(
    s.mode === 'msk' &&
      request.success &&
      request.data.deploymentId === s.id &&
      provisionedGroups({ id: s.id, mskDestinations: brokerDestinations() }).some(
        ({ group }) => group === request.data.group,
      ),
    'GROUP_DENIED',
  );
  return request.data.group;
}

export function brokerIdentity(s: Scope) {
  const cluster = env('CLUSTER_ARN');
  const prefix =
    'arn:' + s.partition + ':kafka:' + s.region + ':' + s.account + ':cluster/otel-' + s.id + '/';
  const brokers = env('BROKER_SEEDS').split(',');
  requireEvidence(
    s.mode === 'msk' &&
      cluster.startsWith(prefix) &&
      /^[a-zA-Z0-9-]+$/.test(cluster.slice(prefix.length)) &&
      brokers.length > 0 &&
      brokers.length <= 50 &&
      new Set(brokers).size === brokers.length &&
      brokers.every(
        (b) =>
          /^[a-z0-9.-]+:9098$/.test(b) &&
          !b.includes('..') &&
          b.endsWith(
            '.kafka.' +
              s.region +
              '.amazonaws.com' +
              (s.partition === 'aws-cn' ? '.cn' : '') +
              ':9098',
          ),
      ),
    'INVALID_BROKER_BINDING',
  );
  return { cluster, brokers };
}
type Provider = Parameters<
  typeof generateAuthTokenFromCredentialsProvider
>[0]['awsCredentialsProvider'];
export function connect(s: Scope, identity?: Provider) {
  const { brokers } = brokerIdentity(s);
  const credentials = identity ?? defaultProvider();
  return new Admin({
    clientId: 'otel-' + s.id + (identity ? '-initialize' : '-observe'),
    bootstrapBrokers: brokers,
    tls: { rejectUnauthorized: true, minVersion: 'TLSv1.2' },
    tlsServerName: true,
    connectTimeout: 1200,
    timeout: 4300,
    requestTimeout: 2500,
    retries: 0,
    autocreateTopics: false,
    sasl: {
      mechanism: 'OAUTHBEARER',
      token: async () =>
        (
          await generateAuthTokenFromCredentialsProvider({
            region: s.region,
            awsCredentialsProvider: credentials,
          })
        ).token,
    },
  });
}

export async function readGroup(
  admin: Admin,
  deploymentId: string,
  clusterArn: string,
  group: string,
  now = clock,
): Promise<KafkaSample> {
  const topic = deploymentId + '.' + group.split('.')[2];
  const observedAt = now();
  const metadata = await admin.metadata({
    topics: [topic],
    autocreateTopics: false,
    forceUpdate: true,
  });
  const t = metadata.topics.get(topic);
  requireEvidence(
    t &&
      t.id &&
      !/^0+(?:-0+)*$/.test(t.id) &&
      t.partitionsCount > 0 &&
      t.partitionsCount <= MAX_MSK_PARTITIONS,
    'TOPIC_ID_UNKNOWN',
  );
  const partitionIndexes = Array.from({ length: t.partitionsCount }, (_, i) => i);
  const read = (timestamp: bigint) =>
    admin.listOffsets({
      topics: [
        {
          name: topic,
          partitions: partitionIndexes.map((partitionIndex) => ({ partitionIndex, timestamp })),
        },
      ],
    });
  const [members, offsets, low, high] = await Promise.all([
    admin.describeGroups({ groups: [group] }),
    admin.listConsumerGroupOffsets({
      groups: [{ groupId: group, topics: [{ name: topic, partitionIndexes }] }],
      requireStable: true,
    }),
    read(-2n),
    read(-1n),
  ]);
  const membership = members.get(group);
  const commits = offsets.find((g) => g.groupId === group)?.topics.find((t) => t.name === topic);
  requireEvidence(
    membership &&
      !membership.error &&
      membership.id === group &&
      commits &&
      commits.partitions.length === partitionIndexes.length,
    'GROUP_UNAVAILABLE',
  );
  const assignments = new Map<number, string>();
  for (const member of membership.members.values()) {
    requireEvidence(
      !member.assignmentError && !member.metadataError && member.assignments,
      'BAD_ASSIGNMENT',
    );
    for (const assignment of member.assignments.values()) {
      requireEvidence(assignment.topic === topic, 'WRONG_TOPIC');
      for (const part of assignment.partitions) {
        requireEvidence(
          partitionIndexes.includes(part) && !assignments.has(part),
          'DUPLICATE_OWNER',
        );
        assignments.set(part, member.id);
      }
    }
  }
  const partitions = partitionIndexes.map((partition) => {
    const lower = low
      .find((t) => t.name === topic)
      ?.partitions.find((p) => p.partitionIndex === partition)?.offset;
    const upper = high
      .find((t) => t.name === topic)
      ?.partitions.find((p) => p.partitionIndex === partition)?.offset;
    const commit = commits.partitions.find((p) => p.partitionIndex === partition)?.committedOffset;
    requireEvidence(
      lower !== undefined &&
        upper !== undefined &&
        lower >= 0n &&
        lower <= upper &&
        commit !== undefined &&
        commit >= -1n,
      'OFFSET_MISSING',
    );
    const memberId = assignments.get(partition);
    return {
      partition,
      logStartOffset: String(lower),
      logEndOffset: String(upper),
      committedNextOffset: commit === -1n ? null : String(commit),
      ...(memberId ? { memberId } : {}),
    };
  });
  const sample = kafkaSample.safeParse({
    deploymentId,
    clusterArn,
    group,
    topic,
    topicId: t.id,
    observedAt,
    partitions,
    state: membership.state,
    members: [...membership.members.keys()].sort(),
  });
  requireEvidence(sample.success && now() - observedAt <= 5, 'BROKER_UNSTABLE');
  return sample.data;
}
