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
  const describeTopic = async () => {
    const metadata = await admin.metadata({
      topics: [topic],
      autocreateTopics: false,
      forceUpdate: true,
    });
    return metadata.topics.get(topic);
  };
  const t = await describeTopic();
  requireEvidence(
    t &&
      t.id &&
      !/^0+(?:-0+)*$/.test(t.id) &&
      t.partitionsCount > 0 &&
      t.partitionsCount <= MAX_MSK_PARTITIONS,
    'TOPIC_ID_UNKNOWN',
  );
  const { id: topicId, partitionsCount } = t;
  const partitionIndexes = Array.from({ length: partitionsCount }, (_, i) => i);
  const membership = async () => {
    const description = (await admin.describeGroups({ groups: [group] })).get(group);
    requireEvidence(
      description && !description.error && description.id === group,
      'GROUP_UNAVAILABLE',
    );
    const assignments = new Map<number, string>();
    for (const [id, member] of description.members) {
      requireEvidence(
        id === member.id && !member.assignmentError && !member.metadataError && member.assignments,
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
    return {
      state: description.state,
      protocol: description.protocol,
      members: [...description.members.keys()].sort(),
      owners: partitionIndexes.map((i) => assignments.get(i)),
    };
  };
  const read = async (timestamp: bigint) => {
    const offsets = await admin.listOffsets({
      topics: [
        {
          name: topic,
          partitions: partitionIndexes.map((partitionIndex) => ({ partitionIndex, timestamp })),
        },
      ],
    });
    const bounds = offsets.find((t) => t.name === topic)?.partitions;
    requireEvidence(bounds?.length === partitionIndexes.length, 'OFFSET_MISSING');
    return partitionIndexes.map((i) => {
      const value = bounds.find((p) => p.partitionIndex === i)?.offset;
      requireEvidence(value !== undefined && value >= 0n, 'OFFSET_MISSING');
      return value;
    });
  };
  // Classic DescribeGroups has no generation. Bracket the reads with the complete
  // assignment. The controller separately pins the callback epoch and GROUP version.
  const before = await membership();
  const [offsets, low, high] = await Promise.all([
    admin.listConsumerGroupOffsets({
      groups: [{ groupId: group, topics: [{ name: topic, partitionIndexes }] }],
      requireStable: true,
    }),
    read(-2n),
    read(-1n),
  ]);
  const commits = offsets.find((g) => g.groupId === group)?.topics.find((t) => t.name === topic);
  requireEvidence(commits?.partitions.length === partitionIndexes.length, 'GROUP_UNAVAILABLE');
  const next = partitionIndexes.map((i) => {
    const commit = commits.partitions.find((p) => p.partitionIndex === i)?.committedOffset;
    requireEvidence(commit !== undefined && commit >= -1n, 'OFFSET_MISSING');
    return commit;
  });
  // An append and commit can overtake the parallel end read. Recheck the end
  // once, strictly after OffsetFetch. Preserve a missing, reset or still invalid
  // commit so the reconciler can fence just that partition.
  const end = partitionIndexes.some((i) => next[i]! > high[i]! || low[i]! > high[i]!)
    ? await read(-1n)
    : high;
  const [after, current] = await Promise.all([membership(), describeTopic()]);
  requireEvidence(
    current?.id === topicId &&
      current.partitionsCount === partitionsCount &&
      JSON.stringify(before) === JSON.stringify(after),
    'BROKER_UNSTABLE',
  );
  const partitions = partitionIndexes.map((partition) => {
    const lower = low[partition]!,
      upper = end[partition]!,
      commit = next[partition]!;
    requireEvidence(lower <= upper, 'OFFSET_MISSING');
    const memberId = before.owners[partition];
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
    topicId,
    observedAt,
    partitions,
    state: before.state,
    members: before.members,
  });
  const elapsed = now() - observedAt;
  requireEvidence(sample.success && elapsed >= 0 && elapsed <= 5, 'BROKER_UNSTABLE');
  return sample.data;
}
