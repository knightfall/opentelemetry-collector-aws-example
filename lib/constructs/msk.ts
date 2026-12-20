import {
  CfnOutput,
  RemovalPolicy,
  aws_applicationautoscaling as scaling,
  aws_logs as logs,
  aws_msk as msk,
  type Stack,
} from 'aws-cdk-lib';
import { verifyBrokerSeeds } from '../configuration/project.js';
import { MAX_MSK_GROUP_MEMBERS, MAX_MSK_PARTITIONS } from '../msk-groups.js';
import type { Environment } from '../types.js';
import type { Networking } from '../stacks/networking.js';
import { names } from './names.js';
import { offsetRetentionMinutes } from './broker-policy.js';

export const signals = ['traces', 'metrics', 'logs'] as const;
const topicSettings = (retentionMs: number) => [
  'cleanup.policy=delete',
  'min.insync.replicas=2',
  'max.message.bytes=6291456',
  'retention.ms=' + retentionMs,
];

export type TopicReadback = {
  TopicName: string;
  PartitionCount: number;
  ReplicationFactor: number;
  Configs: string;
};

/** Compare the exact effective policy independently of Kafka's property-line order. */
type ReadbackPlan = {
  deploymentId: string;
  buffer: { durability: 'msk'; partitions: number; retentionMs: number } | { durability: 'ebs' };
};
export function validateTopicReadback(props: ReadbackPlan, observed: TopicReadback) {
  const { buffer, deploymentId } = props;
  const data = Buffer.from(observed.Configs, 'base64');
  const lines = data.toString('utf8').trimEnd().split(/\r?\n/);
  if (
    buffer.durability !== 'msk' ||
    !signals.some((s) => observed.TopicName === deploymentId + '.' + s) ||
    observed.PartitionCount !== buffer.partitions ||
    observed.PartitionCount > MAX_MSK_PARTITIONS ||
    observed.ReplicationFactor !== 3 ||
    data.toString('base64') !== observed.Configs ||
    lines.sort().join('\n') !== topicSettings(buffer.retentionMs).sort().join('\n')
  )
    throw new Error('Unsafe topic readback');
}

export function privateBrokers(scope: Stack, props: Environment, network: Networking, key: string) {
  const { buffer: plan, egress, brokerSeeds } = props;
  const { arn, prefix } = names(props);
  const group = network.groups.broker;
  if (
    plan.durability !== 'msk' ||
    !egress ||
    !group ||
    network.broker.length !== 3 ||
    ![plan.brokerGiB, plan.maxBrokerGiB, plan.brokers, plan.partitions, plan.retentionMs].every(
      (value) => Number.isSafeInteger(value) && value > 0,
    ) ||
    plan.brokers % 3 ||
    plan.brokerGiB > plan.maxBrokerGiB ||
    plan.maxBrokerGiB > 16384 ||
    egress.max > MAX_MSK_GROUP_MEMBERS ||
    plan.partitions < egress.max ||
    plan.partitions > MAX_MSK_PARTITIONS ||
    !/^kafka\.[a-z0-9]+\.[a-z0-9]+$/.test(plan.brokerClass) ||
    !/^\d+\.\d+\.(?:\d+|x)(?:\.kraft)?$/.test(plan.kafkaVersion)
  )
    throw new Error('CAPACITY_INVALID MSK topology or broker budget');
  if (brokerSeeds) {
    verifyBrokerSeeds(brokerSeeds, props.env, Date.now(), 24 * 3600_000);
    if (!brokerSeeds.clusterArn.startsWith(arn('kafka', 'cluster/' + prefix + '/')))
      throw new Error('Wrong brokerSeeds cluster');
  } else if (props.phase !== 'foundations') throw new Error('Missing brokerSeeds');

  const configuration = new msk.CfnConfiguration(scope, 'BrokerConfiguration', {
    name: prefix + '-' + plan.kafkaVersion.replaceAll('.', '-'),
    kafkaVersionsList: [plan.kafkaVersion],
    serverProperties: [
      'auto.create.topics.enable=false',
      'unclean.leader.election.enable=false',
      'message.max.bytes=6291456',
      'replica.fetch.max.bytes=8388608',
      'default.replication.factor=3',
      'min.insync.replicas=2',
      'offsets.retention.minutes=' + offsetRetentionMinutes,
    ].join('\n'),
  });
  const log = new logs.CfnLogGroup(scope, 'BrokerLog', {
    logGroupName: '/otel/' + props.deploymentId + '/brokers',
    retentionInDays: 90,
  });
  const cluster = new msk.CfnCluster(scope, 'Brokers', {
    clusterName: prefix,
    numberOfBrokerNodes: plan.brokers,
    kafkaVersion: plan.kafkaVersion,
    brokerNodeGroupInfo: {
      clientSubnets: network.broker.map((subnet) => subnet.subnetId),
      securityGroups: [group.securityGroupId],
      instanceType: plan.brokerClass,
      connectivityInfo: { publicAccess: { type: 'DISABLED' } },
      storageInfo: { ebsStorageInfo: { volumeSize: plan.brokerGiB } },
    },
    clientAuthentication: { sasl: { iam: { enabled: true } }, unauthenticated: { enabled: false } },
    encryptionInfo: {
      encryptionAtRest: { dataVolumeKmsKeyId: key },
      encryptionInTransit: { clientBroker: 'TLS', inCluster: true },
    },
    configurationInfo: {
      arn: configuration.attrArn,
      revision: configuration.attrLatestRevisionRevision,
    },
    enhancedMonitoring: 'PER_TOPIC_PER_BROKER',
    loggingInfo: { brokerLogs: { cloudWatchLogs: { enabled: true, logGroup: log.ref } } },
  });
  for (const resource of [configuration, log, cluster])
    resource.applyRemovalPolicy(RemovalPolicy.RETAIN);
  new CfnOutput(scope, 'ClusterArn', { value: cluster.attrArn });
  const topics = signals.map((signal) => {
    const topic = new msk.CfnTopic(scope, signal + 'Topic', {
      clusterArn: cluster.attrArn,
      topicName: props.deploymentId + '.' + signal,
      partitionCount: plan.partitions,
      replicationFactor: 3,
      configs: Buffer.from(topicSettings(plan.retentionMs).join('\n'), 'utf8').toString('base64'),
    });
    topic.applyRemovalPolicy(RemovalPolicy.RETAIN);
    new CfnOutput(scope, signal + 'TopicArn', { value: topic.attrTopicArn });
    return topic;
  });
  const target = new scaling.CfnScalableTarget(scope, 'BrokerStorage', {
    resourceId: cluster.attrArn,
    serviceNamespace: 'kafka',
    scalableDimension: 'kafka:broker-storage:VolumeSize',
    minCapacity: plan.brokerGiB,
    maxCapacity: plan.maxBrokerGiB,
    roleArn: arn(
      'iam',
      'role/aws-service-role/kafka.application-autoscaling.amazonaws.com/AWSServiceRoleForApplicationAutoScaling_KafkaCluster',
    ),
  });
  new scaling.CfnScalingPolicy(scope, 'BrokerGrowth', {
    policyName: prefix + '-broker-growth',
    policyType: 'TargetTrackingScaling',
    scalingTargetId: target.ref,
    targetTrackingScalingPolicyConfiguration: {
      targetValue: 60,
      disableScaleIn: true,
      predefinedMetricSpecification: { predefinedMetricType: 'KafkaBrokerStorageUtilization' },
    },
  });
  return { cluster, topics };
}
