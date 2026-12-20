import { readFileSync } from 'node:fs';
import { App } from 'aws-cdk-lib';
import { Match, Template } from 'aws-cdk-lib/assertions';
import { expect, it } from 'vitest';
import { syntheticEnvironment } from './synthetic.js';
import { mskEvidence } from '../../examples/capacity.js';
import { calculateCapacity, GiB } from '../../lib/configuration/capacity.js';
import { resolveConfig } from '../../lib/configuration/resolve.js';
import { createCollectorStacks } from '../../lib/stacks/index.js';
import { validateTopicReadback } from '../../lib/constructs/msk.js';
import type { Environment } from '../../lib/types.js';

function storage(props: Environment) {
  return Template.fromStack(
    createCollectorStacks(new App({ autoSynth: false }), 'Example', props).storage,
  );
}

it.each(['create', 'import'] as const)(
  'replicates and limits private IAM topic writes on %s networks',
  (network) => {
    const props = syntheticEnvironment('msk', network);
    const template = storage(props);
    template.hasResourceProperties('AWS::MSK::Cluster', {
      NumberOfBrokerNodes: 3,
      KafkaVersion: '3.9.x.kraft',
      ClientAuthentication: {
        Sasl: { Iam: { Enabled: true } },
        Unauthenticated: { Enabled: false },
      },
      EncryptionInfo: {
        EncryptionInTransit: { ClientBroker: 'TLS', InCluster: true },
        EncryptionAtRest: { DataVolumeKMSKeyId: Match.anyValue() },
      },
      BrokerNodeGroupInfo: {
        ClientSubnets: [Match.anyValue(), Match.anyValue(), Match.anyValue()],
        ConnectivityInfo: { PublicAccess: { Type: 'DISABLED' } },
        StorageInfo: { EBSStorageInfo: { VolumeSize: 389 } },
      },
    });
    const config = Object.values(template.findResources('AWS::MSK::Configuration'))[0] as {
      Properties: { ServerProperties: string };
    };
    for (const line of [
      'unclean.leader.election.enable=false',
      'auto.create.topics.enable=false',
      'replica.fetch.max.bytes=8388608',
      'message.max.bytes=6291456',
    ])
      expect(config.Properties.ServerProperties.split('\n')).toContain(line);
    template.resourceCountIs('AWS::MSK::Topic', 3);
    const topics = Object.values(template.findResources('AWS::MSK::Topic')) as {
      Properties: {
        TopicName: string;
        PartitionCount: number;
        ReplicationFactor: number;
        Configs: string;
      };
    }[];
    expect(topics.map((topic) => topic.Properties.TopicName).sort()).toEqual([
      'example.logs',
      'example.metrics',
      'example.traces',
    ]);
    for (const { Properties: topic } of topics) {
      expect(topic).toMatchObject({ PartitionCount: 12, ReplicationFactor: 3 });
      const lines = Buffer.from(topic.Configs, 'base64').toString().split('\n');
      expect(lines.sort()).toEqual([
        'cleanup.policy=delete',
        'max.message.bytes=6291456',
        'min.insync.replicas=2',
        'retention.ms=172800000',
      ]);
      expect(() =>
        validateTopicReadback(props, {
          ...topic,
          Configs: Buffer.from(lines.reverse().join('\n')).toString('base64'),
        }),
      ).not.toThrow();
      expect(() => validateTopicReadback(props, { ...topic, ReplicationFactor: 1 })).toThrow(
        /readback/,
      );
      expect(() =>
        validateTopicReadback(props, {
          ...topic,
          Configs: Buffer.from(lines.join('\n') + '\nmin.insync.replicas=1').toString('base64'),
        }),
      ).toThrow(/readback/);
    }
    template.hasResourceProperties('AWS::DynamoDB::Table', {
      TableName: 'otel-example-dispositions',
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'offset', AttributeType: 'N' },
      ],
      SSESpecification: { SSEEnabled: true, SSEType: 'KMS' },
      PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true },
    });
    template.hasResourceProperties('AWS::ApplicationAutoScaling::ScalableTarget', {
      MaxCapacity: 1000,
      MinCapacity: 389,
      ScalableDimension: 'kafka:broker-storage:VolumeSize',
    });
  },
);

it('caps the disabled interval at the synthesized broker retention less the recovery reserve', () => {
  const s = resolveConfig(
    readFileSync(new URL('../../examples/msk.yaml', import.meta.url), 'utf8'),
  );
  const props = syntheticEnvironment('msk');
  if (s.durability !== 'msk' || !props.egress) throw new Error('Expected MSK');
  s.msk.retentionHours = 400;
  s.msk.maxBrokerGiB = 5000;
  const e = { ...mskEvidence, offsetRetentionHours: 400, partitionRetentionBytes: 200 * GiB };
  const plan = calculateCapacity(s, e);
  if (!('maxDisabledSeconds' in plan)) throw new Error('Expected MSK capacity');
  const template = storage({ ...props, buffer: plan.buffer });
  const [config] = Object.values(template.findResources('AWS::MSK::Configuration')) as {
    Properties: { ServerProperties: string };
  }[];
  const minutes = Number(
    /^offsets\.retention\.minutes=(\d+)$/m.exec(config!.Properties.ServerProperties)?.[1],
  );
  expect(minutes).toBe(10080);
  const reserve = e.detectionSeconds + e.repairSeconds + plan.catchUpSeconds + e.marginSeconds;
  expect(plan.maxDisabledSeconds + reserve).toBe(minutes * 60);
  expect(plan.buffer.retentionMs).toBe(400 * 3600_000);
});

it('refuses an unobservable MSK egress fleet even with surplus partitions', () => {
  const props = syntheticEnvironment('msk');
  Object.assign(props.buffer, { partitions: 256 });
  Object.assign(props.egress!, { max: 129 });
  expect(() => storage(props)).toThrow(/CAPACITY_INVALID/);
});

it('has no broker, broker scaling or dispositions on EBS', () => {
  const template = storage(syntheticEnvironment('ebs'));
  for (const type of [
    'AWS::MSK::Cluster',
    'AWS::MSK::Topic',
    'AWS::MSK::Configuration',
    'AWS::ApplicationAutoScaling::ScalableTarget',
  ])
    template.resourceCountIs(type, 0);
  template.resourceCountIs('AWS::DynamoDB::Table', 1);
});

it.each([
  { brokers: 2 },
  { kafkaVersion: 'latest' },
  { maxBrokerGiB: 388 },
  { partitions: 3 },
  { retentionMs: 0 },
])('rejects unsafe broker plan %j', (change) => {
  const props = syntheticEnvironment('msk');
  Object.assign(props.buffer, change);
  expect(() => storage(props)).toThrow(/CAPACITY_INVALID/);
});
