import { expect, it } from 'vitest';
import { fixture } from './fixture.js';
import { checkFleet, checkGrowth, checkMsk, checkReceivers } from '../../tools/sandbox-probes.js';
import { approvedAddresses } from '../../tools/load-otlp.js';

it('rejects a public alias, unrelated private address and target mismatch before traffic', () => {
  const { plan } = fixture();
  const ips = ['10.90.1.2', '10.90.2.3', '10.90.3.4'];
  expect(approvedAddresses(plan, ips, [...ips].reverse())).toEqual(ips);
  for (const bad of [['192.0.2.1'], ['10.80.1.2'], ['10.90.12.9'], [], ['::1']])
    expect(() => approvedAddresses(plan, bad, ips)).toThrow();
  const target = { Target: { Id: 'i-1' }, TargetHealth: { State: 'healthy' as const } };
  expect(() => checkReceivers(['i-1'], [target])).not.toThrow();
  expect(() => checkReceivers(['i-2'], [target])).toThrow();
  expect(() =>
    checkReceivers(['i-1'], [{ ...target, TargetHealth: { State: 'unhealthy' } }]),
  ).toThrow();
});
it('requires real encrypted gp3 growth and completion on the selected source', () => {
  const { plan } = fixture();
  const id = 'vol-0123456789abcdef0';
  const disk = {
    VolumeId: id,
    VolumeType: 'gp3' as const,
    Size: 515,
    Encrypted: true,
    Tags: [
      { Key: 'DeploymentId', Value: plan.deploymentId },
      { Key: 'StorageRole', Value: 'wal' },
      { Key: 'AllowWalGrowth', Value: 'true' },
    ],
  };
  const result = {
    VolumeId: id,
    OriginalSize: 343,
    TargetSize: 515,
    ModificationState: 'completed' as const,
  };
  expect(() => checkGrowth(plan, id, disk, result)).not.toThrow();
  for (const change of [
    { VolumeId: 'other' },
    { ModificationState: 'optimizing' as const },
    { TargetSize: 516 },
  ])
    expect(() => checkGrowth(plan, id, disk, { ...result, ...change })).toThrow();
  expect(() => checkGrowth(plan, id, { ...disk, Encrypted: false }, result)).toThrow();
  expect(() => checkGrowth(plan, id, { ...disk, Tags: disk.Tags.slice(0, 1) }, result)).toThrow();
});
it('refuses lost ASG membership and a degraded, public or unauthenticated MSK cluster', () => {
  const { plan } = fixture('msk');
  expect(() => checkFleet(plan, [])).toThrow();
  expect(() => checkMsk(plan, {})).toThrow();
  const cluster = {
    ClusterName: 'otel-' + plan.deploymentId,
    ClusterArn:
      'arn:aws:kafka:' +
      plan.region +
      ':' +
      plan.account +
      ':cluster/otel-' +
      plan.deploymentId +
      '/fixture',
    State: 'ACTIVE' as const,
    Provisioned: {
      NumberOfBrokerNodes: 3,
      BrokerNodeGroupInfo: {
        ClientSubnets: ['s1', 's2', 's3'],
        InstanceType: 'kafka.m7g.large',
        ConnectivityInfo: { PublicAccess: { Type: 'DISABLED' } },
        StorageInfo: { EbsStorageInfo: { VolumeSize: 389 } },
      },
      ClientAuthentication: {
        Sasl: { Iam: { Enabled: true } },
        Unauthenticated: { Enabled: false },
      },
      EncryptionInfo: { EncryptionInTransit: { ClientBroker: 'TLS' as const, InCluster: true } },
    },
  };
  expect(checkMsk(plan, cluster)).toBe(cluster.ClusterArn);
  expect(() => checkMsk(plan, { ...cluster, State: 'FAILED' })).toThrow();
  cluster.Provisioned.ClientAuthentication.Sasl.Iam.Enabled = false;
  expect(() => checkMsk(plan, cluster)).toThrow();
});
