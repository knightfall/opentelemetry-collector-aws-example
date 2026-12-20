import {
  AutoScalingClient,
  DescribeAutoScalingGroupsCommand,
  type AutoScalingGroup,
} from '@aws-sdk/client-auto-scaling';
import {
  EC2Client,
  DescribeVolumesCommand,
  DescribeVolumesModificationsCommand,
  type Volume,
  type VolumeModification,
} from '@aws-sdk/client-ec2';
import {
  ElasticLoadBalancingV2Client,
  DescribeTargetGroupsCommand,
  DescribeLoadBalancersCommand,
  DescribeTargetHealthCommand,
  type TargetHealthDescription,
} from '@aws-sdk/client-elastic-load-balancing-v2';
import {
  ResourceGroupsTaggingAPIClient,
  GetResourcesCommand,
} from '@aws-sdk/client-resource-groups-tagging-api';
import { SSMClient, DescribeInstanceInformationCommand } from '@aws-sdk/client-ssm';
import {
  KafkaClient,
  ListClustersV2Command,
  DescribeTopicCommand,
  type Cluster,
} from '@aws-sdk/client-kafka';
import { CloudWatchClient, DescribeAlarmsCommand } from '@aws-sdk/client-cloudwatch';
import { sha256, type Plan } from './sandbox-plan.js';
import type { AuditConfig } from './sandbox-identity.js';
import { signals, validateTopicReadback } from '../lib/constructs/msk.js';

/** Cross-check the signed full inventory with API-visible tagged resources. Untagged versions require the independent survey. */
export async function discover(p: Plan, config: AuditConfig) {
  const api = new ResourceGroupsTaggingAPIClient(config);
  const ids = new Set<string>();
  let token: string | undefined;
  const pages = new Set<string>();
  try {
    do {
      const result = await api.send(
        new GetResourcesCommand({
          TagFilters: [{ Key: 'DeploymentId', Values: [p.deploymentId] }],
          ...(token && { PaginationToken: token }),
        }),
      );
      for (const r of result.ResourceTagMappingList ?? []) {
        if (
          !r.ResourceARN ||
          !r.Tags?.some((tag) => tag.Key === 'DeploymentId' && tag.Value === p.deploymentId)
        )
          throw new Error('Unbound inventory');
        ids.add(sha256(r.ResourceARN));
      }
      token = result.PaginationToken;
      if (token && pages.has(token)) throw new Error('Repeated inventory page');
      if (token) pages.add(token);
    } while (token);
  } finally {
    api.destroy();
  }
  return [...ids].sort();
}

export function checkFleet(p: Plan, groups: AutoScalingGroup[]) {
  const names = ['ingress', ...(p.mode === 'msk' ? ['egress'] : [])];
  if (groups.length !== names.length) throw new Error('Incorrect fleet count');
  const targets: string[] = [];
  const ingress: string[] = [];
  const all: string[] = [];
  for (const name of names) {
    const group = groups.find(
      (g) => g.AutoScalingGroupName === 'otel-' + p.deploymentId + '-' + name,
    );
    const nodes = group?.Instances ?? [];
    if (
      !group ||
      !group.Tags?.some((tag) => tag.Key === 'DeploymentId' && tag.Value === p.deploymentId) ||
      nodes.length < 3 ||
      nodes.length !== group.DesiredCapacity ||
      new Set(nodes.map((h) => h.AvailabilityZone)).size !== 3 ||
      (group.TargetGroupARNs?.length ?? 0) !== (name === 'ingress' ? 2 : 0) ||
      group.InstanceLifecyclePolicy?.RetentionTriggers?.TerminateHookAbandon !== 'retain'
    )
      throw new Error('Unexpected fleet ownership, zone, retention or capacity');
    targets.push(...(group.TargetGroupARNs ?? []));
    for (const node of nodes) {
      if (
        !node.InstanceId ||
        node.LifecycleState !== 'InService' ||
        node.HealthStatus !== 'Healthy'
      )
        throw new Error('Incomplete membership');
      if (name === 'ingress') ingress.push(node.InstanceId);
      all.push(node.InstanceId);
    }
  }
  if (new Set(all).size !== all.length || all.length > p.quotas.maxInstances)
    throw new Error('Unexpected instance count');
  return { targets, ingress, all };
}

export function checkReceivers(ingress: string[], rows: TargetHealthDescription[]) {
  const ids = rows.map((r) => r.Target?.Id);
  if (
    !ingress.length ||
    rows.length !== ingress.length ||
    ingress.some((id) => !ids.includes(id)) ||
    rows.some((r) => r.TargetHealth?.State !== 'healthy')
  )
    throw new Error('NLB target identity or health mismatch');
}

function checkVolume(p: Plan, id: string, disk: Volume) {
  if (
    disk.VolumeId !== id ||
    disk.VolumeType !== 'gp3' ||
    !disk.Encrypted ||
    !disk.Tags?.some((t) => t.Key === 'StorageRole' && t.Value === 'wal') ||
    !disk.Tags?.some((t) => t.Key === 'AllowWalGrowth' && t.Value === 'true') ||
    !disk.Tags?.some((t) => t.Key === 'DeploymentId' && t.Value === p.deploymentId)
  )
    throw new Error('Unexpected volume identity');
}
export function checkGrowth(p: Plan, id: string, disk: Volume, result: VolumeModification) {
  checkVolume(p, id, disk);
  if (
    disk.Size !== 515 ||
    result.VolumeId !== id ||
    result.OriginalSize !== 343 ||
    result.TargetSize !== 515 ||
    result.ModificationState !== 'completed'
  )
    throw new Error('Missing completed V20 modification');
}

export function checkMsk(p: Plan, cluster: Cluster) {
  const spec = cluster.Provisioned;
  const brokers = spec?.BrokerNodeGroupInfo;
  const size = brokers?.StorageInfo?.EbsStorageInfo?.VolumeSize;
  const encryption = spec?.EncryptionInfo?.EncryptionInTransit;
  if (
    !cluster.ClusterArn?.startsWith(
      'arn:aws:kafka:' + p.region + ':' + p.account + ':cluster/otel-' + p.deploymentId + '/',
    ) ||
    cluster.State !== 'ACTIVE' ||
    cluster.ClusterName !== 'otel-' + p.deploymentId ||
    !spec?.NumberOfBrokerNodes ||
    spec.NumberOfBrokerNodes % 3 !== 0 ||
    spec.NumberOfBrokerNodes > p.quotas.resources.brokers ||
    !size ||
    size > p.quotas.maxBrokerGiB ||
    new Set(brokers?.ClientSubnets).size !== 3 ||
    brokers?.ConnectivityInfo?.PublicAccess?.Type !== 'DISABLED' ||
    spec.ClientAuthentication?.Sasl?.Iam?.Enabled !== true ||
    spec.ClientAuthentication?.Unauthenticated?.Enabled !== false ||
    encryption?.ClientBroker !== 'TLS' ||
    encryption.InCluster !== true
  )
    throw new Error('MSK readback mismatch');
  return cluster.ClusterArn;
}

async function verifyBrokers(p: Plan, config: AuditConfig) {
  const api = new KafkaClient(config);
  try {
    const { ClusterInfoList, NextToken } = await api.send(
      new ListClustersV2Command({ ClusterNameFilter: 'otel-' + p.deploymentId }),
    );
    const matches = ClusterInfoList?.filter((c) => c.ClusterName === 'otel-' + p.deploymentId);
    if (!p.msk || NextToken || matches?.length !== 1 || !matches[0])
      throw new Error('Ambiguous cluster');
    const ClusterArn = checkMsk(p, matches[0]);
    for (const signal of signals) {
      const TopicName = p.deploymentId + '.' + signal;
      const info = await api.send(new DescribeTopicCommand({ ClusterArn, TopicName }));
      if (
        info.Status !== 'ACTIVE' ||
        info.TopicName !== TopicName ||
        !info.PartitionCount ||
        !info.ReplicationFactor ||
        !info.Configs
      )
        throw new Error('Missing topic readback');
      validateTopicReadback(
        { deploymentId: p.deploymentId, buffer: { durability: 'msk', ...p.msk } },
        {
          TopicName,
          PartitionCount: info.PartitionCount,
          ReplicationFactor: info.ReplicationFactor,
          Configs: info.Configs,
        },
      );
    }
  } finally {
    api.destroy();
  }
}

async function verifyWal(
  p: Plan,
  config: AuditConfig,
  id: string,
  ingress: string[],
  modified: boolean,
) {
  const api = new EC2Client(config);
  try {
    const VolumeIds = [id];
    const { Volumes } = await api.send(new DescribeVolumesCommand({ VolumeIds }));
    const disk = Volumes?.[0];
    if (!disk || Volumes?.length !== 1) throw new Error('Unknown WAL');
    checkVolume(p, id, disk);
    if (modified) {
      const changes = await api.send(new DescribeVolumesModificationsCommand({ VolumeIds }));
      const mutation = changes.VolumesModifications?.[0];
      if (
        !mutation ||
        changes.VolumesModifications?.length !== 1 ||
        !mutation.StartTime ||
        mutation.StartTime.getTime() < Date.parse(p.startsAt)
      )
        throw new Error('Missing V20 readback');
      checkGrowth(p, id, disk, mutation);
    } else {
      const att = disk.Attachments?.[0];
      if (
        disk.Size !== 343 ||
        disk.Attachments?.length !== 1 ||
        att?.State !== 'attached' ||
        att.Device !== '/dev/sdf' ||
        att.DeleteOnTermination !== false ||
        !ingress.includes(att.InstanceId ?? '')
      )
        throw new Error('V20 requires exactly one disposable retained attachment');
    }
  } finally {
    api.destroy();
  }
}

/** Observe the restored steady fleet independently of signed fault-period traces. */
export async function serving(
  p: Plan,
  config: AuditConfig,
  wal?: { id: string; modified: boolean },
) {
  const asg = new AutoScalingClient(config);
  const ssm = new SSMClient(config);
  const elb = new ElasticLoadBalancingV2Client(config);
  const cw = new CloudWatchClient(config);
  try {
    const prefix = 'otel-' + p.deploymentId + '-';
    const AutoScalingGroupNames = [
      prefix + 'ingress',
      ...(p.mode === 'msk' ? [prefix + 'egress'] : []),
    ];
    const info = await asg.send(new DescribeAutoScalingGroupsCommand({ AutoScalingGroupNames }));
    const { targets, ingress, all } = checkFleet(p, info.AutoScalingGroups ?? []);
    for (let i = 0; i < all.length; i += 50) {
      const Values = all.slice(i, i + 50);
      const status = await ssm.send(
        new DescribeInstanceInformationCommand({
          MaxResults: 50,
          Filters: [{ Key: 'InstanceIds', Values }],
        }),
      );
      if (
        status.NextToken ||
        Values.some(
          (id) =>
            !status.InstanceInformationList?.some(
              (row) => row.InstanceId === id && row.PingStatus === 'Online',
            ),
        )
      )
        throw new Error('Missing managed instance');
    }
    const alarms = await cw.send(new DescribeAlarmsCommand({ AlarmNamePrefix: prefix }));
    if (
      !alarms.MetricAlarms?.some(
        (a) =>
          a.ActionsEnabled &&
          a.AlarmActions?.some((r) =>
            r.startsWith('arn:aws:sns:' + p.region + ':' + p.account + ':'),
          ),
      )
    )
      throw new Error('Missing alarm notification actions');
    const groups =
      (await elb.send(new DescribeTargetGroupsCommand({ TargetGroupArns: targets })))
        .TargetGroups ?? [];
    const names = new Set(groups.flatMap((g) => g.LoadBalancerArns ?? []));
    if (
      names.size !== 1 ||
      groups.length !== 2 ||
      ![4317, 4318].every((port) =>
        groups.some(
          (g) =>
            g.Port === port &&
            g.Protocol === 'TCP' &&
            g.TargetType === 'instance' &&
            g.HealthCheckPath === '/readyz' &&
            g.HealthCheckPort === '13134',
        ),
      )
    )
      throw new Error('Invalid private listeners');
    for (const TargetGroupArn of targets) {
      const result = await elb.send(new DescribeTargetHealthCommand({ TargetGroupArn }));
      checkReceivers(ingress, result.TargetHealthDescriptions ?? []);
    }
    const lb = (await elb.send(new DescribeLoadBalancersCommand({ LoadBalancerArns: [...names] })))
      .LoadBalancers?.[0];
    if (
      !lb?.DNSName ||
      lb.Scheme !== 'internal' ||
      lb.Type !== 'network' ||
      lb.AvailabilityZones?.length !== 3 ||
      lb.State?.Code !== 'active'
    )
      throw new Error('NLB not private and active');
    if (p.mode === 'msk') await verifyBrokers(p, config);
    if (wal) await verifyWal(p, config, wal.id, ingress, wal.modified);
    return { dns: lb.DNSName, nodes: all.length };
  } finally {
    asg.destroy();
    ssm.destroy();
    elb.destroy();
    cw.destroy();
  }
}
