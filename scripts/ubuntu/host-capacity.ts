import type {
  DescribeVolumesResult,
  Instance,
  ResponseLaunchTemplateData,
  Tag,
  Volume,
} from '@aws-sdk/client-ec2';
import type { HostPolicy } from './contract.js';

export type HostCapacity = {
  instanceType: string;
  volumeKeyArn: string;
  wal?: { walGiB: number; maxWalGiB: number; iops: number; throughputMiBps: number };
};
export type HostTemplate = { id: string; version: number; capacity: HostCapacity };
export type CapacityCheck = 'launch' | 'attached' | 'recovery' | 'detached';

export const rootDisk = { deviceName: '/dev/sda1', size: 32, iops: 3000, throughput: 125 } as const;
const dataDevice = '/dev/sdf';

function tag(tags: Tag[] | undefined, key: string) {
  const matches = tags?.filter((t) => t.Key === key);
  return matches?.length === 1 ? matches[0]?.Value : undefined;
}

export function matchesTemplateCapacity(data: ResponseLaunchTemplateData, capacity: HostCapacity) {
  const mappings = data.BlockDeviceMappings;
  if (
    !capacity?.volumeKeyArn ||
    !capacity.instanceType ||
    data.InstanceType !== capacity.instanceType ||
    data.InstanceRequirements ||
    data.InstanceMarketOptions ||
    data.CpuOptions ||
    mappings?.length !== (capacity.wal ? 2 : 1)
  )
    return false;
  const wal = capacity.wal;
  const disk = (
    device: string,
    size: number,
    iops: number,
    throughput: number,
    remove: boolean,
  ) => {
    const mapping = mappings.find((m) => m.DeviceName === device);
    const ebs = mapping?.Ebs;
    return (
      mapping?.NoDevice === undefined &&
      !mapping?.VirtualName &&
      ebs?.VolumeType === 'gp3' &&
      ebs.Encrypted === true &&
      ebs.KmsKeyId === capacity.volumeKeyArn &&
      ebs.DeleteOnTermination === remove &&
      !ebs.SnapshotId &&
      ebs.VolumeSize === size &&
      // DescribeLaunchTemplateVersions can omit gp3's default performance.
      (ebs.Iops ?? 3000) === iops &&
      (ebs.Throughput ?? 125) === throughput
    );
  };
  return (
    disk(rootDisk.deviceName, rootDisk.size, rootDisk.iops, rootDisk.throughput, true) &&
    (!wal || disk(dataDevice, wal.walGiB, wal.iops, wal.throughputMiBps, false))
  );
}

// An empty VolumeIds list would enumerate the region. Never issue that request.
export async function readHostVolumes(
  instance: Instance,
  read: (ids: string[]) => Promise<DescribeVolumesResult>,
): Promise<Volume[]> {
  const ids = instance.BlockDeviceMappings?.map((m) => m.Ebs?.VolumeId ?? '');
  if (
    !ids?.length ||
    ids.length > 2 ||
    new Set(ids).size !== ids.length ||
    ids.some((id) => !/^vol-[0-9a-f]{17}$/.test(id))
  )
    return [];
  const result = await read(ids);
  return !result.NextToken && result.Volumes?.length === ids.length ? result.Volumes : [];
}

export function approvedCapacity(instance: Instance, policy: HostPolicy) {
  const id = tag(instance.Tags, 'aws:ec2launchtemplate:id');
  const version = tag(instance.Tags, 'aws:ec2launchtemplate:version');
  if (!id || !version || !policy.template) return undefined;
  const matches = (template: HostTemplate) =>
    template.id === id && String(template.version) === version;
  if (matches(policy.template))
    return instance.ImageId === policy.amiId ? policy.template.capacity : undefined;
  const prior = policy.previousTemplate;
  if (policy.role !== 'wal-replay' && prior && matches(prior) && instance.ImageId === prior.amiId)
    return prior.capacity;
  return undefined;
}

export function matchesHostCapacity(
  instance: Instance,
  policy: HostPolicy,
  volumes: Volume[],
  check: CapacityCheck = 'attached',
) {
  const capacity = approvedCapacity(instance, policy);
  const mappings = instance.BlockDeviceMappings;
  if (
    !capacity?.volumeKeyArn ||
    !capacity.instanceType ||
    !!capacity.wal !== (policy.role === 'ebs-ingress') ||
    instance.InstanceType !== capacity.instanceType ||
    instance.InstanceLifecycle ||
    instance.Architecture !== 'x86_64' ||
    instance.RootDeviceType !== 'ebs' ||
    instance.RootDeviceName !== rootDisk.deviceName ||
    !mappings?.length ||
    mappings.length > 2 ||
    mappings.length !== volumes.length ||
    new Set(volumes.map((v) => v.VolumeId)).size !== volumes.length
  )
    return false;

  const fleet =
    policy.role === 'wal-replay' ? 'replay' : policy.role === 'msk-egress' ? 'egress' : 'ingress';
  const disk = (device: string, remove: boolean) => {
    const mapping = mappings.find((m) => m.DeviceName === device)?.Ebs;
    const v = volumes.find((item) => item.VolumeId === mapping?.VolumeId);
    const a = v?.Attachments?.[0];
    if (
      mapping?.Status === 'attached' &&
      mapping.DeleteOnTermination === remove &&
      v?.VolumeId &&
      v.State === 'in-use' &&
      v.AvailabilityZone === instance.Placement?.AvailabilityZone &&
      v.VolumeType === 'gp3' &&
      v.Encrypted === true &&
      !v.MultiAttachEnabled &&
      v.KmsKeyId === capacity.volumeKeyArn &&
      tag(v.Tags, 'DeploymentId') === policy.deploymentId &&
      tag(v.Tags, 'Fleet') === fleet &&
      v.Attachments?.length === 1 &&
      a?.State === 'attached' &&
      a.Device === device &&
      a.InstanceId === instance.InstanceId &&
      a.VolumeId === v.VolumeId &&
      a.DeleteOnTermination === remove
    )
      return v;
    return undefined;
  };
  const root = disk(rootDisk.deviceName, true);
  if (
    !root ||
    root.Size !== rootDisk.size ||
    root.Iops !== rootDisk.iops ||
    root.Throughput !== rootDisk.throughput ||
    root.Tags?.some((t) => t.Key === 'StorageRole' || t.Key === 'AllowWalGrowth')
  )
    return false;
  const wal = capacity.wal;
  // Disposal verifies the retained host after WAL isolation. Even a valid
  // attached data disk must block this transition.
  if (check === 'detached') return mappings.length === 1;
  // Only the fenced standby transition may observe ingress between attachments.
  if (mappings.length === 1) return !wal || check === 'recovery';
  const v = disk(dataDevice, false);
  if (!v || v.VolumeId === root.VolumeId || policy.walKeyArn !== capacity.volumeKeyArn)
    return false;
  const role = tag(v.Tags, 'StorageRole');
  const growth = tag(v.Tags, 'AllowWalGrowth');
  // Clones are separately authorized by snapshot, purpose and exact performance
  // during recovery. They must never be supplied by the launch template.
  if (policy.role === 'wal-replay')
    return (
      check !== 'launch' &&
      !!v.SnapshotId &&
      role === 'clone' &&
      !growth &&
      ['INSPECT', 'REPLAY'].includes(tag(v.Tags, 'Purpose') ?? '')
    );
  if (
    !wal ||
    v.SnapshotId ||
    !v.Size ||
    !v.Iops ||
    !v.Throughput ||
    v.Size < wal.walGiB ||
    v.Size > wal.maxWalGiB
  )
    return false;
  if (role === 'replacement' && check === 'recovery')
    return (
      !growth &&
      tag(v.Tags, 'InstanceId') === instance.InstanceId &&
      v.Iops >= wal.iops &&
      v.Throughput >= wal.throughputMiBps
    );
  if (v.Iops !== wal.iops || v.Throughput !== wal.throughputMiBps) return false;
  if (!role && !growth) return v.Size === wal.walGiB;
  return check !== 'launch' && role === 'wal' && growth === 'true';
}
