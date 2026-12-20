import {
  EC2Client,
  DescribeInstancesCommand,
  DescribeVolumesCommand,
  type Instance,
  type Volume,
  type Tag,
} from '@aws-sdk/client-ec2';
import { isDeepStrictEqual } from 'node:util';
import { bounded, config, ledger, type Scope } from './aws.js';
import type { HostPolicy } from '../scripts/ubuntu/contract.js';
import { matchesNetwork } from '../scripts/ubuntu/network.js';
import {
  approvedCapacity,
  matchesHostCapacity,
  readHostVolumes,
  type CapacityCheck,
} from '../scripts/ubuntu/host-capacity.js';
import { required } from './store.js';
import { groupName } from './admission.js';
import { deployment, instanceId, volumeId, requireEvidence, type Role } from './contracts.js';

let cached: EC2Client | undefined;
export const compute = (s: Scope) => (cached ??= new EC2Client(config(s)));
export function tag(tags: Tag[] | undefined, key: string) {
  const matches = tags?.filter((t) => t.Key === key);
  return matches?.length === 1 ? matches[0]?.Value : undefined;
}
export type InstanceView = {
  id: string;
  fleet: Role | 'replay';
  az: string;
  subnet: string;
  templateId: string;
  templateVersion: number;
  amiId: string;
  root: string;
  wal?: string;
  maxWalGiB?: number;
  state: string;
  launchedAt: number;
};
export function instanceView(
  s: Scope,
  id: string,
  node: Instance,
  expected: Role | 'replay',
  owner: string,
) {
  const root = node.BlockDeviceMappings?.filter((m) => m.DeviceName === node.RootDeviceName);
  const wal = node.BlockDeviceMappings?.filter((m) => m.DeviceName === '/dev/sdf');
  const templateId = tag(node.Tags, 'aws:ec2launchtemplate:id');
  const templateVersion = Number(tag(node.Tags, 'aws:ec2launchtemplate:version'));
  const asg = tag(node.Tags, 'aws:autoscaling:groupName');
  const role = expected === 'replay' ? 'wal-replay' : s.mode + '-' + expected;
  requireEvidence(
    owner === s.account &&
      id === node.InstanceId &&
      tag(node.Tags, 'DeploymentId') === s.id &&
      tag(node.Tags, 'Fleet') === expected &&
      tag(node.Tags, 'HostRole') === role &&
      (expected === 'replay' ? !asg : asg === groupName(expected)) &&
      node.State?.Name &&
      node.Placement?.AvailabilityZone &&
      node.SubnetId &&
      node.ImageId &&
      !node.PublicIpAddress &&
      node.MetadataOptions?.HttpTokens === 'required' &&
      templateId &&
      Number.isSafeInteger(templateVersion) &&
      templateVersion > 0 &&
      node.LaunchTime &&
      root?.length === 1 &&
      root[0]?.Ebs?.VolumeId &&
      wal &&
      wal.length <= 1,
    'INSTANCE_BINDING',
  );
  const data = wal[0]?.Ebs;
  requireEvidence(
    !data ||
      (data.VolumeId &&
        data.VolumeId !== root[0].Ebs.VolumeId &&
        data.DeleteOnTermination === false),
    'UNSAFE_DATA_DEVICE',
  );
  return {
    id,
    fleet: expected,
    az: node.Placement.AvailabilityZone,
    subnet: node.SubnetId,
    templateId,
    templateVersion,
    amiId: node.ImageId,
    state: node.State.Name,
    launchedAt: Math.floor(node.LaunchTime.getTime() / 1000),
    root: root[0].Ebs.VolumeId,
    ...(data?.VolumeId ? { wal: data.VolumeId } : {}),
  };
}
export async function inspectInstance(
  s: Scope,
  id: string,
  role: Role | 'replay',
  check: CapacityCheck = 'attached',
) {
  requireEvidence(instanceId.safeParse(id).success, 'INVALID_INSTANCE');
  const { Reservations: reservations, NextToken } = await compute(s).send(
    new DescribeInstancesCommand({ InstanceIds: [id] }),
    bounded(),
  );
  const reservation = reservations?.[0];
  requireEvidence(
    !NextToken &&
      reservations?.length === 1 &&
      reservation?.OwnerId &&
      reservation.Instances?.length === 1 &&
      reservation.Instances[0],
    'AMBIGUOUS_INSTANCE',
  );
  const node = reservation.Instances[0];
  const view = instanceView(s, id, node, role, reservation.OwnerId);
  const hostRole = role === 'replay' ? 'wal-replay' : s.mode + '-' + role;
  const { value: policy } = await required<HostPolicy>(
    ledger(s),
    deployment(s.id, 'HOST_POLICY#' + hostRole),
  );
  requireEvidence(
    policy.deploymentId === s.id &&
      policy.role === hostRole &&
      policy.account === s.account &&
      policy.region === s.region &&
      policy.availabilityZones.includes(view.az) &&
      matchesNetwork(node, policy.network),
    'HOST_NETWORK_DRIFT',
  );
  const volumes = await readHostVolumes(node, (VolumeIds) =>
    compute(s).send(new DescribeVolumesCommand({ VolumeIds }), bounded()),
  );
  requireEvidence(matchesHostCapacity(node, policy, volumes, check), 'HOST_CAPACITY_DRIFT');
  const wal = approvedCapacity(node, policy)?.wal;
  return { ...view, ...(wal ? { maxWalGiB: wal.maxWalGiB } : {}) };
}
export async function describeVolume(s: Scope, id: string): Promise<Volume> {
  requireEvidence(s.mode === 'ebs' && volumeId.safeParse(id).success, 'INVALID_VOLUME');
  const response = await compute(s).send(
    new DescribeVolumesCommand({ VolumeIds: [id] }),
    bounded(),
  );
  const v = response.Volumes?.[0];
  requireEvidence(
    !response.NextToken &&
      response.Volumes?.length === 1 &&
      v?.VolumeId === id &&
      v.Encrypted === true &&
      v.VolumeType === 'gp3' &&
      v.Size &&
      tag(v.Tags, 'DeploymentId') === s.id &&
      !v.MultiAttachEnabled,
    'VOLUME_BINDING',
  );
  return v;
}
export function exactAttachment(v: Volume, node: InstanceView, keyArn: string) {
  const a = v.Attachments?.[0];
  return Boolean(
    v.KmsKeyId === keyArn &&
    v.State === 'in-use' &&
    node.state === 'running' &&
    node.wal === v.VolumeId &&
    node.root !== v.VolumeId &&
    node.az === v.AvailabilityZone &&
    v.Attachments?.length === 1 &&
    a?.InstanceId === node.id &&
    a.VolumeId === v.VolumeId &&
    a.DeleteOnTermination === false &&
    a.State === 'attached' &&
    isDeepStrictEqual(a.Device, '/dev/sdf'),
  );
}

// Terminated machines may have lost their root-device mappings. Require a
// positive state and immutable ownership tags even after membership disappears.
export async function confirmedMachine(
  s: Scope,
  id: string,
  role: Role,
  state: 'running' | 'terminated',
) {
  const page = await compute(s).send(
    new DescribeInstancesCommand({ InstanceIds: [id] }),
    bounded(),
  );
  const reservation = page.Reservations?.[0],
    node = reservation?.Instances?.[0];
  return (
    !page.NextToken &&
    page.Reservations?.length === 1 &&
    reservation?.OwnerId === s.account &&
    reservation.Instances?.length === 1 &&
    node?.InstanceId === id &&
    node.State?.Name === state &&
    tag(node.Tags, 'DeploymentId') === s.id &&
    tag(node.Tags, 'Fleet') === role
  );
}
