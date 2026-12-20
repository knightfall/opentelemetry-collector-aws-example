import type { Instance } from '@aws-sdk/client-ec2';
import type { RecoveryLaunch } from '../../automation/recovery-launch.js';
import { hash } from '../../automation/contracts.js';
import { disk, id, s } from './fixtures.js';

export function knownWorker() {
  const launch = {
    actionId: 'launch-worker-' + hash('approved').slice(0, 32),
    workId: 'root',
    attempt: 1,
    approvalId: 'review',
    operationId: 'recover',
    deploymentId: s.id,
    sourceVolumeId: disk,
    snapshotId: 'snap-0123456789abcdef0',
    owner: id,
    az: 'ap-southeast-2a',
    instanceId: 'i-1234567890abcdef1',
    launchToken: hash('issued'),
    issuedAt: 800,
    phase: 'REGISTERED',
    templateId: 'lt-1234567890abcdef0',
    templateVersion: 2,
    generation: 3,
    ami: 'ami-1234567890abcdef0',
    profile: 'arn:aws:iam::111122223333:instance-profile/replay',
    group: 'sg-1234567890abcdef0',
    subnet: 'subnet-1234567890abcdef0',
  } satisfies RecoveryLaunch;
  const privateIp = '10.0.1.12';
  const instance: Instance = {
    InstanceId: launch.instanceId,
    ClientToken: launch.launchToken,
    Tags: Object.entries({
      DeploymentId: s.id,
      Fleet: 'replay',
      HostRole: 'wal-replay',
      Purpose: 'RECOVERY',
      TemplateGeneration: '3',
      OperationId: launch.operationId,
      'aws:ec2launchtemplate:id': launch.templateId,
      'aws:ec2launchtemplate:version': '2',
    }).map(([Key, Value]) => ({ Key, Value })),
    State: { Name: 'running' },
    Placement: { AvailabilityZone: launch.az },
    ImageId: launch.ami,
    LaunchTime: new Date(800_000),
    SubnetId: launch.subnet,
    MetadataOptions: { HttpTokens: 'required', HttpPutResponseHopLimit: 1 },
    IamInstanceProfile: { Arn: launch.profile },
    SecurityGroups: [{ GroupId: launch.group }],
    PrivateIpAddress: privateIp,
    NetworkInterfaces: [
      {
        SubnetId: launch.subnet,
        Attachment: { DeviceIndex: 0, Status: 'attached' },
        Groups: [{ GroupId: launch.group }],
        PrivateIpAddress: privateIp,
        PrivateIpAddresses: [{ PrivateIpAddress: privateIp, Primary: true }],
      },
    ],
    RootDeviceName: '/dev/sda1',
    BlockDeviceMappings: [{ DeviceName: '/dev/sda1', Ebs: { VolumeId: 'vol-1234567890abcdef1' } }],
  };
  return { launch, instance };
}
