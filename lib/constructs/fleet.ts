import { isDeepStrictEqual } from 'node:util';
import {
  CfnOutput,
  Fn,
  RemovalPolicy,
  aws_autoscaling as asg,
  aws_ec2 as ec2,
  type Stack,
} from 'aws-cdk-lib';
import type { Environment, Fleet } from '../types.js';
import type { Networking } from '../stacks/networking.js';
import type { Storage } from '../stacks/storage.js';
import type { Permissions } from '../stacks/permissions.js';
import { renderBootstrap } from './bootstrap.js';
import { names } from './names.js';
import { walMapping } from './wal.js';
import { rootDisk } from '../../scripts/ubuntu/host-capacity.js';

type LiveGroup = Pick<Fleet, 'templateGeneration' | 'min' | 'desired' | 'max'> & {
  template: Fleet['acceptedTemplate'];
};
export type FleetInventory = Pick<Environment, 'env' | 'deploymentId'> & {
  initialized: boolean;
  active: Environment['release'];
  ingress: LiveGroup;
  egress?: LiveGroup;
};

/** Run against authenticated inventory immediately before authorizing the CloudFormation change set. */
export function verifyFleetChange(props: Environment, inventory: FleetInventory): void {
  function compatible(fleet: Fleet, live: LiveGroup) {
    if (!inventory.initialized)
      return live.min === 0 && live.desired === 0 && !fleet.acceptedTemplate;
    return (
      fleet.acceptedTemplate !== null &&
      isDeepStrictEqual(fleet.acceptedTemplate, live.template) &&
      fleet.templateGeneration >= live.templateGeneration &&
      fleet.templateGeneration <= live.templateGeneration + 1 &&
      live.desired >= fleet.min &&
      live.desired <= fleet.max &&
      live.min <= live.desired &&
      live.desired <= live.max
    );
  }
  if (
    inventory.deploymentId !== props.deploymentId ||
    !isDeepStrictEqual(props.env, inventory.env) ||
    inventory.initialized !== (props.phase === 'serving') ||
    !isDeepStrictEqual(inventory.active, inventory.initialized ? props.release : null) ||
    !compatible(props.host, inventory.ingress) ||
    !!props.egress !== !!inventory.egress ||
    (props.egress && inventory.egress && !compatible(props.egress, inventory.egress))
  )
    throw new Error('Stale fleet, template or active release inventory');
}

function validate(fleet: Fleet, phase: Environment['phase']) {
  const { min, desired, max, acceptedTemplate, templateGeneration } = fleet;
  if (
    ![min, desired, max].every(Number.isSafeInteger) ||
    min < 3 ||
    min > desired ||
    desired >= max
  )
    throw new Error('CAPACITY_INVALID fleet or maintenance headroom');
  if (!/^ami-[0-9a-f]{17}$/.test(fleet.amiId) || fleet.architecture !== 'amd64')
    throw new Error('Expected a concrete Ubuntu amd64 image');
  if (
    Boolean(acceptedTemplate) !== (phase === 'serving') ||
    !Number.isSafeInteger(templateGeneration) ||
    templateGeneration < 1 ||
    (acceptedTemplate &&
      (!/^lt-[a-f0-9]{8,17}$/.test(acceptedTemplate.id) ||
        !Number.isSafeInteger(acceptedTemplate.version) ||
        acceptedTemplate.version < 1))
  ) {
    throw new Error(
      'Expected an accepted numeric template version and valid generation for the fleet phase',
    );
  }
}

export type FleetBindings = { network: Networking; store: Storage; access: Permissions };
type FleetName = 'ingress' | 'egress' | 'replay';

export function launchTemplate(
  scope: Stack,
  props: Environment,
  bindings: FleetBindings,
  name: FleetName,
  fleet: Fleet,
) {
  validate(fleet, props.phase);
  const { network, access, store } = bindings;
  const group = network.groups[name];
  if (!group) throw new Error('Missing role-specific host security group');
  const { prefix, bucket } = names(props);
  const { deploymentId, bootstrap } = props;
  const role =
    name === 'replay'
      ? 'wal-replay'
      : name === 'egress'
        ? 'msk-egress'
        : props.egress
          ? 'msk-ingress'
          : 'ebs-ingress';
  const profile = name === 'ingress' ? access.ingress.profile : access.secondary.profile;
  const tags = [
    { key: 'DeploymentId', value: deploymentId },
    { key: 'Fleet', value: name },
  ];
  const volumeKey = store.keys.volume.attrArn;
  const root = {
    deviceName: rootDisk.deviceName,
    ebs: {
      encrypted: true,
      kmsKeyId: volumeKey,
      volumeType: 'gp3',
      volumeSize: rootDisk.size,
      iops: rootDisk.iops,
      throughput: rootDisk.throughput,
      deleteOnTermination: true,
    },
  };
  const template = new ec2.CfnLaunchTemplate(scope, name + 'Template', {
    launchTemplateName: prefix + '-' + name,
    launchTemplateData: {
      imageId: fleet.amiId,
      instanceType: fleet.instanceType,
      iamInstanceProfile: { arn: profile.attrArn },
      metadataOptions: {
        httpEndpoint: 'enabled',
        httpTokens: 'required',
        httpPutResponseHopLimit: 1,
        instanceMetadataTags: 'disabled',
      },
      monitoring: { enabled: true },
      networkInterfaces: [
        { deviceIndex: 0, associatePublicIpAddress: false, groups: [group.securityGroupId] },
      ],
      blockDeviceMappings: [
        root,
        ...(role === 'ebs-ingress' ? [walMapping(props.buffer, volumeKey)] : []),
      ],
      tagSpecifications: [
        { resourceType: 'volume', tags },
        {
          resourceType: 'instance',
          tags: [
            ...tags,
            { key: 'HostRole', value: role },
            { key: 'TemplateGeneration', value: String(fleet.templateGeneration) },
          ],
        },
      ],
      ...(bootstrap
        ? {
            userData: Fn.base64(
              renderBootstrap({
                ...bootstrap,
                role,
                deploymentId,
                bucket,
                region: props.env.region,
              }),
            ),
          }
        : {}),
    },
  });
  template.applyRemovalPolicy(RemovalPolicy.RETAIN);
  new CfnOutput(scope, name + 'TemplateId', { value: template.ref });
  new CfnOutput(scope, name + 'CandidateVersion', { value: template.attrLatestVersionNumber });
  return template;
}

export function fleetResources(
  scope: Stack,
  props: Environment,
  bindings: FleetBindings,
  name: 'ingress' | 'egress',
  fleet: Fleet,
) {
  const template = launchTemplate(scope, props, bindings, name, fleet);
  const { prefix } = names(props);
  const hookPrefix = name === 'ingress' ? prefix : prefix + '-egress';
  const live = props.phase === 'serving';
  const group = new asg.CfnAutoScalingGroup(scope, name + 'Group', {
    autoScalingGroupName: prefix + '-' + name,
    minSize: live ? String(fleet.min) : '0',
    maxSize: String(fleet.max),
    ...(!live ? { desiredCapacity: '0' } : {}),
    // Only an empty, zero-minimum group may reference the physical candidate's first numeric version.
    launchTemplate: fleet.acceptedTemplate
      ? {
          launchTemplateId: fleet.acceptedTemplate.id,
          version: String(fleet.acceptedTemplate.version),
        }
      : { launchTemplateId: template.ref, version: template.attrLatestVersionNumber },
    vpcZoneIdentifier: bindings.network.app.map((subnet) => subnet.subnetId),
    ...(name === 'ingress'
      ? { targetGroupArns: bindings.network.targets.map((target) => target.ref) }
      : {}),
    healthCheckType: name === 'ingress' ? 'ELB' : 'EC2',
    healthCheckGracePeriod: 300,
    defaultInstanceWarmup: 300,
    metricsCollection: [{ granularity: '1Minute' }],
    notificationConfigurations: [
      {
        topicArn: props.alarmTopicArn,
        notificationTypes: [
          'autoscaling:EC2_INSTANCE_LAUNCH',
          'autoscaling:EC2_INSTANCE_LAUNCH_ERROR',
          'autoscaling:EC2_INSTANCE_TERMINATE',
          'autoscaling:EC2_INSTANCE_TERMINATE_ERROR',
        ],
      },
    ],
    availabilityZoneDistribution: { capacityDistributionStrategy: 'balanced-best-effort' },
    lifecycleHookSpecificationList: (
      [
        ['launch', 'autoscaling:EC2_INSTANCE_LAUNCHING'],
        ['terminate', 'autoscaling:EC2_INSTANCE_TERMINATING'],
      ] as const
    ).map(([kind, transition]) => ({
      lifecycleHookName: hookPrefix + '-' + kind,
      lifecycleTransition: transition,
      heartbeatTimeout: 300,
      defaultResult: 'ABANDON',
    })),
    instanceLifecyclePolicy: { retentionTriggers: { terminateHookAbandon: 'retain' } },
    tags: [
      { key: 'DeploymentId', value: props.deploymentId, propagateAtLaunch: true },
      { key: 'Fleet', value: name, propagateAtLaunch: true },
    ],
  });
  new CfnOutput(scope, name + 'GroupName', { value: group.ref });
  const scaleOut = live
    ? new asg.CfnScalingPolicy(scope, name + 'ScaleOut', {
        autoScalingGroupName: group.ref,
        policyType: 'StepScaling',
        adjustmentType: 'ChangeInCapacity',
        stepAdjustments: [{ metricIntervalLowerBound: 0, scalingAdjustment: 1 }],
        estimatedInstanceWarmup: 300,
      })
    : undefined;
  return { template, group, scaleOut };
}
