import { App } from 'aws-cdk-lib';
import { Match, Template } from 'aws-cdk-lib/assertions';
import { describe, expect, it } from 'vitest';
import { syntheticEnvironment } from './synthetic.js';
import { verifyFleetChange } from '../../lib/constructs/fleet.js';
import { createCollectorStacks } from '../../lib/stacks/index.js';
import type { Environment } from '../../lib/types.js';
import { prepared, inventory } from './fixture.js';

function collector(props: Environment) {
  const stacks = createCollectorStacks(new App({ autoSynth: false }), 'Example', props);
  return Template.fromStack(stacks.collector);
}

function protections(template: Template) {
  const groups = Object.values(template.findResources('AWS::AutoScaling::AutoScalingGroup')) as {
    Properties: {
      LifecycleHookSpecificationList?: { DefaultResult: string; HeartbeatTimeout: number }[];
    };
  }[];
  if (
    !groups.length ||
    groups.some(
      (group) =>
        group.Properties.LifecycleHookSpecificationList?.length !== 2 ||
        group.Properties.LifecycleHookSpecificationList.some(
          (hook) => hook.DefaultResult !== 'ABANDON' || hook.HeartbeatTimeout !== 300,
        ),
    )
  )
    throw new Error('Missing fail-safe lifecycle hook');
}

describe.each(['ebs', 'msk'] as const)('%s protected fleets', (mode) => {
  it.each(['foundations', 'empty'] as const)(
    'keeps %s at zero, with no autonomous launches',
    (phase) => {
      const props = phase === 'foundations' ? syntheticEnvironment(mode) : prepared(mode, phase);
      const template = collector(props);
      template.resourceCountIs('AWS::AutoScaling::AutoScalingGroup', mode === 'ebs' ? 1 : 2);
      template.allResourcesProperties('AWS::AutoScaling::AutoScalingGroup', {
        MinSize: '0',
        DesiredCapacity: '0',
        InstanceLifecyclePolicy: { RetentionTriggers: { TerminateHookAbandon: 'retain' } },
        VPCZoneIdentifier: [Match.anyValue(), Match.anyValue(), Match.anyValue()],
      });
      template.resourceCountIs('AWS::AutoScaling::ScalingPolicy', 0);
      protections(template);
      const damaged = structuredClone(template.toJSON()) as {
        Resources: Record<string, { Properties: { LifecycleHookSpecificationList?: unknown } }>;
      };
      delete damaged.Resources['ingressGroup']!.Properties.LifecycleHookSpecificationList;
      expect(() => protections(Template.fromJSON(damaged))).toThrow(/hook/);
    },
  );

  it('pins each accepted version while keeping serving desired capacity under runtime control', () => {
    const props = prepared(mode, 'serving', 'import');
    const template = collector(props);
    template.resourceCountIs('AWS::EC2::LaunchTemplate', 2);
    template.resourceCountIs('AWS::AutoScaling::ScalingPolicy', mode === 'ebs' ? 1 : 2);
    template.allResourcesProperties('AWS::EC2::LaunchTemplate', {
      LaunchTemplateData: {
        ImageId: props.host.amiId,
        BlockDeviceMappings: Match.arrayWith([
          Match.objectLike({
            DeviceName: '/dev/sda1',
            Ebs: {
              VolumeType: 'gp3',
              Encrypted: true,
              DeleteOnTermination: true,
              VolumeSize: 32,
              Iops: 3000,
              Throughput: 125,
              KmsKeyId: Match.anyValue(),
            },
          }),
        ]),
        IamInstanceProfile: { Arn: Match.anyValue() },
        MetadataOptions: {
          HttpEndpoint: 'enabled',
          HttpTokens: 'required',
          HttpPutResponseHopLimit: 1,
          InstanceMetadataTags: 'disabled',
        },
        NetworkInterfaces: [
          { DeviceIndex: 0, AssociatePublicIpAddress: false, Groups: [Match.anyValue()] },
        ],
        Monitoring: { Enabled: true },
      },
    });
    template.hasResourceProperties('AWS::AutoScaling::AutoScalingGroup', {
      AutoScalingGroupName: 'otel-example-ingress',
      MinSize: '3',
      MaxSize: '6',
      DesiredCapacity: Match.absent(),
      LaunchTemplate: { LaunchTemplateId: props.host.acceptedTemplate!.id, Version: '11' },
      TargetGroupARNs: [Match.anyValue(), Match.anyValue()],
    });
    if (props.egress)
      template.hasResourceProperties('AWS::AutoScaling::AutoScalingGroup', {
        AutoScalingGroupName: 'otel-example-egress',
        MaxSize: '9',
        DesiredCapacity: Match.absent(),
        LaunchTemplate: { LaunchTemplateId: props.egress.acceptedTemplate!.id, Version: '9' },
        TargetGroupARNs: Match.absent(),
      });
    const definitions = JSON.stringify(template.findResources('AWS::EC2::LaunchTemplate'));
    expect(definitions).not.toContain('r0041');
    expect(definitions).not.toContain('AllowWalGrowth');
    expect(definitions).not.toContain('StorageRole');
    expect(definitions).not.toContain('secretsmanager');
    const count = definitions.match(/"DeleteOnTermination":false/g)?.length ?? 0;
    expect(count).toBe(mode === 'ebs' ? 1 : 0);
    if (mode === 'ebs') {
      template.hasResourceProperties('AWS::EC2::LaunchTemplate', {
        LaunchTemplateData: {
          BlockDeviceMappings: [
            { DeviceName: '/dev/sda1', Ebs: { Encrypted: true, DeleteOnTermination: true } },
            {
              DeviceName: '/dev/sdf',
              Ebs: {
                VolumeType: 'gp3',
                VolumeSize: 343,
                Iops: 3000,
                Throughput: 125,
                Encrypted: true,
                DeleteOnTermination: false,
              },
            },
          ],
        },
      });
      expect(definitions).toContain('wal-replay');
    }
  });

  it('leaves templates unchanged after an SSM promotion and detects stale native refresh inputs', () => {
    const props = prepared(mode, 'serving');
    const before = collector(props).findResources('AWS::EC2::LaunchTemplate');
    const observed = inventory(props);
    props.release = {
      revision: 'r0042',
      manifestKey: 'releases/r0042/manifest.json',
      versionId: 'fixture-b',
      sha256: 'c'.repeat(64),
    };
    expect(() => verifyFleetChange(props, observed)).toThrow(/stale/i);
    observed.active = props.release;
    expect(() => verifyFleetChange(props, observed)).not.toThrow();
    expect(collector(props).findResources('AWS::EC2::LaunchTemplate')).toEqual(before);
    props.host.templateGeneration++;
    expect(collector(props).findResources('AWS::EC2::LaunchTemplate')).not.toEqual(before);
    observed.ingress.template = { ...observed.ingress.template!, version: 12 };
    expect(() => verifyFleetChange(props, observed)).toThrow(/stale/i);
    props.host.acceptedTemplate = observed.ingress.template;
    expect(() => verifyFleetChange(props, observed)).not.toThrow();
    props.phase = 'empty';
    expect(() => verifyFleetChange(props, observed)).toThrow(/stale/i);
  });

  it('rejects missing accepted templates and missing surge headroom', () => {
    const props = prepared(mode, 'serving');
    props.host.acceptedTemplate = null;
    expect(() => collector(props)).toThrow(/template/i);
    const noSurge = prepared(mode, 'serving');
    noSurge.host.max = noSurge.host.desired;
    expect(() => collector(noSurge)).toThrow(/CAPACITY_INVALID/);
  });
});
