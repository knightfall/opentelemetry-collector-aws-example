import { App } from 'aws-cdk-lib';
import { Match, Template } from 'aws-cdk-lib/assertions';
import { describe, expect, it } from 'vitest';
import { syntheticEnvironment } from './synthetic.js';
import { createCollectorStacks } from '../../lib/stacks/index.js';

describe.each(['ebs', 'msk'] as const)('%s TLS passthrough', (mode) => {
  it.each(['create', 'import'] as const)('attaches one private NLB to %s networking', (kind) => {
    const props = syntheticEnvironment(mode, kind);
    const { networking } = createCollectorStacks(new App({ autoSynth: false }), 'Example', props);
    const template = Template.fromStack(networking);
    template.resourceCountIs('AWS::ElasticLoadBalancingV2::LoadBalancer', 1);
    template.hasResourceProperties('AWS::ElasticLoadBalancingV2::LoadBalancer', {
      Type: 'network',
      Scheme: 'internal',
      SecurityGroups: [Match.anyValue()],
      Subnets: [Match.anyValue(), Match.anyValue(), Match.anyValue()],
      LoadBalancerAttributes: Match.arrayWith([
        { Key: 'load_balancing.cross_zone.enabled', Value: 'true' },
      ]),
    });
    template.resourceCountIs('AWS::ElasticLoadBalancingV2::Listener', 2);
    template.resourceCountIs('AWS::ElasticLoadBalancingV2::TargetGroup', 2);
    for (const port of [4317, 4318]) {
      const [target] = Object.keys(
        template.findResources('AWS::ElasticLoadBalancingV2::TargetGroup', {
          Properties: { Port: port },
        }),
      );
      expect(target).toBeDefined();
      template.hasResourceProperties('AWS::ElasticLoadBalancingV2::Listener', {
        Port: port,
        Protocol: 'TCP',
        Certificates: Match.absent(),
        DefaultActions: [{ Type: 'forward', TargetGroupArn: { Ref: target } }],
      });
      template.hasResourceProperties('AWS::ElasticLoadBalancingV2::TargetGroup', {
        Port: port,
        Protocol: 'TCP',
        TargetType: 'instance',
        Targets: Match.absent(),
        HealthCheckProtocol: 'HTTP',
        HealthCheckPort: '13134',
        HealthCheckPath: '/readyz',
        HealthCheckIntervalSeconds: 10,
        HealthyThresholdCount: 3,
        UnhealthyThresholdCount: 3,
        TargetGroupAttributes: Match.arrayWith([
          { Key: 'deregistration_delay.timeout_seconds', Value: '180' },
          { Key: 'deregistration_delay.connection_termination.enabled', Value: 'true' },
        ]),
      });
    }
    const probes = template.findResources('AWS::EC2::SecurityGroupIngress', {
      Properties: { FromPort: 13134 },
    });
    expect(Object.values(probes)).toEqual([
      expect.objectContaining({
        Properties: expect.objectContaining({
          SourceSecurityGroupId: {
            'Fn::GetAtt': [expect.stringMatching(/^ListenerGroup/), 'GroupId'],
          },
          GroupId: { 'Fn::GetAtt': [expect.stringMatching(/^IngressGroup/), 'GroupId'] },
        }),
      }),
    ]);
    template.hasResourceProperties('AWS::Route53::RecordSet', {
      Type: 'A',
      Name: props.listener.fqdn,
      HostedZoneId: props.listener.zoneId,
      AliasTarget: { DNSName: { 'Fn::GetAtt': ['LoadBalancer', 'DNSName'] } },
    });
    expect(JSON.stringify(template.toJSON())).not.toContain('AWS::AutoScaling');
  });
});
