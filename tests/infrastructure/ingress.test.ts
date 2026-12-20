import { App } from 'aws-cdk-lib';
import { Match, Template } from 'aws-cdk-lib/assertions';
import { describe, expect, it } from 'vitest';
import { syntheticEnvironment } from './synthetic.js';
import { createCollectorStacks } from '../../lib/stacks/index.js';

it.each([{ sources: [] }, { sources: ['0.0.0.0/0'] }, { sources: ['::/0'] }])(
  'refuses a missing or unrestricted listener allowlist $sources',
  ({ sources }) => {
    const props = syntheticEnvironment('ebs');
    props.listener.allowedCidrs = sources;
    props.listener.allowedSecurityGroupIds = [];
    expect(() => createCollectorStacks(new App({ autoSynth: false }), 'Example', props)).toThrow(
      'restricted IPv4 or security group allowlist',
    );
  },
);

describe.each(['ebs', 'msk'] as const)('%s TLS passthrough', (mode) => {
  it.each(['create', 'import'] as const)('attaches one private NLB to %s networking', (kind) => {
    const props = syntheticEnvironment(mode, kind);
    if (kind === 'create') props.listener.allowedSecurityGroupIds = ['sg-0123456789abcdef0'];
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
    // Compare every rule, including its source, so an extra range granting
    // direct intake or management access cannot hide behind a valid rule.
    const groups = template.findResources('AWS::EC2::SecurityGroup') as Record<
      string,
      { Properties: { SecurityGroupIngress?: unknown } }
    >;
    function groupRef(prefix: string) {
      const ids = Object.keys(groups).filter((id) => id.startsWith(prefix));
      expect(ids).toHaveLength(1);
      expect(groups[ids[0]!]!.Properties.SecurityGroupIngress).toBeUndefined();
      return { 'Fn::GetAtt': [ids[0]!, 'GroupId'] };
    }
    const listener = groupRef('ListenerGroup');
    const host = groupRef('IngressGroup');
    template.hasResourceProperties('AWS::ElasticLoadBalancingV2::LoadBalancer', {
      SecurityGroups: [listener],
    });
    const inbound = (group: typeof listener) =>
      Object.values(
        template.findResources('AWS::EC2::SecurityGroupIngress', {
          Properties: { GroupId: group },
        }) as Record<string, { Properties: Record<string, unknown> }>,
      ).map(({ Properties: { Description: _description, ...rule } }) => rule);
    const tcp = (GroupId: typeof listener, port: number) => ({
      GroupId,
      FromPort: port,
      ToPort: port,
      IpProtocol: 'tcp',
    });
    const expected = [4317, 4318].flatMap((port) => [
      ...props.listener.allowedCidrs.map((CidrIp) => ({ ...tcp(listener, port), CidrIp })),
      ...props.listener.allowedSecurityGroupIds.map((SourceSecurityGroupId) => ({
        ...tcp(listener, port),
        SourceSecurityGroupId,
      })),
    ]);
    expect(inbound(listener)).toHaveLength(expected.length);
    expect(inbound(listener)).toEqual(expect.arrayContaining(expected));
    expect(inbound(host)).toHaveLength(3);
    expect(inbound(host)).toEqual(
      expect.arrayContaining(
        [4317, 4318, 13134].map((port) => ({
          ...tcp(host, port),
          SourceSecurityGroupId: listener,
        })),
      ),
    );
    template.hasResourceProperties('AWS::Route53::RecordSet', {
      Type: 'A',
      Name: props.listener.fqdn,
      HostedZoneId: props.listener.zoneId,
      AliasTarget: { DNSName: { 'Fn::GetAtt': ['LoadBalancer', 'DNSName'] } },
    });
    expect(JSON.stringify(template.toJSON())).not.toContain('AWS::AutoScaling');
  });
});
