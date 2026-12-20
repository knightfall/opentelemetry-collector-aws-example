import { reviewedException } from '../compliance/index.js';
import {
  aws_ec2 as ec2,
  aws_elasticloadbalancingv2 as elb,
  aws_route53 as route53,
  type Stack,
} from 'aws-cdk-lib';
import type { Environment } from '../types.js';
import { connect, type Groups } from './endpoints.js';
import type { Selection } from './network.js';

export function privateIngress(
  scope: Stack,
  props: Environment,
  selection: Selection,
  groups: Groups,
) {
  const { listener } = props;
  const lb = new elb.CfnLoadBalancer(scope, 'LoadBalancer', {
    scheme: 'internal',
    type: 'network',
    securityGroups: [groups.nlb.securityGroupId],
    subnets: selection.app.map((subnet) => subnet.subnetId),
    loadBalancerAttributes: [{ key: 'load_balancing.cross_zone.enabled', value: 'true' }],
  });
  reviewedException(
    lb,
    'ELB2',
    'Both NLB listeners pass through TCP. TLS session logs require TLS termination on the NLB.',
    'Private source allowlists, VPC flow records and per-listener CloudWatch target health cover the traffic path.',
  );
  const sources = [
    ...listener.allowedCidrs.map((cidr) => ec2.Peer.ipv4(cidr)),
    ...listener.allowedSecurityGroupIds.map((id) => ec2.Peer.securityGroupId(id)),
  ];
  connect(groups.nlb, groups.ingress, 13134);
  const targets = ([4317, 4318] as const).map((port) => {
    for (const source of sources) groups.nlb.addIngressRule(source, ec2.Port.tcp(port));
    connect(groups.nlb, groups.ingress, port);
    const target = new elb.CfnTargetGroup(scope, 'Target' + port, {
      vpcId: selection.vpc.vpcId,
      port,
      protocol: 'TCP',
      targetType: 'instance',
      healthCheckProtocol: 'HTTP',
      healthCheckPort: '13134',
      healthCheckPath: '/readyz',
      healthCheckIntervalSeconds: 10,
      healthyThresholdCount: 3,
      unhealthyThresholdCount: 3,
      targetGroupAttributes: [
        { key: 'deregistration_delay.timeout_seconds', value: '180' },
        { key: 'deregistration_delay.connection_termination.enabled', value: 'true' },
      ],
    });
    new elb.CfnListener(scope, 'Listener' + port, {
      loadBalancerArn: lb.ref,
      port,
      protocol: 'TCP',
      defaultActions: [{ type: 'forward', targetGroupArn: target.ref }],
    });
    return target;
  });
  new route53.CfnRecordSet(scope, 'PrivateAlias', {
    name: listener.fqdn,
    hostedZoneId: listener.zoneId,
    type: 'A',
    aliasTarget: {
      dnsName: lb.attrDnsName,
      hostedZoneId: lb.attrCanonicalHostedZoneId,
      evaluateTargetHealth: true,
    },
  });
  return { lb, targets };
}
