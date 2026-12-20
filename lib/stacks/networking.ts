import { privateIngress } from '../constructs/ingress.js';
import { aws_ec2 as ec2, aws_iam as iam, aws_logs as logs, Fn, Stack } from 'aws-cdk-lib';
import type { Environment } from '../types.js';
import { reviewedException } from '../compliance/index.js';
import { group, connect, endpoints, type Groups } from '../constructs/endpoints.js';
import { selectNetwork } from '../constructs/network.js';
import { names } from '../constructs/names.js';

// The VPC construct reads Stack.availabilityZones even when explicit zones are supplied.
// Resolve the three zones in CloudFormation without a context provider or account lookup.
export class NetworkingStack extends Stack {
  override get availabilityZones(): string[] {
    return [0, 1, 2].map((index) => Fn.select(index, Fn.getAzs(this.region)));
  }
}

function flowLogs(scope: Stack, props: Environment, vpc: ec2.IVpc) {
  const { arn, prefix } = names(props);
  const name = '/otel/' + prefix + '/flows';
  const log = new logs.CfnLogGroup(scope, 'NetworkLog', {
    logGroupName: name,
    retentionInDays: 90,
  });
  const stream = arn('logs', 'log-group:' + name + ':log-stream:*');
  const role = new iam.CfnRole(scope, 'FlowLogRole', {
    assumeRolePolicyDocument: {
      Version: '2012-10-17',
      Statement: [
        {
          Effect: 'Allow',
          Principal: { Service: 'vpc-flow-logs.amazonaws.com' },
          Action: 'sts:AssumeRole',
          Condition: {
            StringEquals: { 'aws:SourceAccount': props.env.account },
            ArnLike: { 'aws:SourceArn': arn('ec2', 'vpc-flow-log/*') },
          },
        },
      ],
    },
    policies: [
      {
        policyName: 'NetworkLogDelivery',
        policyDocument: {
          Version: '2012-10-17',
          Statement: [
            {
              Effect: 'Allow',
              Action: ['logs:CreateLogStream', 'logs:PutLogEvents'],
              Resource: stream,
            },
            {
              Effect: 'Allow',
              Action: 'logs:DescribeLogStreams',
              Resource: arn('logs', 'log-group:' + name),
            },
          ],
        },
      },
    ],
  });
  reviewedException(
    role,
    'IAM5[Resource::' + stream + ']',
    'Flow log streams are named by the VPC service after ENIs are allocated.',
    'Only stream creation and event delivery in this deployment log group, with account and source conditions.',
  );
  new ec2.CfnFlowLog(scope, 'FlowLog', {
    deliverLogsPermissionArn: role.attrArn,
    logGroupName: log.ref,
    resourceId: vpc.vpcId,
    resourceType: 'VPC',
    trafficType: 'ALL',
    maxAggregationInterval: 60,
  });
}

export function networkingResources(scope: Stack, props: Environment) {
  const selection = selectNetwork(scope, props);
  const { vpc } = selection;
  if (!selection.inventory) flowLogs(scope, props, vpc);
  const create = (id: string) => group(scope, vpc, id);
  const groups: Groups = {
    nlb: create('ListenerGroup'),
    ingress: create('IngressGroup'),
    ...(props.egress
      ? {
          egress: create('EgressGroup'),
          observer: create('ObserverGroup'),
          initializer: create('InitializerGroup'),
          broker: create('BrokerGroup'),
        }
      : {
          replay: create('ReplayGroup'),
          marker: create('MarkerGroup'),
          reader: create('JournalReadGroup'),
        }),
  };
  const apiEndpoint = endpoints(scope, props, selection, groups);
  if (groups.broker) {
    // The MSK-managed cluster network is isolated from client IAM/TLS traffic.
    groups.broker.addIngressRule(groups.broker, ec2.Port.allTraffic());
    groups.broker.addEgressRule(groups.broker, ec2.Port.allTraffic());
    for (const client of [groups.ingress, groups.egress, groups.observer, groups.initializer]) {
      if (client) connect(client, groups.broker, 9098);
    }
  }
  for (const route of props.routes) {
    const peers = [
      ...route.allowedCidrs.map((cidr) => ec2.Peer.ipv4(cidr)),
      ...route.targetSecurityGroupIds.map((id) => ec2.Peer.securityGroupId(id)),
    ];
    for (const peer of peers) {
      for (const writer of groups.egress ? [groups.egress] : [groups.ingress, groups.replay]) {
        writer?.addEgressRule(peer, ec2.Port.tcp(route.port));
      }
      if (route.role === 'main') groups.marker?.addEgressRule(peer, ec2.Port.tcp(8443));
    }
  }
  return { ...selection, groups, apiEndpoint, ...privateIngress(scope, props, selection, groups) };
}

export type Networking = ReturnType<typeof networkingResources>;
