import { CfnOutput, aws_ec2 as ec2, type Stack } from 'aws-cdk-lib';
import type { Environment } from '../types.js';
import { names } from './names.js';
import { gatewayPrefix, interfaceServices, type Selection } from './network.js';

type Group = ec2.ISecurityGroup;

export type Groups = {
  ingress: Group;
  nlb: Group;
  replay?: Group;
  marker?: Group;
  reader?: Group;
  egress?: Group;
  broker?: Group;
  observer?: Group;
  initializer?: Group;
};

export function group(scope: Stack, vpc: ec2.IVpc, id: string) {
  return new ec2.SecurityGroup(scope, id, {
    vpc,
    description: 'Collector ' + id,
    allowAllOutbound: false,
    disableInlineRules: true,
  });
}

export function connect(source: Group, target: Group, port: number) {
  source.addEgressRule(target, ec2.Port.tcp(port));
  target.addIngressRule(source, ec2.Port.tcp(port));
}

function endpointPolicy(props: Environment, service: string) {
  const { role, arn, table, bucket } = names(props);
  const base = ['ingress', props.egress ? 'egress' : 'replay'];
  function statement(principals: string[], actions: string[], resources = ['*']) {
    return {
      Effect: 'Allow',
      Principal: '*',
      Action: actions,
      Resource: resources,
      Condition: { ArnEquals: { 'aws:PrincipalArn': principals.map(role) } },
    };
  }
  const statements = () => {
    switch (service) {
      case 's3':
        return [
          statement(
            base,
            ['s3:GetObjectVersion'],
            ['bootstrap', 'releases'].map((p) => arn('s3', bucket + '/' + p + '/*')),
          ),
          ...(!props.egress
            ? [statement(['replay'], ['s3:GetObjectVersion'], [arn('s3', bucket + '/recovery/*')])]
            : []),
        ];
      case 'dynamodb':
        return [
          statement(
            [...base, ...(props.egress ? ['initializeOffsets'] : [])],
            ['dynamodb:GetItem'],
            [arn('dynamodb', 'table/' + table)],
          ),
        ];
      case 'secretsmanager':
        return [
          statement(['ingress'], ['secretsmanager:GetSecretValue'], [props.listener.tlsSecretArn]),
          statement(
            props.egress ? ['egress'] : ['ingress', 'replay'],
            ['secretsmanager:GetSecretValue'],
            [
              props.grants.clickhouseSecretArn,
              ...(props.grants.headers ? [props.grants.headers.secretArn] : []),
            ],
          ),
          ...(props.markerVerifier
            ? [
                statement(
                  ['verifyMarkers'],
                  ['secretsmanager:GetSecretValue'],
                  [props.markerVerifier.secretArn],
                ),
              ]
            : []),
        ];
      case 'ssm':
        return [
          statement(base, [
            'ssm:GetParameter',
            'ssm:UpdateInstanceInformation',
            'ssm:DescribeAssociation',
            'ssm:ListInstanceAssociations',
            'ssm:GetDocument',
            'ssm:DescribeDocument',
            'ssm:ListAssociations',
            'ssm:UpdateInstanceAssociationStatus',
          ]),
        ];
      case 'ssmmessages':
        return [
          statement(base, [
            'ssmmessages:CreateControlChannel',
            'ssmmessages:CreateDataChannel',
            'ssmmessages:OpenControlChannel',
            'ssmmessages:OpenDataChannel',
          ]),
        ];
      case 'ec2':
        return [
          statement(base, [
            'ec2:DescribeInstances',
            'ec2:DescribeVolumes',
            'ec2:DescribeVolumesModifications',
          ]),
        ];
      case 'kms':
        return [statement(base, ['kms:Decrypt'])];
      case 'logs':
        return [
          statement(base, ['logs:CreateLogStream', 'logs:PutLogEvents', 'logs:DescribeLogStreams']),
        ];
      case 'monitoring':
        return [statement(base, ['cloudwatch:PutMetricData'])];
      case 'sts':
        return ['ingress', 'egress', 'initializeOffsets'].map((user) =>
          statement(
            [user],
            ['sts:AssumeRole'],
            [role(user === 'initializeOffsets' ? 'offsetSession' : user + 'Broker')],
          ),
        );
      case 'execute-api': {
        if (props.evidence) {
          const api = props.evidence.apiId + '/' + props.evidence.stage;
          return [
            statement(
              ['ingress', 'replay'],
              ['execute-api:Invoke'],
              [arn('execute-api', api + '/POST/journal/events')],
            ),
            statement(
              ['readJournal'],
              ['execute-api:Invoke'],
              [arn('execute-api', api + '/GET/journal/intervals')],
            ),
          ];
        }
        // The mask cannot grant invocation. Automation limits its resource policy to the exact egress role and VPCE.
        return [
          statement(
            ['egress'],
            ['execute-api:Invoke'],
            [arn('execute-api', '*/live/POST/dispositions')],
          ),
        ];
      }
      default:
        throw new Error('Missing endpoint policy');
    }
  };
  return { Version: '2012-10-17', Statement: statements() };
}

export function endpoints(scope: Stack, props: Environment, selection: Selection, groups: Groups) {
  const { vpc, app, inventory } = selection;
  const hosts = [groups.ingress, groups.egress ?? groups.replay];
  const common = (service: string) => ({
    vpcId: vpc.vpcId,
    serviceName: 'com.amazonaws.' + props.env.region + '.' + service,
    policyDocument: endpointPolicy(props, service),
  });
  for (const service of ['s3', 'dynamodb'] as const) {
    if (!inventory) {
      new ec2.CfnVPCEndpoint(scope, service + 'Gateway', {
        ...common(service),
        vpcEndpointType: 'Gateway',
        routeTableIds: app.map((subnet) => subnet.routeTable.routeTableId),
      });
    }
    const list = ec2.Peer.prefixList(gatewayPrefix(scope, selection, service));
    for (const host of hosts) host?.addEgressRule(list, ec2.Port.tcp(443));
    if (service === 'dynamodb') groups.initializer?.addEgressRule(list, ec2.Port.tcp(443));
  }

  let apiId: string | undefined;
  for (const service of interfaceServices(props)) {
    const callers =
      service === 'execute-api'
        ? props.egress
          ? [groups.egress]
          : [...hosts, groups.reader]
        : service === 'secretsmanager'
          ? [...hosts, groups.marker]
          : service === 'sts'
            ? [...hosts, groups.initializer]
            : hosts;
    const existing = inventory?.interfaces[service];
    if (existing) {
      for (const caller of callers)
        caller?.addEgressRule(ec2.Peer.securityGroupId(existing.groupId), ec2.Port.tcp(443));
      if (service === 'execute-api') apiId = existing.id;
      continue;
    }
    const endpointGroup = group(scope, vpc, service + 'EndpointGroup');
    for (const caller of callers) if (caller) connect(caller, endpointGroup, 443);
    const endpoint = new ec2.CfnVPCEndpoint(scope, service + 'Endpoint', {
      ...common(service),
      vpcEndpointType: 'Interface',
      privateDnsEnabled: true,
      subnetIds: app.map((subnet) => subnet.subnetId),
      securityGroupIds: [endpointGroup.securityGroupId],
    });
    if (service === 'execute-api') apiId = endpoint.ref;
  }
  if (!apiId) throw new Error('Missing private API endpoint');
  if (!inventory && props.evidence) new CfnOutput(scope, 'JournalEndpointId', { value: apiId });
  return apiId;
}
