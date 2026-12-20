import { failureRoutes } from '../constructs/failure-routes.js';
import { RemovalPolicy, aws_iam as iam, aws_ssm as ssm, type Stack } from 'aws-cdk-lib';
import { documents } from '../../scripts/ssm/documents.js';
import { reviewedException } from '../compliance/index.js';
import { dispositionApi } from '../constructs/dispositions.js';
import { installHandlers, type AutomationBindings } from '../constructs/durable.js';
import { names } from '../constructs/names.js';
import type { Environment } from '../types.js';

/** Only Automation can bind both the replay template and its execution role without a dependency cycle. */
function bindReplay(scope: Stack, props: Environment, bindings: AutomationBindings) {
  const { recovery } = bindings.fleets;
  const group = bindings.network.groups.replay;
  if (!recovery || !group) throw new Error('Expected isolated replay resources');
  const { arn, partition, prefix } = names(props);
  const template = arn('ec2', 'launch-template/' + recovery.ref);
  const subnets = bindings.network.app.map((subnet) => arn('ec2', 'subnet/' + subnet.subnetId));
  const tagged = ['instance/*', 'volume/*'].map((resource) => arn('ec2', resource));
  const eni = arn('ec2', 'network-interface/*');
  // Keep the aggregate inline policy size below the IAM role quota as account-specific ARNs expand.
  const policy = new iam.CfnManagedPolicy(scope, 'RunReplayHost', {
    roles: [bindings.access.execution('recoverWalVolume').ref],
    description: 'Run the isolated replay template for the assigned recovery workflow',
    policyDocument: {
      Version: '2012-10-17',
      Statement: [
        {
          Effect: 'Allow',
          Action: 'ec2:RunInstances',
          Resource: [
            template,
            ...subnets,
            arn('ec2', 'security-group/' + group.securityGroupId),
            'arn:' + partition + ':ec2:' + props.env.region + '::image/' + props.host.amiId,
          ],
          Condition: { ArnEquals: { 'ec2:LaunchTemplate': template } },
        },
        {
          Effect: 'Allow',
          Action: 'ec2:RunInstances',
          Resource: tagged,
          Condition: {
            ArnEquals: { 'ec2:LaunchTemplate': template },
            StringEquals: {
              'aws:RequestTag/DeploymentId': props.deploymentId,
              'aws:RequestTag/Fleet': 'replay',
            },
          },
        },
        {
          Effect: 'Allow',
          Action: 'ec2:RunInstances',
          Resource: [eni],
          Condition: {
            ArnEquals: { 'ec2:LaunchTemplate': template, 'ec2:Subnet': subnets },
          },
        },
        {
          Effect: 'Deny',
          Action: 'ec2:RunInstances',
          Resource: tagged[0],
          Condition: {
            ArnNotEquals: {
              'ec2:InstanceProfile': arn('iam', 'instance-profile/' + prefix + '-replay'),
            },
          },
        },
      ],
    },
  });
  for (const resource of [...tagged, eni])
    reviewedException(
      policy,
      'IAM5[Resource::' + resource + ']',
      'A new replay host, encrypted root and private ENI do not have identities before RunInstances.',
      'Pin the dedicated template, profile, image, subnet and group. Require deployment and replay tags on instance and volume.',
    );
}

export function automationResources(
  scope: Stack,
  props: Environment,
  bindings: AutomationBindings,
) {
  for (const [verb, document] of Object.entries(documents(props.deploymentId))) {
    // The digest is in the logical ID. Reusing an existing physical name with altered content must fail.
    const resource = new ssm.CfnDocument(scope, verb + 'Document' + document.sha256.slice(0, 16), {
      documentType: 'Command',
      documentFormat: 'JSON',
      name: document.name,
      content: document.content,
      updateMethod: 'Replace',
      versionName: document.sha256,
    });
    resource.applyRemovalPolicy(RemovalPolicy.RETAIN);
  }
  const api = props.egress ? dispositionApi(scope, props, bindings) : undefined;
  const alias = installHandlers(scope, props, bindings, api?.host);
  if (api) api.integrate(alias('dispositions'));
  else bindReplay(scope, props, bindings);
  failureRoutes(scope, props, bindings, alias);
  return alias;
}
