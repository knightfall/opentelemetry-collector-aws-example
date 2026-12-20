import { CfnParameter, CfnRule, Fn, type Stack, type aws_iam as iam } from 'aws-cdk-lib';
import { brokerAccess } from '../constructs/broker-grants.js';
import { handlers, workflows, type Handler } from '../constructs/functions.js';
import { Grants, trust } from '../constructs/grants.js';
import { hostProfile, objects } from '../constructs/host-grants.js';
import { names } from '../constructs/names.js';
import { recoverySessions } from '../constructs/recovery-grants.js';
import { handlerRole, inspectExecutions } from '../constructs/workflow-grants.js';
import type { Environment } from '../types.js';
import type { Storage } from './storage.js';

function operators(scope: Stack, props: Environment, store: Storage) {
  const { arn, partition } = names(props);
  const writers: { name: string; arn: string }[] = [];
  function assigned(name: string, grants: Grants, readOnly = false) {
    const principal = new CfnParameter(scope, name + 'PrincipalArn', {
      type: 'String',
      allowedPattern: arn('iam', 'role/[A-Za-z0-9+=,.@_/-]{1,512}'),
      description: 'Approved existing role for ' + name + ' in this account',
    });
    if (!readOnly) writers.push({ name, arn: principal.valueAsString });
    grants.role(scope, name, trust({ AWS: principal.valueAsString }));
  }
  const publisher = new Grants(props);
  objects(publisher, store, ['releases', 'bootstrap'], true);
  publisher.invoke(['registerRelease']);
  assigned('publisher', publisher);
  const reviewer = new Grants(props);
  objects(reviewer, store, ['approvals'], true);
  reviewer.invoke(['approveRelease']);
  assigned('reviewer', reviewer);
  const deployer = new Grants(props);
  deployer.invoke(['dispatchDeployment']);
  assigned('deployer', deployer);
  if (!store.msk) {
    const recovery = new Grants(props);
    recovery.invoke(['reconciler']);
    assigned('recoveryOperator', recovery);
  }
  const inventory = new Grants(props);
  inventory.invoke(['configureInventory']);
  assigned('inventoryAdmin', inventory);
  new CfnRule(scope, 'SeparateChangeAuthorities', {
    assertions: writers.flatMap((writer, index) =>
      writers.slice(index + 1).map((other) => ({
        assert: Fn.conditionNot(Fn.conditionEquals(writer.arn, other.arn)),
        assertDescription: writer.name + ' and ' + other.name + ' require separate trusted roles',
      })),
    ),
  });

  const inspector = new Grants(props);
  inspector.regional(
    [
      'ec2:DescribeImages',
      'ec2:DescribeInstances',
      ...(!store.msk ? ['ec2:DescribeVolumes', 'ec2:DescribeVolumesModifications'] : []),
      'elasticloadbalancing:DescribeTargetHealth',
      'autoscaling:DescribeAutoScalingGroups',
      'cloudwatch:DescribeAlarms',
      'cloudwatch:GetMetricData',
    ],
    'AMI, ASG, host and monitoring discovery precede selection of specific resource IDs.',
  );
  inspectExecutions(inspector, workflows(props));
  inspector.allow(
    ['ssm:GetParameter'],
    [
      arn('ssm', 'parameter' + names(props).active),
      'arn:' +
        partition +
        ':ssm:' +
        props.env.region +
        '::parameter/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id',
    ],
  );
  inspector.ledger(
    store.control.attrArn,
    ['DEPLOY#' + props.deploymentId, 'OP#' + props.deploymentId + '#*'],
    ['GetItem', 'Query'],
  );
  inspector.ledger(store.control.attrArn, ['RELEASE#' + props.deploymentId], ['GetItem']);
  assigned('inspector', inspector, true);
  if (store.msk) {
    const readiness = new Grants(props);
    readiness.allow(
      ['kafka:GetBootstrapBrokers', 'kafka:DescribeClusterV2', 'kafka-cluster:Connect'],
      [store.msk.cluster.attrArn],
    );
    readiness.allow(
      // MSK topic control-plane lookups also authorize these data-plane metadata actions.
      [
        'kafka:DescribeTopic',
        'kafka-cluster:DescribeTopic',
        'kafka-cluster:DescribeTopicDynamicConfiguration',
      ],
      store.msk.topics.map((topic) => topic.attrTopicArn),
    );
    assigned('storageReadiness', readiness, true);
  }
  if (!props.liveCi) return;
  const { providerArn, repository, environment } = props.liveCi;
  if (
    providerArn !== arn('iam', 'oidc-provider/token.actions.githubusercontent.com') ||
    !/^[a-zA-Z0-9_.-]+\/[a-zA-Z0-9_.-]+$/.test(repository) ||
    !/^[a-zA-Z0-9_.-]+$/.test(environment)
  )
    throw new Error('Invalid OIDC provider, repository or protected environment');
  const ci = new Grants(props);
  ci.invoke(['configureInventory']);
  ci.allow(
    ['sts:AssumeRole'],
    ['deploy-role', 'file-publishing-role'].map((name) =>
      arn('iam', 'role/cdk-hnb659fds-' + name + '-' + props.env.account + '-' + props.env.region),
    ),
  );
  ci.role(scope, 'liveCi', {
    Effect: 'Allow',
    Action: 'sts:AssumeRoleWithWebIdentity',
    Principal: { Federated: providerArn },
    Condition: {
      StringEquals: {
        'token.actions.githubusercontent.com:aud': 'sts.amazonaws.com',
        'token.actions.githubusercontent.com:sub':
          'repo:' + repository + ':environment:' + environment,
      },
    },
  });
}

export function permissionsResources(scope: Stack, props: Environment, store: Storage) {
  operators(scope, props, store);
  const ingress = hostProfile(scope, props, store, 'ingress');
  const secondary = hostProfile(scope, props, store, store.msk ? 'egress' : 'replay');
  const handlersById = new Map<Handler, iam.CfnRole>();
  for (const id of handlers(props)) handlersById.set(id, handlerRole(scope, props, store, id));
  function execution(id: Handler) {
    const role = handlersById.get(id);
    if (!role) throw new Error('Handler missing for this deployment mode');
    return role;
  }
  if (store.msk) {
    for (const [name, principal, kind] of [
      ['ingressBroker', ingress.role, 'producer'],
      ['egressBroker', secondary.role, 'consumer'],
      ['offsetSession', execution('initializeOffsets'), 'initializer'],
    ] as const) {
      const grants = new Grants(props);
      brokerAccess(grants, store, kind);
      grants.role(scope, name, trust({ AWS: principal.attrArn }));
    }
  } else {
    recoverySessions(
      scope,
      props,
      store,
      execution('recoverWalVolume').attrArn,
      execution('refreshCollectors').attrArn,
    );
  }
  return { ingress, secondary, execution };
}

export type Permissions = ReturnType<typeof permissionsResources>;
