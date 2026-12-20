import {
  RemovalPolicy,
  aws_events as events,
  aws_iam as iam,
  aws_kms as kms,
  aws_lambda as lambda,
  aws_scheduler as scheduler,
  aws_sqs as sqs,
  type Stack,
} from 'aws-cdk-lib';
import type { Environment } from '../types.js';
import type { AliasLookup, AutomationBindings } from './durable.js';
import { handlers, isWorkflow, workflows, type Handler } from './functions.js';
import { names } from './names.js';
import { reviewedException } from '../compliance/index.js';

type Channel = 'delivery' | 'hook' | 'execution';
const keyActions = ['kms:Decrypt', 'kms:GenerateDataKey'];
const policyVersion = '2012-10-17';

function failures(scope: Stack, props: Environment, kind: Channel, sourceRules: string[]) {
  const { arn, prefix } = names(props);
  const queueName = prefix + '-' + kind + '-failures';
  const sources = sourceRules.map((name) => arn('events', 'rule/' + prefix + '-' + name));
  const key = new kms.CfnKey(scope, kind + 'FailureKey', {
    enableKeyRotation: true,
    keyPolicy: {
      Version: policyVersion,
      Statement: [
        { Effect: 'Allow', Principal: { AWS: arn('iam', 'root') }, Action: 'kms:*', Resource: '*' },
        ...(sources.length
          ? [
              {
                Effect: 'Allow',
                Principal: { Service: 'events.amazonaws.com' },
                Action: keyActions,
                Resource: '*',
                Condition: {
                  StringEquals: { 'aws:SourceAccount': props.env.account },
                  ArnEquals: { 'aws:SourceArn': [...sources, arn('sqs', queueName)] },
                },
              },
            ]
          : []),
      ],
    },
  });
  const queue = new sqs.CfnQueue(scope, kind + 'Failures', {
    queueName,
    kmsMasterKeyId: key.attrArn,
    messageRetentionPeriod: 1209600,
    redriveAllowPolicy: { redrivePermission: 'denyAll' },
  });
  const policy = new sqs.CfnQueuePolicy(scope, kind + 'FailuresPolicy', {
    queues: [queue.ref],
    policyDocument: {
      Version: policyVersion,
      Statement: [
        {
          Effect: 'Deny',
          Principal: '*',
          Action: 'sqs:*',
          Resource: queue.attrArn,
          Condition: { Bool: { 'aws:SecureTransport': 'false' } },
        },
        ...(sources.length
          ? [
              {
                Effect: 'Allow',
                Principal: { Service: 'events.amazonaws.com' },
                Action: 'sqs:SendMessage',
                Resource: queue.attrArn,
                Condition: {
                  ArnEquals: { 'aws:SourceArn': sources },
                  StringEquals: { 'aws:SourceAccount': props.env.account },
                },
              },
            ]
          : []),
      ],
    },
  });
  for (const resource of [key, queue, policy]) resource.applyRemovalPolicy(RemovalPolicy.RETAIN);
  reviewedException(
    queue,
    'SQS3',
    'This is a terminal failure queue for ' +
      kind +
      '. Sending failures to another queue can lose the original context.',
    'Fourteen-day encrypted retention, depth and age alarms and mandatory state inspection before a new operation. Automatic redrive is disabled.',
  );
  return { queue, key };
}

type FailureBinding = ReturnType<typeof failures>;

function deliveryAccess(binding: FailureBinding, props: Environment) {
  return [
    { Effect: 'Allow', Action: ['sqs:SendMessage'], Resource: [binding.queue.attrArn] },
    {
      Effect: 'Allow',
      Action: keyActions,
      Resource: [binding.key.attrArn],
      Condition: {
        StringEquals: {
          'kms:ViaService': 'sqs.' + props.env.region + '.amazonaws.com',
        },
      },
    },
  ];
}

function asynchronousFailures(
  scope: Stack,
  props: Environment,
  bindings: AutomationBindings,
  alias: AliasLookup,
  channels: Record<Channel, FailureBinding>,
) {
  const { prefix } = names(props);
  const asyncHandlers = handlers(props).filter(
    (id) => isWorkflow(id) || ['reconciler', 'retention-watchdog', 'hook'].includes(id),
  );
  for (const kind of ['execution', 'hook'] as const) {
    const selected = asyncHandlers.filter((id) =>
      kind === 'hook' ? id === 'hook' : id !== 'hook',
    );
    const policy = new iam.CfnPolicy(scope, kind + 'FailureDelivery', {
      roles: selected.map((id) => bindings.access.execution(id).ref),
      policyName: kind + 'FailureDelivery',
      policyDocument: { Version: policyVersion, Statement: deliveryAccess(channels[kind], props) },
    });
    for (const id of selected) {
      const config = new lambda.CfnEventInvokeConfig(scope, id + 'FailureRoute', {
        functionName: prefix + '-' + id,
        qualifier: 'live',
        maximumEventAgeInSeconds: 300,
        maximumRetryAttempts: isWorkflow(id) ? 0 : 2,
        destinationConfig: { onFailure: { destination: channels[kind].queue.attrArn } },
      });
      config.node.addDependency(alias(id), policy);
    }
  }
  // Hook failures can contain a lifecycle token. The routine inspection role cannot read that queue or key.
  const inspected = [channels.delivery, channels.execution];
  new iam.CfnPolicy(scope, 'InspectFailures', {
    roles: [prefix + '-inspector'],
    policyName: 'InspectFailuresWithoutRedrive',
    policyDocument: {
      Version: policyVersion,
      Statement: [
        {
          Effect: 'Allow',
          Action: ['sqs:ReceiveMessage', 'sqs:GetQueueAttributes', 'sqs:GetQueueUrl'],
          Resource: inspected.map((entry) => entry.queue.attrArn),
        },
        {
          Effect: 'Allow',
          Action: ['kms:Decrypt'],
          Resource: inspected.map((entry) => entry.key.attrArn),
          Condition: {
            StringEquals: { 'kms:ViaService': 'sqs.' + props.env.region + '.amazonaws.com' },
          },
        },
      ],
    },
  });
}

function schedules(scope: Stack, props: Environment, alias: AliasLookup, failures: FailureBinding) {
  const { prefix } = names(props);
  const group = new scheduler.CfnScheduleGroup(scope, 'ReconciliationGroup', {
    name: prefix + '-controllers',
  });
  for (const handler of ['reconciler', 'retention-watchdog'] as const) {
    const fn = alias(handler);
    const role = new iam.CfnRole(scope, handler + 'ScheduleRole', {
      assumeRolePolicyDocument: {
        Version: policyVersion,
        Statement: [
          {
            Effect: 'Allow',
            Principal: { Service: 'scheduler.amazonaws.com' },
            Action: 'sts:AssumeRole',
            Condition: {
              StringEquals: { 'aws:SourceAccount': props.env.account },
              ArnEquals: { 'aws:SourceArn': group.attrArn },
            },
          },
        ],
      },
      policies: [
        {
          policyName: 'InvokeQualifiedSweep',
          policyDocument: {
            Version: policyVersion,
            Statement: [
              { Effect: 'Allow', Action: ['lambda:InvokeFunction'], Resource: [fn.functionArn] },
              ...deliveryAccess(failures, props),
            ],
          },
        },
      ],
    });
    new scheduler.CfnSchedule(scope, handler + 'Schedule', {
      name: prefix + '-' + handler,
      groupName: group.ref,
      state: props.phase === 'foundations' ? 'DISABLED' : 'ENABLED',
      flexibleTimeWindow: { mode: 'OFF' },
      scheduleExpression: 'rate(1 minute)',
      target: {
        arn: fn.functionArn,
        roleArn: role.attrArn,
        input: JSON.stringify({ kind: 'sweep', deploymentId: props.deploymentId }),
        retryPolicy: { maximumRetryAttempts: 2, maximumEventAgeInSeconds: 60 },
        deadLetterConfig: { arn: failures.queue.attrArn },
      },
    });
  }
}

export function failureRoutes(
  scope: Stack,
  props: Environment,
  bindings: AutomationBindings,
  alias: AliasLookup,
) {
  const { prefix, arn } = names(props);
  const channels = {
    hook: failures(scope, props, 'hook', ['lifecycle']),
    delivery: failures(scope, props, 'delivery', [
      'terminal',
      'refresh',
      ...(!props.egress ? ['pressure'] : []),
    ]),
    execution: failures(scope, props, 'execution', []),
  };
  asynchronousFailures(scope, props, bindings, alias, channels);
  schedules(scope, props, alias, channels.delivery);

  function route(
    id: string,
    eventPattern: object,
    targetIds: Handler[],
    deadLetter: FailureBinding,
  ) {
    const rule = new events.CfnRule(scope, id + 'Rule', {
      name: prefix + '-' + id,
      state: props.phase === 'foundations' ? 'DISABLED' : 'ENABLED',
      eventPattern,
      targets: targetIds.map((handler) => ({
        id: handler,
        arn: alias(handler).functionArn,
        deadLetterConfig: { arn: deadLetter.queue.attrArn },
        retryPolicy: { maximumRetryAttempts: 2, maximumEventAgeInSeconds: 120 },
        ...(handler === 'retention-watchdog'
          ? { input: JSON.stringify({ kind: 'sweep', deploymentId: props.deploymentId }) }
          : {}),
      })),
    });
    for (const handler of targetIds) {
      new lambda.CfnPermission(scope, id + handler + 'Event', {
        action: 'lambda:InvokeFunction',
        functionName: alias(handler).functionArn,
        principal: 'events.amazonaws.com',
        sourceArn: rule.attrArn,
        sourceAccount: props.env.account,
      });
    }
  }
  const groups = [prefix + '-ingress', ...(props.egress ? [prefix + '-egress'] : [])];
  const hooks = [prefix, ...(props.egress ? [prefix + '-egress'] : [])].flatMap((name) => [
    name + '-launch',
    name + '-terminate',
  ]);
  route(
    'lifecycle',
    {
      source: ['aws.autoscaling'],
      'detail-type': [
        'EC2 Instance-launch Lifecycle Action',
        'EC2 Instance-terminate Lifecycle Action',
      ],
      detail: { AutoScalingGroupName: groups, LifecycleHookName: hooks },
    },
    ['hook', 'retention-watchdog'],
    channels.hook,
  );
  route(
    'refresh',
    {
      source: ['aws.autoscaling'],
      'detail-type': [{ prefix: 'EC2 Auto Scaling Instance Refresh ' }],
      detail: { AutoScalingGroupName: groups },
    },
    ['retention-watchdog'],
    channels.delivery,
  );
  route(
    'terminal',
    {
      source: ['aws.lambda'],
      'detail-type': ['Durable Execution Status Change'],
      detail: {
        functionArn: workflows(props).map((name) => ({
          prefix: arn('lambda', 'function:' + prefix + '-' + name + ':'),
        })),
        status: ['FAILED', 'TIMED_OUT', 'STOPPED', 'SUCCEEDED'],
      },
    },
    ['reconciler'],
    channels.delivery,
  );
  if (!props.egress)
    route(
      'pressure',
      {
        source: ['aws.cloudwatch'],
        'detail-type': ['CloudWatch Alarm State Change'],
        detail: { alarmName: [{ prefix: prefix + '-wal-' }], state: { value: ['ALARM'] } },
      },
      ['reconciler'],
      channels.delivery,
    );
}
