import { App } from 'aws-cdk-lib';
import { Match, Template } from 'aws-cdk-lib/assertions';
import { describe, expect, it } from 'vitest';
import { createCollectorStacks } from '../../lib/stacks/index.js';
import { syntheticEnvironment } from './synthetic.js';
import { prepared } from './fixture.js';

type Rule = {
  Properties: {
    State: string;
    EventPattern: { source: string[]; detail?: Record<string, unknown> };
    Targets: {
      Arn: unknown;
      DeadLetterConfig: { Arn: unknown };
      RetryPolicy: { MaximumRetryAttempts: number };
      Input?: string;
    }[];
  };
};
function requireAliases(rules: Rule[]) {
  if (
    !rules.length ||
    rules.some(({ Properties }) =>
      Properties.Targets.some(
        (target) =>
          !JSON.stringify(target.Arn).includes('Alias') &&
          !JSON.stringify(target.Arn).includes(':live'),
      ),
    )
  )
    throw new Error('Unqualified target');
}

describe.each(['ebs', 'msk'] as const)('%s bounded failure handling', (mode) => {
  it('isolates delivery, hook and asynchronous failure routes and alarms', () => {
    const props = prepared(mode, 'serving');
    const stacks = createCollectorStacks(new App({ autoSynth: false }), 'Example', props);
    const template = Template.fromStack(stacks.automation);
    const alarms = Template.fromStack(stacks.monitoring);
    template.resourceCountIs('AWS::SQS::Queue', 3);
    template.hasResourceProperties('AWS::KMS::Key', {
      KeyPolicy: {
        Statement: Match.arrayWith([
          Match.objectLike({
            Principal: { Service: 'events.amazonaws.com' },
            Condition: {
              StringEquals: { 'aws:SourceAccount': props.env.account },
              ArnEquals: {
                'aws:SourceArn': Match.arrayWith([
                  Match.stringLikeRegexp('rule/otel-example-lifecycle$'),
                ]),
              },
            },
          }),
        ]),
      },
    });
    template.allResourcesProperties('AWS::SQS::Queue', {
      KmsMasterKeyId: Match.anyValue(),
      MessageRetentionPeriod: 1209600,
      RedrivePolicy: Match.absent(),
      RedriveAllowPolicy: { redrivePermission: 'denyAll' },
    });
    for (const kind of ['hook', 'execution', 'delivery']) {
      const queue = 'otel-example-' + kind + '-failures';
      template.hasResourceProperties('AWS::SQS::Queue', { QueueName: queue });
      for (const metric of [
        'ApproximateNumberOfMessagesVisible',
        'ApproximateAgeOfOldestMessage',
      ]) {
        alarms.hasResourceProperties('AWS::CloudWatch::Alarm', {
          MetricName: metric,
          Namespace: 'AWS/SQS',
          Dimensions: [{ Name: 'QueueName', Value: queue }],
          AlarmActions: [props.alarmTopicArn],
          EvaluationPeriods: 1,
        });
      }
    }
    template.resourceCountIs('AWS::Lambda::EventSourceMapping', 0);
    const policies = template.findResources('AWS::IAM::Policy') as Record<
      string,
      { Properties: { PolicyName: string; PolicyDocument: unknown } }
    >;
    const inspection = Object.values(policies).find(
      (p) => p.Properties.PolicyName === 'InspectFailuresWithoutRedrive',
    );
    const access = JSON.stringify(inspection?.Properties.PolicyDocument);
    expect(access).toContain('sqs:ReceiveMessage');
    expect(access).toContain('executionFailures');
    expect(access).toContain('deliveryFailures');
    expect(access).not.toMatch(/hookFailure|sqs:(?:Delete|Start|Purge|Send)/);
    for (const name of Object.keys(stacks.outputs.workflowAliases)) {
      for (const metric of [
        'DurableExecutionFailed',
        'DurableExecutionStopped',
        'DurableExecutionTimedOut',
        'DestinationDeliveryFailures',
      ]) {
        alarms.hasResourceProperties('AWS::CloudWatch::Alarm', {
          Namespace: 'AWS/Lambda',
          MetricName: metric,
          Dimensions: [{ Name: 'FunctionName', Value: 'otel-example-' + name }],
          AlarmActions: [props.alarmTopicArn],
          EvaluationPeriods: 1,
        });
      }
    }
    alarms.hasResourceProperties('AWS::CloudWatch::Alarm', {
      Namespace: 'AWS/Scheduler',
      MetricName: 'InvocationsFailedToBeSentToDeadLetterCount',
      Dimensions: [{ Name: 'ScheduleGroup', Value: 'otel-example-controllers' }],
    });
    const rules = Object.values(template.findResources('AWS::Events::Rule')) as Rule[];
    requireAliases(rules);
    for (const rule of rules) {
      const name = (rule.Properties as { Name?: string }).Name;
      expect(name).toBeTruthy();
      alarms.hasResourceProperties('AWS::CloudWatch::Alarm', {
        Namespace: 'AWS/Events',
        MetricName: 'InvocationsFailedToBeSentToDlq',
        Dimensions: [{ Name: 'RuleName', Value: name }],
      });
    }
    const lifecycle = rules.find((r) =>
      r.Properties.EventPattern.source.includes('aws.autoscaling'),
    )!;
    expect(lifecycle.Properties.Targets).toHaveLength(2);
    expect(lifecycle.Properties.Targets.filter((t) => t.Input)).toHaveLength(1);
    expect(
      lifecycle.Properties.Targets.every((t) =>
        JSON.stringify(t.DeadLetterConfig.Arn).toLowerCase().includes('hook'),
      ),
    ).toBe(true);
    const refresh = rules.find((r) =>
      JSON.stringify(r.Properties.EventPattern).includes('EC2 Auto Scaling Instance Refresh '),
    )!;
    expect(refresh.Properties.Targets).toHaveLength(1);
    expect(JSON.parse(refresh.Properties.Targets[0]!.Input!)).toEqual({
      kind: 'sweep',
      deploymentId: props.deploymentId,
    });
    const terminal = rules.find((r) => r.Properties.EventPattern.source.includes('aws.lambda'))!;
    expect(terminal.Properties.EventPattern).toMatchObject({
      'detail-type': ['Durable Execution Status Change'],
      detail: { status: expect.arrayContaining(['STOPPED', 'FAILED', 'TIMED_OUT', 'SUCCEEDED']) },
    });
    expect(rules.some((r) => r.Properties.EventPattern.source.includes('aws.cloudwatch'))).toBe(
      mode === 'ebs',
    );
    template.resourceCountIs('AWS::Scheduler::Schedule', 2);
    template.allResourcesProperties('AWS::Scheduler::Schedule', {
      State: 'ENABLED',
      ScheduleExpression: 'rate(1 minute)',
      FlexibleTimeWindow: { Mode: 'OFF' },
      Target: {
        Arn: Match.anyValue(),
        RetryPolicy: { MaximumRetryAttempts: 2 },
        DeadLetterConfig: { Arn: Match.anyValue() },
      },
    });
    template.hasResourceProperties('AWS::Lambda::EventInvokeConfig', {
      FunctionName: 'otel-example-deployConfiguration',
      Qualifier: 'live',
      MaximumRetryAttempts: 0,
      DestinationConfig: {
        OnFailure: { Destination: { 'Fn::GetAtt': ['executionFailures', 'Arn'] } },
      },
    });
    alarms.hasResourceProperties('AWS::CloudWatch::Alarm', {
      MetricName: 'ReconciliationSuccess',
      EvaluationPeriods: 2,
      TreatMissingData: 'breaching',
    });
    for (const metric of [
      'Failed',
      'TimedOut',
      'Stopped',
      'Blocked',
      'ProgressAgeSeconds',
      'HeartbeatAgeSeconds',
      'Errors',
      'Throttles',
    ])
      alarms.hasResourceProperties('AWS::CloudWatch::Alarm', { MetricName: metric });
    lifecycle.Properties.Targets[0]!.Arn =
      'arn:aws:lambda:ap-southeast-2:111122223333:function:otel-example-hook';
    expect(() => requireAliases(rules)).toThrow(/Unqualified/);
  });

  it('keeps foundations triggers off before the verified release and handlers exist', () => {
    const stacks = createCollectorStacks(
      new App({ autoSynth: false }),
      'Example',
      syntheticEnvironment(mode),
    );
    const template = Template.fromStack(stacks.automation);
    template.allResourcesProperties('AWS::Events::Rule', { State: 'DISABLED' });
    template.allResourcesProperties('AWS::Scheduler::Schedule', { State: 'DISABLED' });
  });
});
