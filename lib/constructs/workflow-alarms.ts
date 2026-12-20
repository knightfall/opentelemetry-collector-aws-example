import type { Stack } from 'aws-cdk-lib';
import type { Environment } from '../types.js';
import { alarm } from './alarms.js';
import { handlers, workflows, isWorkflow } from './functions.js';
import { names } from './names.js';

export function workflowAlarms(scope: Stack, props: Environment) {
  const { prefix } = names(props);
  const enabled = props.phase !== 'foundations';
  alarm(scope, props, {
    id: 'ReconciliationMissing',
    metric: 'ReconciliationSuccess',
    statistic: 'Minimum',
    periods: 2,
    comparison: 'LessThanThreshold',
    missing: enabled,
    enabled,
  });
  alarm(scope, props, {
    id: 'RetentionCheckMissing',
    metric: 'RetentionCheckSuccess',
    statistic: 'Minimum',
    periods: 2,
    comparison: 'LessThanThreshold',
    missing: enabled,
    enabled,
  });
  alarm(scope, props, {
    id: 'HookHeartbeat',
    metric: 'HeartbeatAgeSeconds',
    threshold: 61,
    statistic: 'Maximum',
  });
  for (const handler of handlers(props)) {
    const asynchronous =
      isWorkflow(handler) || ['hook', 'reconciler', 'retention-watchdog'].includes(handler);
    for (const metric of [
      'Errors',
      'Throttles',
      ...(asynchronous ? ['DestinationDeliveryFailures'] : []),
      ...(isWorkflow(handler)
        ? ['DurableExecutionFailed', 'DurableExecutionTimedOut', 'DurableExecutionStopped']
        : []),
    ])
      alarm(scope, props, {
        id: handler + metric,
        metric,
        source: 'AWS/Lambda',
        dimensions: { FunctionName: prefix + '-' + handler },
      });
  }
  for (const handler of workflows(props)) {
    const dimensions = { DeploymentId: props.deploymentId, Workflow: handler };
    for (const metric of ['Failed', 'TimedOut', 'Stopped', 'Blocked'])
      alarm(scope, props, { id: handler + metric, metric, dimensions });
    // The longest intentional poll interval is five minutes for replay. Allow two more sweeps.
    alarm(scope, props, {
      id: handler + 'Progress',
      metric: 'ProgressAgeSeconds',
      dimensions,
      statistic: 'Maximum',
      threshold: handler === 'recoverWalVolume' ? 420 : 180,
    });
  }
  // A destination permission or KMS failure can leave every queue empty.
  for (const rule of ['terminal', 'lifecycle', 'refresh', ...(!props.egress ? ['pressure'] : [])]) {
    alarm(scope, props, {
      id: rule + 'DeliveryLost',
      source: 'AWS/Events',
      metric: 'InvocationsFailedToBeSentToDlq',
      dimensions: { RuleName: prefix + '-' + rule },
    });
  }
  alarm(scope, props, {
    id: 'ScheduleDeliveryLost',
    source: 'AWS/Scheduler',
    metric: 'InvocationsFailedToBeSentToDeadLetterCount',
    dimensions: { ScheduleGroup: prefix + '-controllers' },
  });
  for (const channel of ['hook', 'delivery', 'execution']) {
    for (const metric of ['ApproximateNumberOfMessagesVisible', 'ApproximateAgeOfOldestMessage']) {
      alarm(scope, props, {
        id: channel + metric,
        source: 'AWS/SQS',
        metric,
        statistic: 'Maximum',
        dimensions: { QueueName: prefix + '-' + channel + '-failures' },
      });
    }
  }
}
