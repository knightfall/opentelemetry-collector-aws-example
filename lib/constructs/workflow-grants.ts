import type { Stack } from 'aws-cdk-lib';
import { documents } from '../../scripts/ssm/documents.js';
import type { HostVerb } from '../../scripts/ubuntu/contract.js';
import type { Environment } from '../types.js';
import type { Storage } from '../stacks/storage.js';
import { Grants, trust } from './grants.js';
import { objects } from './host-grants.js';
import { brokerAccess } from './broker-grants.js';
import { growth, recover } from './recovery-grants.js';
import { type Handler, isWorkflow, logName, workflows } from './functions.js';
import { names } from './names.js';

function documentsFor(grants: Grants, verbs: HostVerb[], fleets: string[]) {
  const { props } = grants;
  const { arn } = names(props);
  const allowed = documents(props.deploymentId);
  const immutable = verbs.map((verb) => arn('ssm', 'document/' + allowed[verb].name));
  grants.allow(['ssm:DescribeDocument', 'ssm:GetDocument', 'ssm:SendCommand'], immutable);
  grants.allow(
    ['ssm:SendCommand'],
    [arn('ec2', 'instance/*')],
    {
      StringEquals: {
        'ssm:resourceTag/DeploymentId': props.deploymentId,
        'ssm:resourceTag/Fleet': fleets,
      },
    },
    {
      rationale: 'Auto Scaling and recovery allocate instance IDs at runtime.',
      control:
        'Require deployment and fleet tags, immutable document ARNs and controller-verified ownership.',
    },
  );
  grants.regional(
    ['ssm:GetCommandInvocation', 'ssm:ListCommands', 'ssm:DescribeInstanceInformation'],
    'Command, status and managed instance discovery use generated identities.',
  );
}

function maintenance(grants: Grants, actions: string[]) {
  const { props } = grants;
  const { arn, prefix } = names(props);
  const fleets = props.egress ? ['ingress', 'egress'] : ['ingress'];
  grants.allow(
    actions.map((a) => 'autoscaling:' + a),
    fleets.map((fleet) =>
      arn('autoscaling', 'autoScalingGroup:*:autoScalingGroupName/' + prefix + '-' + fleet),
    ),
    undefined,
    {
      rationale: 'The service generates the group UUID during creation.',
      control:
        'Exact regional account and deployment fleet names, with membership and intent checks in the controller.',
    },
  );
}

function automationLedger(grants: Grants, store: Storage, handler: Handler) {
  const { deploymentId: id } = grants.props;
  const control = store.control.attrArn;
  const deploy = 'DEPLOY#' + id;
  const release = 'RELEASE#' + id;
  const approval = 'APPROVAL#' + id;
  const operation = 'OP#' + id + '#*';
  const host = 'HOST#' + id + '#*';
  const sealed = 'HOOKTOKEN#' + id;
  const transact = (keys: string[], actions = ['PutItem', 'ConditionCheckItem']) =>
    grants.ledger(control, keys, actions, true);
  if (handler === 'registerRelease' || handler === 'approveRelease') {
    // Both immutable registration paths conditionally create individual rows. No host projection access.
    if (handler === 'registerRelease') grants.ledger(control, [approval], ['GetItem']);
    grants.ledger(
      control,
      [handler === 'registerRelease' ? release : approval],
      ['GetItem', 'PutItem'],
    );
  } else if (handler === 'initializeOffsets') {
    grants.ledger(control, [deploy, operation], ['GetItem']);
  } else if (handler === 'configureInventory' || handler === 'dispositions') {
    grants.ledger(control, [deploy], ['GetItem']);
    if (handler === 'dispositions') transact([deploy], ['ConditionCheckItem']);
    else transact([deploy]);
  } else if (handler === 'retention-watchdog') {
    grants.ledger(control, [deploy], ['GetItem', 'Query']);
    grants.ledger(control, [operation], ['GetItem', 'ConditionCheckItem']);
    transact([deploy]);
  } else if (handler === 'hook' || handler === 'dispatchDeployment') {
    const keys = [deploy, operation, ...(handler === 'hook' ? [sealed] : [])];
    grants.ledger(
      control,
      [...keys, ...(handler === 'dispatchDeployment' ? [release] : [])],
      ['GetItem'],
    );
    transact(keys);
  } else if (isWorkflow(handler) || handler === 'reconciler') {
    const reconciler = handler === 'reconciler';
    const keys = [deploy, operation, ...(reconciler ? [] : [host])];
    grants.ledger(control, keys, ['GetItem']);
    grants.ledger(control, reconciler ? [deploy, operation] : [deploy], ['Query']);
    grants.ledger(
      control,
      [
        release,
        ...(handler === 'drainCollector' ||
        reconciler ||
        (!store.msk && handler === 'recoverWalVolume')
          ? [approval]
          : []),
      ],
      ['GetItem', 'ConditionCheckItem'],
    );
    transact(keys);
    if (!reconciler) transact([deploy], ['DeleteItem']);
  }
  if (store.msk && (handler === 'dispositions' || handler === 'reconciler')) {
    const keys = ['DISPOSITION#' + id + '#*'];
    grants.ledger(store.msk.dispositions.attrArn, keys, ['GetItem']);
    grants.ledger(store.msk.dispositions.attrArn, keys, ['PutItem', 'ConditionCheckItem'], true);
    if (handler === 'reconciler')
      grants.ledger(
        store.msk.dispositions.attrArn,
        ['DISPOSITION#' + id + '#' + '?'.repeat(64)],
        ['UpdateItem'],
        true,
      );
  }
}

function functionRuntime(grants: Grants, handler: Handler) {
  const { props } = grants;
  const { arn, prefix } = names(props);
  const name = prefix + '-' + handler;
  grants.allow(
    ['logs:CreateLogStream', 'logs:PutLogEvents'],
    [arn('logs', 'log-group:' + logName(props.deploymentId, handler) + ':log-stream:*')],
    undefined,
    {
      rationale: 'Lambda creates a stream for each execution environment.',
      control: 'Only this function log group accepts writes.',
    },
  );
  grants.metrics(['Otel/Collector']);
  if (isWorkflow(handler)) {
    grants.allow(
      [
        'lambda:CheckpointDurableExecution',
        'lambda:GetDurableExecutionState',
        'lambda:GetDurableExecution',
      ],
      [arn('lambda', 'function:' + name + ':*')],
      undefined,
      {
        rationale: 'Published versions and individual execution IDs are assigned by Lambda.',
        control:
          'Checkpoint and state operations are restricted to this named workflow in one regional account.',
      },
    );
  }
  if (['verifyMarkers', 'readJournal', 'observeKafka', 'initializeOffsets'].includes(handler)) {
    const eni = [
      'ec2:CreateNetworkInterface',
      'ec2:DescribeNetworkInterfaces',
      'ec2:DescribeSubnets',
      'ec2:DeleteNetworkInterface',
      'ec2:AssignPrivateIpAddresses',
      'ec2:UnassignPrivateIpAddresses',
    ];
    grants.regional(eni, 'Lambda needs to provision and reclaim service-managed ENIs.');
    grants.rows.push({
      Effect: 'Deny',
      Action: eni,
      Resource: ['*'],
      Condition: { ArnEquals: { 'lambda:SourceFunctionArn': arn('lambda', 'function:' + name) } },
    });
  }
}

export function inspectExecutions(grants: Grants, handlers: string[]) {
  const { arn, prefix } = names(grants.props);
  grants.allow(
    ['lambda:GetDurableExecution'],
    handlers.map((handler) =>
      arn('lambda', 'function:' + prefix + '-' + handler + ':*/durable-execution/*/*'),
    ),
    undefined,
    {
      rationale: 'Versioned execution ARNs are allocated on dispatch.',
      control: 'Read only named deployment workflows. No stop, replay mutation or history export.',
    },
  );
}

function observeDispatches(grants: Grants, handlers: string[]) {
  const { arn, prefix } = names(grants.props);
  inspectExecutions(grants, handlers);
  // Discover a lost receipt across published versions, even after the live alias moves.
  grants.allow(
    ['lambda:ListDurableExecutionsByFunction'],
    handlers.map((handler) => arn('lambda', 'function:' + prefix + '-' + handler)),
  );
}

export function handlerRole(scope: Stack, props: Environment, store: Storage, handler: Handler) {
  const grants = new Grants(props);
  const { arn, active, role, prefix } = names(props);
  const fleets = props.egress ? ['ingress', 'egress'] : ['ingress'];
  function journalRead() {
    if (!props.evidence) throw new Error('Missing journal policy');
    grants.allow(
      ['execute-api:Invoke'],
      [
        arn(
          'execute-api',
          props.evidence.apiId + '/' + props.evidence.stage + '/GET/journal/intervals',
        ),
      ],
    );
  }
  function markerRead() {
    if (!props.markerVerifier) throw new Error('Missing marker policy');
    grants.secrets(props.markerVerifier.secretArn, props.markerVerifier.kmsKeyArn);
  }
  function observeFleet() {
    grants.regional(
      [
        'autoscaling:DescribeAutoScalingGroups',
        'autoscaling:DescribeAutoScalingInstances',
        'autoscaling:DescribeInstanceRefreshes',
        'autoscaling:DescribeScalingActivities',
        'autoscaling:DescribeLifecycleHooks',
        'ec2:DescribeInstances',
        ...(props.egress && isWorkflow(handler) ? ['ec2:DescribeVolumes'] : []),
        'ec2:DescribeLaunchTemplateVersions',
        ...(['refreshCollectors', 'recoverWalVolume'].includes(handler)
          ? ['ec2:DescribeSecurityGroups']
          : []),
        'elasticloadbalancing:DescribeTargetHealth',
        'cloudwatch:DescribeAlarms',
        'cloudwatch:GetMetricData',
        ...(!props.egress
          ? [
              'ec2:DescribeVolumes',
              'ec2:DescribeVolumesModifications',
              'ec2:DescribeSnapshots',
              'ec2:DescribeLockedSnapshots',
            ]
          : []),
      ],
      'Fleet membership, alarm and target-health inspection use service discovery APIs.',
    );
  }
  function notify() {
    grants.allow(['sns:Publish'], [props.alarmTopicArn]);
  }
  function activeRead() {
    grants.allow(['ssm:GetParameter'], [arn('ssm', 'parameter' + active)]);
  }

  functionRuntime(grants, handler);
  automationLedger(grants, store, handler);
  if (!props.egress && ['expandWalVolume', 'reconciler', 'recoverWalVolume'].includes(handler))
    grants.regional(
      ['cloudwatch:ListMetrics'],
      'Identify the exact Agent series for the current WAL attachment.',
    );
  if (isWorkflow(handler)) {
    observeFleet();
    activeRead();
    if (handler !== 'expandWalVolume' && handler !== 'recoverWalVolume')
      objects(grants, store, ['releases']);
  }
  switch (handler) {
    case 'approveRelease':
      objects(grants, store, ['approvals']);
      break;
    case 'registerRelease':
      objects(grants, store, ['releases', 'approvals']);
      activeRead();
      break;
    case 'configureInventory':
      if (props.qualification) objects(grants, store, ['approvals/qualification']);
      grants.regional(
        ['ec2:DescribeSubnets'],
        'Subnet discovery verifies the three selected availability zones.',
      );
      observeFleet();
      activeRead();
      break;
    case 'dispatchDeployment':
      activeRead();
      grants.regional(
        ['autoscaling:DescribeAutoScalingGroups'],
        'The dispatcher verifies live ASG identity and capacity against signed inventory.',
      );
      grants.invoke(['deployConfiguration']);
      break;
    case 'deployConfiguration':
      grants.allow(
        ['ssm:PutParameter', 'ssm:GetParameterHistory'],
        [arn('ssm', 'parameter' + active)],
      );
      if (props.egress) objects(grants, store, ['approvals/offsets']);
      maintenance(grants, [
        'UpdateAutoScalingGroup',
        'SetDesiredCapacity',
        'SuspendProcesses',
        'ResumeProcesses',
      ]);
      grants.invoke([
        'refreshCollectors',
        'updateCollectors',
        ...(props.egress ? ['initializeOffsets', 'observeKafka'] : ['readJournal']),
      ]);
      inspectExecutions(grants, ['refreshCollectors', 'updateCollectors']);
      documentsFor(grants, ['inspect'], fleets);
      break;
    case 'refreshCollectors':
      maintenance(grants, [
        'StartInstanceRefresh',
        'CancelInstanceRefresh',
        'SuspendProcesses',
        'ResumeProcesses',
      ]);
      documentsFor(grants, ['inspect'], fleets);
      grants.invoke(['hook', ...(!props.egress ? ['verifyMarkers'] : ['observeKafka'])]);
      if (!props.egress) grants.allow(['sts:AssumeRole'], [role('enrollment')]);
      break;
    case 'updateCollectors':
      maintenance(grants, [
        'EnterStandby',
        'ExitStandby',
        'SuspendProcesses',
        'ResumeProcesses',
        'TerminateInstanceInAutoScalingGroup',
      ]);
      documentsFor(grants, ['inspect', 'stage', 'activate'], fleets);
      grants.invoke([
        'drainCollector',
        ...(!props.egress ? ['recoverWalVolume', 'verifyMarkers'] : ['observeKafka']),
      ]);
      inspectExecutions(grants, ['drainCollector', ...(!props.egress ? ['recoverWalVolume'] : [])]);
      break;
    case 'drainCollector':
      maintenance(grants, ['TerminateInstanceInAutoScalingGroup']);
      documentsFor(
        grants,
        ['inspect', 'stop', ...(!props.egress ? ['unmount-wal' as const] : [])],
        fleets,
      );
      grants.invoke([
        'hook',
        ...(props.egress ? ['observeKafka'] : ['readJournal', 'expandWalVolume']),
      ]);
      if (!props.egress) inspectExecutions(grants, ['expandWalVolume']);
      break;
    case 'recoverWalVolume':
      documentsFor(
        grants,
        ['stage', 'inspect', 'stop', 'unmount-wal', 'inspect-wal-copy', 'replay-wal'],
        ['replay', 'ingress'],
      );
      grants.invoke(['readJournal', 'verifyMarkers']);
      grants.regional(
        ['servicequotas:ListServiceQuotas'],
        'Verify available EBS capacity before allocating a clone or a replacement.',
      );
      recover(grants, store);
      break;
    case 'expandWalVolume':
      documentsFor(grants, ['inspect', 'grow-wal'], ['ingress']);
      grants.regional(
        ['servicequotas:ListServiceQuotas'],
        'Read the current regional EBS quota before accepting a gp3 expansion.',
      );
      growth(grants);
      break;
    case 'hook':
      observeFleet();
      maintenance(grants, ['RecordLifecycleActionHeartbeat', 'CompleteLifecycleAction']);
      grants.allow(['kms:Encrypt', 'kms:Decrypt'], [store.keys.hook.attrArn], {
        StringEquals: { 'kms:EncryptionContext:DeploymentId': props.deploymentId },
        Null: { 'kms:EncryptionContext:AttemptId': 'false' },
        'ForAllValues:StringEquals': { 'kms:EncryptionContextKeys': ['DeploymentId', 'AttemptId'] },
      });
      grants.invoke(['drainCollector', 'refreshCollectors']);
      break;
    case 'retention-watchdog':
      observeFleet();
      observeDispatches(grants, ['refreshCollectors', 'drainCollector']);
      maintenance(grants, ['SuspendProcesses']);
      grants.invoke(['hook']);
      notify();
      break;
    case 'reconciler':
      observeFleet();
      activeRead();
      observeDispatches(grants, workflows(props));
      grants.invoke([
        'hook',
        'retention-watchdog',
        'dispatchDeployment',
        ...workflows(props).filter((name) => name !== 'deployConfiguration'),
        ...(props.egress ? ['observeKafka'] : []),
      ]);
      documentsFor(grants, ['inspect'], [...fleets, ...(!props.egress ? ['replay'] : [])]);
      if (!props.egress) {
        const alarms = arn('cloudwatch', 'alarm:' + prefix + '-wal-*');
        const review = {
          rationale: 'Attachment generation and volume IDs are known after launch.',
          control:
            'Restrict alarm names to this deployment WAL prefix. Only the approved topic receives actions.',
        };
        grants.allow(
          ['cloudwatch:PutMetricAlarm'],
          [alarms],
          {
            'ForAllValues:ArnEquals': { 'cloudwatch:AlarmActions': [props.alarmTopicArn] },
            Null: { 'cloudwatch:AlarmActions': 'false' },
          },
          review,
        );
        grants.allow(['cloudwatch:DeleteAlarms'], [alarms], undefined, review);
      }
      notify();
      break;
    case 'verifyMarkers':
      markerRead();
      break;
    case 'readJournal':
      journalRead();
      break;
    case 'observeKafka':
      brokerAccess(grants, store, 'observer');
      break;
    case 'initializeOffsets':
      grants.allow(['sts:AssumeRole'], [role('offsetSession')]);
      break;
    case 'dispositions':
      grants.invoke(['reconciler']);
      break;
  }
  return grants.role(scope, handler, trust({ Service: 'lambda.amazonaws.com' }), {
    managedLedger: handler === 'recoverWalVolume',
  });
}
