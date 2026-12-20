import { AutoScalingClient, DescribeAutoScalingGroupsCommand } from '@aws-sdk/client-auto-scaling';
import { CloudWatchClient, DescribeAlarmsCommand } from '@aws-sdk/client-cloudwatch';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  EC2Client,
  DescribeVolumesCommand,
  DescribeVolumesModificationsCommand,
} from '@aws-sdk/client-ec2';
import {
  ElasticLoadBalancingV2Client,
  DescribeTargetHealthCommand,
} from '@aws-sdk/client-elastic-load-balancing-v2';
import { LambdaClient, GetDurableExecutionCommand, InvokeCommand } from '@aws-sdk/client-lambda';
import { SSMClient, GetParameterCommand } from '@aws-sdk/client-ssm';
import { GetCallerIdentityCommand, STSClient } from '@aws-sdk/client-sts';
import { fromNodeProviderChain } from '@aws-sdk/credential-providers';
import { DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { requireEvidence } from '../../automation/contracts.js';
import { DynamoStore } from '../../automation/store.js';
import { strictJson } from '../../lib/releases/manifest.js';
import { lookupApproval, plan, resolved, submit } from './changes.js';
import type { Target } from './drill.js';
import type { Evidence } from './inspect.js';

const limit = () => ({ abortSignal: AbortSignal.timeout(8000) });
async function authenticated(
  scope: Target,
  role: 'inspector' | 'deployer' | 'reviewer' | 'recoveryOperator',
) {
  const { account, partition, region } = resolved(scope);
  const options = {
    region,
    maxAttempts: 1,
    ignoreConfiguredEndpointUrls: true,
    requestHandler: { connectionTimeout: 2500, requestTimeout: 65000, throwOnRequestTimeout: true },
  };
  // One CLI command verifies and uses exactly one temporary identity.
  // A profile refresh must not switch the caller after GetCallerIdentity.
  const credentials = await fromNodeProviderChain({ clientConfig: options })();
  requireEvidence(
    credentials.sessionToken &&
      (credentials.expiration === undefined || credentials.expiration.getTime() > Date.now()),
    'TEMPORARY_SESSION',
  );
  const config = { ...options, credentials };
  const client = new STSClient(config);
  try {
    const result = await client.send(new GetCallerIdentityCommand({}), limit());
    requireEvidence(
      result.Account === account &&
        result.Arn?.startsWith(
          'arn:' +
            partition +
            ':sts::' +
            account +
            ':assumed-role/otel-' +
            scope.deploymentId +
            '-' +
            role +
            '/',
        ),
      'UNVERIFIED_CALLER',
    );
    return config;
  } finally {
    client.destroy();
  }
}

export async function readOnly<T>(scope: Target, read: (api: Evidence) => Promise<T>) {
  const config = await authenticated(scope, 'inspector');
  const cw = new CloudWatchClient(config);
  const db = new DynamoDBClient(config);
  const ssm = new SSMClient(config);
  const lambda = new LambdaClient(config);
  const ec2 = new EC2Client(config);
  const scaling = new AutoScalingClient(config);
  const elb = new ElasticLoadBalancingV2Client(config);
  const id = scope.deploymentId;
  const ledger = new DynamoStore(
    DynamoDBDocumentClient.from(db),
    'otel-' + id + '-control',
    'sk',
    limit,
  );
  try {
    return await read({
      db: { get: ledger.get.bind(ledger), list: ledger.list.bind(ledger) },
      async alarms() {
        const tokens = new Set<string>();
        const alarms: unknown[] = [];
        let next: string | undefined;
        do {
          const result = await cw.send(
            new DescribeAlarmsCommand({
              AlarmNamePrefix: 'otel-' + id + '-',
              MaxRecords: 100,
              NextToken: next,
            }),
            limit(),
          );
          alarms.push(...(result.MetricAlarms ?? []));
          next = result.NextToken;
          if (next) {
            requireEvidence(!tokens.has(next) && tokens.size < 32, 'ALARM_PAGE_LIMIT');
            tokens.add(next);
          }
        } while (next);
        return alarms;
      },
      async active() {
        const Name = '/otel/' + id + '/active';
        const { Parameter: p } = await ssm.send(
          new GetParameterCommand({ Name, WithDecryption: false }),
          limit(),
        );
        requireEvidence(p?.Name === Name && p.Type === 'String' && p.Value, 'UNVERIFIED_POINTER');
        return strictJson(Buffer.from(p.Value), 16384);
      },
      async execution(arn, target) {
        const result = await lambda.send(
          new GetDurableExecutionCommand({
            DurableExecutionArn: arn,
            IncludeExecutionData: false,
          }),
          limit(),
        );
        requireEvidence(
          result.DurableExecutionArn === arn &&
            result.DurableExecutionName === target.executionName &&
            (result.FunctionArn === arn.split('/')[0] ||
              result.FunctionArn === target.functionArn) &&
            result.Status,
          'UNVERIFIED_EXECUTION',
        );
        return result.Status;
      },
      async fleet(group) {
        const result = await scaling.send(
          new DescribeAutoScalingGroupsCommand({ AutoScalingGroupNames: [group] }),
          limit(),
        );
        requireEvidence(
          !result.NextToken && result.AutoScalingGroups?.length === 1,
          'INCOMPLETE_FLEET',
        );
        return result.AutoScalingGroups[0];
      },
      async targets(arn) {
        const result = await elb.send(
          new DescribeTargetHealthCommand({ TargetGroupArn: arn }),
          limit(),
        );
        return result.TargetHealthDescriptions;
      },
      async volumes(ids) {
        requireEvidence(ids.length > 0 && ids.length <= 100, 'VOLUME_SCOPE');
        const v = await ec2.send(new DescribeVolumesCommand({ VolumeIds: ids }), limit());
        const m = await ec2.send(
          new DescribeVolumesModificationsCommand({ VolumeIds: ids }),
          limit(),
        );
        requireEvidence(!v.NextToken && !m.NextToken, 'INCOMPLETE_VOLUME_PAGE');
        return { volumes: v.Volumes, modifications: m.VolumesModifications ?? [] };
      },
    });
  } finally {
    for (const client of [db, ssm, lambda, ec2, scaling, elb, cw]) client.destroy();
  }
}

export async function submitReviewed(scope: Target, request: unknown, approved: string) {
  const review = plan(scope, request);
  requireEvidence(review.sha256 === approved, 'PLAN_CHANGED');
  const config = await authenticated(
    scope,
    review.handler === 'dispatchDeployment'
      ? 'deployer'
      : review.handler === 'approveRelease'
        ? 'reviewer'
        : 'recoveryOperator',
  );
  return submit(scope, request, approved, (alias, body) => invoke(config, alias, body));
}

export function readApproval(scope: Target, request: unknown) {
  return lookupApproval(scope, request, async (alias, body) =>
    invoke(await authenticated(scope, 'reviewer'), alias, body),
  );
}

async function invoke(
  config: Awaited<ReturnType<typeof authenticated>>,
  alias: string,
  body: object,
) {
  const client = new LambdaClient(config);
  try {
    const result = await client.send(
      new InvokeCommand({
        FunctionName: alias,
        InvocationType: 'RequestResponse',
        Payload: Buffer.from(JSON.stringify(body)),
      }),
      { abortSignal: AbortSignal.timeout(65000) },
    );
    requireEvidence(
      result.StatusCode === 200 && !result.FunctionError && result.Payload,
      'NO_RECEIPT',
    );
    return strictJson(result.Payload, 4096);
  } finally {
    client.destroy();
  }
}
