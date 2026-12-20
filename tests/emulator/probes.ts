import {
  S3Client,
  CreateBucketCommand,
  PutBucketVersioningCommand,
  PutObjectCommand,
  GetObjectCommand,
} from '@aws-sdk/client-s3';
import { SSMClient, PutParameterCommand, GetParameterCommand } from '@aws-sdk/client-ssm';
import {
  SecretsManagerClient,
  CreateSecretCommand,
  PutSecretValueCommand,
  GetSecretValueCommand,
} from '@aws-sdk/client-secrets-manager';
import {
  DynamoDBClient,
  CreateTableCommand,
  waitUntilTableExists,
  UpdateItemCommand,
  GetItemCommand,
} from '@aws-sdk/client-dynamodb';
import {
  CloudWatchClient,
  PutMetricDataCommand,
  GetMetricStatisticsCommand,
} from '@aws-sdk/client-cloudwatch';
import {
  EC2Client,
  CreateVolumeCommand,
  ModifyVolumeCommand,
  DescribeVolumesCommand,
  DescribeVolumesModificationsCommand,
} from '@aws-sdk/client-ec2';
import { localEndpoint } from '../../tools/local-endpoint.js';

export async function classify(probe: () => Promise<boolean>) {
  try {
    return (await probe()) ? 'verified' : 'missing-effect';
  } catch (error) {
    const fault = error as { name?: string; $metadata?: { httpStatusCode?: number } };
    if (
      fault.$metadata?.httpStatusCode === 501 ||
      ['NotImplemented', 'UnsupportedOperation', 'UnknownOperationException'].includes(
        fault.name ?? '',
      )
    )
      return 'unsupported';
    if (!fault.$metadata?.httpStatusCode || fault.$metadata.httpStatusCode >= 500) throw error;
    return 'unexpected-response-' + fault.name;
  }
}

export async function runProbes(target: string, ca?: Buffer) {
  const config = {
    endpoint: localEndpoint(target),
    region: 'us-east-1',
    credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
    maxAttempts: 1,
    requestHandler: {
      connectionTimeout: 1000,
      requestTimeout: 5000,
      ...(ca ? { httpsAgent: { ca } } : {}),
    },
  };
  const s3 = new S3Client({ ...config, forcePathStyle: true, followRegionRedirects: false });
  const ssm = new SSMClient(config);
  const sm = new SecretsManagerClient(config);
  const db = new DynamoDBClient(config);
  const cw = new CloudWatchClient(config);
  const ec2 = new EC2Client(config);
  try {
    return {
      's3.versioned-read-and-missing-key': await classify(async () => {
        const Bucket = 'otel-synthetic-releases';
        const Key = 'test/fixture';
        await s3.send(new CreateBucketCommand({ Bucket }));
        await s3.send(
          new PutBucketVersioningCommand({
            Bucket,
            VersioningConfiguration: { Status: 'Enabled' },
          }),
        );
        const first = await s3.send(new PutObjectCommand({ Bucket, Key, Body: 'first' }));
        const next = await s3.send(new PutObjectCommand({ Bucket, Key, Body: 'corrupt' }));
        if (!first.VersionId || first.VersionId === next.VersionId) return false;
        const stored = await s3.send(
          new GetObjectCommand({ Bucket, Key, VersionId: first.VersionId }),
        );
        if ((await stored.Body?.transformToString()) !== 'first') return false;
        const current = await s3.send(new GetObjectCommand({ Bucket, Key }));
        if ((await current.Body?.transformToString()) !== 'corrupt') return false;
        return s3.send(new GetObjectCommand({ Bucket, Key: 'absent' })).then(
          () => false,
          (e: unknown) => e instanceof Error && e.name === 'NoSuchKey',
        );
      }),
      'ssm.read-previous-version': await classify(async () => {
        const Name = '/synthetic/active';
        await ssm.send(new PutParameterCommand({ Name, Value: 'a', Type: 'String' }));
        await ssm.send(
          new PutParameterCommand({ Name, Value: 'b', Type: 'String', Overwrite: true }),
        );
        const old = await ssm.send(new GetParameterCommand({ Name: Name + ':1' }));
        const current = await ssm.send(new GetParameterCommand({ Name }));
        return old.Parameter?.Value === 'a' && current.Parameter?.Value === 'b';
      }),
      'secretsmanager.read-previous-version': await classify(async () => {
        const Name = 'synthetic';
        const first = await sm.send(new CreateSecretCommand({ Name, SecretString: 'one' }));
        if (!first.VersionId) return false;
        await sm.send(new PutSecretValueCommand({ SecretId: Name, SecretString: 'two' }));
        const old = await sm.send(
          new GetSecretValueCommand({ SecretId: Name, VersionId: first.VersionId }),
        );
        const current = await sm.send(new GetSecretValueCommand({ SecretId: Name }));
        return old.SecretString === 'one' && current.SecretString === 'two';
      }),
      'dynamodb.conditional-lock': await classify(async () => {
        const TableName = 'synthetic-locks',
          Key = { pk: { S: 'DEPLOY#test' } };
        await db.send(
          new CreateTableCommand({
            TableName,
            BillingMode: 'PAY_PER_REQUEST',
            KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
            AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
          }),
        );
        await waitUntilTableExists(
          { client: db, maxWaitTime: 15, minDelay: 1, maxDelay: 2 },
          { TableName },
        );
        const first = () =>
          db.send(
            new UpdateItemCommand({
              TableName,
              Key,
              UpdateExpression: 'ADD #gen :value',
              ExpressionAttributeNames: { '#gen': 'generation' },
              ConditionExpression: 'attribute_not_exists(pk)',
              ExpressionAttributeValues: { ':value': { N: '1' } },
            }),
          );
        await first();
        const denied = await first().then(
          () => false,
          (e: unknown) => e instanceof Error && e.name === 'ConditionalCheckFailedException',
        );
        const state = await db.send(new GetItemCommand({ TableName, Key, ConsistentRead: true }));
        return denied && state.Item?.generation?.N === '1';
      }),
      'cloudwatch.publish-and-read': await classify(async () => {
        const Namespace = 'Otel/Collector',
          MetricName = 'Synthetic',
          now = Date.now();
        await cw.send(
          new PutMetricDataCommand({
            Namespace,
            MetricData: [{ MetricName, Value: 71, Timestamp: new Date(now - 60_000) }],
          }),
        );
        const stored = await cw.send(
          new GetMetricStatisticsCommand({
            Namespace,
            MetricName,
            StartTime: new Date(now - 180_000),
            EndTime: new Date(now + 60_000),
            Period: 60,
            Statistics: ['Average'],
          }),
        );
        return stored.Datapoints?.some((p) => p.Average === 71) === true;
      }),
      'ec2.modify-and-observe-volume': await classify(async () => {
        const volume = await ec2.send(
          new CreateVolumeCommand({
            AvailabilityZone: 'us-east-1a',
            Size: 343,
            VolumeType: 'gp3',
            Encrypted: true,
          }),
        );
        if (!volume.VolumeId) return false;
        const id = volume.VolumeId;
        const operation = await ec2.send(new ModifyVolumeCommand({ VolumeId: id, Size: 515 }));
        const modifications = await ec2.send(
          new DescribeVolumesModificationsCommand({ VolumeIds: [id] }),
        );
        const after = await ec2.send(new DescribeVolumesCommand({ VolumeIds: [id] }));
        return (
          operation.VolumeModification?.TargetSize === 515 &&
          modifications.VolumesModifications?.[0]?.TargetSize === 515 &&
          after.Volumes?.[0]?.Size === 515
        );
      }),
    };
  } finally {
    for (const client of [s3, ssm, sm, db, cw, ec2]) client.destroy();
  }
}
