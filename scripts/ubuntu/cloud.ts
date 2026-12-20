import { readFileSync } from 'node:fs';
import { isIPv4 } from 'node:net';
import { isDeepStrictEqual } from 'node:util';
import {
  CloudWatchClient,
  PutMetricDataCommand,
  type MetricDatum,
} from '@aws-sdk/client-cloudwatch';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, GetCommand } from '@aws-sdk/lib-dynamodb';
import {
  DescribeInstancesCommand,
  DescribeVolumesCommand,
  DescribeVolumesModificationsCommand,
  EC2Client,
  type Instance,
  type Volume,
} from '@aws-sdk/client-ec2';
import { GetObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { GetSecretValueCommand, SecretsManagerClient } from '@aws-sdk/client-secrets-manager';
import { GetParameterCommand, ParameterNotFound, SSMClient } from '@aws-sdk/client-ssm';
import { AssumeRoleCommand, STSClient } from '@aws-sdk/client-sts';
import { fromInstanceMetadata } from '@aws-sdk/credential-providers';
import { NodeHttpHandler } from '@smithy/node-http-handler';
import { z } from 'zod';
import type { BootstrapOptions } from '../../lib/constructs/bootstrap.js';
import {
  manifestRefSchema,
  objectRefSchema,
  strictJson,
  verifyObject,
  type ObjectRef,
} from '../../lib/releases/manifest.js';
import type { ReleaseRow } from '../../lib/releases/register.js';
import { authorizeAction, requireProof } from './authority.js';
import type {
  HostAction,
  HostLease,
  HostPolicy,
  Intent,
  Slot,
  StartPermit,
  Unit,
} from './contract.js';
import { validateAttachment, type Purpose } from './storage.js';
import { matchesNetwork } from './network.js';
import { matchesHostCapacity, readHostVolumes } from './host-capacity.js';
import { now, trustedFile } from './system.js';

// Use only the instance profile. Never accept endpoint, credential or region overrides from the caller.
const options = (region: string) => ({
  region,
  credentials: fromInstanceMetadata({ timeout: 1200, maxRetries: 0, ec2MetadataV1Disabled: true }),
  requestHandler: new NodeHttpHandler({ connectionTimeout: 1200, requestTimeout: 5000 }),
  maxAttempts: 2,
  ignoreConfiguredEndpointUrls: true,
});
const identitySchema = z.object({
  accountId: z.string().regex(/^\d{12}$/),
  architecture: z.literal('x86_64'),
  instanceId: z.string().regex(/^i-[0-9a-f]{17}$/),
  instanceType: z.string().min(1),
  imageId: z.string().regex(/^ami-[0-9a-f]{17}$/),
  privateIp: z.string().refine(isIPv4),
  availabilityZone: z.string().regex(/^[a-z0-9-]+$/),
  region: z.string().regex(/^[a-z]{2}-[a-z0-9-]+-\d+$/),
});
type Identity = z.infer<typeof identitySchema>;
export type Host = Identity & { templateId: string; templateVersion: number; policy: HostPolicy };
async function identity() {
  const base = 'http://169.254.169.254/latest/';
  const response = await fetch(base + 'api/token', {
    method: 'PUT',
    redirect: 'error',
    headers: { 'X-aws-ec2-metadata-token-ttl-seconds': '60' },
    signal: AbortSignal.timeout(2000),
  });
  requireProof(response.ok, 'IMDS_V2');
  const token = await response.text();
  requireProof(token && token.length <= 2048, 'IMDS_TOKEN');
  const document = await fetch(base + 'dynamic/instance-identity/document', {
    redirect: 'error',
    headers: { 'X-aws-ec2-metadata-token': token },
    signal: AbortSignal.timeout(2000),
  });
  requireProof(document.ok, 'IMDS_IDENTITY');
  return identitySchema.parse(strictJson(new Uint8Array(await document.arrayBuffer()), 8192));
}
export function verifyIdentity(
  id: Identity,
  policy: HostPolicy,
  instance: Instance,
  cfg: BootstrapOptions,
  volumes: Volume[],
): Host {
  const tag = (key: string) => instance.Tags?.find((t) => t.Key === key)?.Value;
  const templateId = tag('aws:ec2launchtemplate:id');
  const templateVersion = Number(tag('aws:ec2launchtemplate:version'));
  const fleet =
    cfg.role === 'wal-replay' ? 'replay' : cfg.role === 'msk-egress' ? 'egress' : 'ingress';
  requireProof(
    policy.deploymentId === cfg.deploymentId &&
      policy.role === cfg.role &&
      policy.region === id.region &&
      id.region === cfg.region &&
      policy.account === id.accountId &&
      instance.InstanceType === id.instanceType &&
      matchesHostCapacity(instance, policy, volumes) &&
      policy.availabilityZones.includes(id.availabilityZone) &&
      id.availabilityZone.startsWith(id.region) &&
      instance.InstanceId === id.instanceId &&
      instance.State?.Name === 'running' &&
      instance.ImageId === id.imageId &&
      instance.PrivateIpAddress === id.privateIp &&
      instance.Placement?.AvailabilityZone === id.availabilityZone &&
      instance.Architecture === 'x86_64' &&
      matchesNetwork(instance, policy.network) &&
      tag('DeploymentId') === cfg.deploymentId &&
      tag('HostRole') === cfg.role &&
      tag('Fleet') === fleet &&
      (cfg.role === 'wal-replay' ? !policy.asg : !!policy.asg) &&
      tag('aws:autoscaling:groupName') === policy.asg &&
      templateId &&
      /^lt-[0-9a-f]{17}$/.test(templateId) &&
      Number.isSafeInteger(templateVersion) &&
      templateVersion > 0,
    'HOST_IDENTITY',
  );
  return { ...id, templateId, templateVersion, policy };
}

type Configuration = ReturnType<typeof options>;
async function describedInstance(config: Configuration, id: Identity) {
  const ec2 = new EC2Client(config);
  const instances = await ec2.send(new DescribeInstancesCommand({ InstanceIds: [id.instanceId] }));
  const reservation = instances.Reservations?.[0];
  const instance = reservation?.Instances?.[0];
  requireProof(
    !instances.NextToken &&
      reservation &&
      reservation.OwnerId === id.accountId &&
      instances.Reservations?.length === 1 &&
      reservation.Instances?.length === 1 &&
      instance,
    'INSTANCE_RESERVATION',
  );
  const volumes = await readHostVolumes(instance, (VolumeIds) =>
    ec2.send(new DescribeVolumesCommand({ VolumeIds })),
  );
  return { instance, volumes };
}

export class HostCloud {
  private readonly db: DynamoDBDocumentClient;
  private readonly ssm: SSMClient;
  private readonly s3: S3Client;
  private readonly metrics: CloudWatchClient;
  private readonly secrets: SecretsManagerClient;
  private constructor(
    readonly host: Host,
    readonly cfg: BootstrapOptions,
    private readonly config: Configuration,
  ) {
    this.db = DynamoDBDocumentClient.from(new DynamoDBClient(config));
    this.ssm = new SSMClient(config);
    this.s3 = new S3Client(config);
    // PutMetricData is additive. Retrying an uncertain request can double
    // a node's contribution to the fleet rate in the same minute.
    this.metrics = new CloudWatchClient({ ...config, maxAttempts: 1 });
    this.secrets = new SecretsManagerClient(config);
  }

  static async connect() {
    requireProof(
      process.getuid?.() === 0 &&
        process.arch === 'x64' &&
        process.platform === 'linux' &&
        readFileSync('/sys/class/dmi/id/sys_vendor', 'utf8').trim() === 'Amazon EC2',
      'HOST_PLATFORM',
    );
    const cfg = strictJson(trustedFile('/etc/otel-control/host.json')) as BootstrapOptions;
    const id = await identity();
    requireProof(id.region === cfg.region, 'REGION');
    const config = options(id.region);
    const db = DynamoDBDocumentClient.from(new DynamoDBClient(config));
    const [policy, { instance, volumes }] = await Promise.all([
      db.send(
        new GetCommand({
          TableName: 'otel-' + cfg.deploymentId + '-control',
          ConsistentRead: true,
          Key: { pk: 'DEPLOY#' + cfg.deploymentId, sk: 'HOST_POLICY#' + cfg.role },
        }),
      ),
      describedInstance(config, id),
    ]);
    requireProof(policy.Item, 'MISSING_HOST_POLICY');
    const host = verifyIdentity(id, policy.Item as HostPolicy, instance, cfg, volumes);
    return new HostCloud(host, cfg, config);
  }

  async row<T>(sk: string, partition: 'DEPLOY' | 'RELEASE' = 'DEPLOY'): Promise<T | undefined> {
    const result = await this.db.send(
      new GetCommand({
        TableName: 'otel-' + this.cfg.deploymentId + '-control',
        ConsistentRead: true,
        Key: { pk: partition + '#' + this.cfg.deploymentId, sk },
      }),
    );
    return result.Item as T | undefined;
  }

  async required<T>(sk: string): Promise<T> {
    const row = await this.row<T>(sk);
    requireProof(row, 'MISSING_RECORD');
    return row;
  }

  async release(revision: string) {
    const row = await this.row<ReleaseRow>('REV#' + revision, 'RELEASE');
    const candidate = manifestRefSchema.parse(row?.candidate);
    requireProof(
      row?.deploymentId === this.cfg.deploymentId &&
        candidate.revision === revision &&
        row.durability === (this.cfg.role.startsWith('msk-') ? 'msk' : 'ebs'),
      'RELEASE_BINDING',
    );
    return row;
  }
  async active() {
    const Name = '/otel/' + this.cfg.deploymentId + '/active';
    try {
      const { Parameter: p } = await this.ssm.send(
        new GetParameterCommand({ Name, WithDecryption: false }),
      );
      requireProof(p?.Name === Name && p.Type === 'String' && p.Value, 'ACTIVE_POINTER');
      const reference = manifestRefSchema.parse(strictJson(Buffer.from(p.Value), 8192));
      const release = await this.release(reference.revision);
      requireProof(isDeepStrictEqual(release.candidate, reference), 'ACTIVE_MISMATCH');
      return reference.revision;
    } catch (error) {
      if (error instanceof ParameterNotFound) return undefined;
      throw error;
    }
  }
  async object(ref: ObjectRef, max = 16 << 20) {
    objectRefSchema.parse(ref);
    requireProof(
      ref.key.startsWith('releases/') ||
        (this.cfg.role === 'wal-replay' && ref.key.startsWith('recovery/')),
      'OBJECT_PREFIX',
    );
    const response = await this.s3.send(
      new GetObjectCommand({
        Bucket: this.cfg.bucket,
        Key: ref.key,
        VersionId: ref.versionId,
        ExpectedBucketOwner: this.host.accountId,
      }),
      { abortSignal: AbortSignal.timeout(90000) },
    );
    requireProof(
      response.VersionId === ref.versionId &&
        response.Body &&
        response.ContentLength &&
        response.ContentLength <= max,
      'OBJECT_VERSION',
    );
    const bytes = await response.Body.transformToByteArray();
    requireProof(bytes.length === response.ContentLength, 'TRUNCATED_OBJECT');
    verifyObject(ref, bytes);
    return bytes;
  }
  async secret(arn: string, version: string) {
    requireProof(
      arn.startsWith(
        'arn:aws:secretsmanager:' + this.host.region + ':' + this.host.accountId + ':secret:',
      ) && /^[A-Za-z0-9-]{32,64}$/.test(version),
      'SECRET_SCOPE',
    );
    const value = await this.secrets.send(
      new GetSecretValueCommand({ SecretId: arn, VersionId: version }),
    );
    requireProof(
      value.ARN === arn &&
        value.VersionId === version &&
        value.SecretString &&
        !value.VersionStages?.some((name) => /revoked/i.test(name)),
      'SECRET_VERSION',
    );
    return value.SecretString;
  }
  async secureParameter(name: string, version: number) {
    requireProof(
      name.startsWith('/') && !name.includes(':') && Number.isSafeInteger(version) && version > 0,
      'PARAMETER_SCOPE',
    );
    const { Parameter: p } = await this.ssm.send(
      new GetParameterCommand({ Name: name + ':' + version, WithDecryption: true }),
    );
    requireProof(
      p?.Name === name && p.Value && p.Type === 'SecureString' && p.Version === version,
      'PARAMETER_VERSION',
    );
    return p.Value;
  }
  async assumeKafka() {
    const arn = this.host.policy.kafkaRoleArn;
    requireProof(
      this.cfg.role.startsWith('msk-') &&
        arn &&
        arn.startsWith('arn:aws:iam::' + this.host.accountId + ':role/'),
      'ASSIGNED_ROLE',
    );
    const { Credentials: c } = await new STSClient(this.config).send(
      new AssumeRoleCommand({
        RoleArn: arn,
        RoleSessionName: 'otel-' + this.host.instanceId,
        DurationSeconds: 3600,
      }),
      { abortSignal: AbortSignal.timeout(4000) },
    );
    requireProof(c?.Expiration, 'CREDENTIALS');
    return {
      Version: 1,
      AccessKeyId: c.AccessKeyId,
      SecretAccessKey: c.SecretAccessKey,
      SessionToken: c.SessionToken,
      Expiration: c.Expiration.toISOString(),
    };
  }
  async report(metrics: MetricDatum[]) {
    requireProof(metrics.length > 0 && metrics.length <= 100, 'METRIC_COUNT');
    await this.metrics.send(
      new PutMetricDataCommand({ Namespace: 'Otel/Collector', MetricData: metrics }),
      { abortSignal: AbortSignal.timeout(3500) },
    );
  }
  lock(resource: string) {
    return this.required<HostLease>('LOCK#' + resource);
  }
  hostLease() {
    return this.lock('HOST#' + this.host.instanceId);
  }
  volumeLease(id: string) {
    return this.lock('WAL#' + id);
  }
  slot(unit: Unit) {
    return this.row<Slot>('SLOT#' + this.host.instanceId + '#' + unit);
  }
  permit(id: string) {
    return this.required<StartPermit>('START#' + this.host.instanceId + '#' + id);
  }
  async action(action: HostAction) {
    requireProof(action.deploymentId === this.cfg.deploymentId, 'DEPLOYMENT');
    const [intent, host, volume] = await Promise.all([
      this.required<Intent>(
        'INTENT#' + this.host.instanceId + '#' + action.operationId + '#' + action.actionId,
      ),
      this.hostLease(),
      action.volumeId ? this.volumeLease(action.volumeId) : undefined,
    ]);
    authorizeAction(action, this.host.instanceId, intent, host, now(), volume);
    return intent;
  }

  async revalidateIdentity() {
    const [{ instance, volumes }, policy] = await Promise.all([
      describedInstance(this.config, this.host),
      this.required<HostPolicy>('HOST_POLICY#' + this.cfg.role),
    ]);
    const verified = verifyIdentity(this.host, policy, instance, this.cfg, volumes);
    requireProof(
      this.host.templateId === verified.templateId &&
        this.host.templateVersion === verified.templateVersion,
      'TEMPLATE_CHANGED',
    );
    return instance;
  }

  async attachment(volumeId: string, purpose: Purpose, snapshotId?: string, targetGiB?: number) {
    const key = this.host.policy.walKeyArn;
    requireProof(
      key &&
        (purpose === 'LIVE' ? this.cfg.role === 'ebs-ingress' : this.cfg.role === 'wal-replay'),
      'ATTACHMENT_ROLE',
    );
    const ec2 = new EC2Client(this.config);
    const [instance, volumes] = await Promise.all([
      this.revalidateIdentity(),
      ec2.send(new DescribeVolumesCommand({ VolumeIds: [volumeId] })),
    ]);
    const mapping = instance.BlockDeviceMappings?.find((m) => m.Ebs?.VolumeId === volumeId);
    const root = instance.BlockDeviceMappings?.find(
      (m) => m.DeviceName === instance.RootDeviceName,
    );
    const volume = volumes.Volumes?.[0];
    const a = volume?.Attachments?.[0];
    const tag = (k: string) => volume?.Tags?.find((t) => t.Key === k)?.Value;
    requireProof(
      mapping?.DeviceName === '/dev/sdf' &&
        mapping.Ebs?.DeleteOnTermination === false &&
        mapping.Ebs.Status === 'attached' &&
        root?.Ebs?.VolumeId &&
        volume?.VolumeId === volumeId &&
        volume.State === 'in-use' &&
        a?.VolumeId === volumeId &&
        volumes.Volumes?.length === 1 &&
        !volume.MultiAttachEnabled,
      'VOLUME_IDENTITY',
    );
    validateAttachment(
      {
        instanceId: a.InstanceId ?? '',
        volumeId,
        az: volume.AvailabilityZone ?? '',
        region: this.host.region,
        account: this.host.accountId,
        keyArn: volume.KmsKeyId ?? '',
        root: root.Ebs.VolumeId === volumeId,
        encrypted: volume.Encrypted === true,
        deploymentId: tag('DeploymentId') ?? '',
        kind: volume.VolumeType ?? '',
        deleteOnTermination: a.DeleteOnTermination !== false,
        count: volume.Attachments?.length ?? 0,
        attached: a.State === 'attached',
        role: tag('StorageRole') ?? '',
        growth: tag('AllowWalGrowth') === 'true',
        device: a.Device ?? '',
        purpose: tag('Purpose') ?? '',
        snapshotId: volume.SnapshotId ?? '',
      },
      {
        instanceId: this.host.instanceId,
        volumeId,
        az: this.host.availabilityZone,
        region: this.host.region,
        account: this.host.accountId,
        keyArn: key,
        deploymentId: this.cfg.deploymentId,
        purpose,
        ...(snapshotId && { snapshotId }),
      },
    );
    if (targetGiB !== undefined) {
      const response = await ec2.send(
        new DescribeVolumesModificationsCommand({ VolumeIds: [volumeId] }),
      );
      const change = response.VolumesModifications?.[0];
      requireProof(
        purpose === 'LIVE' &&
          change?.VolumeId === volumeId &&
          (change.ModificationState === 'optimizing' || change.ModificationState === 'completed') &&
          change.TargetSize === targetGiB &&
          volume.Size === targetGiB,
        'MODIFICATION_PENDING',
      );
    }
  }
}
