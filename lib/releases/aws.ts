import { GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, GetCommand, PutCommand } from '@aws-sdk/lib-dynamodb';
import { GetParameterCommand, ParameterNotFound, SSMClient } from '@aws-sdk/client-ssm';
import { isDeepStrictEqual } from 'node:util';
import { z } from 'zod';
import { deploymentId, validate } from '../configuration/schema.js';
import {
  manifestRefSchema,
  objectRefSchema,
  revisionSchema,
  strictJson,
  verifyObject,
  type ObjectRef,
} from './manifest.js';
import { approvalSchema, type RegistrationStore, type ReleaseRow } from './register.js';
import type { ObjectStore } from './publish.js';

const bucketSchema = z.string().regex(/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/);
export function s3Objects(
  bucketName: string,
  s3 = new S3Client({}),
  expectedOwner?: string,
): ObjectStore {
  const Bucket = validate(bucketSchema, bucketName, 'bucket');
  const owner = expectedOwner
    ? { ExpectedBucketOwner: validate(z.string().regex(/^\d{12}$/), expectedOwner, 'bucket owner') }
    : {};
  return {
    async get(ref) {
      const { key: Key, versionId: VersionId } = validate(objectRefSchema, ref, 'object');
      const object = await s3.send(new GetObjectCommand({ Bucket, Key, VersionId, ...owner }));
      const maximum = Key.endsWith('.tar.gz') ? 512 * 1024 * 1024 : 64 * 1024 * 1024;
      if (
        !object.Body ||
        object.VersionId !== VersionId ||
        !object.ContentLength ||
        object.ContentLength > maximum ||
        object.ServerSideEncryption !== 'aws:kms'
      )
        throw new Error('Invalid encrypted object version');
      const bytes = await object.Body.transformToByteArray();
      if (bytes.byteLength !== object.ContentLength) throw new Error('Incomplete object');
      return bytes;
    },
    async put(Key, Body) {
      // The retained deployment bucket supplies its own KMS key. An explicit AES256 override is forbidden.
      const result = await s3.send(
        new PutObjectCommand({ Bucket, Key, Body, ChecksumAlgorithm: 'SHA256', ...owner }),
      );
      if (!result.VersionId || result.ServerSideEncryption !== 'aws:kms')
        throw new Error('Unversioned or unencrypted object');
      return result.VersionId;
    },
  };
}

export const approvalRequestSchema = z.strictObject({
  schemaVersion: z.literal(1),
  deploymentId,
  revision: revisionSchema,
  approval: objectRefSchema,
});

export function releaseRuntime(environment: NodeJS.ProcessEnv) {
  const config = validate(
    z.object({
      DEPLOYMENT_ID: deploymentId,
      CONTROL_TABLE: z.string().regex(/^[A-Za-z0-9._-]+$/),
      MODE: z.enum(['msk', 'ebs']),
      ARTIFACT_BUCKET: bucketSchema,
      APPROVAL_BUCKET: bucketSchema.optional(),
      APPROVAL_PREFIX: z.literal('approvals/').optional(),
    }),
    environment,
    'environment',
  );
  const { DEPLOYMENT_ID: id, CONTROL_TABLE: TableName } = config;
  const control = DynamoDBDocumentClient.from(new DynamoDBClient({}));
  const objects = s3Objects(config.ARTIFACT_BUCKET);
  const approvals = s3Objects(config.APPROVAL_BUCKET ?? config.ARTIFACT_BUCKET);
  const get = async (pk: string, sk: string) =>
    (
      await control.send(
        new GetCommand({
          TableName,
          Key: { pk, sk },
          ConsistentRead: true,
        }),
      )
    ).Item;
  const insert = async (Item: Record<string, unknown>) => {
    try {
      await control.send(
        new PutCommand({ TableName, Item, ConditionExpression: 'attribute_not_exists(pk)' }),
      );
      return true;
    } catch (error) {
      if (error instanceof Error && error.name === 'ConditionalCheckFailedException') return false;
      throw error;
    }
  };
  const getApproval = async (revision: string, ref: ObjectRef) => {
    if (ref.key !== `approvals/${revision}.json`) throw new Error('Invalid approval scope');
    const bytes = await approvals.get(ref);
    verifyObject(ref, bytes);
    const approval = validate(approvalSchema, strictJson(bytes), 'approval');
    if (approval.deploymentId !== id || approval.candidate.revision !== revision) {
      throw new Error('Invalid approval scope or expiration');
    }
    if (approval.initialMsk)
      verifyObject(approval.initialMsk, await approvals.get(approval.initialMsk));
    return approval;
  };
  const approvalPk = 'APPROVAL#' + id;
  const ledger: RegistrationStore = {
    async getApproval(revision) {
      const row = await get(approvalPk, revision);
      return getApproval(revision, validate(objectRefSchema, row?.approval, 'approval'));
    },
    async getRelease(revision) {
      const record = await get('RELEASE#' + id, 'REV#' + revision);
      if (record) {
        validate(manifestRefSchema, record.candidate, 'candidate');
        if (
          record.deploymentId !== id ||
          record.pk !== 'RELEASE#' + id ||
          record.sk !== 'REV#' + revision
        ) {
          throw new Error('Conflicting release identity');
        }
      }
      return record as ReleaseRow | undefined;
    },
    async activeRevision() {
      const ssm = new SSMClient({});
      const Name = `/otel/${id}/active`;
      try {
        const { Parameter: p } = await ssm.send(new GetParameterCommand({ Name }));
        if (!p || p.Name !== Name || p.Type !== 'String' || !p.Value)
          throw new Error('Invalid pointer');
        const active = validate(manifestRefSchema, strictJson(Buffer.from(p.Value)), 'active');
        const row = await ledger.getRelease(active.revision);
        if (!isDeepStrictEqual(row?.candidate, active)) throw new Error('Unregistered pointer');
        return active.revision;
      } catch (error) {
        if (error instanceof ParameterNotFound) return null;
        throw error;
      } finally {
        ssm.destroy();
      }
    },
    insert,
  };
  return {
    context: { deploymentId: id, mode: config.MODE, now: Date.now() },
    objects,
    ledger,
    async approve(input: unknown) {
      const request = validate(approvalRequestSchema, input, 'approval');
      if (request.deploymentId !== id) throw new Error('Wrong deployment');
      const review = await getApproval(request.revision, request.approval);
      if (Date.parse(review.expiresAt) <= Date.now()) throw new Error('Expired approval');
      const row = { pk: approvalPk, sk: request.revision, approval: request.approval };
      if (!(await insert(row)) && !isDeepStrictEqual(await get(row.pk, row.sk), row))
        throw new Error('Approval conflict');
      return request;
    },
  };
}
