import { createHash } from 'node:crypto';
import { RegionInfo } from 'aws-cdk-lib/region-info';
import type { Environment } from '../types.js';

/** Build identifiers without creating reverse CloudFormation dependencies. */
export function names({ deploymentId, env }: Pick<Environment, 'deploymentId' | 'env'>) {
  const { partition } = RegionInfo.get(env.region);
  if (!partition || !/^[a-z][a-z0-9-]{0,30}$/.test(deploymentId) || !/^\d{12}$/.test(env.account))
    throw new Error('Expected a resolved deployment, region and account');
  const prefix = 'otel-' + deploymentId;
  function arn(service: string, resource: string) {
    const region = ['iam', 's3'].includes(service) ? '' : env.region;
    const account = service === 's3' ? '' : env.account;
    return `arn:${partition}:${service}:${region}:${account}:${resource}`;
  }
  const bucket = [prefix, env.account, env.region].join('-');
  const role = (name: string) => arn('iam', 'role/' + prefix + '-' + name);
  const alias = (name: string) => arn('lambda', 'function:' + prefix + '-' + name + ':live');
  return {
    prefix,
    arn,
    role,
    alias,
    partition,
    bucket:
      bucket.length <= 63
        ? bucket
        : 'otel-' + createHash('sha256').update(bucket).digest('hex').slice(0, 40),
    table: prefix + '-control',
    dispositions: prefix + '-dispositions',
    active: '/otel/' + deploymentId + '/active',
  };
}
