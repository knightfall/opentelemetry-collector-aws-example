import { ListServiceQuotasCommand, ServiceQuotasClient } from '@aws-sdk/client-service-quotas';
import { DescribeVolumesCommand, DescribeVolumesModificationsCommand } from '@aws-sdk/client-ec2';
import { config, bounded, type Scope } from './aws.js';
import { compute } from './compute.js';
import { requireEvidence } from './contracts.js';

const purpose = ' for General Purpose SSD (gp3) volumes, in TiB';
export async function limits(s: Scope) {
  const service = new ServiceQuotasClient(config(s));
  const quotas = new Map<string, number>();
  let token: string | undefined;
  for (let page = 0; page < 10; page++) {
    const r = await service.send(
      new ListServiceQuotasCommand({ ServiceCode: 'ebs', MaxResults: 100, NextToken: token }),
      bounded(),
    );
    for (const quota of r.Quotas ?? [])
      if (quota.QuotaName && quota.Value) quotas.set(quota.QuotaName, quota.Value * 1024);
    token = r.NextToken;
    if (!token) break;
  }
  const storageQuotaGiB = quotas.get('Storage' + purpose),
    modificationQuotaGiB = quotas.get('Storage modifications' + purpose);
  requireEvidence(!token && storageQuotaGiB && modificationQuotaGiB, 'QUOTA_UNKNOWN');
  return { storageQuotaGiB, modificationQuotaGiB };
}
export async function storageUsage(s: Scope) {
  let totalGiB = 0;
  let token: string | undefined;
  for (let page = 0; page < 20; page++) {
    const result = await compute(s).send(
      new DescribeVolumesCommand({
        Filters: [{ Name: 'volume-type', Values: ['gp3'] }],
        MaxResults: 500,
        NextToken: token,
      }),
      bounded(),
    );
    for (const v of result.Volumes ?? []) {
      requireEvidence(v.Size && v.VolumeType === 'gp3', 'UNVERIFIED_PROVISIONING');
      totalGiB += v.Size;
    }
    token = result.NextToken;
    if (!token) break;
  }
  requireEvidence(!token, 'STORAGE_QUOTA_PAGE_LIMIT');
  return totalGiB;
}
export async function changesInProgress(s: Scope) {
  let modifyingGiB = 0;
  let token: string | undefined;
  for (let page = 0; page < 20; page++) {
    const result = await compute(s).send(
      new DescribeVolumesModificationsCommand({
        Filters: [{ Name: 'modification-state', Values: ['modifying', 'optimizing'] }],
        MaxResults: 500,
        NextToken: token,
      }),
      bounded(),
    );
    for (const v of result.VolumesModifications ?? []) {
      requireEvidence(v.TargetVolumeType && v.TargetSize, 'UNKNOWN_MODIFICATION_SIZE');
      if (v.TargetVolumeType === 'gp3') modifyingGiB += v.TargetSize;
    }
    token = result.NextToken;
    if (!token) break;
  }
  requireEvidence(!token, 'MODIFICATION_QUOTA_PAGE_LIMIT');
  return modifyingGiB;
}
