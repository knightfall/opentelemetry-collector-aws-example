import type { Image } from '@aws-sdk/client-ec2';
import type { HostRole } from '../../scripts/ubuntu/contract.js';

export { parseHostAction } from '../../scripts/ubuntu/contract.js';
export type { HostAction, HostInspection, HostResult } from '../../scripts/ubuntu/contract.js';

export const UBUNTU_PARAMETER =
  '/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id';
const canonicalOwner = '099720109477';

export function verifyUbuntuImage(id: string, image: Image) {
  const disks = image.BlockDeviceMappings?.filter((d) => d.DeviceName === image.RootDeviceName);
  const root = disks?.[0]?.Ebs;
  if (
    !/^ami-[a-f0-9]{17}$/.test(id) ||
    id !== image.ImageId ||
    image.OwnerId !== canonicalOwner ||
    image.State !== 'available' ||
    !image.Name?.includes('/ubuntu-noble-24.04-amd64-server-') ||
    image.Architecture !== 'x86_64' ||
    image.VirtualizationType !== 'hvm' ||
    image.RootDeviceType !== 'ebs' ||
    !image.RootDeviceName ||
    !image.CreationDate ||
    !Number.isFinite(Date.parse(image.CreationDate)) ||
    disks?.length !== 1 ||
    !root?.SnapshotId ||
    !/^snap-[a-f0-9]{17}$/.test(root.SnapshotId) ||
    !root.VolumeSize ||
    !Number.isSafeInteger(root.VolumeSize) ||
    root.VolumeSize < 1
  )
    throw new Error('Unexpected Ubuntu image identity or root mapping');
  return {
    amiId: id,
    ownerId: image.OwnerId,
    createdAt: image.CreationDate,
    architecture: 'amd64' as const,
    rootDevice: image.RootDeviceName,
    snapshotId: root.SnapshotId,
    rootGiB: root.VolumeSize,
  };
}

// Only call during approved image preparation. CDK synthesis and boot have no AMI lookup.
export async function resolveUbuntuImage(region: string) {
  const { SSMClient, GetParameterCommand } = await import('@aws-sdk/client-ssm');
  const { EC2Client, DescribeImagesCommand } = await import('@aws-sdk/client-ec2');
  const result = await new SSMClient({ region }).send(
    new GetParameterCommand({ Name: UBUNTU_PARAMETER }),
  );
  const id = result.Parameter?.Value;
  if (!id || !/^ami-[a-f0-9]{17}$/.test(id)) throw new Error('Missing Canonical image reference');
  const response = await new EC2Client({ region }).send(
    new DescribeImagesCommand({
      ImageIds: [id],
      Owners: [canonicalOwner],
    }),
  );
  const image = response.Images?.[0];
  if (response.Images?.length !== 1 || !image)
    throw new Error('Expected exactly one Canonical image');
  return verifyUbuntuImage(id, image);
}

export type BootstrapOptions = {
  deploymentId: string;
  role: HostRole;
  region: string;
  bucket: string;
  key: string;
  versionId: string;
  sha256: string;
};

// Cloud-init starts with only stock Ubuntu tools. Sign the version-specific S3 request
// in memory. Validate the entire asset before extracting any regular file or executing code.
export function renderBootstrap(options: BootstrapOptions): string {
  const { deploymentId, role, region, bucket, key, versionId, sha256 } = options;
  if (
    !/^[a-z0-9][a-z0-9-]{0,62}$/.test(deploymentId) ||
    !['ebs-ingress', 'msk-ingress', 'msk-egress', 'wal-replay'].includes(role) ||
    !/^[a-z]{2}(-[a-z0-9]+)+-[0-9]+$/.test(region) ||
    !/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/.test(bucket) ||
    !/^bootstrap\/[A-Za-z0-9._/-]{1,900}$/.test(key) ||
    key.split('/').some((part) => !part || part === '..' || part === '.') ||
    !/^[A-Za-z0-9._=+/-]{1,1024}$/.test(versionId) ||
    ['null', 'latest'].includes(versionId.toLowerCase()) ||
    !/^[a-f0-9]{64}$/.test(sha256)
  )
    throw new Error('Unpinned or invalid bootstrap asset');
  const identity = JSON.stringify({ deploymentId, role, region, bucket, key, versionId, sha256 });
  return String.raw`#!/usr/bin/python3 -I
import datetime, hashlib, hmac, json, os, pathlib, re, shutil, subprocess, tarfile, tempfile
from urllib.parse import quote
from urllib.request import build_opener, HTTPRedirectHandler, ProxyHandler, Request
cfg = ${identity}
os.umask(0o077)
class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None
opener = build_opener(ProxyHandler({}), NoRedirect())
def request(url, headers, method='GET', timeout=10):
    return opener.open(Request(url, headers=headers, method=method), timeout=timeout)
def load(target):
    imds = 'http://169.254.169.254/latest/'
    token = request(imds+'api/token', {'X-aws-ec2-metadata-token-ttl-seconds': '60'}, 'PUT').read().decode()
    hdr = {'X-aws-ec2-metadata-token': token}
    base = imds+'meta-data/iam/security-credentials/'
    name = request(base, hdr).read().decode()
    if not re.fullmatch(r'[a-zA-Z0-9+=,.@_-]{1,64}', name):
        raise ValueError()
    creds = json.load(request(base+name, hdr))
    region = cfg['region']
    host = cfg['bucket']+'.s3.'+region+'.amazonaws.com'
    path = '/'+quote(cfg['key'], safe='/-_.~')
    query = 'versionId='+quote(cfg['versionId'], safe='')
    date = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    scope = date[:8]+'/'+region+'/s3/aws4_request'
    body = hashlib.sha256(b'').hexdigest()
    headers = {'host':host, 'x-amz-content-sha256':body, 'x-amz-date':date, 'x-amz-security-token':creds['Token']}
    signed = ';'.join(sorted(headers))
    canonical = ''.join(k+':'+headers[k]+'\n' for k in sorted(headers))
    message = '\n'.join(['GET', path, query, canonical, signed, body])
    to_sign = '\n'.join(['AWS4-HMAC-SHA256', date, scope, hashlib.sha256(message.encode()).hexdigest()])
    key = ('AWS4'+creds['SecretAccessKey']).encode()
    for part in scope.split('/'):
        key = hmac.digest(key, part.encode(), 'sha256')
    signature = hmac.digest(key, to_sign.encode(), 'sha256').hex()
    headers['Authorization'] = 'AWS4-HMAC-SHA256 Credential='+creds['AccessKeyId']+'/'+scope+', SignedHeaders='+signed+', Signature='+signature
    with request('https://'+host+path+'?'+query, headers, timeout=120) as response, target.open('xb') as out:
        if response.headers.get('x-amz-version-id') != cfg['versionId']:
            raise ValueError()
        while chunk := response.read(1024*1024):
            if out.tell()+len(chunk) > 2**30:
                raise ValueError()
            out.write(chunk)
    with target.open('rb') as source:
        if hashlib.file_digest(source, 'sha256').hexdigest() != cfg['sha256']:
            raise ValueError()
try:
    with tempfile.TemporaryDirectory(dir='/var/tmp') as work:
        root = pathlib.Path(work)
        load(root/'asset.tar.gz')
        with tarfile.open(root/'asset.tar.gz', mode='r:gz') as bundle:
            for f in bundle:
                if not f.isfile() or not re.fullmatch(r'[a-zA-Z0-9_][a-zA-Z0-9._+-]*', f.name):
                    raise ValueError()
                with bundle.extractfile(f) as source, (root/f.name).open('xb') as out:
                    shutil.copyfileobj(source, out)
        (root/'host.json').write_text(json.dumps(cfg))
        subprocess.run(['/usr/bin/python3', '-I', str(root/'install.py')], cwd=work, check=True)
except Exception:
    raise SystemExit('Verified bootstrap failed. Keep data services stopped.')
`;
}
