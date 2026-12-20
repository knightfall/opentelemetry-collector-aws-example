import { readFileSync } from 'node:fs';
import { s3Objects } from '../lib/releases/aws.js';
import { liveInvoker, submitApproval } from '../lib/releases/client.js';
import { strictJson } from '../lib/releases/manifest.js';

try {
  const [reviewFile, bucket, alias, extra] = process.argv.slice(2);
  if (!reviewFile || !bucket || !alias || extra) throw new Error();
  const receipt = await submitApproval(
    strictJson(readFileSync(reviewFile)),
    s3Objects(bucket),
    liveInvoker(alias),
    Date.now(),
  );
  process.stdout.write(JSON.stringify(receipt) + '\n');
} catch {
  process.stderr.write(
    'Approval failed. Expected a reviewed JSON file, approval bucket and reviewer alias ARN.\n',
  );
  process.exitCode = 1;
}
