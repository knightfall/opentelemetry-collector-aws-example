import { readFileSync } from 'node:fs';
import { liveInvoker, requestRegistration } from '../lib/releases/client.js';
import { strictJson } from '../lib/releases/manifest.js';

try {
  const [requestFile, alias, extra] = process.argv.slice(2);
  if (!requestFile || !alias || extra) throw new Error();
  const receipt = await requestRegistration(
    strictJson(readFileSync(requestFile)),
    liveInvoker(alias),
  );
  process.stdout.write(JSON.stringify(receipt) + '\n');
} catch {
  process.stderr.write(
    'Registration failed. Expected a registration JSON file and registration alias ARN.\n',
  );
  process.exitCode = 1;
}
