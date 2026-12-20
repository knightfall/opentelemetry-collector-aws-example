import { closeSync, constants, fstatSync, openSync, readSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { z } from 'zod';
import { identifier, requireEvidence } from '../../automation/contracts.js';
import { strictJson } from '../../lib/releases/manifest.js';
import { target } from './drill.js';

const path = z
  .string()
  .min(1)
  .max(4096)
  .refine((name) =>
    [...name].every((character) => character >= ' ' && !'{}[]'.includes(character)),
  );
const flags = z.strictObject({
  account: target.shape.account,
  region: target.shape.region,
  deployment: target.shape.deploymentId,
});
const args = z.discriminatedUnion('command', [
  z.strictObject({ command: z.literal('help') }),
  z.strictObject({ command: z.literal('drill'), incident: path }),
  flags.extend({ command: z.literal('status') }),
  flags.extend({ command: z.literal('workflow'), operation: identifier }),
  flags.extend({ command: z.literal('approval'), request: path }),
  flags.extend({ command: z.literal('plan'), request: path }),
  flags.extend({
    command: z.literal('submit'),
    request: path,
    sha256: z.string().regex(/^[a-f0-9]{64}$/),
  }),
]);
export function parse(argv: string[]) {
  const [command = 'help', ...rest] = argv;
  const options = Object.fromEntries(
    ['region', 'account', 'deployment', 'operation', 'request', 'incident', 'sha256'].map((key) => [
      key,
      { type: 'string' as const },
    ]),
  );
  const { values, tokens } = parseArgs({
    args: rest,
    strict: true,
    allowPositionals: false,
    tokens: true,
    options,
  });
  requireEvidence(tokens.length === Object.keys(values).length, 'DUPLICATE_FLAG');
  const parsed = args.parse({ command: command === '--help' ? 'help' : command, ...values });
  if (parsed.command === 'help' || parsed.command === 'drill') return parsed;
  const { account, region, deployment: deploymentId, ...specific } = parsed;
  return { ...specific, scope: { account, region, deploymentId } };
}

/** No stdin, symlink following, FIFOs, duplicate JSON keys or unbounded reads. */
export function readRequest(file: string) {
  const fd = openSync(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const stat = fstatSync(fd);
    const max = 256 * 1024;
    requireEvidence(stat.isFile() && stat.size > 0 && stat.size <= max, 'INVALID_INPUT_FILE');
    const data = Buffer.alloc(stat.size + 1);
    let bytes = 0;
    while (bytes < data.length) {
      const count = readSync(fd, data, bytes, data.length - bytes, null);
      if (!count) break;
      bytes += count;
    }
    requireEvidence(bytes === stat.size, 'INPUT_CHANGED');
    return strictJson(data.subarray(0, bytes), max);
  } finally {
    closeSync(fd);
  }
}
