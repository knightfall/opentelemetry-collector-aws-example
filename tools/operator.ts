import { parse } from './operator/args.js';
import { execute } from './operator/run.js';

try {
  const result = await execute(parse(process.argv.slice(2)));
  process.stdout.write(
    (typeof result === 'string' ? result : JSON.stringify(result, null, 2)) + '\n',
  );
  if (typeof result === 'object' && 'gaps' in result && result.gaps.length) process.exitCode = 2;
} catch (error) {
  const message =
    error instanceof Error && error.message === 'SUBMISSION_UNKNOWN'
      ? 'Submission unconfirmed. Inspect the original operation or approval record before any further request.'
      : 'Command refused or evidence unavailable. Check the target, session, request and operator help.';
  process.stderr.write(message + '\n');
  process.exitCode = 1;
}
