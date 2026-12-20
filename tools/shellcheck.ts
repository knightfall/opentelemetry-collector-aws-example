import { execFile as run } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { promisify } from 'node:util';

const execute = promisify(run);
const { stdout } = await execute('git', ['ls-files', '-co', '--exclude-standard', '-z']);
const files = stdout.split('\0').filter((path) => {
  if (!path || /(^|\/)(vendor|generated|dist|coverage|cdk\.out)\//.test(path)) return false;
  return (
    path.endsWith('.sh') ||
    (!path.split('/').at(-1)?.includes('.') &&
      /^#!.*\b(bash|sh)\b/.test(readFileSync(path, 'utf8').split('\n', 1)[0] ?? ''))
  );
});
if (files.length) {
  try {
    await execute('shellcheck', ['--', ...files]);
    console.log('ShellCheck passed for %d scripts', files.length);
  } catch (error) {
    if (error instanceof Error && 'stdout' in error) console.error(error.stdout);
    throw new Error('ShellCheck failed', { cause: error });
  }
} else {
  console.log('No operational shell scripts yet. The negative fixture runs in test:quality.');
}
