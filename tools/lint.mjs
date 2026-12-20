import { existsSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

// Reuse the same strict project-aware configuration for each batch. Let Node
// reclaim TypeScript's program graph between batches on memory-limited runners.
const eslint = fileURLToPath(new URL('../node_modules/eslint/bin/eslint.js', import.meta.url));
const batches = [
  ['automation'],
  ['bin', 'collector', 'lib', 'examples'],
  ['scripts', 'tools'],
  ['tests/unit', 'tests/automation', 'tests/durable', 'tests/infrastructure'],
];
const groups = batches
  .map((batch) => batch.filter((folder) => existsSync(folder)))
  .filter((batch) => batch.length);
const remaining = groups.flat().flatMap((dir) => ['--ignore-pattern', dir + '/**']);
for (const args of [...groups, [...remaining, '.']]) {
  const result = spawnSync(process.execPath, [eslint, '--max-warnings', '0', ...args], {
    stdio: 'inherit',
  });
  if (result.error) throw result.error;
  if (result.status !== 0) process.exit(result.status ?? 1);
}
