import { execFile } from 'node:child_process';
import { mkdtempDisposableSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { resolve, join } from 'node:path';
import { promisify } from 'node:util';
import ts from 'typescript';
import { ESLint } from 'eslint';
import { check } from 'prettier';
import { expect, it } from 'vitest';

it('checks the project compiler settings against an unchecked index and an optional field', () => {
  using fixture = mkdtempDisposableSync(join(tmpdir(), 'otel-types-'));
  const config = join(fixture.path, 'tsconfig.json');
  writeFileSync(
    config,
    JSON.stringify({
      extends: resolve('tsconfig.json'),
      include: ['sample.ts'],
      compilerOptions: { rootDir: '.', types: [], skipLibCheck: true },
    }),
  );
  writeFileSync(
    join(fixture.path, 'sample.ts'),
    'declare const hosts: string[]; const first: string = hosts[0];\n' +
      'const config: { enabled?: boolean } = {enabled:undefined};\n',
  );
  const project = ts.getParsedCommandLineOfConfigFile(
    config,
    {},
    {
      ...ts.sys,
      onUnRecoverableConfigFileDiagnostic(diagnostic) {
        throw new Error(String(diagnostic.code));
      },
    },
  );
  if (!project) throw new Error('Invalid project configuration');
  expect(project.errors).toEqual([]);
  const program = ts.createProgram(project.fileNames, project.options);
  expect(program.getSemanticDiagnostics().map((d) => d.code)).toEqual(
    expect.arrayContaining([2322, 2375]),
  );
}, 30000);

it('type-aware lint rejects an unawaited SDK call and an incomplete union switch', async () => {
  // The negative fixture needs the real rules, but loading the entire CDK program
  // again inside Vitest can exceed the runner's heap. Full project lint runs separately.
  using fixture = mkdtempDisposableSync(join(tmpdir(), 'otel-lint-'));
  const filePath = join(fixture.path, 'sample.ts');
  writeFileSync(filePath, '');
  writeFileSync(
    join(fixture.path, 'tsconfig.json'),
    JSON.stringify({
      extends: resolve('tsconfig.json'),
      include: ['sample.ts'],
      compilerOptions: { rootDir: '.', types: [] },
    }),
  );
  const linter = new ESLint({
    cwd: fixture.path,
    overrideConfigFile: resolve('eslint.config.mjs'),
    overrideConfig: { languageOptions: { parserOptions: { tsconfigRootDir: fixture.path } } },
  });
  const [report] = await linter.lintText(
    'declare const sdk: { send(): Promise<void> }; sdk.send();\n' +
      "declare const mode: 'msk' | 'ebs'; switch (mode) { case 'msk': break; }",
    { filePath },
  );
  expect(report?.messages.map((message) => message.ruleId)).toEqual(
    expect.arrayContaining([
      '@typescript-eslint/no-floating-promises',
      '@typescript-eslint/switch-exhaustiveness-check',
    ]),
  );
}, 60_000);

it('Prettier in check mode detects an isolated formatting violation', async () => {
  expect(await check('let    a=   2', { parser: 'typescript' })).toBe(false);
});

it('ShellCheck rejects unsafe expansion', async () => {
  await expect(
    promisify(execFile)('shellcheck', ['--shell=bash', 'tests/quality/fixtures/expansion.invalid']),
  ).rejects.toMatchObject({ code: 1, stdout: expect.stringContaining('SC2086') });
});
