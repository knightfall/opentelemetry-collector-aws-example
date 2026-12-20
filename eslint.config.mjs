import js from '@eslint/js';
import tseslint from 'typescript-eslint';
import awscdk from 'eslint-plugin-awscdk';
import { defineConfig, globalIgnores } from 'eslint/config';

export default defineConfig(
  globalIgnores([
    '**/dist/**',
    '**/.local/**',
    '**/reports/**',
    '**/cdk.out/**',
    '**/coverage/**',
    '**/vendor/**',
    '**/generated/**',
  ]),
  {
    files: ['**/*.ts'],
    extends: [js.configs.recommended, tseslint.configs.recommended],
    languageOptions: {
      parserOptions: { projectService: true, tsconfigRootDir: import.meta.dirname },
    },
    rules: {
      '@typescript-eslint/no-floating-promises': 'error',
      '@typescript-eslint/no-misused-promises': 'error',
      '@typescript-eslint/switch-exhaustiveness-check': 'error',
      '@typescript-eslint/no-unused-vars': [
        'error',
        { argsIgnorePattern: '^_', varsIgnorePattern: '^_', caughtErrorsIgnorePattern: '^_' },
      ],
    },
  },
  {
    files: ['lib/**/*.ts', 'bin/**/*.ts'],
    plugins: { awscdk },
    rules: {
      'awscdk/no-import-private': 'error',
      'awscdk/no-mutable-property-of-props-interface': 'error',
      'awscdk/prevent-construct-id-collision': 'error',
      'awscdk/no-unused-props': 'error',
    },
  },
);
