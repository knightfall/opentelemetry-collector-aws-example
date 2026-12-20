import { execFileSync } from 'node:child_process';
import {
  closeSync,
  copyFileSync,
  mkdirSync,
  mkdtempDisposableSync,
  openSync,
  readFileSync,
  readdirSync,
  writeFileSync,
} from 'node:fs';
import { dirname, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { build } from 'esbuild';
import { READER_TOOLCHAIN } from '../lib/releases/collector-lock.js';
import { hash } from '../scripts/ubuntu/system.js';
import { bootUnits, firewall, roleServices } from '../scripts/ubuntu/units.js';
import type { HostRole } from '../scripts/ubuntu/contract.js';

const { values } = parseArgs({
  options: {
    assets: { type: 'string' },
    output: { type: 'string', default: 'dist/host' },
  },
});
if (process.platform !== 'linux' || process.arch !== 'x64')
  throw new Error('Linux amd64 builder required');
const output = resolve(values.output);
const source = resolve('scripts/ubuntu');
const lock = JSON.parse(readFileSync(resolve(source, 'packages.json'), 'utf8')) as {
  node: { version: string; sha256: string };
  snapshot: { debs: Record<string, string> };
};
mkdirSync(output, { recursive: true });
const buildOptions = {
  platform: 'node' as const,
  target: 'node24',
  bundle: true,
  legalComments: 'eof' as const,
  sourcemap: false,
  minify: false,
};
await build({
  ...buildOptions,
  format: 'cjs',
  entryPoints: ['scripts/ubuntu/runtime.ts'],
  outfile: resolve(output, 'runtime.cjs'),
});
await build({
  ...buildOptions,
  format: 'esm',
  entryPoints: ['collector/forwarder/main.ts'],
  banner: {
    js: "import {createRequire as createNodeRequire} from 'node:module';const require=createNodeRequire(import.meta.url);",
  },
  outfile: resolve(output, 'forwarder.mjs'),
});
const include = resolve(dirname(process.execPath), '../include/node');
execFileSync(
  'cc',
  [
    '-std=c17',
    '-fPIC',
    '-O2',
    '-Wall',
    '-Werror',
    '-shared',
    '-I' + include,
    resolve(source, 'native.c'),
    '-o',
    resolve(output, 'native.node'),
  ],
  { stdio: 'inherit' },
);
if (values.assets) {
  if (
    process.versions.node !== lock.node.version ||
    hash(readFileSync(process.execPath)) !== lock.node.sha256
  )
    throw new Error('Pinned standalone runtime required');
  using temporary = mkdtempDisposableSync(resolve(output, 'bootstrap-'));
  const staging = temporary.path;
  const stage = (base: string, names: string[]) => {
    for (const name of names) copyFileSync(resolve(base, name), resolve(staging, name));
  };
  stage(source, [
    'install.py',
    'packages.json',
    'otel-control',
    'otel-credentials',
    'otel-check-wal',
  ]);
  stage(output, ['runtime.cjs', 'native.node']);
  stage(values.assets, [
    'amazon-cloudwatch-agent.deb',
    'amazon-cloudwatch-agent.deb.sig',
    'cw.gpg',
    'InRelease',
    'Packages.xz',
    ...Object.keys(lock.snapshot.debs),
  ]);
  copyFileSync(process.execPath, resolve(staging, 'node'));
  const env = { ...process.env, GOTOOLCHAIN: 'local', GOPROXY: 'off', CGO_ENABLED: '0' };
  const version = resolve(output, 'go-version.txt');
  const fd = openSync(version, 'w', 0o600);
  try {
    execFileSync('go', ['env', 'GOVERSION'], { env, stdio: ['ignore', fd, 'inherit'] });
  } finally {
    closeSync(fd);
  }
  if (readFileSync(version, 'utf8').trim() !== READER_TOOLCHAIN)
    throw new Error('Unexpected Go toolchain');
  execFileSync(
    'go',
    [
      '-C',
      'collector/schema/writer-check',
      'build',
      '-trimpath',
      '-mod=readonly',
      '-o',
      resolve(staging, 'otel-writer-check'),
      '.',
    ],
    { env, stdio: 'inherit' },
  );
  execFileSync(
    'go',
    [
      '-C',
      'scripts/ubuntu/wal-reader',
      'build',
      '-tags',
      'reconcile',
      '-trimpath',
      '-mod=readonly',
      '-o',
      resolve(staging, 'otel-reconcile-wal'),
      '.',
    ],
    { env, stdio: 'inherit' },
  );
  writeFileSync(resolve(staging, 'firewall.nft'), firewall);
  for (const role of Object.keys(roleServices) as HostRole[]) {
    writeFileSync(resolve(staging, role + '.json'), JSON.stringify(bootUnits(role)));
  }
  const contents = Object.fromEntries(
    readdirSync(staging)
      .sort()
      .map((name) => [name, hash(readFileSync(resolve(staging, name)))]),
  );
  writeFileSync(resolve(staging, 'contents.json'), JSON.stringify(contents));
  execFileSync(
    'python3',
    ['-I', '-c', "import runpy;runpy.run_path('install.py')['verify_assets']()"],
    { cwd: staging, stdio: 'inherit' },
  );
  const archive = resolve(output, 'bootstrap.tar.gz');
  execFileSync(
    'tar',
    [
      '--format=gnu',
      '--mtime=@0',
      '--owner=0',
      '--group=0',
      '--mode=0600',
      '--numeric-owner',
      '-czf',
      archive,
      '--',
      ...readdirSync(staging).sort(),
    ],
    { cwd: staging, stdio: 'inherit' },
  );
  const sha256 = hash(readFileSync(archive));
  const evidence = {
    schemaVersion: 1,
    node: lock.node.version,
    go: READER_TOOLCHAIN,
    loaderSha256: hash(readFileSync('lib/constructs/bootstrap.ts')),
    forwarderSha256: hash(readFileSync(resolve(output, 'forwarder.mjs'))),
    key: 'bootstrap/' + sha256 + '.tar.gz',
    sha256,
    contents,
  };
  writeFileSync(resolve(output, 'bootstrap-lock.json'), JSON.stringify(evidence, null, 2) + '\n');
  console.log(JSON.stringify({ archive, ...evidence }));
} else
  console.log(
    'Host, native peer checks and forwarder built. Supply --assets for the signed package mirror.',
  );
