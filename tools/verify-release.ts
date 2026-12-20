import { execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { closeSync, mkdirSync, openSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { parse } from 'yaml';
import { extractCollector } from '../scripts/ubuntu/archive.js';
import { parseManifest, strictJson } from '../lib/releases/manifest.js';
import {
  checkDigest,
  COLLECTOR_LOCK as lock,
  latestStable,
  verifyComponents,
  verifyReaderLock,
  verifyReaderBuild,
} from '../lib/releases/collector-lock.js';

const { values } = parseArgs({
  options: {
    cache: { type: 'string', default: 'dist/release-cache' },
    refresh: { type: 'boolean', default: false },
    reader: { type: 'string' },
    manifest: { type: 'string' },
    trustedRoot: { type: 'string' },
  },
});
const cache = resolve(values.cache);
mkdirSync(cache, { recursive: true, mode: 0o700 });
const repo = 'open-telemetry/opentelemetry-collector-releases';
const site = 'https://github.com/' + repo;
const tag = 'v' + lock.version;
const file = resolve(cache, lock.name);
const binary = resolve(cache, 'otelcol-contrib');
const bundled = file + '.sigstore.json';
const metadata = resolve(cache, 'latest.json');

async function download(source: string, path: string, limit: number): Promise<void> {
  const response = await fetch(source, { signal: AbortSignal.timeout(180000) });
  if (!response.ok || !response.body) throw new Error('Release download failed');
  const chunks: Uint8Array[] = [];
  let length = 0;
  for await (const chunk of response.body) {
    length += chunk.length;
    if (length > limit) throw new Error('Release asset size exceeded');
    chunks.push(chunk);
  }
  const tmp = path + '.' + randomUUID();
  writeFileSync(tmp, Buffer.concat(chunks), { mode: 0o600, flag: 'wx' });
  renameSync(tmp, path);
}

if (values.refresh)
  await download('https://api.github.com/repos/' + repo + '/releases/latest', metadata, 8 << 20);
const latest = latestStable([JSON.parse(readFileSync(metadata, 'utf8'))]);
if (
  latest.name !== lock.name ||
  latest.version !== lock.version ||
  latest.archiveSha256 !== lock.archiveSha256
)
  throw new Error(
    'Upstream changed. Review the new version, provenance, queues, components and compatibility before amending the lock.',
  );
if (values.refresh) {
  const source = site + '/releases/download/' + tag + '/' + lock.name;
  await download(source, file, 256 << 20);
  await download(source + '.sha256', file + '.sha256', 1024);
  await download(source + '.sigstore.json', bundled, 1 << 20);
}
if (readFileSync(file + '.sha256', 'utf8').trim() !== lock.archiveSha256)
  throw new Error('Published checksum does not match the reviewed lock');
checkDigest(readFileSync(file), lock.archiveSha256);
execFileSync(
  'cosign',
  [
    'verify-blob',
    '--bundle',
    bundled,
    '--certificate-identity',
    site + '/.github/workflows/base-release.yaml@refs/tags/' + tag,
    '--certificate-oidc-issuer',
    'https://token.actions.githubusercontent.com',
    ...(values.trustedRoot ? ['--trusted-root', resolve(values.trustedRoot), '--offline'] : []),
    file,
  ],
  { stdio: 'inherit', timeout: 60000 },
);

extractCollector(file, binary, 0o700);
function capture(name: string, command: string, args: string[]) {
  const target = resolve(cache, name);
  const temp = target + '.' + randomUUID();
  const fd = openSync(temp, 'wx', 0o600);
  try {
    execFileSync(command, args, {
      timeout: 15000,
      stdio: ['ignore', fd, 'inherit'],
      env: { PATH: process.env.PATH, AWS_EC2_METADATA_DISABLED: 'true', GOTOOLCHAIN: 'local' },
    });
  } finally {
    closeSync(fd);
  }
  renameSync(temp, target);
  return readFileSync(target, 'utf8');
}
if (
  capture('version.txt', binary, ['--version']).trim() !==
  'otelcol-contrib version ' + lock.version
)
  throw new Error('Unexpected Collector version');
const components = capture('components.yaml', binary, ['components']);
const inventory = verifyComponents(parse(components));
const report = {
  ...lock,
  signer: site + '/.github/workflows/base-release.yaml@refs/tags/' + tag,
  componentsSha256: createHash('sha256').update(components).digest('hex'),
  counts: Object.fromEntries(
    Object.entries(inventory).map(([kind, names]) => [kind, names.length]),
  ),
  verifiedReader: false,
};
if (values.reader || values.manifest) {
  if (!values.reader || !values.manifest) throw new Error('Supply both --reader and --manifest');
  const manifest = parseManifest(readFileSync(values.manifest));
  if (
    manifest.durability !== 'ebs' ||
    !manifest.offlineReader ||
    manifest.collector.binarySha256 !== lock.binarySha256 ||
    manifest.collector.archiveSha256 !== lock.archiveSha256 ||
    manifest.collector.name !== lock.name
  )
    throw new Error('Mismatched historical Collector');
  const reader = manifest.offlineReader;
  const path = resolve(values.reader);
  verifyReaderLock(reader, manifest.revision, manifest.storage.layout, readFileSync(path));
  const build = capture('reader-build.json', 'go', ['version', '-m', '-json', path]);
  verifyReaderBuild(
    reader,
    strictJson(Buffer.from(build)),
    readFileSync('scripts/ubuntu/wal-reader/go.sum', 'utf8'),
  );
  report.verifiedReader = true;
}
console.log(JSON.stringify(report));
