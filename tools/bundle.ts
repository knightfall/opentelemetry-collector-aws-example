import { createHash } from 'node:crypto';
import { lstat, mkdir, mkdtemp, readdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { builtinModules, createRequire } from 'node:module';
import { dirname, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { build } from 'esbuild';
import type { Handler } from '../lib/constructs/functions.js';

// A total mapping makes type checking fail on an unimplemented CDK entry point.
const entries: Record<Handler, string> = {
  deployConfiguration: 'deployConfiguration',
  refreshCollectors: 'refreshCollectors',
  updateCollectors: 'updateCollectors',
  drainCollector: 'drainCollector',
  expandWalVolume: 'expandWalVolume',
  recoverWalVolume: 'recoverWalVolume',
  dispatchDeployment: 'dispatchDeployment',
  configureInventory: 'configureInventory',
  registerRelease: 'registerRelease',
  approveRelease: 'approveRelease',
  hook: 'hook',
  'retention-watchdog': 'retention-watchdog',
  reconciler: 'reconciler',
  readJournal: 'readJournal',
  verifyMarkers: 'verifyMarkers',
  dispositions: 'dispositions',
  initializeOffsets: 'initializeOffsets',
  observeKafka: 'observeKafka',
};

const final = resolve('dist/lambda');
await mkdir(dirname(final), { recursive: true });
const output = await mkdtemp(resolve('dist/.lambda-'));
const result = await build({
  entryPoints: Object.fromEntries(
    Object.entries(entries).map(([name, file]) => [name, 'automation/' + file + '.ts']),
  ),
  outdir: output,
  platform: 'node',
  format: 'esm',
  target: 'node24',
  splitting: true,
  bundle: true,
  minify: true,
  metafile: true,
  write: false,
  legalComments: 'eof',
  // debug can probe a terminal-only optional peer. Lambda logs use plain text.
  plugins: [
    {
      name: 'plain-logs',
      setup(builder) {
        builder.onResolve({ filter: /^supports-color$/ }, (args) =>
          args.importer.endsWith('/debug/src/node.js')
            ? { path: args.path, namespace: 'plain-logs' }
            : undefined,
        );
        builder.onLoad({ filter: /.*/, namespace: 'plain-logs' }, () => ({
          contents: 'module.exports = false;',
        }));
      },
    },
  ],
  banner: {
    js: "import {createRequire as makeRequire} from 'node:module';const require=makeRequire(import.meta.url);",
  },
  chunkNames: 'shared/[hash]',
});

let size = 0;
const require = createRequire(import.meta.url);
for (const [file, details] of Object.entries(result.metafile.outputs)) {
  for (const dependency of details.imports) {
    if (
      dependency.external &&
      !dependency.path.startsWith('node:') &&
      !builtinModules.includes(dependency.path)
    ) {
      throw new Error('Unbundled dependency ' + dependency.path + ' in ' + file);
    }
  }
  size += details.bytes;
}
// Platformatic uses createRequire() to load the sole LRU implementation on demand.
if (result.outputFiles.some((f) => f.text.includes('mnemonist/lru-cache.js'))) {
  const packageName = 'mnemonist/lru-cache.js';
  const embedded = await build({
    entryPoints: [require.resolve(packageName)],
    platform: 'node',
    format: 'cjs',
    bundle: true,
    write: false,
  });
  const file = embedded.outputFiles[0];
  if (!file) throw new Error('Missing cache implementation');
  const path = 'node_modules/' + packageName;

  size += file.contents.byteLength;
  await mkdir(dirname(join(output, path)), { recursive: true });
  await writeFile(join(output, path), file.contents);
}
// The Kafka code opens this file relative to its ESM module at load time.
const wasmPath = join(dirname(require.resolve('@platformatic/wasm-utils')), 'native.wasm');
const wasm = await readFile(wasmPath);
await mkdir(join(output, 'dist'));
await writeFile(join(output, 'dist/native.wasm'), wasm);
size += wasm.byteLength;
if (size > 245 * 1024 * 1024) throw new Error('Lambda asset exceeds packaging budget');
for (const file of result.outputFiles) {
  await mkdir(dirname(file.path), { recursive: true });
  await writeFile(file.path, file.contents);
}
await writeFile(join(output, 'package.json'), '{"type":"module"}\n');
for (const name of Object.keys(entries)) {
  const path = join(output, name + '.js');
  const loaded: unknown = await import(pathToFileURL(path).href);
  if (
    !loaded ||
    typeof loaded !== 'object' ||
    !('handler' in loaded) ||
    typeof loaded.handler !== 'function' ||
    !(await readFile(path)).length
  )
    throw new Error('No callable handler for ' + name);
}
// Only replace a complete previous build. Preserve unknown, edited and linked files.
const stamp = '.build-digest';
async function digest(dir: string) {
  if (!(await lstat(dir)).isDirectory()) throw new Error('Expected a Lambda asset directory');
  const files = await readdir(dir, { recursive: true, withFileTypes: true });
  const hash = createHash('sha256');
  const names: string[] = [];
  for (const file of files) {
    if (file.isDirectory()) continue;
    if (!file.isFile()) throw new Error('Unexpected Lambda asset entry');
    const relative = join(file.parentPath, file.name).slice(dir.length + 1);
    if (relative !== stamp) names.push(relative);
  }
  for (const name of names.sort()) {
    const bytes = await readFile(join(dir, name));
    hash.update(JSON.stringify([name, bytes.length])).update(bytes);
  }
  return hash.digest('hex');
}
await writeFile(join(output, stamp), await digest(output));
const prior = await lstat(final).catch((e: unknown) => {
  if (e instanceof Error && 'code' in e && e.code === 'ENOENT') return null;
  throw e;
});
const saved = output + '-prior';
if (prior) {
  if (
    !prior.isDirectory() ||
    (await digest(final)) !== (await readFile(join(final, stamp), 'utf8'))
  )
    throw new Error('Refusing to replace a modified Lambda bundle.');
  await rename(final, saved);
}
try {
  await rename(output, final);
} catch (error) {
  if (prior) await rename(saved, final);
  throw error;
}
if (prior) await rm(saved, { recursive: true });
console.log(
  Object.keys(entries).length +
    ' offline Lambda entry points, ' +
    size +
    ' bytes before compression',
);
