import { createHash } from 'node:crypto';
import { z } from 'zod';

export type CollectorLock = Readonly<{
  version: string;
  architecture: 'amd64';
  name: string;
  archiveSha256: string;
  binarySha256: string;
}>;

// A release-preparation update is a reviewed change. Never run discovery on a host.
export const EXAMPLE_LOCK: CollectorLock = Object.freeze({
  version: '0.167.0',
  architecture: 'amd64',
  name: 'otelcol-contrib_0.167.0_linux_amd64.tar.gz',
  archiveSha256: 'd18d46290e760f6bdd3bed1a5d867e3431609532f429976d70082f37418872b8',
  binarySha256: 'febca994f386b476fc8548931f7b0fc1947a6b4f112496af029de0db37d37cc5',
});
export const COLLECTOR_LOCK = EXAMPLE_LOCK;
export const READER_TOOLCHAIN = 'go1.27.4';
export const REQUIRED_COMPONENTS = {
  receivers: ['otlp', 'kafka'],
  processors: ['memory_limiter', 'filter', 'transform'],
  exporters: ['clickhouse', 'otlp_http', 'kafka'],
  extensions: ['file_storage', 'health_check'],
} as const;
const upstream = z.object({
  tag_name: z.string(),
  draft: z.boolean(),
  prerelease: z.boolean(),
  assets: z.array(z.object({ name: z.string(), digest: z.string().nullish() })),
});
const semver = /^(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})$/;
const digest = /^[a-f0-9]{64}$/;
export function latestStable(releases: readonly unknown[]): Omit<CollectorLock, 'binarySha256'> {
  const candidates = releases
    .map((item) => upstream.parse(item))
    .filter(
      (item) =>
        !item.draft &&
        !item.prerelease &&
        item.tag_name.startsWith('v') &&
        semver.test(item.tag_name.slice(1)),
    )
    .sort((a, b) => b.tag_name.localeCompare(a.tag_name, 'en', { numeric: true }));
  const selected = candidates[0];
  if (!selected) throw new Error('No stable upstream Collector release');
  const version = selected.tag_name.slice(1);
  const name = 'otelcol-contrib_' + version + '_linux_amd64.tar.gz';
  const assets = selected.assets.filter((asset) => asset.name === name);
  const sum = assets[0]?.digest;
  if (assets.length !== 1 || !sum || !/^sha256:[a-f0-9]{64}$/.test(sum))
    throw new Error('Missing or ambiguous upstream Linux amd64 archive');
  return { version, name, architecture: 'amd64', archiveSha256: sum.slice(7) };
}
export function checkDigest(bytes: Uint8Array, expected: string): void {
  if (!digest.test(expected) || createHash('sha256').update(bytes).digest('hex') !== expected)
    throw new Error('Artifact SHA-256 mismatch');
}
export function verifyAmd64(bytes: Uint8Array): void {
  const header = Buffer.from(bytes.subarray(0, 20));
  if (
    header.length !== 20 ||
    header.readUInt32BE(0) !== 0x7f454c46 ||
    header[4] !== 2 ||
    header[5] !== 1 ||
    header.readUInt16LE(18) !== 62
  )
    throw new Error('Expected a Linux amd64 executable');
}

export function verifyComponents(input: unknown, lock = COLLECTOR_LOCK): Record<string, string[]> {
  const info = z
    .object({
      buildinfo: z.object({
        command: z.literal('otelcol-contrib'),
        version: z.literal(lock.version),
      }),
    })
    .passthrough()
    .parse(input);
  const result: Record<string, string[]> = {};
  for (const [kind, required] of Object.entries(REQUIRED_COMPONENTS)) {
    const actual = z
      .array(z.object({ name: z.string().min(1) }))
      .parse(info[kind])
      .map((component) => component.name)
      .sort();
    if (new Set(actual).size !== actual.length || required.some((name) => !actual.includes(name)))
      throw new Error('Collector component inventory mismatch in ' + kind);
    result[kind] = actual;
  }
  return result;
}

export type OfflineReaderLock = {
  version: string;
  goVersion: string;
  architecture: 'amd64';
  sourceRevision: string;
  objectKey: string;
  versionId: string;
  sha256: string;
  layout: number;
};
export function verifyReaderLock(
  lock: OfflineReaderLock,
  revision: string,
  layout: number,
  bytes?: Uint8Array,
  toolchain: string = READER_TOOLCHAIN,
): void {
  if (
    !/^r[0-9]{4,32}$/.test(revision) ||
    lock.layout !== 1 ||
    layout !== lock.layout ||
    lock.architecture !== 'amd64' ||
    !semver.test(lock.version) ||
    lock.goVersion !== toolchain ||
    !/^[a-f0-9]{40}$/.test(lock.sourceRevision) ||
    lock.objectKey !== 'releases/' + revision + '/wal-reader-linux-amd64' ||
    !/^[a-zA-Z0-9._=+/-]{1,1024}$/.test(lock.versionId) ||
    ['null', 'latest'].includes(lock.versionId.toLowerCase()) ||
    !digest.test(lock.sha256)
  )
    throw new Error('Incompatible offline reader lock');
  if (bytes) {
    checkDigest(bytes, lock.sha256);
    verifyAmd64(bytes);
  }
}

// Called by release preparation after checking the binary against the immutable
// reader object. Only read Go build metadata. Never execute a submitted reader.
export function verifyReaderBuild(reader: OfflineReaderLock, input: unknown, sums: string): void {
  const path =
    'github.com/knightfall/opentelemetry-collector-aws-example/scripts/ubuntu/wal-reader';
  const info = z
    .object({
      GoVersion: z.literal(READER_TOOLCHAIN),
      Path: z.literal(path),
      Main: z.object({ Path: z.literal(path), Replace: z.never().optional() }),
      Deps: z.array(
        z.object({
          Path: z.string(),
          Version: z.string(),
          Sum: z.string(),
          Replace: z.never().optional(),
        }),
      ),
      Settings: z.array(z.object({ Key: z.string(), Value: z.string() })),
    })
    .parse(input);
  const settings = new Map(info.Settings.map((s) => [s.Key, s.Value]));
  const required = {
    '-buildmode': 'exe',
    '-trimpath': 'true',
    CGO_ENABLED: '0',
    GOARCH: 'amd64',
    GOOS: 'linux',
    vcs: 'git',
    'vcs.revision': reader.sourceRevision,
    'vcs.modified': 'false',
  };
  if (
    reader.goVersion !== info.GoVersion ||
    settings.size !== info.Settings.length ||
    // The separate replay-clone mutator is built from this module with a tag.
    // Only the ordinary, untagged inspection executable can be a release reader.
    !!settings.get('-tags') ||
    Object.entries(required).some(([key, value]) => settings.get(key) !== value)
  )
    throw new Error('Unexpected reader build provenance');
  const modules = new Map(info.Deps.map((d) => [d.Path, d.Version]));
  const locked = new Set(sums.split('\n'));
  if (
    modules.size !== info.Deps.length ||
    modules.get('go.etcd.io/bbolt') !== 'v1.5.0' ||
    modules.get('go.opentelemetry.io/collector/pdata') !== 'v1.73.0' ||
    modules.get('go.opentelemetry.io/collector/pdata/xpdata') !== 'v0.167.0' ||
    info.Deps.some(({ Path, Version, Sum }) => !locked.has([Path, Version, Sum].join(' ')))
  )
    throw new Error('Unexpected reader dependencies');
}
