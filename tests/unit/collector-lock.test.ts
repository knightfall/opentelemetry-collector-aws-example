import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import {
  COLLECTOR_LOCK,
  EXAMPLE_LOCK,
  latestStable,
  checkDigest,
  verifyComponents,
  verifyReaderLock,
  verifyReaderBuild,
  REQUIRED_COMPONENTS,
} from '../../lib/releases/collector-lock.js';

const hash = (data: string) => createHash('sha256').update(data).digest('hex');
const release = {
  tag_name: 'v0.167.0',
  draft: false,
  prerelease: false,
  assets: [
    {
      name: 'otelcol-contrib_0.167.0_linux_amd64.tar.gz',
      digest: 'sha256:d18d46290e760f6bdd3bed1a5d867e3431609532f429976d70082f37418872b8',
    },
  ],
};
describe('collector-lock', () => {
  it('ignores drafts and prereleases, compares numeric version components', () => {
    expect(
      latestStable([
        { ...release, tag_name: 'v1.0.0', draft: true },
        { ...release, tag_name: 'v0.168.0-rc.1', prerelease: true },
        release,
        { ...release, tag_name: 'v0.99.0' },
      ]),
    ).toMatchObject({ version: '0.167.0', archiveSha256: EXAMPLE_LOCK.archiveSha256 });
    expect(COLLECTOR_LOCK).toEqual(EXAMPLE_LOCK);
    expect(() => latestStable([{ ...release, assets: [] }])).toThrow();
    expect(() => latestStable([{ ...release, prerelease: true }])).toThrow();
  });
  it('rejects a one-byte change and missing inventory', () => {
    checkDigest(Buffer.from('test'), hash('test'));
    expect(() => checkDigest(Buffer.from('tent'), hash('test'))).toThrow();
    const inventory = Object.fromEntries(
      Object.entries(REQUIRED_COMPONENTS).map(([name, components]) => [
        name,
        components.map((component) => ({ name: component })),
      ]),
    );
    expect(() =>
      verifyComponents({
        ...inventory,
        buildinfo: {
          command: 'otelcol-contrib',
          version: COLLECTOR_LOCK.version,
        },
      }),
    ).not.toThrow();
    expect(() => verifyComponents({ ...inventory, exporters: [] })).toThrow();
  });
  it('binds the recovery executable to the source, layout, object version and architecture', () => {
    const reader = {
      version: '1.0.0',
      goVersion: 'go1.27.4',
      architecture: 'amd64' as const,
      sourceRevision: 'a'.repeat(40),
      objectKey: 'releases/r0042/wal-reader-linux-amd64',
      versionId: 'v-reader-1',
      sha256: hash('reader'),
      layout: 1,
    };
    verifyReaderLock(reader, 'r0042', 1);
    for (const override of [
      { versionId: 'null' },
      { layout: 2 },
      { objectKey: '../wrong' },
      { sourceRevision: 'moving' },
      { goVersion: 'go1.22.0' },
    ]) {
      expect(() => verifyReaderLock({ ...reader, ...override }, 'r0042', 1)).toThrow();
    }
    expect(() => verifyReaderLock(reader, 'r0042', 1, Buffer.from('readex'))).toThrow();
  });
  it('pins exact Go build metadata, required modules and their downloaded sums', () => {
    const reader = {
      version: '1.0.0',
      goVersion: 'go1.27.4',
      architecture: 'amd64' as const,
      sourceRevision: 'b'.repeat(40),
      objectKey: 'releases/r0042/wal-reader-linux-amd64',
      versionId: 'test',
      sha256: hash('reader'),
      layout: 1,
    };
    const path =
      'github.com/knightfall/opentelemetry-collector-aws-example/scripts/ubuntu/wal-reader';
    const sums = readFileSync('scripts/ubuntu/wal-reader/go.sum', 'utf8');
    const required = new Set([
      'go.etcd.io/bbolt',
      'go.opentelemetry.io/collector/pdata',
      'go.opentelemetry.io/collector/pdata/xpdata',
    ]);
    const deps = sums
      .split('\n')
      .map((line) => line.split(' '))
      .filter(([p, v]) => p && required.has(p) && !v?.endsWith('/go.mod'))
      .map(([Path, Version, Sum]) => ({ Path, Version, Sum }));
    const build = {
      GoVersion: reader.goVersion,
      Path: path,
      Main: { Path: path },
      Deps: deps,
      Settings: Object.entries({
        '-buildmode': 'exe',
        '-trimpath': 'true',
        CGO_ENABLED: '0',
        GOARCH: 'amd64',
        GOOS: 'linux',
        vcs: 'git',
        'vcs.revision': reader.sourceRevision,
        'vcs.modified': 'false',
      }).map(([Key, Value]) => ({ Key, Value })),
    };
    verifyReaderBuild(reader, build, sums);
    for (const drift of [
      { Path: path + '-other' },
      { Deps: deps.slice(1) },
      { Deps: [...deps, { ...deps[0], Sum: 'fake' }] },
      { Deps: deps.map((d) => ({ ...d, Sum: 'modified' })) },
      { Deps: deps.map((d) => ({ ...d, Replace: { Path: 'other' } })) },
      {
        Settings: build.Settings.map((s) =>
          s.Key === 'vcs.modified' ? { ...s, Value: 'true' } : s,
        ),
      },
      {
        Settings: build.Settings.map((s) =>
          s.Key === 'vcs.revision' ? { ...s, Value: s.Value + 'f' } : s,
        ),
      },
      { Settings: [...build.Settings, { Key: 'GOOS', Value: 'windows' }] },
      { Settings: [...build.Settings, { Key: '-tags', Value: 'reconcile' }] },
      { Settings: [...build.Settings, { Key: '-tags', Value: 'other,reconcile' }] },
    ])
      expect(() => verifyReaderBuild(reader, { ...build, ...drift }, sums)).toThrow();
  });
});
