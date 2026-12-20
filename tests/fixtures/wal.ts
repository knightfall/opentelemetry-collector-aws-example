import { execFileSync } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { existsSync, copyFileSync, lstatSync, readFileSync, readdirSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { z } from 'zod';
import { LocalRun, type ManagedProcess } from './local.js';

const name = /^exporter_(clickhouse_main|otlp_http_[ab])_(metrics|traces|logs)$/;
const report = z.strictObject({
  id: z.string().regex(name),
  first: z.int().nonnegative(),
  next: z.int().nonnegative(),
  pending: z.int().nonnegative(),
  items: z.int().nonnegative(),
  dispatched: z.int().nonnegative(),
  decodable: z.literal(true),
  digest: z.string().regex(/^[a-f0-9]{64}$/),
  itemDigest: z.string().regex(/^[a-f0-9]{64}$/),
});
function inventory(path: string) {
  if (!lstatSync(path).isDirectory()) throw new Error('Not a disposable directory');
  const files = readdirSync(path).sort();
  if (!files.length || files.length > 9) throw new Error('No supported WAL queues');
  const hash = createHash('sha256');
  for (const file of files) {
    const location = join(path, file);
    const stat = lstatSync(location);
    if (!name.test(file) || !stat.isFile() || stat.nlink !== 1 || stat.size > 256 * 1024 * 1024)
      throw new Error('Unknown queue identity');
    hash.update(file + '\0' + stat.size + '\0');
    hash.update(readFileSync(location));
  }
  return { files, digest: hash.digest('hex') };
}

export class SealedQueues {
  private readonly copies = new Set<string>();
  readonly digest: string;
  private readonly reference: string;
  constructor(
    private readonly run: LocalRun,
    private readonly path: string,
    writer: ManagedProcess,
  ) {
    if (!run.disposable.has(path) || !writer.terminated())
      throw new Error('Unfenced synthetic writer');
    this.digest = inventory(path).digest;
    this.reference = run.file('source-' + randomBytes(8).toString('hex') + '.sha256', this.digest);
  }
  clone() {
    const source = inventory(this.path);
    if (source.digest !== this.digest || readFileSync(this.reference, 'utf8') !== this.digest)
      throw new Error('Source was modified');
    const path = this.run.folder('wal-copy-' + randomBytes(8).toString('hex'));
    for (const name of source.files) copyFileSync(join(this.path, name), join(path, name));
    this.copies.add(path);
    this.verify(path);
    return path;
  }
  verify(path: string) {
    if (!this.copies.has(path) || inventory(path).digest !== this.digest)
      throw new Error('Unverified clone');
  }
  inspect(path: string, id: string) {
    this.verify(path);
    if (!name.test(id)) throw new Error('Unknown queue');
    const reader = resolve('.local/bin/synthetic-reader');
    if (!existsSync(reader))
      execFileSync('bash', ['tests/fixtures/wal/build-reader.sh'], {
        stdio: 'ignore',
        timeout: 120000,
      });
    try {
      const content = execFileSync(reader, ['-test.run', '^TestInspectDisposable$'], {
        env: { TEST_CLONE: path, TEST_QUEUE: id },
        stdio: ['ignore', 'pipe', 'ignore'],
        encoding: 'utf8',
        maxBuffer: 8192,
        timeout: 6000,
      });
      const line = content.split('\n').find((line) => line.startsWith('FIXTURE '));
      if (!line) throw new Error();
      const result = report.parse(JSON.parse(line.slice(8)));
      if (result.id !== id) throw new Error();
      this.verify(path);
      return result;
    } catch {
      throw new Error('Unreadable WAL clone');
    }
  }
}
