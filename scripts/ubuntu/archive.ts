import { spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import {
  closeSync,
  constants,
  fchmodSync,
  fstatSync,
  fsyncSync,
  openSync,
  readSync,
  renameSync,
} from 'node:fs';
import { dirname } from 'node:path';
import { COLLECTOR_LOCK, verifyAmd64 } from '../../lib/releases/collector-lock.js';
import { requireProof } from './authority.js';

function digest(fd: number, executable: boolean) {
  const hash = createHash('sha256');
  const chunk = Buffer.alloc(1 << 20);
  const stat = fstatSync(fd);
  requireProof(
    stat.isFile() && stat.size > 0 && stat.size <= 512 << 20 && stat.nlink === 1,
    'ARCHIVE_SIZE',
  );
  let position = 0;
  while (position < stat.size) {
    const n = readSync(fd, chunk, 0, chunk.length, position);
    requireProof(n > 0, 'ARTIFACT_TRUNCATED');
    if (!position && executable) verifyAmd64(chunk.subarray(0, n));
    hash.update(chunk.subarray(0, n));
    position += n;
  }
  return hash.digest('hex');
}

export function fileDigest(path: string, executable = false) {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    return digest(fd, executable);
  } finally {
    closeSync(fd);
  }
}

// The archive and output directories are private to the trusted installer. Extract a
// single member to an already-open file. Archive paths can never choose a destination.
export function extractCollector(archive: string, binary: string, mode: 0o755 | 0o700) {
  const source = openSync(
    archive,
    constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
  );
  const tmp = binary + '.' + randomUUID();
  try {
    requireProof(digest(source, false) === COLLECTOR_LOCK.archiveSha256, 'ARCHIVE_DIGEST');
    const output = openSync(
      tmp,
      constants.O_CREAT | constants.O_EXCL | constants.O_RDWR | constants.O_NOFOLLOW,
      0o600,
    );
    try {
      const result = spawnSync('/usr/bin/tar', ['-xOzf', '-', '--', 'otelcol-contrib'], {
        stdio: [source, output, 'ignore'],
        timeout: 90000,
        env: { PATH: '/usr/bin:/bin', LANG: 'C' },
      });
      requireProof(
        !result.error &&
          result.status === 0 &&
          digest(output, true) === COLLECTOR_LOCK.binarySha256,
        'BINARY_DIGEST',
      );
      fchmodSync(output, mode);
      fsyncSync(output);
    } finally {
      closeSync(output);
    }
  } finally {
    closeSync(source);
  }
  renameSync(tmp, binary);
  const directory = openSync(
    dirname(binary),
    constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW,
  );
  try {
    fsyncSync(directory);
  } finally {
    closeSync(directory);
  }
}
