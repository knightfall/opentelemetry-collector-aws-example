import { constants, closeSync, fstatSync, lstatSync, openSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { strictJson } from '../../lib/releases/manifest.js';
import { loadTargets, startForwarder } from './server.js';

function routes() {
  const [program, source] = process.argv.slice(1);
  const revision = /^\/opt\/otel\/releases\/(r[0-9]{4,32})\/forwarder\.mjs$/.exec(
    program ?? '',
  )?.[1];
  if (
    !revision ||
    !source ||
    process.argv.length !== 3 ||
    source !== '/run/otel-forwarder/' + revision + '/routes.json' ||
    process.env.NODE_TLS_REJECT_UNAUTHORIZED === '0' ||
    process.env.NODE_EXTRA_CA_CERTS ||
    process.env.SSL_CERT_FILE ||
    process.env.SSL_CERT_DIR ||
    process.env.NODE_USE_ENV_PROXY === '1'
  ) {
    throw new Error('Invalid forwarder binding');
  }
  const parent = lstatSync('/run/otel-forwarder/' + revision);
  if (
    !parent.isDirectory() ||
    parent.uid !== 0 ||
    parent.gid !== process.getgid?.() ||
    (parent.mode & 0o777) !== 0o750
  ) {
    throw new Error('Invalid private route folder');
  }
  const fd = openSync(source, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const file = fstatSync(fd);
    if (
      !file.isFile() ||
      file.uid !== 0 ||
      file.gid !== process.getgid?.() ||
      (file.mode & 0o777) !== 0o640 ||
      file.nlink !== 1 ||
      file.size > 256 * 1024
    )
      throw new Error('Invalid private route file');
    return loadTargets(strictJson(readFileSync(fd), 256 * 1024));
  } finally {
    closeSync(fd);
  }
}

async function run() {
  const { close } = await startForwarder(routes());
  const stop = () => {
    void close().then(
      () => process.exit(0),
      () => process.exit(1),
    );
  };
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
  const native = createRequire('/opt/otel/host/runtime.cjs')('/opt/otel/host/native.node') as {
    ready(): void;
  };
  native.ready();
}
// Only constant diagnostics may cross the service boundary.
process.on('uncaughtException', () => process.exit(1));
process.on('unhandledRejection', () => process.exit(1));
void run().catch(() => {
  process.stderr.write('Forwarder activation refused\n');
  process.exit(1);
});
