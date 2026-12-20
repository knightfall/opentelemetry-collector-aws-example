import { readFileSync } from 'node:fs';
import { sendMarker } from '../../collector/schema/probe.js';
import { execute } from './actions.js';
import { readiness } from './admission.js';
import { requireProof } from './authority.js';
import { agentIdentity, launch, prepare } from './boot.js';
import { HostCloud } from './cloud.js';
import { hostVerbs, parseHostAction } from './contract.js';
import { credentials, request } from './ipc.js';
import { mountReceipt } from './records.js';
import { brokerService, dispatchService, senderService } from './sockets.js';
import { consumeStart } from './starts.js';
import { preflight } from './storage.js';
import { supervise } from './supervisor.js';
import { event } from './telemetry.js';

async function main() {
  process.umask(0o077);
  const [verb, arg] = process.argv.slice(2);
  requireProof(
    verb && process.argv.length === (verb === 'consume-start' || verb === 'marker' ? 4 : 3),
    'ARGUMENTS',
  );
  const uid = process.getuid?.();
  requireProof(uid === process.geteuid?.() && process.getgid?.() === uid, 'PRINCIPAL');
  if (verb === 'readiness') {
    requireProof(uid === 983, 'READINESS_UID');
    return readiness();
  }
  if (verb === 'marker') {
    requireProof(uid === 984 && arg, 'MARKER_UID');
    return sendMarker(arg);
  }
  if (verb === 'credentials') {
    requireProof(uid === 981, 'CREDENTIAL_UID');
    const value = credentials.parse(await request('credentials', 'GET'));
    process.stdout.write(JSON.stringify(value) + '\n');
    return;
  }
  if (verb === 'check-wal') {
    const mount = mountReceipt();
    requireProof(uid === 981 && mount, 'PREFLIGHT');
    return preflight(mount);
  }
  requireProof(
    uid === 0 && readFileSync('/sys/class/dmi/id/sys_vendor', 'utf8').trim() === 'Amazon EC2',
    'HOST_PLATFORM',
  );
  for (const name of Object.keys(process.env)) {
    if (
      name.startsWith('AWS_') ||
      /^(?:https?|all|no)_proxy$/i.test(name) ||
      ['CLICKHOUSE_USERNAME', 'CLICKHOUSE_PASSWORD'].includes(name)
    )
      delete process.env[name];
  }
  process.env.AWS_EC2_METADATA_V1_DISABLED = 'true';
  if (verb === 'prepare') return prepare();
  if (hostVerbs.some((value) => value === verb)) {
    const action = parseHostAction(verb, process.env);
    agentIdentity();
    const result = await execute(await HostCloud.connect(), action);
    const output = JSON.stringify(result);
    requireProof(result.status === 'OK' && Buffer.byteLength(output) < 22000, 'RESULT_SIZE');
    process.stdout.write(output + '\n');
    return;
  }
  const cloud = await HostCloud.connect();
  switch (verb) {
    case 'consume-start':
      requireProof(arg === 'collector' || arg === 'forwarder', 'INVALID_UNIT');
      return consumeStart(cloud, arg);
    case 'launch':
      return launch(cloud);
    case 'credential-broker':
      await brokerService(cloud);
      return;
    case 'journal':
      await dispatchService(cloud, 'journal');
      return;
    case 'disposition-client':
      await dispatchService(cloud, 'disposition');
      return;
    case 'admission':
      requireProof(cloud.cfg.role.endsWith('ingress'), 'ADMISSION_SCOPE');
      return supervise(cloud);
    case 'monitor':
      requireProof(!cloud.cfg.role.endsWith('ingress'), 'MONITOR_SCOPE');
      return supervise(cloud);
    case 'observe-sender':
      return senderService(cloud);
    default:
      throw new Error('UNSUPPORTED_COMMAND');
  }
}

// Do not print exception text, SDK metadata, traces, child output or arguments.
function blocked() {
  if (process.getuid?.() === 0 && process.argv[2] !== 'inspect') {
    try {
      event('BLOCKED');
    } catch {
      /* no fallback to an untrusted path */
    }
  }
  process.stderr.write(
    'Collector control blocked. Verify host identity, authorization and service evidence.\n',
  );
  process.exit(1);
}
process.on('uncaughtException', blocked);
process.on('unhandledRejection', blocked);
void main().catch(blocked);
