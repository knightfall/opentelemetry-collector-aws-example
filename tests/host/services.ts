import assert from 'node:assert/strict';
import {
  existsSync,
  lstatSync,
  readFileSync,
  readdirSync,
  statfsSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { setTimeout as pause } from 'node:timers/promises';
import { requireRuntimeGuards } from '../../collector/render/guards.js';
import { COLLECTOR_LOCK } from '../../lib/releases/collector-lock.js';
import { admission } from '../../scripts/ubuntu/admission.js';
import { serve } from '../../scripts/ubuntu/ipc.js';
import {
  allow,
  assertIsolated,
  initializeIsolation,
  probeIsolation,
} from '../../scripts/ubuntu/isolation.js';
import {
  checkListeners,
  localGet,
  sampleListeners,
  verifyLoaded,
} from '../../scripts/ubuntu/process.js';
import { type Candidate } from '../../scripts/ubuntu/records.js';
import { durableObserver, publishChannel, senderFacts } from '../../scripts/ubuntu/sockets.js';
import {
  atomic,
  bootId,
  checkedDirectory,
  control,
  exclusive,
  hash,
  node,
  now,
  run,
  runRoot,
  stateRoot,
  show,
  systemctl,
  walPath,
} from '../../scripts/ubuntu/system.js';
import { dataUnits } from '../../scripts/ubuntu/units.js';

const runtime = '/opt/otel/host/runtime.cjs';
const ip = '192.0.2.123';
const url = 'http://' + ip + ':13134/readyz';
const routePath = '/run/otel-forwarder/r0042';
const fixture = 'otel-vm-forwarder.service';
function user(uid: number, exe: string, args: string[]) {
  return run('/usr/bin/setpriv', [
    '--reuid=' + uid,
    '--regid=' + uid,
    '--clear-groups',
    exe,
    ...args,
  ]);
}
function modes(path: string, uid: number, gid: number, mode: number) {
  const st = lstatSync(path);
  assert.equal(st.uid, uid);
  assert.equal(st.gid, gid);
  assert.equal(st.mode & 0o7777, mode);
}
export function guard() {
  assert.equal(process.getuid?.(), 0);
  assert.equal(readFileSync('/sys/class/dmi/id/product_serial', 'utf8').trim(), 'OTEL-TEST-VM');
  assert.equal(run('/usr/bin/systemd-detect-virt', ['--vm']), 'qemu');
  assert.match(readFileSync('/etc/os-release', 'utf8'), /^VERSION_ID="24\.04"$/m);
  assert.equal(run('/usr/bin/findmnt', ['-no', 'SOURCE', '--mountpoint', '/']), '/dev/vda1');
  assert.deepEqual(readdirSync('/sys/class/net'), ['lo']);
}

function loadedDataFiles() {
  const candidate: Candidate = {
    bootId: bootId(),
    unit: 'collector',
    revision: 'r0042',
    challenge: 'a'.repeat(64),
    routes: ['main', 'a'],
    graphDigest: 'b'.repeat(64),
    manifestDigest: 'c'.repeat(64),
    schemaDigest: 'd'.repeat(64),
    files: { 'collector.yaml': '0'.repeat(64) },
  };
  const files = {
    ...dataUnits('ebs-ingress', 'r0042', 'collector'),
    ...dataUnits('ebs-ingress', 'r0042', 'forwarder'),
  };
  const root = '/etc/systemd/system/';
  for (const [name, text] of Object.entries(files)) {
    if (name.includes('/')) checkedDirectory(root + name.split('/')[0], 0o755);
    atomic(root + name, text, 0o644);
  }
  systemctl('daemon-reload');
  for (const unit of ['collector', 'forwarder'] as const) {
    try {
      verifyLoaded({ ...candidate, unit }, 'ebs-ingress');
    } catch (error) {
      const service = unit === 'collector' ? 'otelcol.service' : 'otel-forwarder.service';
      console.log(
        'OTEL_VM_UNIT',
        show(
          service,
          'LoadState',
          'FragmentPath',
          'DropInPaths',
          'NeedDaemonReload',
          'BindsTo',
          'After',
          'User',
          'Group',
          'Requisite',
          'Restart',
          'SendSIGKILL',
          'Slice',
          'EnvironmentFiles',
          'ExecStart',
          'ExecStartPre',
        ),
      );
      throw error;
    }
  }
  assert.throws(() => systemctl('start', 'otelcol.service'));
  assert.equal(readdirSync(walPath).length, 0);
  assert.deepEqual(sampleListeners('collector'), []);
  assert.throws(() =>
    requireRuntimeGuards('ebs-ingress', COLLECTOR_LOCK.binarySha256, {
      role: 'ebs-ingress',
      binarySha256: COLLECTOR_LOCK.binarySha256,
      verified: [
        'journal-before-release',
        'admission-bounds',
        'dispatch-preserves-items',
        'journal-before-ack',
      ],
      expiresAt: now() + 300,
    }),
  );
  console.log('OTEL_VM_DENIED');
  systemctl('reset-failed');
}

async function delayedForwarder() {
  checkedDirectory('/run/otel-forwarder', 0o750, 982);
  checkedDirectory(routePath, 0o750, 982);
  const file = routePath + '/routes.json';
  const policy = {
    schemaVersion: 1,
    a: {
      destinationId: 'test',
      allowedHost: 'unreachable.example',
      port: 443,
      url: 'https://unreachable.example/synthetic',
    },
  };
  atomic(file, JSON.stringify(policy), 0o640, 982);
  modes(file, 0, 982, 0o640);
  assert.throws(() => user(981, '/usr/bin/test', ['-r', file]));
  const service = '/run/systemd/system/' + fixture;
  const generated = dataUnits('ebs-ingress', 'r0042', 'forwarder')['otel-forwarder.service']!;
  const unit = generated
    .slice(generated.indexOf('[Service]'))
    .replace(
      'ExecStartPre=+' + control + ' consume-start forwarder',
      'ExecStartPre=/usr/bin/sleep 2',
    );
  writeFileSync(service, '[Unit]\nDescription=Isolated notification fixture\n' + unit);
  systemctl('daemon-reload');
  systemctl('start', '--no-block', fixture);
  assert.equal(show(fixture, 'ActiveState').ActiveState, 'activating');
  assert.deepEqual(sampleListeners('forwarder'), []);
  systemctl('start', fixture);
  const info = show(fixture, 'MainPID', 'ActiveState');
  assert.equal(info.ActiveState, 'active');
  checkListeners(
    sampleListeners('forwarder'),
    Number(info.MainPID),
    'forwarder',
    'ebs-ingress',
    ['a'],
    ip,
  );
  await localGet(8889);
  const client = [
    '--max-time',
    '2',
    '-sS',
    '-o',
    '/dev/null',
    '-w',
    '%{http_code}',
    'http://127.0.0.1:14318/',
  ];
  assert.throws(() => user(981, '/usr/bin/curl', client));
  allow({ forwarding: [14318] });
  assert.match(user(981, '/usr/bin/curl', client), /^4[0-9]{2}$/);
  assert.throws(() => user(983, '/usr/bin/curl', client));
  assertIsolated();
  allow({ forwarding: [] });
  systemctl('stop', fixture);
  assert.deepEqual(sampleListeners('forwarder'), []);
  assert.throws(() => user(981, '/usr/bin/curl', client));
  unlinkSync(file);
  console.log('OTEL_VM_FORWARDER');
}

async function readinessService() {
  run('/usr/sbin/ip', ['address', 'add', ip + '/32', 'dev', 'lo']);
  admission(ip, false);
  const unit = 'otel-vm-readiness.service';
  run('/usr/bin/systemd-run', [
    '--quiet',
    '--unit=' + unit,
    '--uid=983',
    '--gid=983',
    '--property=NoNewPrivileges=yes',
    '--property=ProtectSystem=strict',
    '--',
    node,
    runtime,
    'readiness',
  ]);
  const status = async () => {
    const response = await fetch(url, { signal: AbortSignal.timeout(1500) });
    await response.text();
    return response.status;
  };
  let answer = 0;
  for (let i = 0; i < 30 && !answer; i++) {
    await pause(500);
    try {
      answer = await status();
    } catch {
      /* process not yet listening */
    }
  }
  assert.equal(answer, 503);
  admission(ip, true, 'test', 'a'.repeat(32), 33);
  assert.equal(await status(), 200);
  await pause(8500);
  assert.equal(await status(), 503);
  systemctl('stop', unit);
  admission(ip, false);
  assertIsolated();
  run('/usr/sbin/ip', ['address', 'del', ip + '/32', 'dev', 'lo']);
  console.log('OTEL_VM_READINESS');
}

export async function peerServer() {
  guard();
  await serve('credentials', () => ({
    async receive(frame, peer) {
      assert.equal(peer.uid, 981);
      assert.equal(peer.gid, 981);
      assert.equal(frame.verb, 'GET');
      return {
        Version: 1,
        AccessKeyId: 'synthetic',
        SecretAccessKey: 'test-only',
        SessionToken: 'test-only',
        Expiration: new Date(Date.now() + 3600000).toISOString(),
      };
    },
  }));
}
async function testPeerChecks() {
  const unit = 'otel-vm-credentials.service';
  run(
    '/usr/bin/systemd-run',
    [
      '--quiet',
      '--unit=' + unit,
      '--property=Type=notify',
      '--property=NotifyAccess=main',
      '--',
      node,
      '/opt/otel/host/guest.cjs',
      'peer',
    ],
    { timeout: 30000 },
  );
  modes(runRoot + '/credentials.sock', 0, 981, 0o660);
  const received = JSON.parse(user(981, node, [runtime, 'credentials']));
  assert.equal(received.AccessKeyId, 'synthetic');
  assert.throws(() => user(982, node, [runtime, 'credentials']));
  systemctl('stop', unit);
  await exclusive(async () => {
    await assert.rejects(
      exclusive(async () => {
        throw new Error('unexpected lock');
      }),
      /proof/,
    );
  });
  console.log('OTEL_VM_PEER');
}

export function fullCoverage() {
  try {
    guard();
    assert.equal(run('/usr/bin/findmnt', ['-no', 'FSTYPE', '--mountpoint', stateRoot]), 'tmpfs');
    assert.equal(statfsSync(stateRoot).bavail, 0);
    publishChannel({
      startId: 'sender-two',
      invocationId: 'b'.repeat(32),
      connected: true,
      gap: false,
      service: process.env.INVOCATION_ID!,
    });
  } catch {
    // A throwable failure could be absorbed as a per-request NACK.
    process.exitCode = 2;
  }
}

export function senderStorage() {
  guard();
  assert.equal(run('/usr/bin/findmnt', ['-no', 'FSTYPE', '--mountpoint', stateRoot]), 'tmpfs');
  checkedDirectory(stateRoot + '/actions');
  checkedDirectory(stateRoot + '/units');
  const first = {
    role: 'msk-egress',
    deploymentId: 'example',
    startId: 'sender-one',
    invocationId: 'a'.repeat(32),
    bootId: bootId(),
    routes: ['main'],
    revision: 'r0042',
    baselineRef: 'synthetic',
  } as const;
  const observer = durableObserver(first);
  observer.accept({ kind: 'HELLO', startId: first.startId, sequence: 1 }, now());
  observer.seal();
  observer.disconnect();
  const file = stateRoot + '/actions/sender-' + hash(first.startId) + '.jsonl';
  modes(file, 0, 0, 0o600);
  assert.equal(JSON.parse(readFileSync(file, 'utf8')).checkpoint.sequence, 1);
  assert.equal(senderFacts()?.gap, false);

  const second = { ...first, startId: 'sender-two', invocationId: 'b'.repeat(32) };
  const next = durableObserver(second);
  next.accept({ kind: 'HELLO', startId: second.startId, sequence: 1 }, now());
  const marker = stateRoot + '/actions/sender-' + hash(second.startId) + '.continuous';
  assert.equal(readFileSync(marker, 'ascii'), hash(second.invocationId));
  assert.equal(senderFacts()?.gap, false);
  const fs = statfsSync(stateRoot);
  const remaining = fs.bavail * fs.bsize;
  assert.ok(remaining > 0 && remaining <= 1024 * 1024);
  writeFileSync(stateRoot + '/fill', Buffer.alloc(remaining, 1));
  assert.equal(statfsSync(stateRoot).bavail, 0);
  run(node, ['/opt/otel/host/guest.cjs', 'full'], {
    codes: [1],
    timeout: 30000,
    env: { INVOCATION_ID: process.env.INVOCATION_ID! },
  });
  assert.throws(
    () =>
      next.accept(
        {
          kind: 'BEGIN',
          startId: second.startId,
          sequence: 2,
          route: 'main',
          identity: 'row',
          signal: 'logs',
          dispatchId: 'call',
        },
        now(),
      ),
    /SENDER_GAP/,
  );
  assert.equal(lstatSync(marker).size, 0);
  assert.equal(senderFacts()?.gap, true);
  assert.equal(senderFacts()?.sequence, 1);
  assert.deepEqual(readdirSync(stateRoot + '/units'), ['sender.json']);
}

function testSenderStorage() {
  run(
    '/usr/bin/systemd-run',
    [
      '--wait',
      '--collect',
      '--quiet',
      '--unit=otel-observe-sender.service',
      '--property=Type=simple',
      '--property=UMask=0077',
      '--property=TemporaryFileSystem=' + stateRoot + ':size=1M,mode=0700,nodev,nosuid,noexec',
      '--',
      node,
      '/opt/otel/host/guest.cjs',
      'sender',
    ],
    { timeout: 60000 },
  );
  assert.equal(existsSync(stateRoot + '/fill'), false);
  console.log('OTEL_VM_OBSERVER');
}

async function waitForClosedConnections() {
  // The real HTTP requests can leave the server end in TIME_WAIT for
  // another minute. Do not count EADDRINUSE as an access-control result.
  const sample = () => {
    const rows = run('/usr/bin/ss', [
      '-Hant',
      '( sport = :14318 or sport = :14319 or sport = :8889 )',
    ]);
    const ports = new Set<string>();
    if (!rows.trim()) return ports;
    for (const row of rows.trim().split('\n')) {
      const [state, , , local] = row.trim().split(/\s+/);
      assert.match(state!, /^TIME[-_]WAIT$/);
      const port = local!.split(':').at(-1)!;
      assert.match(port, /^(14318|14319|8889)$/);
      ports.add(port);
    }
    return ports;
  };
  const ports = sample();
  if (!ports.size) return;
  // Reproduce the reason for a busy port from the approved slice before
  // waiting. The separate wildcard and loopback matrices still have to pass.
  const busy = `import errno,socket,sys
for port in sys.argv[1:]:
    with socket.socket(socket.AF_INET,socket.SOCK_STREAM) as s:
        try:
            s.bind(("",int(port)))
        except OSError as error:
            if error.errno != errno.EADDRINUSE:
                sys.exit(1)
        else:
            sys.exit(1)
`;
  run(
    '/usr/bin/systemd-run',
    [
      '--wait',
      '--quiet',
      '--collect',
      '--slice=otelforwarder.slice',
      '--uid=982',
      '--gid=982',
      '--property=NoNewPrivileges=yes',
      '--',
      '/usr/bin/python3',
      '-I',
      '-c',
      busy,
      ...ports,
    ],
    { timeout: 20000 },
  );
  console.log('OTEL_VM_TIMEWAIT', ...ports);
  for (let poll = 0; poll < 38; poll++) {
    await pause(2000);
    if (!sample().size) return;
  }
  assert.fail('Pending forwarder TCP closures');
}

// Exercise the actual loopback addresses separately from the production
// wildcard probes. This runs only before or after a service owns the ports.
function checkLoopbackPolicy() {
  const probe = `import errno,socket,sys
for family,host in ((socket.AF_INET,"127.0.0.1"),(socket.AF_INET6,"::1")):
    for port in (0,14317,14318,14319,8889):
        with socket.socket(family,socket.SOCK_STREAM) as s:
            try:
                s.bind((host,port))
            except OSError as error:
                if error.errno not in (errno.EACCES,errno.EPERM) or not port or str(port) in sys.argv[1:]:
                    sys.exit(1)
            else:
                if port and str(port) not in sys.argv[1:]:
                    sys.exit(1)
`;
  for (const [slice, uid, ...ports] of [
    ['system.slice', '983'],
    ['otelcol.slice', '981', '14317'],
    ['otelforwarder.slice', '982', '14318', '14319', '8889'],
  ]) {
    run(
      '/usr/bin/systemd-run',
      [
        '--wait',
        '--quiet',
        '--collect',
        '--slice=' + slice,
        '--uid=' + uid,
        '--gid=' + uid,
        '--property=NoNewPrivileges=yes',
        '--',
        '/usr/bin/python3',
        '-I',
        '-c',
        probe,
        ...ports,
      ],
      { timeout: 20000 },
    );
  }
  console.log('OTEL_VM_LOOPBACK');
}

export async function seed() {
  guard();
  assert.equal(existsSync('/dev/nvme0n1'), false);
  modes(walPath, 0, 0, 0);
  modes(control, 0, 0, 0o750);
  modes('/var/lib/otel-control/units', 0, 0, 0o700);
  modes('/var/lib/otel-control/actions', 0, 0, 0o700);
  assert.equal(readdirSync(walPath).length, 0);
  assert.throws(() => user(981, '/usr/bin/touch', [walPath + '/forbidden']));
  assert.throws(() => run(control, ['inspect']));
  assert.throws(() => user(981, control, ['consume-start', 'collector']));
  checkedDirectory(runRoot, 0o755);
  let isolated = false;
  try {
    initializeIsolation('ebs-ingress');
    checkLoopbackPolicy();
    isolated = true;
    console.log('OTEL_VM_ISOLATED');
  } catch (error) {
    // Some Noble images ship systemd without BPF. Verify the production
    // startup refusal on that image, then exercise other guards in this
    // networkless, synthetic-only fixture.
    if (!systemctl('--version').includes('-BPF_FRAMEWORK')) {
      for (const slice of [
        '-.slice',
        'system.slice',
        'user.slice',
        'machine.slice',
        'otelforwarder.slice',
        'otelcol.slice',
      ]) {
        console.log(
          'OTEL_VM_POLICY',
          slice,
          JSON.stringify(
            run(
              '/usr/bin/systemctl',
              [
                'show',
                '--property=LoadState,SocketBindAllow,SocketBindDeny,DropInPaths',
                '--',
                slice,
              ],
              { codes: [0, 1, 3, 4] },
            ),
          ),
        );
      }
      throw error;
    }
    assert.match(String(error), /^Error: PORT_POLICY_system\.slice$/);
    run('/usr/bin/systemd-run', [
      '--wait',
      '--quiet',
      '--collect',
      '--slice=system.slice',
      '--uid=983',
      '--gid=983',
      '--property=NoNewPrivileges=yes',
      '--',
      '/usr/bin/python3',
      '-I',
      '-c',
      'import socket; s=socket.socket(); s.bind(("127.0.0.1",14318)); s.close()',
    ]);
    assertIsolated();
    console.log('OTEL_VM_BINDREFUSED');
  }
  const failed = [];
  for (const check of [
    loadedDataFiles,
    delayedForwarder,
    readinessService,
    testPeerChecks,
    testSenderStorage,
  ]) {
    try {
      await check();
    } catch (error) {
      console.log('OTEL_VM_FAILURE', check.name, String(error));
      failed.push(check.name);
    }
  }
  assert.deepEqual(failed, []);
  if (isolated) {
    // No process is listening now. A bind must still be denied to every
    // other workload after forwarder shutdown, across both address families.
    await waitForClosedConnections();
    probeIsolation('ebs-ingress');
    checkLoopbackPolicy();
    console.log('OTEL_VM_REPROBED');
  }
}
