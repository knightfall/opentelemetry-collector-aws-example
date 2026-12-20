// Compiled only into a NoCloud test image. Never imported by a production entrypoint.
import assert from 'node:assert/strict';
import { existsSync, lstatSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { setTimeout as pause } from 'node:timers/promises';
import { cloudWatchConfig } from '../../scripts/ubuntu/monitor.js';
import { fullCoverage, guard, peerServer, seed, senderStorage } from './services.js';
import { readerPath, recordMount } from '../../scripts/ubuntu/records.js';
import { serviceArguments, serviceExited } from '../../scripts/ubuntu/reader-service.js';
import {
  archiveReader,
  inspectReader,
  readerArguments,
  verifiedInventory,
} from '../../scripts/ubuntu/reader.js';
import type { MountReceipt, ReconcileQueue } from '../../scripts/ubuntu/contract.js';
import {
  bootId,
  atomic,
  hash,
  writeState,
  checkedDirectory,
  mountUnit,
  run,
  runRoot,
  stateRoot,
  trustedFile,
  show,
  systemctl,
  walPath,
} from '../../scripts/ubuntu/system.js';
import {
  checkMount,
  discover,
  geometry,
  growVerified,
  mountDefinition,
  mountVerified,
  observeMount,
  preflight,
  selectDisk,
  unmountVerified,
} from '../../scripts/ubuntu/storage.js';
import { dataUnits, firewall } from '../../scripts/ubuntu/units.js';

const vol1 = 'vol-0123456789abcdef0';
const vol2 = 'vol-0123456789abcdef1';
const vol3 = 'vol-0123456789abcdef2';
const planPath = stateRoot + '/actions/vm-plan.json';
const selected = 'exporter_otlp_http_a_logs';
const terminalOrdinals = { [selected]: [2] };
const receiptPath = stateRoot + '/fixture.json';
function enumerate(id: string) {
  guard();
  const disks = discover(id);
  const emulator = disks.filter((d) => d.type === 'disk' && !d.root);
  assert.equal(emulator.length, 1);
  assert.equal(emulator[0]?.path, '/dev/nvme0n1');
  assert.equal(emulator[0]?.model, 'QEMU NVMe Ctrl');
  assert.equal(emulator[0]?.serial, id.replace('-', ''));
  // T33 verifies the Linux path. Only V20 can verify the actual Amazon model.
  emulator[0]!.model = 'Amazon Elastic Block Store';
  return disks;
}

function testPreflight(receipt: MountReceipt) {
  const live = observeMount(
    receipt.volumeId,
    1,
    receipt.filesystemUuid,
    enumerate(receipt.volumeId),
  );
  checkMount(receipt, live);
  preflight(receipt);
  assert.throws(() =>
    preflight({ ...receipt, filesystemUuid: '00000000-0000-0000-0000-000000000000' }),
  );
  assert.throws(() => checkMount({ ...receipt, mountId: receipt.mountId + 1 }, live));
  assert.equal(
    run('/usr/bin/setpriv', [
      '--reuid=981',
      '--regid=981',
      '--clear-groups',
      '/usr/bin/test',
      '-w',
      walPath,
    ]),
    '',
  );
  recordMount(receipt);
  const scope = [
    '--wait',
    '--collect',
    '--quiet',
    '--uid=981',
    '--gid=981',
    '--property=ProtectSystem=strict',
    '--property=ReadWritePaths=' + walPath,
    '--property=PrivateTmp=yes',
    '--',
  ];
  run(
    '/usr/bin/setpriv',
    ['--reuid=981', '--regid=981', '--clear-groups', '/opt/otel/host/otel-check-wal'],
    { timeout: 30000 },
  );
  run('/usr/bin/systemd-run', [...scope, '/opt/otel/host/otel-check-wal'], { timeout: 30000 });
  console.log('OTEL_VM_PREFLIGHT');
}
function stageAgent(volumeId: string) {
  writeFileSync(
    '/run/agent.json',
    JSON.stringify(cloudWatchConfig('example', 'ebs-ingress', volumeId, 'ap-southeast-2')),
  );
}
function proveNoImplicitMount(receipt: MountReceipt) {
  const dir = '/run/systemd/system/';
  writeFileSync(dir + mountUnit, mountDefinition(receipt.filesystemUuid));
  const dropin = dataUnits('ebs-ingress', 'r0042', 'collector')['otelcol.service.d/wal.conf']!;
  const gate = dropin.slice(0, dropin.indexOf('[Service]'));
  writeFileSync(
    dir + 'otel-test.service',
    gate +
      '[Service]\nUser=otelcol\nGroup=otelcol\n' +
      'Type=oneshot\nExecStart=/usr/bin/touch ' +
      walPath +
      '/forbidden\n',
  );
  systemctl('daemon-reload');
  assert.throws(() => systemctl('start', 'otel-test.service'));
  assert.equal(existsSync(walPath + '/forbidden'), false);
  assert.throws(() => preflight(receipt));
  assert.throws(() =>
    run('/usr/bin/setpriv', [
      '--reuid=981',
      '--regid=981',
      '--clear-groups',
      '/usr/bin/touch',
      walPath + '/forbidden',
    ]),
  );
  assert.equal(readdirSync(walPath).length, 0);
}

async function waitForExit(job: string) {
  for (let i = 0; i < 60; i++) {
    await pause(500);
    if (serviceExited(job)) return;
  }
  assert.fail('Timed out waiting for the isolated fixture service');
}

async function reconcileClone(expected: string[]) {
  const digest = (name: string) => hash(readFileSync(walPath + '/' + name));
  const before = expected.map(digest);
  const job = 'otel-reconcile-' + hash(bootId()) + '.service';
  const output = stateRoot + '/actions/vm-result';
  atomic(output, '');
  run(
    '/usr/bin/systemd-run',
    serviceArguments('/opt/otel/host/otel-reconcile-wal', job, output, planPath),
  );
  await waitForExit(job);
  assert.equal(trustedFile(output, 64).toString(), 'RECONCILED\n');
  assert.deepEqual(readdirSync(walPath).sort(), expected);
  assert.deepEqual(
    expected.filter((name, i) => digest(name) !== before[i]),
    [selected],
  );
}

async function verifyCommittedClone(expected: string[], previous: MountReceipt) {
  const plan = JSON.parse(trustedFile(planPath, 16384).toString()) as { queues: [ReconcileQueue] };
  const [row] = plan.queues;
  assert.equal(row.id, selected);
  const receipt = await mountVerified(
    {
      volumeId: previous.volumeId,
      volumeGeneration: previous.volumeGeneration,
      uuid: previous.filesystemUuid,
      purpose: 'INSPECT',
      actionId: 'guest-verify',
      confirm: async () => guard(),
    },
    enumerate,
  );
  assert.equal(receipt.writable, false);
  const token = hash(bootId());
  const output = stateRoot + '/actions/inventory-' + token + '.json';
  atomic(output, '');
  run(
    '/usr/bin/systemd-run',
    readerArguments('/opt/otel/releases/r0042/wal-reader-linux-amd64', token, expected),
  );
  await waitForExit('otel-inspect-' + token + '.service');
  const { queues } = verifiedInventory(trustedFile(output, 16384), expected);
  const remaining = queues.find((q) => q.id === selected);
  assert.ok(remaining?.decodable);
  assert.equal(remaining.pending, 1);
  assert.equal(remaining.dispatched, 0);
  assert.equal(remaining.items, 1);
  assert.equal(remaining.itemDigest, row.excluded.remainingDigest);
  unmountVerified(receipt, enumerate);
  console.log('OTEL_VM_RECONCILED');
}

async function main() {
  guard();
  const phase = process.argv[2];
  if (phase === 'seed') return seed();
  if (phase === 'peer') return peerServer();
  if (phase === 'sender') return senderStorage();
  if (phase === 'full') return fullCoverage();
  assert.ok(phase && ['create', 'grow', 'copy', 'reconcile', 'interrupt', 'hold'].includes(phase));
  checkedDirectory(runRoot, 0o755);
  const confirm = async () => guard();
  const actionId = 'guest-only';
  const volumeGeneration = 1;
  const expected = ['logs', 'metrics', 'traces'].map((s) => 'exporter_otlp_http_a_' + s);
  if (phase === 'interrupt' || phase === 'hold') {
    const plan = {
      volumeId: vol2,
      volumeGeneration,
      actionId,
      purpose: 'LIVE' as const,
      uuid: null,
      confirm: async () => {
        guard();
        throw new Error('BOOT_INTERRUPTED');
      },
    };
    const journal = stateRoot + '/actions/create-' + vol2 + '.json';
    if (phase === 'interrupt') {
      assert.equal(existsSync(journal), false);
      await assert.rejects(mountVerified(plan, enumerate), /BOOT_INTERRUPTED/);
      console.log('OTEL_VM_INTERRUPTED');
    } else {
      const previous = JSON.parse(readFileSync(journal, 'utf8'));
      assert.notEqual(bootId(), previous.bootId);
      assert.equal(previous.state, 'ISSUING');
      await assert.rejects(mountVerified(plan, enumerate), /CREATION_ALREADY_ATTEMPTED/);
      console.log('OTEL_VM_HELD');
    }
    assert.equal(selectDisk(enumerate(vol2), vol2, null).signatures.length, 0);
    assert.equal(readdirSync(walPath).length, 0);
    assert.equal(existsSync('/run/systemd/system/' + mountUnit), false);
    return;
  }
  if (phase === 'create') {
    const disks = enumerate(vol1);
    assert.throws(() => selectDisk(disks, vol2, null));
    assert.throws(() =>
      selectDisk(
        disks.map((d) => ({ ...d, root: true })),
        vol1,
        null,
      ),
    );
    assert.throws(() => selectDisk(disks, vol1, '00000000-0000-0000-0000-000000000000'));
    assert.throws(() => selectDisk(discover(vol1), vol1, null));
    const receipt = await mountVerified(
      { volumeId: vol1, volumeGeneration, actionId, purpose: 'LIVE', uuid: null, confirm },
      enumerate,
    );
    assert.equal(receipt.creation, 'COMPLETE');
    console.log('OTEL_VM_UUID ' + receipt.filesystemUuid);
    testPreflight(receipt);
    for (const name of expected)
      run('/usr/bin/install', [
        '-m',
        '0600',
        '-o',
        '981',
        '-g',
        '981',
        '/media/otel/queues/' + name,
        walPath + '/' + name,
      ]);
    writeFileSync(receiptPath, JSON.stringify(receipt), { mode: 0o600 });
    stageAgent(vol1);
    writeFileSync('/run/otel-test.nft', firewall);
    run('/usr/sbin/nft', ['-f', '/run/otel-test.nft']);
    run('/usr/sbin/nft', ['-f', '/run/otel-test.nft']);
    assert.match(
      run('/usr/sbin/nft', ['list', 'table', 'inet', 'otel_guard']),
      /169\.254\.169\.254/,
    );
    systemctl('daemon-reload');
    assert.match(systemctl('show', 'otelcol.slice', '--property=SocketBindDeny'), /14318/);
    console.log('OTEL_VM_CREATED');
    return;
  }
  const restored = phase === 'copy' || phase === 'reconcile';
  let uuid: string;
  if (restored) {
    assert.equal(existsSync(receiptPath), false);
    uuid = readFileSync('/media/otel/uuid', 'utf8').trim();
  } else {
    const previous = JSON.parse(readFileSync(receiptPath, 'utf8')) as MountReceipt;
    assert.notEqual(bootId(), previous.bootId);
    assert.throws(() => preflight(previous));
    uuid = previous.filesystemUuid;
  }
  const volumeId = phase === 'reconcile' ? vol3 : restored ? vol2 : vol1;
  assert.throws(() => selectDisk(enumerate(volumeId), volumeId, null));
  assert.throws(() =>
    selectDisk(enumerate(volumeId), volumeId, '00000000-0000-0000-0000-000000000000'),
  );
  const receipt = await mountVerified(
    {
      volumeId,
      volumeGeneration,
      actionId,
      uuid,
      confirm,
      purpose: phase === 'copy' ? 'INSPECT' : 'REPLAY',
    },
    enumerate,
  );
  assert.deepEqual(readdirSync(walPath).sort(), expected);
  if (phase === 'reconcile') {
    assert.equal(receipt.writable, true);
    await reconcileClone(expected);
  } else if (restored) {
    assert.equal(receipt.writable, false);
    const executable = '/opt/otel/releases/r0042/wal-reader-linux-amd64';
    const token = hash(bootId());
    const job = 'otel-inspect-' + token + '.service';
    const output = stateRoot + '/actions/inventory-' + token + '.json';
    atomic(output, '');
    writeState(readerPath, {
      job,
      output,
      expectedQueues: expected,
      terminalOrdinals,
      bootId: bootId(),
      sourceVolumeId: vol1,
      volumeId: vol2,
      snapshotId: 'snap-0123456789abcdef0',
      status: 'STARTED',
      readerDigest: hash(readFileSync(executable)),
    });
    run('/usr/bin/systemd-run', readerArguments(executable, token, expected, terminalOrdinals));
    let reader = inspectReader();
    for (let i = 0; i < 30 && reader?.status === 'STARTED'; i++) {
      await pause(500);
      reader = inspectReader();
    }
    if (reader?.status !== 'EXITED') {
      const info = show(
        job,
        'ActiveState',
        'SubState',
        'LoadState',
        'Result',
        'ExecMainCode',
        'ExecMainStatus',
        'MainPID',
        'ControlPID',
        'InvocationID',
      );
      const file = lstatSync(output);
      let valid = false;
      try {
        verifiedInventory(readFileSync(output), expected, terminalOrdinals);
        valid = true;
      } catch {
        /* no output data in logs */
      }
      console.log(
        'OTEL_VM_READER',
        JSON.stringify({ info, bytes: file.size, uid: file.uid, mode: file.mode & 0o777, valid }),
      );
    }
    assert.equal(reader?.status, 'EXITED');
    archiveReader(vol2);
    const inventory = inspectReader()?.queues;
    assert.ok(inventory);
    assert.equal(inventory.length, 3);
    for (const item of inventory) {
      assert.equal(item.decodable, true);
      assert.match(item.itemDigest, /^[a-f0-9]{64}$/);
      assert.equal(item.pending, 1);
      assert.equal(item.dispatched, 1);
      assert.equal(item.items, 2);
    }
    // Carry only synthetic metadata across guest boots. No production replay permit.
    const row = inventory.find((q) => q.id === selected);
    assert.ok(row?.excluded);
    const { id, first, next, pending, dispatched, items, digest, excluded } = row;
    assert.deepEqual(excluded.ordinals, [2]);
    assert.equal(excluded.items, 1);
    assert.ok(inventory.every((q) => q.id === selected || q.excluded === undefined));
    atomic(
      planPath,
      JSON.stringify({
        schemaVersion: 1,
        queues: [{ id, first, next, pending, dispatched, items, digest, excluded }],
      }),
    );
    console.log('OTEL_VM_INSPECTED');
  } else {
    testPreflight(receipt);
    const before = geometry(receipt.device);
    const result = await growVerified(receipt, 1, confirm, enumerate);
    assert.ok(result.blocks > before.blocks);
    assert.equal(result.deviceBytes, 2 ** 30);
    assert.equal((await growVerified(receipt, 1, confirm, enumerate)).blocks, result.blocks);
    assert.deepEqual(readdirSync(walPath).sort(), expected);
    assert.equal(receipt.filesystemUuid, uuid);
    for (const name of expected)
      assert.equal(
        hash(readFileSync(walPath + '/' + name)),
        hash(readFileSync('/media/otel/queues/' + name)),
      );
    console.log('OTEL_VM_GREW');
  }
  stageAgent(volumeId);
  unmountVerified(receipt, enumerate);
  if (phase === 'reconcile') await verifyCommittedClone(expected, receipt);
  proveNoImplicitMount(receipt);
  console.log('OTEL_VM_UNMOUNTED');
}
void main().catch((error: unknown) => {
  console.error('OTEL_VM_BLOCKED', error);
  process.exitCode = 1;
});
