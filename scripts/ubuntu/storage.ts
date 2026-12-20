import {
  chmodSync,
  chownSync,
  existsSync,
  lstatSync,
  readFileSync,
  readdirSync,
  realpathSync,
  statfsSync,
  unlinkSync,
} from 'node:fs';
import { z } from 'zod';
import { requireProof } from './authority.js';
import {
  filesystemUuid,
  matchesSourceWriter,
  type MountReceipt,
  type Recovery,
  type Wal,
} from './contract.js';
import {
  atomic,
  bootId,
  mountUnit,
  run,
  stateRoot,
  systemctl,
  walPath,
  writeState,
} from './system.js';

export type Purpose = 'LIVE' | 'INSPECT' | 'REPLAY';
export type Attachment = {
  instanceId: string;
  volumeId: string;
  az: string;
  region: string;
  account: string;
  keyArn: string;
  root: boolean;
  encrypted: boolean;
  deploymentId: string;
  kind: string;
  deleteOnTermination: boolean;
  count: number;
  attached: boolean;
  role: string;
  growth: boolean;
  device: string;
  purpose?: string;
  snapshotId?: string;
};
type ExpectedAttachment = Pick<
  Attachment,
  'deploymentId' | 'instanceId' | 'volumeId' | 'az' | 'region' | 'account' | 'keyArn' | 'snapshotId'
> & { purpose: Purpose };
export function validateAttachment(actual: Attachment, expected: ExpectedAttachment): void {
  const common = [
    'deploymentId',
    'instanceId',
    'volumeId',
    'az',
    'region',
    'account',
    'keyArn',
  ] as const;
  requireProof(
    common.every((key) => !!actual[key] && actual[key] === expected[key]) &&
      actual.encrypted &&
      actual.attached &&
      actual.kind === 'gp3' &&
      actual.count === 1 &&
      actual.deleteOnTermination === false &&
      actual.root === false &&
      actual.device === '/dev/sdf' &&
      actual.keyArn.startsWith('arn:aws:kms:' + expected.region + ':' + expected.account + ':key/'),
    'ATTACHMENT',
  );
  if (expected.purpose === 'LIVE') requireProof(actual.role === 'wal' && actual.growth, 'WAL_TAGS');
  else
    requireProof(
      actual.role === 'clone' &&
        !actual.growth &&
        actual.purpose === expected.purpose &&
        actual.snapshotId &&
        actual.snapshotId === expected.snapshotId,
      'CLONE_TAGS',
    );
}

export function verifyClone(
  r: Recovery,
  wal: Wal,
  purpose: 'INSPECT' | 'REPLAY',
  currentBoot: string,
  now: number,
): void {
  requireProof(
    r.bootId === currentBoot &&
      r.expiresAt > now &&
      r.authorized &&
      wal.owner === r.instanceId &&
      wal.az === r.az &&
      wal.uuid === r.filesystemUuid &&
      wal.sourceVolumeId === r.sourceVolumeId &&
      wal.snapshotId === r.snapshotId &&
      wal.volumeId !== r.sourceVolumeId &&
      wal.purpose === purpose &&
      r.inspectionVolumeId &&
      r.inspectionVolumeId !== r.sourceVolumeId,
    'LINEAGE',
  );
  if (purpose === 'INSPECT') {
    requireProof(
      r.phase === 'INSPECTING' &&
        wal.volumeId === r.inspectionVolumeId &&
        !r.replayVolumeId &&
        wal.disposition === 'INSPECT_ATTACHED',
      'INSPECTION_COPY',
    );
  } else {
    requireProof(
      r.phase === 'PREPARE_MOUNT' &&
        wal.volumeId === r.replayVolumeId &&
        wal.volumeId !== r.inspectionVolumeId &&
        wal.disposition === 'REPLAY_ATTACHED' &&
        r.inspectionDigest &&
        /^[0-9a-f]{64}$/.test(r.inspectionDigest),
      'REPLAY_COPY',
    );
  }
}

export function verifySource(source: Wal & { protectedBy?: string }, r: Recovery) {
  requireProof(
    source.volumeId === r.sourceVolumeId &&
      matchesSourceWriter(source, r) &&
      source.owner &&
      source.owner !== r.instanceId &&
      source.protectedBy === r.operationId &&
      source.disposition === 'RETAINED' &&
      source.uuid === r.filesystemUuid &&
      source.az === r.az &&
      !source.purpose,
    'SOURCE_CLAIM',
  );
}

export type Disk = {
  path: string;
  serial: string;
  model: string;
  type: string;
  majorMinor: string;
  block: boolean;
  root: boolean;
  readOnly: boolean;
  partitions: number;
  holders: number;
  mounts: string[];
  signatures: string[];
  uuid: string | null;
  filesystem: string | null;
};
function normal(serial: string): string {
  return /^vol-?[0-9a-f]{17}$/.test(serial) ? serial.replace('-', '') : '';
}
export function selectDisk(disks: readonly Disk[], volumeId: string, uuid: string | null): Disk {
  requireProof(/^vol-[a-f0-9]{17}$/.test(volumeId), 'VOLUME_ID');
  const matches = disks.filter((d) => normal(d.serial) === normal(volumeId));
  const disk = matches[0];
  requireProof(
    disk &&
      matches.length === 1 &&
      disk.block &&
      !disk.root &&
      !disk.readOnly &&
      disk.type === 'disk' &&
      disk.model === 'Amazon Elastic Block Store' &&
      /^\/dev\/nvme\d+n\d+$/.test(disk.path) &&
      /^\d+:\d+$/.test(disk.majorMinor) &&
      disk.partitions === 0 &&
      disk.holders === 0 &&
      disk.mounts.length === 0,
    'DISK_IDENTITY',
  );
  if (uuid === null) {
    requireProof(!disk.uuid && !disk.filesystem && !disk.signatures.length, 'DISK_NOT_BLANK');
  } else {
    requireProof(
      filesystemUuid.test(uuid) &&
        disk.uuid === uuid &&
        disk.filesystem === 'xfs' &&
        disk.signatures.length === 1 &&
        disk.signatures[0] === 'xfs' &&
        disks.filter((d) => d.uuid === uuid).length === 1,
      'XFS_IDENTITY',
    );
  }
  return disk;
}

export function checkMount(expected: MountReceipt, live: MountReceipt): void {
  requireProof(live.mountId === expected.mountId, 'MOUNT_CHANGED');
  checkView(expected, live);
}

function checkView(expected: MountReceipt, live: Omit<MountReceipt, 'mountId'>) {
  const fields = [
    'bootId',
    'volumeId',
    'serial',
    'filesystemUuid',
    'device',
    'majorMinor',
    'uid',
    'gid',
    'mode',
    'writable',
  ] as const;
  requireProof(
    fields.every((key) => live[key] === expected[key]) &&
      live.uid === 981 &&
      live.gid === 981 &&
      live.mode === 0o700 &&
      normal(live.serial) === normal(live.volumeId) &&
      filesystemUuid.test(live.filesystemUuid),
    'MOUNT_CHANGED',
  );
}

const device = z.object({
  path: z.string(),
  type: z.string(),
  'maj:min': z.string(),
  model: z.string().nullable(),
  serial: z.string().nullable(),
  ro: z.boolean(),
  uuid: z.string().nullable(),
  fstype: z.string().nullable(),
  mountpoints: z.array(z.string().nullable()),
});
const inventory = z.object({ blockdevices: z.array(device) });
const mountLines = (pid: '1' | 'self' = 'self') =>
  readFileSync('/proc/' + pid + '/mountinfo', 'utf8')
    .trim()
    .split('\n')
    .map((line) => line.split(' '));

export function discover(volumeId: string): Disk[] {
  run('/usr/bin/udevadm', ['settle', '--timeout=10']);
  const root = run('/usr/bin/findmnt', ['-rn', '-o', 'SOURCE', '--mountpoint', '/']);
  requireProof(/^\/dev\/[a-zA-Z0-9_./-]+$/.test(root), 'ROOT_UNKNOWN');
  const roots = run('/usr/bin/lsblk', ['-s', '-n', '-r', '-o', 'MAJ:MIN', root]).split('\n');
  requireProof(roots.length && roots.every((r) => /^\d+:\d+$/.test(r)), 'ROOT_UNKNOWN');
  const data = JSON.parse(
    run('/usr/bin/lsblk', [
      '--json',
      '--list',
      '--output',
      'PATH,TYPE,MAJ:MIN,MODEL,SERIAL,RO,UUID,FSTYPE,MOUNTPOINTS',
    ]),
  );
  const rows = inventory.parse(data).blockdevices;
  const lines = mountLines();
  return rows.map((row) => {
    const target =
      normal(row.serial ?? '') === normal(volumeId) &&
      /^\/dev\/nvme\d+n\d+$/.test(row.path) &&
      row.type === 'disk';
    const name = row.path.slice(5);
    const signatures = target
      ? z
          .object({ signatures: z.array(z.object({ type: z.string() })) })
          .parse(
            JSON.parse(
              run('/usr/sbin/wipefs', ['--no-act', '--json', '--output', 'TYPE', row.path]),
            ),
          )
          .signatures.map((sig) => sig.type)
      : [];
    return {
      path: row.path,
      serial: row.serial?.trim() ?? '',
      model: row.model?.trim() ?? '',
      type: row.type,
      majorMinor: row['maj:min'],
      block: target && lstatSync(row.path).isBlockDevice(),
      root: roots.includes(row['maj:min']),
      readOnly: row.ro,
      partitions: target
        ? readdirSync('/sys/class/block/' + name).filter((p) => p.startsWith(name + 'p')).length
        : 0,
      holders: target ? readdirSync('/sys/class/block/' + name + '/holders').length : 0,
      mounts: [
        ...row.mountpoints.filter((m): m is string => !!m),
        ...lines.filter((line) => line[2] === row['maj:min']).map((line) => line[4] ?? ''),
      ],
      signatures,
      uuid: row.uuid,
      filesystem: row.fstype,
    };
  });
}

export function mounted() {
  return [...mountLines('1'), ...mountLines()].some((line) => line[4] === walPath);
}
function xfsView(fields: string[]) {
  requireProof(
    Number.isSafeInteger(Number(fields[0])) &&
      Number(fields[0]) > 0 &&
      fields[3] === '/' &&
      fields.indexOf('-') > 5 &&
      fields[fields.indexOf('-') + 1] === 'xfs' &&
      fields[2] &&
      fields[5],
    'MOUNT_MISSING',
  );
  const opts = fields[5].split(',');
  requireProof(
    ['nosuid', 'nodev', 'noexec'].every((flag) => opts.includes(flag)),
    'MOUNT_FLAGS',
  );
  return { id: Number(fields[0]), majorMinor: fields[2], writable: opts.includes('rw') };
}
export function localMountIdentity(lines: string[][]) {
  const current = lines.filter((fields) => fields[4] === walPath);
  requireProof(current.length === 1 && current[0], 'MOUNT_MISSING');
  const view = xfsView(current[0]);
  requireProof(lines.filter((line) => line[2] === view.majorMinor).length === 1, 'AMBIGUOUS_MOUNT');
  return view;
}
// A systemd sandbox gets a private copy of the mount namespace, including new
// mount IDs. Pin the ID in PID 1's namespace and require the exact same XFS
// device, root and flags in the caller's view. Neither view alone is enough.
export function mountIdentity(host: string[][], local: string[][]) {
  const expected = localMountIdentity(host);
  const visible = localMountIdentity(local);
  requireProof(
    expected.majorMinor === visible.majorMinor && expected.writable === visible.writable,
    'MOUNT_VIEW_MISMATCH',
  );
  return expected;
}
function exactMount() {
  return mountIdentity(mountLines('1'), mountLines());
}

export function observeMount(
  volumeId: string,
  volumeGeneration: number,
  uuid: string,
  disks: Disk[] = discover(volumeId),
): MountReceipt {
  const mount = exactMount();
  const disk = selectDisk(
    disks.map((d) => ({
      ...d,
      mounts: d.mounts.filter((path) => path !== walPath),
    })),
    volumeId,
    uuid,
  );
  requireProof(
    mount.majorMinor === disk.majorMinor &&
      realpathSync('/dev/disk/by-uuid/' + uuid) === disk.path &&
      mountLines().filter((line) => line[2] === disk.majorMinor).length === 1,
    'MOUNT_DEVICE',
  );
  const st = lstatSync(walPath);
  requireProof(st.isDirectory() && realpathSync(walPath) === walPath, 'MOUNT_PATH');
  return {
    bootId: bootId(),
    volumeId,
    volumeGeneration,
    serial: disk.serial,
    filesystemUuid: uuid,
    device: disk.path,
    majorMinor: mount.majorMinor,
    mountId: mount.id,
    writable: mount.writable,
    uid: st.uid,
    gid: st.gid,
    mode: st.mode & 0o7777,
  };
}

// The unprivileged service cannot read PID 1's mount namespace. Check its
// effective XFS view here. The final privileged consume-start step independently
// rechecks the host mount ID via verifiedMount before consuming the permit.
export function preflight(expected: MountReceipt): void {
  const live = localMountIdentity(mountLines());
  const st = lstatSync(walPath);
  const serial = readFileSync(
    '/sys/dev/block/' + live.majorMinor + '/device/serial',
    'utf8',
  ).trim();
  requireProof(
    live.writable &&
      realpathSync('/dev/disk/by-uuid/' + expected.filesystemUuid) === expected.device &&
      st.isDirectory() &&
      realpathSync(walPath) === walPath,
    'UNAVAILABLE_MOUNT',
  );
  checkView(expected, {
    ...expected,
    serial,
    bootId: bootId(),
    majorMinor: live.majorMinor,
    uid: st.uid,
    gid: st.gid,
    mode: st.mode & 0o7777,
    writable: live.writable,
  });
}

export function mountDefinition(uuid: string): string {
  requireProof(filesystemUuid.test(uuid), 'UUID');
  return [
    '[Unit]',
    'Description=Verified Collector XFS queue volume',
    'Before=otelcol.service',
    '',
    '[Mount]',
    'What=/dev/disk/by-uuid/' + uuid,
    'Where=' + walPath,
    'Type=xfs',
    'Options=rw,nodev,nosuid,noexec',
    'TimeoutSec=60',
    '',
  ].join('\n');
}

const unitPath = '/run/systemd/system/' + mountUnit;
function checkEmptyMountPoint() {
  const dir = lstatSync(walPath);
  requireProof(
    !mounted() &&
      dir.isDirectory() &&
      dir.uid === 0 &&
      dir.gid === 0 &&
      !(dir.mode & 0o7777) &&
      realpathSync(walPath) === walPath &&
      !readdirSync(walPath).length,
    'UNSAFE_MOUNT_POINT',
  );
}

export type MountPlan = {
  volumeId: string;
  volumeGeneration: number;
  uuid: string | null;
  purpose: Purpose;
  actionId: string;
  confirm: () => Promise<void>;
};
// Only privileged preparation and fenced recovery call this function. The VM harness
// substitutes only the emulated device model after checking its independent DMI guard.
export async function mountVerified(plan: MountPlan, enumerate = discover): Promise<MountReceipt> {
  const { volumeId, volumeGeneration, purpose, actionId } = plan;
  let uuid = plan.uuid;
  checkEmptyMountPoint();
  requireProof(!existsSync(unitPath), 'MOUNT_ALREADY_PREPARED');
  const disk = selectDisk(enumerate(volumeId), volumeId, uuid);
  const journal = stateRoot + '/actions/create-' + volumeId + '.json';
  if (uuid === null) {
    requireProof(purpose === 'LIVE' && !existsSync(journal), 'CREATION_ALREADY_ATTEMPTED');
    const creation = {
      volumeId,
      volumeGeneration,
      actionId,
      bootId: bootId(),
      serial: disk.serial,
    };
    writeState(journal, { ...creation, state: 'ISSUING' });
    await plan.confirm();
    const fresh = selectDisk(enumerate(volumeId), volumeId, null);
    requireProof(
      fresh.path === disk.path && fresh.majorMinor === disk.majorMinor,
      'DEVICE_CHANGED',
    );
    run('/usr/sbin/mkfs.xfs', [disk.path], { timeout: 60000 });
    run('/usr/bin/udevadm', ['settle', '--timeout=10']);
    uuid = run('/usr/sbin/blkid', ['-p', '-s', 'UUID', '-o', 'value', disk.path]);
    requireProof(filesystemUuid.test(uuid), 'XFS_MISSING');
    writeState(journal, { ...creation, uuid, state: 'CREATED' });
  }
  const existing = selectDisk(enumerate(volumeId), volumeId, uuid);
  requireProof(
    existing.path === disk.path &&
      existing.majorMinor === disk.majorMinor &&
      realpathSync('/dev/disk/by-uuid/' + uuid) === disk.path,
    'UUID_DEVICE',
  );
  atomic(unitPath, mountDefinition(uuid), 0o644);
  systemctl('daemon-reload');
  await plan.confirm();
  checkEmptyMountPoint();
  systemctl('start', mountUnit);
  let receipt = observeMount(volumeId, volumeGeneration, uuid, enumerate(volumeId));
  requireProof(receipt.writable, 'READ_ONLY');
  if (plan.uuid === null) {
    requireProof(!readdirSync(walPath).length, 'NEW_DISK_NOT_EMPTY');
    chownSync(walPath, 981, 981);
    chmodSync(walPath, 0o700);
    receipt = {
      ...observeMount(volumeId, volumeGeneration, uuid, enumerate(volumeId)),
      creation: 'COMPLETE',
    };
    writeState(journal, { ...receipt, actionId, state: 'COMPLETE' });
  }
  if (purpose === 'INSPECT') {
    run('/usr/bin/mount', ['-o', 'remount,ro,nodev,nosuid,noexec', walPath]);
    receipt = observeMount(volumeId, volumeGeneration, uuid, enumerate(volumeId));
    requireProof(!receipt.writable, 'INSPECTION_NOT_READ_ONLY');
  }
  checkMount(receipt, receipt);
  return { ...receipt, actionId };
}

export function unmountVerified(expected: MountReceipt, enumerate = discover) {
  const disk = () => enumerate(expected.volumeId);
  checkMount(
    expected,
    observeMount(expected.volumeId, expected.volumeGeneration, expected.filesystemUuid, disk()),
  );
  requireProof(
    run('/usr/bin/fuser', ['-m', '-M', walPath], { codes: [1] }) === '',
    'ACTIVE_HOLDERS',
  );
  systemctl('stop', mountUnit);
  unlinkSync(unitPath);
  systemctl('daemon-reload');
  checkEmptyMountPoint();
  selectDisk(disk(), expected.volumeId, expected.filesystemUuid);
}

export function geometry(device: string) {
  const description = run('/usr/sbin/xfs_info', [walPath]);
  const match = /^data\s+=\s+bsize=(\d+)\s+blocks=(\d+)/m.exec(description);
  requireProof(match && /^\/dev\/nvme\d+n\d+$/.test(device), 'XFS_GEOMETRY');
  const fs = statfsSync(walPath);
  const measured = {
    blockSize: Number(match[1]),
    blocks: Number(match[2]),
    freeBytes: fs.bavail * fs.bsize,
    deviceBytes: Number(run('/usr/sbin/blockdev', ['--getsize64', device])),
  };
  requireProof(
    Object.values(measured).every((n) => Number.isSafeInteger(n) && n >= 0) &&
      measured.blockSize === fs.bsize &&
      measured.blocks > 0 &&
      measured.deviceBytes > 0,
    'XFS_GEOMETRY',
  );
  return measured;
}

export async function growVerified(
  expected: MountReceipt,
  targetGiB: number,
  confirm: () => Promise<void>,
  enumerate = discover,
) {
  const observe = () => {
    checkMount(
      expected,
      observeMount(
        expected.volumeId,
        expected.volumeGeneration,
        expected.filesystemUuid,
        enumerate(expected.volumeId),
      ),
    );
    const g = geometry(expected.device);
    requireProof(
      expected.writable &&
        g.deviceBytes === targetGiB * 2 ** 30 &&
        g.blocks * g.blockSize <= g.deviceBytes,
      'DEVICE_SIZE',
    );
    return g;
  };
  const before = observe();
  if (before.blocks * before.blockSize === before.deviceBytes) return before;
  await confirm();
  observe();
  run('/usr/sbin/xfs_growfs', ['-d', walPath], { timeout: 60000 });
  const after = observe();
  requireProof(
    before.blockSize === after.blockSize &&
      after.blocks > before.blocks &&
      after.blocks * after.blockSize === after.deviceBytes,
    'XFS_UNCHANGED',
  );
  return after;
}
