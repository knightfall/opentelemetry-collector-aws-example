import { describe, expect, it } from 'vitest';
import { parseHostAction } from '../../scripts/ubuntu/contract.js';

const common = {
  SSM_DeploymentId: 'example',
  SSM_OperationId: 'deploy-r0042-01',
  SSM_ActionId: 'stage-001',
  SSM_HostGeneration: '18',
};

describe('bootstrap SSM boundary', () => {
  it('inspects after a lost response without predicting the revision', () => {
    expect(parseHostAction('inspect', common)).toEqual({
      verb: 'inspect',
      deploymentId: 'example',
      operationId: 'deploy-r0042-01',
      actionId: 'stage-001',
      hostGeneration: 18,
    });
    expect(() =>
      parseHostAction('inspect', { ...common, SSM_ExpectedRevision: 'r0041' }),
    ).toThrow();
  });

  it('rejects unexpected inputs, shell text, imprecise numbers and incomplete mutations', () => {
    for (const overrides of [
      { SSM_ExpectedRevision: 'r0042' },
      { SSM_OperationId: 'bad\n' },
      { SSM_HostGeneration: '9007199254740993' },
      { SSM_Path: '/tmp/candidate' },
    ])
      expect(() => parseHostAction('inspect', { ...common, ...overrides })).toThrow();
    expect(() => parseHostAction('stage', common)).toThrow();
    expect(() => parseHostAction('consume-start', common)).toThrow();
  });
});
import { renderBootstrap, verifyUbuntuImage } from '../../lib/constructs/bootstrap.js';

describe('immutable launch inputs', () => {
  it('checks the Canonical image and its real root snapshot', () => {
    const image = {
      ImageId: 'ami-0123456789abcdef0',
      State: 'available' as const,
      OwnerId: '099720109477',
      CreationDate: '2026-11-01T00:00:00Z',
      Architecture: 'x86_64' as const,
      VirtualizationType: 'hvm' as const,
      RootDeviceName: '/dev/sda1',
      RootDeviceType: 'ebs' as const,
      Name: 'ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-20261101',
      BlockDeviceMappings: [
        { DeviceName: '/dev/sda1', Ebs: { SnapshotId: 'snap-0123456789abcdef0', VolumeSize: 8 } },
      ],
    };
    expect(verifyUbuntuImage(image.ImageId, image)).toMatchObject({ rootGiB: 8 });
    for (const change of [
      { OwnerId: '111122223333' },
      { Architecture: 'arm64' as const },
      { State: 'pending' as const },
      { Name: 'ubuntu-jammy' },
      { BlockDeviceMappings: [] },
    ])
      expect(() => verifyUbuntuImage(image.ImageId, { ...image, ...change })).toThrow();
  });

  it('loads only a versioned bootstrap asset using IMDSv2 without a mutable release selector', () => {
    const options = {
      deploymentId: 'example',
      role: 'ebs-ingress' as const,
      region: 'ap-southeast-2',
      bucket: 'otel-example-assets',
      key: 'bootstrap/v1.tar.gz',
      versionId: 'pinned-1',
      sha256: 'a'.repeat(64),
    };
    const data = renderBootstrap(options);
    expect(data).toContain('X-aws-ec2-metadata-token');
    expect(data).toContain('versionId');
    expect(data).toContain('sha256');
    expect(data).not.toContain('releases/latest');
    expect(Buffer.byteLength(data)).toBeLessThan(16384);
    for (const change of [{ versionId: 'null' }, { sha256: '' }, { key: 'bootstrap/../evil' }])
      expect(() => renderBootstrap({ ...options, ...change })).toThrow();
  });
});
import {
  authorizeAction,
  authorizeStart,
  canAdmit,
  expectedRevision,
  validateAgent,
  type StartProof,
} from '../../scripts/ubuntu/authority.js';
import type { HostLease, Intent, Slot, StartPermit } from '../../scripts/ubuntu/contract.js';

const instanceId = 'i-0123456789abcdef0';
const bootId = '12345678-abcd-1234-8888-567890abcdef';
const now = 1800000000;
const action = parseHostAction('inspect', common);
const intent: Intent = {
  ...action,
  instanceId,
  workId: 'drain',
  attempt: 1,
  expiresAt: now + 120,
  phase: 'ISSUING',
};
const lease: HostLease = {
  owner: action.operationId,
  workId: 'drain',
  attempt: 1,
  claimId: 'claim-18',
  generation: 18,
  expiresAt: now + 180,
};
const slot: Slot = { instanceId, unit: 'collector', startId: 'start-0042', state: 'STARTING' };
const permit: StartPermit = {
  ...slot,
  operationId: action.operationId,
  hostGeneration: 18,
  routeGeneration: 5,
  bootId,
  challenge: '1'.repeat(64),
  graphDigest: '2'.repeat(64),
  revision: 'r0042',
  routes: ['main', 'b'],
  expiresAt: now + 120,
  baselineRef: 'empty-producer',
};
const start: StartProof = {
  now,
  instanceId,
  bootId,
  role: 'msk-ingress',
  unit: 'collector',
  slot,
  permit,
  prepared: {
    bootId,
    unit: 'collector',
    revision: 'r0042',
    challenge: permit.challenge,
    routes: ['main', 'b'],
    graphDigest: permit.graphDigest,
  },
  hostLease: lease,
  routes: { phase: 'OPEN', routeGeneration: 5, allowed: ['main', 'b'], ingress: ['main', 'b'] },
  activeRevision: 'r0042',
};
describe('fenced host operations', () => {
  it('requires one current Snap agent on repeated boots and refuses a second identity', () => {
    for (let boot = 0; boot < 2; boot++)
      expect(() => validateAgent('3.3.2746.0', true, false)).not.toThrow();
    expect(() => validateAgent('3.3.2745.999', true, false)).toThrow();
    expect(() => validateAgent('3.3.2746.0', true, true)).toThrow();
    expect(() => validateAgent('4.0', true, false)).toThrow();
  });
  it('accepts observations only under exact intents and live leases', () => {
    authorizeAction(action, instanceId, intent, lease, now);
    expect(() =>
      authorizeAction(action, instanceId, intent, { ...lease, generation: 19 }, now),
    ).toThrow();
    expect(() =>
      authorizeAction(action, instanceId, { ...intent, expiresAt: now }, lease, now),
    ).toThrow();
    expect(() =>
      authorizeAction(action, instanceId, { ...intent, actionId: 'other' }, lease, now),
    ).toThrow();
    const mutator = {
      ...action,
      verb: 'stage' as const,
      expectedRevision: 'r0041',
      revision: 'r0042',
    };
    expect(() =>
      authorizeAction(
        mutator,
        instanceId,
        { ...intent, ...mutator },
        { ...lease, expiresAt: now + 60 },
        now,
      ),
    ).toThrow();
  });
  it('uses the addressed unit even if its partner moved ahead', () => {
    expect(
      expectedRevision({ state: 'STOPPED', lastStoppedRevision: 'r0041', stagedRevision: 'r0042' }),
    ).toBe('r0041');
    expect(expectedRevision({ state: 'RUNNING', runningRevision: 'r0042' })).toBe('r0042');
    expect(() => expectedRevision({ state: 'UNKNOWN', preparedRevision: 'r0042' })).toThrow();
  });
  it('blocks old boots, reused challenges, unexpected routes and unauthorized starts', () => {
    authorizeStart(start);
    for (const overrides of [
      { bootId: 'rebooted' },
      { slot: { ...slot, startId: 'different' } },
      { prepared: { ...start.prepared, consumed: true } },
      { permit: { ...permit, routes: ['main', 'a'] as const } },
      { routes: { ...start.routes, routeGeneration: 6 } },
      { activeRevision: 'r0041' },
      { hostLease: { ...lease, expiresAt: now + 60 } },
    ])
      expect(() => authorizeStart({ ...start, ...overrides })).toThrow();
  });
  it('immediately closes EBS admission on missing or stale marker proof', () => {
    const live = {
      ...permit,
      state: 'RUNNING' as const,
      invocationId: 'i1',
      processStart: '42',
      probeId: 'probe-4',
      schemaDigest: 'b'.repeat(64),
      markerVerdict: 'PASS' as const,
    };
    const proof = {
      role: 'ebs-ingress' as const,
      slot: { ...slot, state: 'RUNNING' as const },
      permit: live,
      bootId,
      startId: slot.startId,
      invocationId: 'i1',
      processStart: '42',
      revision: 'r0042',
      graphDigest: permit.graphDigest,
      schemaDigest: live.schemaDigest,
      probeId: 'probe-4',
      durable: true,
      sockets: true,
      healthy: true,
      tls: true,
      monitored: true,
    };
    expect(canAdmit(proof)).toBe(true);
    expect(canAdmit({ ...proof, permit: { ...live, markerVerdict: 'FAIL' } })).toBe(false);
    expect(canAdmit({ ...proof, processStart: '43' })).toBe(false);
    expect(canAdmit({ ...proof, durable: false })).toBe(false);
  });
});
import {
  selectDisk,
  checkMount,
  validateAttachment,
  verifyClone,
  type Disk,
  type Attachment,
} from '../../scripts/ubuntu/storage.js';

const uuid = '89abcdef-0123-4567-89ab-cdef01234567';
const volumeId = 'vol-0123456789abcdef0';
const disk: Disk = {
  path: '/dev/nvme1n1',
  serial: volumeId.replace('-', ''),
  model: 'Amazon Elastic Block Store',
  type: 'disk',
  majorMinor: '259:4',
  block: true,
  readOnly: false,
  partitions: 0,
  holders: 0,
  root: false,
  mounts: [],
  signatures: ['xfs'],
  uuid,
  filesystem: 'xfs',
};
const attachment: Attachment = {
  instanceId,
  volumeId,
  az: 'ap-southeast-2a',
  region: 'ap-southeast-2',
  account: '111122223333',
  keyArn: 'arn:aws:kms:ap-southeast-2:111122223333:key/test',
  root: false,
  encrypted: true,
  deploymentId: 'example',
  kind: 'gp3',
  deleteOnTermination: false,
  count: 1,
  role: 'wal',
  growth: true,
  attached: true,
  device: '/dev/sdf',
};
describe('host WAL guard', () => {
  it('rejects every ambiguous or unsafe disk including a duplicate UUID', () => {
    expect(selectDisk([disk], volumeId, uuid)).toEqual(disk);
    for (const bad of [
      { root: true },
      { holders: 1 },
      { partitions: 1 },
      { readOnly: true },
      { mounts: ['/'] },
      { model: 'instance store' },
      { uuid: 'mismatch' },
      { signatures: ['xfs', 'gpt'] },
    ])
      expect(() => selectDisk([{ ...disk, ...bad }], volumeId, uuid)).toThrow();
    expect(() =>
      selectDisk([disk, { ...disk, serial: 'volabcdef01234567890' }], volumeId, uuid),
    ).toThrow();
    expect(() => selectDisk([disk, disk], volumeId, uuid)).toThrow();
    expect(() => selectDisk([disk], volumeId, null)).toThrow();
    expect(() => selectDisk([], volumeId, null)).toThrow();
    expect(
      selectDisk([{ ...disk, uuid: null, filesystem: null, signatures: [] }], volumeId, null),
    ).toMatchObject({ serial: disk.serial });
  });
  it('validates independent attachment tags, owner and retention', () => {
    validateAttachment(attachment, { ...attachment, purpose: 'LIVE' });
    for (const bad of [
      { root: true },
      { count: 2 },
      { az: 'ap-southeast-2c' },
      { role: 'root' },
      { growth: false },
      { deleteOnTermination: true },
      { encrypted: false },
      { kind: 'io2' },
    ])
      expect(() =>
        validateAttachment({ ...attachment, ...bad }, { ...attachment, purpose: 'LIVE' }),
      ).toThrow();
  });
  it('binds a mounted receipt to this boot, device, mount, UUID and owner', () => {
    const receipt = {
      bootId,
      volumeId,
      volumeGeneration: 5,
      filesystemUuid: uuid,
      device: disk.path,
      serial: disk.serial,
      majorMinor: disk.majorMinor,
      mountId: 28,
      uid: 981,
      gid: 981,
      mode: 0o700,
      writable: true,
    };
    expect(() => checkMount(receipt, receipt)).not.toThrow();
    for (const override of [
      { bootId: 'another' },
      { mountId: 29 },
      { uid: 0 },
      { mode: 0 },
      { writable: false },
      { filesystemUuid: 'other' },
    ])
      expect(() => checkMount(receipt, { ...receipt, ...override })).toThrow();
  });
  it('does not confuse an inspection clone with a replay volume or original', () => {
    const recovery = {
      instanceId,
      operationId: action.operationId,
      attempt: 1,
      workId: 'recovery',
      hostGeneration: 18,
      sourceGeneration: 6,
      az: 'ap-southeast-2a',
      revision: 'r0041',
      manifestDigest: '1'.repeat(64),
      readerDigest: '2'.repeat(64),
      sourceWriter: {
        instanceId: 'i-99999999999999999',
        startId: 'writer',
        binaryDigest: 'a'.repeat(64),
      },
      sourceVolumeId: 'vol-00000000000000001',
      snapshotId: 'snap-0123456789abcdef0',
      filesystemUuid: uuid,
      recoveryGeneration: 5,
      routeGeneration: 3,
      phase: 'PREPARE_MOUNT' as const,
      authorized: true,
      expiresAt: now + 120,
      bootId,
      inspectionVolumeId: 'vol-00000000000000002',
      replayVolumeId: volumeId,
      inspectionDigest: '3'.repeat(64),
    };
    const clone = {
      volumeId,
      owner: instanceId,
      az: recovery.az,
      uuid,
      disposition: 'REPLAY_ATTACHED',
      sourceVolumeId: recovery.sourceVolumeId,
      snapshotId: recovery.snapshotId,
      purpose: 'REPLAY' as const,
    };
    verifyClone(recovery, clone, 'REPLAY', bootId, now);
    for (const unit of ['collector', 'forwarder'] as const) {
      const collector = unit === 'collector';
      const credentials = 'a'.repeat(64);
      const routes = collector ? permit.routes : (['b'] as const);
      const replay: StartProof = {
        ...start,
        unit,
        role: 'wal-replay',
        slot: { ...slot, unit },
        prepared: {
          ...start.prepared,
          unit,
          routes,
          credentialDigest: credentials,
          mount: {
            bootId,
            volumeId,
            volumeGeneration: 7,
            filesystemUuid: uuid,
            device: disk.path,
            serial: disk.serial,
            majorMinor: disk.majorMinor,
            mountId: 28,
            uid: 981,
            gid: 981,
            mode: 0o700,
            writable: true,
          },
        },
        permit: {
          ...permit,
          unit,
          routes,
          volumeId,
          filesystemUuid: uuid,
          volumeGeneration: 7,
          recoveryGeneration: recovery.recoveryGeneration,
          credentialDigest: credentials,
          baselineRef: recovery.inspectionDigest,
        },
        recovery: {
          ...recovery,
          revision: permit.revision,
          routeGeneration: permit.routeGeneration,
          copyGeneration: 7,
          credentialDigest: credentials,
          destinations: { main: 'writer', b: 'other' },
          replayConfig: { key: 'recovery/config', versionId: '1', sha256: permit.graphDigest },
          forwarderDigest: permit.graphDigest,
          ...(collector ? { phase: 'OPEN', startId: permit.startId } : { phase: 'REPLAY_READY' }),
        },
        volumeLease: { ...lease, generation: 7 },
        sourceLease: { ...lease, generation: recovery.sourceGeneration },
        wal: collector ? { ...clone, disposition: 'OPEN', startId: permit.startId } : clone,
      };
      authorizeStart(replay);
      for (const drift of [
        { routes: { ...replay.routes, phase: 'CLOSING' as const } },
        { routes: { ...replay.routes, phase: 'CLOSED' as const } },
        { permit: { ...replay.permit, baselineRef: 'd'.repeat(64) } },
        { recovery: { ...replay.recovery!, copyGeneration: 8 } },
        { recovery: { ...replay.recovery!, inspectionVolumeId: recovery.sourceVolumeId } },
        { recovery: { ...replay.recovery!, destinations: { main: 'writer' } } },
      ])
        expect(() => authorizeStart({ ...replay, ...drift })).toThrow();
    }
    for (const overrides of [
      { inspectionVolumeId: volumeId },
      { sourceVolumeId: volumeId },
      { authorized: false },
      { expiresAt: now },
      { inspectionDigest: '' },
      { az: 'another' },
    ])
      expect(() =>
        verifyClone({ ...recovery, ...overrides }, clone, 'REPLAY', bootId, now),
      ).toThrow();
  });
});
import { bootUnits, dataUnits, firewall, roleServices } from '../../scripts/ubuntu/units.js';

describe('systemd service graph', () => {
  it.each(['ebs-ingress', 'msk-ingress', 'msk-egress', 'wal-replay'] as const)(
    'binds only the required services for %s',
    (role) => {
      const unit = dataUnits(role, 'r0042', 'collector');
      const graph = unit['otelcol.service.d/role.conf'];
      expect(graph).toContain('BindsTo=' + roleServices[role].join(' '));
      const wal = role === 'ebs-ingress' || role === 'wal-replay';
      expect(!!unit['otelcol.service.d/wal.conf']).toBe(wal);
      if (wal) {
        expect(unit['otelcol.service.d/wal.conf']).toContain('Requisite=var-lib-otelcol-wal.mount');
        expect(unit['otelcol.service.d/wal.conf']).not.toMatch(/(Requires|BindsTo)=.*mount/);
      }
      expect(unit['otelcol.service']).toContain('Restart=no');
      expect(unit['otelcol.service']).toContain('SendSIGKILL=no');
      expect(unit['otelcol.service']).toContain('/opt/otel/releases/r0042/otelcol-contrib');
      expect(unit['otelcol.service']).not.toContain('RequiresMountsFor');
      expect(Object.keys(bootUnits(role)).includes('otel-admission.service')).toBe(
        role.endsWith('ingress'),
      );
      expect(Object.keys(bootUnits(role)).includes('otel-launch.service')).toBe(
        role !== 'wal-replay',
      );
    },
  );
  it('reserves socket ownership even while the forwarder is down', () => {
    const units = bootUnits('ebs-ingress');
    expect(units['slice.d/91-otel.conf']).toContain('SocketBindAllow=ipv4:udp:1');
    expect(units['-.slice.d/99-otel.conf']).toBe('[Slice]\nSocketBindAllow=\nSocketBindDeny=\n');
    for (const value of Object.values(units)) expect(value).not.toMatch(/SocketBindAllow=.*tcp/);
    expect(units['slice.d/91-otel.conf']).toContain('SocketBindDeny=tcp:14318-14319');
    expect(units['slice.d/91-otel.conf']).toContain('SocketBindDeny=tcp:14317');
    expect(units['otelforwarder.slice.d/99-otel.conf']).toContain('SocketBindDeny=');
    expect(firewall).toContain('169.254.169.254');
    expect(firewall).toContain('fd00:ec2::254');
    expect(firewall).toContain('meta skuid != 981');
    expect(firewall).toContain('flags timeout');
    expect(() => dataUnits('ebs-ingress', 'r0042\nExecStart=/bin/false', 'collector')).toThrow();
  });
  it('refuses an unprivileged low port or an existing slice binding policy before writing units', () => {
    const rules = JSON.stringify(bootUnits('ebs-ingress'));
    execFileSync('python3', ['-I', 'tests/host/slice-policy.py', rules], {
      stdio: ['ignore', 'ignore', 'inherit'],
      timeout: 10000,
    });
  });
});
import { cloudWatchConfig, readMetrics, activeConnections } from '../../scripts/ubuntu/monitor.js';

describe('bounded host measurements', () => {
  it('retains device identity for the WAL mount alone and rotates the volume label', () => {
    const config = cloudWatchConfig('example', 'ebs-ingress', volumeId);
    expect(config.metrics.metrics_collected.disk).toEqual({
      resources: ['/var/lib/otelcol/wal'],
      measurement: ['used_percent', 'free', 'total'],
      metrics_collection_interval: 60,
      drop_device: false,
      append_dimensions: { VolumeId: volumeId },
    });
    expect(
      cloudWatchConfig('example', 'msk-ingress').metrics.metrics_collected.disk,
    ).toBeUndefined();
    const next = cloudWatchConfig('example', 'ebs-ingress', 'vol-00000000000000002');
    expect(JSON.stringify(next)).not.toContain(volumeId);
    expect(() => cloudWatchConfig('example', 'msk-egress', volumeId)).toThrow();
  });
  it('keeps missing series unknown and separates retries from queue bytes', () => {
    const report = readMetrics(
      [
        'otelcol_process_uptime 5',
        'otelcol_exporter_queue_size{exporter="clickhouse/main",data_type="logs"} 0',
        'otelcol_exporter_queue_capacity{exporter="clickhouse/main",data_type="logs"} 36238786560',
        'otelcol_exporter_in_flight_requests{data_type="logs",exporter="clickhouse/main"} 1',
      ].join('\n'),
      'ebs-ingress',
      ['main'],
    );
    expect(report.accepted).toBeNull();
    expect(report.queues.find((q) => q.signal === 'logs')).toMatchObject({
      pendingBytes: 0,
      inFlight: 1,
    });
    expect(report.queues.find((q) => q.signal === 'metrics')?.pendingBytes).toBeNull();
    expect(() => readMetrics('', 'ebs-ingress', ['main'])).toThrow();
  });
  it('counts active and half-closed sockets, excluding LISTEN and TIME_WAIT', () => {
    expect(
      activeConnections(
        [
          'LISTEN 0 0 127.0.0.1:4317 *:*',
          'TIME-WAIT 0 0 127.0.0.1:4317 *:*',
          'CLOSE-WAIT 0 0 127.0.0.1:4317 *:*',
          'ESTAB 0 0 127.0.0.1:4318 *:*',
        ].join('\n'),
      ),
    ).toBe(2);
  });
});
import {
  CredentialBroker,
  FrameDecoder,
  encodeFrame,
  verifyPeer,
  verifyRootSocket,
} from '../../scripts/ubuntu/ipc.js';
import { SenderJournal, senderWrite, senderLogLimit } from '../../scripts/ubuntu/sender.js';
import {
  DispositionGuard,
  JournalClient,
  journalLimits,
  profileCredentials,
  streamKey,
} from '../../scripts/ubuntu/delivery.js';

describe('host IPC', () => {
  it('accepts split frames and rejects unknown, duplicate, oversized and malformed fields', () => {
    const request = { version: 1, requestId: 'r1', verb: 'GET' };
    const frame = encodeFrame(request);
    const decoder = new FrameDecoder();
    expect(decoder.feed(frame.subarray(0, 3))).toEqual([]);
    expect(decoder.feed(frame.subarray(3))).toEqual([request]);
    expect(() => decoder.feed(Buffer.from([0, 0, 0, 0]))).toThrow();
    expect(() => encodeFrame({ ...request, requestId: 'a'.repeat(16384) })).toThrow();
    const conflict = Buffer.from('{"version":1,"requestId":"one","requestId":"two","verb":"GET"}');
    const header = Buffer.alloc(4);
    header.writeUInt32BE(conflict.length);
    expect(() => new FrameDecoder().feed(Buffer.concat([header, conflict]))).toThrow();
    expect(() => new FrameDecoder().feed(encodeFrame({ ...request, role: 'other' }))).toThrow();
  });
  it('authenticates the child and rejects a different invocation or socket owner', () => {
    const peer = {
      pid: 398,
      uid: 981,
      gid: 981,
      exe: '/opt/otel/node/bin/node',
      parent: 397,
      invocationId: 'ab',
      processStart: '20',
      unit: 'otelcol.service',
    };
    verifyPeer(peer, peer);
    for (const change of [
      { pid: 400 },
      { uid: 0 },
      { invocationId: 'other' },
      { processStart: '19' },
      { unit: 'other' },
    ])
      expect(() => verifyPeer({ ...peer, ...change }, peer)).toThrow();
    verifyRootSocket(0, 0o755, 0, 981, 0o660, 0);
    expect(() => verifyRootSocket(0, 0o777, 0, 981, 0o660, 0)).toThrow();
    expect(() => verifyRootSocket(0, 0o755, 0, 981, 0o660, 981)).toThrow();
  });
  it('refreshes only the assigned role and fails closed after renewal failure', async () => {
    let calls = 0;
    const broker = new CredentialBroker(async () => {
      if (++calls === 3) throw new Error('expired');
      return {
        Version: 1,
        AccessKeyId: 'synthetic' + calls,
        SecretAccessKey: 'secret',
        SessionToken: 'temporary',
        Expiration: new Date((now + calls * 900) * 1000).toISOString(),
      };
    });
    expect((await broker.get(now)).AccessKeyId).toBe('synthetic1');
    expect((await broker.get(now + 100)).AccessKeyId).toBe('synthetic1');
    expect((await broker.get(now + 800)).AccessKeyId).toBe('synthetic2');
    await expect(broker.get(now + 1800)).rejects.toThrow();
  });
});

const generation = {
  deploymentId: 'example',
  startId: slot.startId,
  bootId,
  invocationId: 'abcdef',
  revision: 'r0042',
  role: 'msk-ingress' as const,
  routes: ['main' as const],
  baselineRef: 'producer-1',
};
describe('sender accounting', () => {
  it('fences old or noncanonical producer identities after a settled admission and checkpoint', () => {
    const initial = 'request-2';
    const record = initial + '-0';
    for (const replay of [
      { kind: 'ADMIT', requestId: initial, signal: 'logs', recordIds: [record] },
      { kind: 'ADMIT', requestId: 'request-8', signal: 'logs', recordIds: [record] },
      {
        kind: 'ADMIT',
        requestId: 'request-8',
        signal: 'logs',
        recordIds: ['request-8-1', 'request-8-0'],
      },
      { kind: 'ADMIT', requestId: 'request-8', signal: 'logs', recordIds: ['request-8-00'] },
      { kind: 'ADMIT', requestId: 'request-08', signal: 'logs', recordIds: ['request-08-0'] },
      { kind: 'ADMIT', requestId: 'request-9', signal: 'logs', recordIds: ['request-9-0'] },
      { kind: 'REFUSE', requestId: initial, signal: 'logs' },
    ]) {
      let sequence = 0;
      let compacted = false;
      const observer = new SenderJournal(generation, (state, event) => {
        const result = senderWrite(state, event, now, senderLogLimit);
        if (state.sequence === 7) compacted = result.replace && !Object.keys(state.records).length;
      });
      const emit = (event: object) =>
        observer.accept({ ...event, startId: generation.startId, sequence: ++sequence }, now);
      const dispatchId = record;
      emit({ kind: 'HELLO' });
      emit({ kind: 'ADMIT', requestId: initial, signal: 'logs', recordIds: [record] });
      emit({ kind: 'BEGIN', dispatchId, route: 'main', signal: 'logs', identity: record });
      emit({ kind: 'ATTEMPT', dispatchId, attemptId: 'attempt-4' });
      emit({ kind: 'RETURN', dispatchId, attemptId: 'attempt-4', outcome: 'success' });
      emit({
        kind: 'BROKER',
        dispatchId,
        topic: 'example.logs',
        outcome: 'ack',
        partition: 1,
        offset: '9',
      });
      emit({ kind: 'END', dispatchId, outcome: 'success' });
      expect(compacted).toBe(true);
      expect(() => emit(replay)).toThrow('SENDER_GAP');
      expect(observer.evidence(now)).toMatchObject({
        gap: true,
        sequence: 7,
        admitted: 1,
        acknowledged: 1,
      });
    }
  });
  it('accepts the generated refusal and rejects a dispatch alias for a later record', () => {
    let sequence = 0;
    const observer = new SenderJournal(generation, () => {});
    const emit = (event: object) =>
      observer.accept({ ...event, startId: generation.startId, sequence: ++sequence }, now);
    emit({ kind: 'HELLO' });
    emit({ kind: 'REFUSE', signal: 'logs', requestId: 'request-2' });
    emit({ kind: 'ADMIT', signal: 'logs', requestId: 'request-3', recordIds: ['request-3-0'] });
    expect(() =>
      emit({
        kind: 'BEGIN',
        dispatchId: 'alias',
        identity: 'request-3-0',
        route: 'main',
        signal: 'logs',
      }),
    ).toThrow('SENDER_GAP');
    expect(observer.evidence(now)).toMatchObject({
      gap: true,
      refused: 1,
      admitted: 1,
      outstanding: 1,
    });
  });
  it('retains bounded retry evidence while one child stays open for an entire outage', () => {
    let sequence = 0;
    let largest = 0;
    let latest: unknown;
    const observer = new SenderJournal({ ...generation, role: 'msk-egress' }, (state) => {
      latest = state;
      largest = Math.max(largest, Buffer.byteLength(JSON.stringify(state)));
    });
    const emit = (event: object) =>
      observer.accept(
        {
          ...event,
          startId: generation.startId,
          sequence: ++sequence,
        },
        now,
      );
    emit({ kind: 'HELLO' });
    emit({ kind: 'BEGIN', dispatchId: 'call', route: 'main', signal: 'logs', identity: 'row' });
    emit({ kind: 'ATTEMPT', dispatchId: 'call', attemptId: 'attempt-3' });
    for (let n = 0; n < 8192; n++) {
      const attemptId = 'attempt-' + (sequence + 1);
      emit({ kind: 'ATTEMPT', dispatchId: 'call', attemptId });
      emit({ kind: 'RETURN', dispatchId: 'call', attemptId, outcome: 'retryable' });
    }
    expect(largest).toBeLessThan(4096);
    expect(latest).toMatchObject({
      sequence: 16387,
      attempted: 8193,
      returns: { retryable: 8192 },
      dispatches: {
        call: {
          open: 1,
          attempts: { 'attempt-3': { began: 3 } },
          returned: 8192,
          returns: { retryable: 8192 },
          lastReturn: {
            began: 16386,
            returned: 16387,
            attemptId: 'attempt-16386',
            outcome: 'retryable',
          },
        },
      },
    });
    expect(observer.evidence(now + 86400)).toMatchObject({
      gap: false,
      outstanding: 1,
      oldestUnsettledSeconds: 86400,
    });
    emit({ kind: 'RETURN', dispatchId: 'call', attemptId: 'attempt-3', outcome: 'success' });
    emit({ kind: 'END', dispatchId: 'call', outcome: 'success' });
    observer.seal();
    expect(observer.evidence(now)).toMatchObject({ gap: false, outstanding: 0, acknowledged: 1 });
  });
  it('refuses arbitrary, future and repeated attempt identities after a return', () => {
    for (const attemptId of ['old-id', 'attempt-3', 'attempt-05', 'attempt-8']) {
      const observer = new SenderJournal(
        { ...generation, role: 'wal-replay', replayQueues: ['exporter_clickhouse_main_logs'] },
        () => {},
      );
      let sequence = 0;
      const emit = (event: object) =>
        observer.accept({ ...event, startId: generation.startId, sequence: ++sequence }, now);
      emit({ kind: 'HELLO' });
      emit({ kind: 'BEGIN', dispatchId: 'call', route: 'main', signal: 'logs', identity: 'row' });
      emit({ kind: 'ATTEMPT', dispatchId: 'call', attemptId: 'attempt-3' });
      emit({ kind: 'RETURN', dispatchId: 'call', attemptId: 'attempt-3', outcome: 'retryable' });
      expect(() => emit({ kind: 'ATTEMPT', dispatchId: 'call', attemptId })).toThrow('SENDER_GAP');
      expect(observer.evidence(now)).toMatchObject({ gap: true, outstanding: 1 });
    }
  });
  it('blocks a successful settlement without a confirmed sink return', () => {
    for (const role of ['msk-egress', 'wal-replay'] as const)
      for (const outcome of ['retryable', 'cancelled', 'rejected', 'unknown']) {
        const observer = new SenderJournal(
          {
            ...generation,
            role,
            ...(role === 'wal-replay' && { replayQueues: ['exporter_clickhouse_main_logs'] }),
          },
          () => {},
        );
        let sequence = 0;
        const emit = (event: object) =>
          observer.accept({ ...event, startId: generation.startId, sequence: ++sequence }, now);
        emit({ kind: 'HELLO' });
        emit({ kind: 'BEGIN', dispatchId: 'call', route: 'main', identity: 'row', signal: 'logs' });
        emit({ kind: 'ATTEMPT', dispatchId: 'call', attemptId: 'attempt-3' });
        emit({ kind: 'RETURN', dispatchId: 'call', attemptId: 'attempt-3', outcome });
        expect(() => emit({ kind: 'END', dispatchId: 'call', outcome: 'success' })).toThrow(
          'SENDER_GAP',
        );
        expect(observer.evidence(now)).toMatchObject({
          outstanding: 1,
          acknowledged: 0,
          gap: true,
        });
      }
  });
  it('rejects a callback for the wrong deployment or signal before settling a record', () => {
    for (const topic of ['other.logs', 'example.traces']) {
      const observer = new SenderJournal(generation, () => {});
      let sequence = 0;
      const emit = (event: object) =>
        observer.accept({ ...event, startId: generation.startId, sequence: ++sequence }, now);
      emit({ kind: 'HELLO' });
      emit({ kind: 'ADMIT', requestId: 'request-2', signal: 'logs', recordIds: ['request-2-0'] });
      emit({
        kind: 'BEGIN',
        dispatchId: 'request-2-0',
        route: 'main',
        identity: 'request-2-0',
        signal: 'logs',
      });
      emit({ kind: 'ATTEMPT', dispatchId: 'request-2-0', attemptId: 'attempt-4' });
      emit({
        kind: 'RETURN',
        dispatchId: 'request-2-0',
        attemptId: 'attempt-4',
        outcome: 'cancelled',
      });
      expect(() =>
        emit({
          kind: 'BROKER',
          dispatchId: 'request-2-0',
          topic,
          partition: 0,
          offset: 9,
          outcome: 'ack',
        }),
      ).toThrow('SENDER_GAP');
      expect(observer.evidence(now)).toMatchObject({ outstanding: 1, acknowledged: 0, gap: true });
    }
  });
  it('compacts across repeated size boundaries without discarding unsettled calls or counters', () => {
    let log = '';
    const max = 4096;
    let checkpoints = 0;
    let sequence = 0;
    const observer = new SenderJournal(generation, (state, event) => {
      const write = senderWrite(state, event, now, Buffer.byteLength(log), max);
      if (write.replace) {
        if (state.sequence > 9) {
          checkpoints++;
          const saved = JSON.parse(write.bytes.toString()).checkpoint;
          expect(saved).toEqual(state);
          expect(saved.sequence).toEqual(sequence);
          if (!saved.sealed) {
            expect(saved.records['request-2-0'].requestId).toBe('request-2');
            expect(saved.dispatches['request-2-0'].lastReturn).toEqual({
              attemptId: 'attempt-4',
              began: 4,
              returned: 5,
              outcome: 'cancelled',
            });
            expect(saved.dispatches['request-2-0'].attempts).toEqual({ 'attempt-6': { began: 6 } });
            expect(saved.dispatches['request-2-1'].callback).toMatchObject({
              topic: 'example.logs',
              partition: 2,
              offset: '9007199254740993',
            });
          }
        }
        log = '';
      }
      log += write.bytes.toString();
      expect(Buffer.byteLength(log)).toBeLessThanOrEqual(max);
    });
    const emit = (event: object) =>
      observer.accept({ ...event, sequence: ++sequence, startId: generation.startId }, now);
    const begin = (dispatchId: string, identity: string) =>
      emit({ kind: 'BEGIN', route: 'main', signal: 'logs', dispatchId, identity });
    const callback = (dispatchId: string) =>
      emit({
        kind: 'BROKER',
        dispatchId,
        outcome: 'ack',
        topic: 'example.logs',
        partition: 2,
        offset: '9007199254740993',
      });
    const end = (dispatchId: string) => emit({ kind: 'END', dispatchId, outcome: 'success' });
    const dispatch = (dispatchId: string) => {
      const attemptId = 'attempt-' + (sequence + 1);
      emit({ kind: 'ATTEMPT', dispatchId, attemptId });
      emit({ kind: 'RETURN', dispatchId, attemptId, outcome: 'success' });
      callback(dispatchId);
    };
    observer.arm();
    emit({ kind: 'HELLO' });
    emit({
      kind: 'ADMIT',
      requestId: 'request-2',
      signal: 'logs',
      recordIds: ['request-2-0', 'request-2-1'],
    });
    begin('request-2-0', 'request-2-0');
    emit({ kind: 'ATTEMPT', dispatchId: 'request-2-0', attemptId: 'attempt-4' });
    emit({
      kind: 'RETURN',
      dispatchId: 'request-2-0',
      attemptId: 'attempt-4',
      outcome: 'cancelled',
    });
    emit({ kind: 'ATTEMPT', dispatchId: 'request-2-0', attemptId: 'attempt-6' });
    begin('request-2-1', 'request-2-1');
    dispatch('request-2-1');
    for (let i = 0; i < 96; i++) {
      const requestId = 'request-' + (sequence + 1);
      const id = requestId + '-0';
      emit({ kind: 'ADMIT', requestId, signal: 'logs', recordIds: [id] });
      begin(id, id);
      dispatch(id);
      end(id);
    }
    expect(checkpoints).toBeGreaterThan(10);
    expect(observer.evidence(now + 600)).toMatchObject({
      sequence,
      outstanding: 2,
      acknowledged: 96,
      oldestUnsettledSeconds: 600,
      gap: false,
    });
    observer.seal();
    emit({ kind: 'RETURN', dispatchId: 'request-2-0', attemptId: 'attempt-6', outcome: 'success' });
    callback('request-2-0');
    end('request-2-0');
    end('request-2-1');
    expect(log.trim().split('\n')).toHaveLength(1);
    expect(JSON.parse(log).checkpoint).toMatchObject({
      sequence,
      sealed: true,
      gap: false,
      records: {},
      dispatches: {},
      attempted: 99,
      returns: { success: 98, cancelled: 1 },
      admitted: 98,
      acknowledged: 98,
    });
    expect(observer.evidence(now + 602).outstanding).toBe(0);
  });
  it('signals a gap outside the failed append path on full storage and oversized open sets', () => {
    for (const mode of ['disk', 'open']) {
      let last = 0;
      let invalidated = false;
      const journal = new SenderJournal(
        generation,
        (s) => {
          if (mode === 'disk' && s.sequence === 2) throw new Error('ENOSPC');
          last = s.sequence;
        },
        () => {
          invalidated = true;
        },
      );
      journal.arm();
      journal.accept({ kind: 'HELLO', startId: generation.startId, sequence: 1 }, now);
      let sequence = 1;
      expect(() => {
        for (let i = 0; i < 96; i++) {
          journal.accept(
            {
              kind: 'ADMIT',
              startId: generation.startId,
              sequence: ++sequence,
              requestId: 'request-' + sequence,
              signal: 'logs',
              recordIds: Array.from({ length: 96 }, (_, n) => 'request-' + sequence + '-' + n),
            },
            now,
          );
        }
      }).toThrow('SENDER_GAP');
      expect(last).toBe(sequence - 1);
      if (mode === 'open') expect(last).toBeGreaterThan(32);
      expect(invalidated).toBe(true);
      expect(journal.evidence(now).gap).toBe(true);
      expect(() => journal.seal()).toThrow();
    }
  });
  it('retains cancelled producer requests through retries and only closes on a final callback', () => {
    const durable: unknown[] = [];
    const observer = new SenderJournal(generation, (s) => durable.push(s));
    let sequence = 0;
    const record = (event: object) =>
      observer.accept({ ...event, sequence: ++sequence, startId: slot.startId }, now);
    record({ kind: 'HELLO' });
    record({ kind: 'ADMIT', requestId: 'request-2', signal: 'logs', recordIds: ['request-2-0'] });
    record({
      kind: 'BEGIN',
      dispatchId: 'request-2-0',
      route: 'main',
      signal: 'logs',
      identity: 'request-2-0',
    });
    record({ kind: 'ATTEMPT', dispatchId: 'request-2-0', attemptId: 'attempt-4' });
    record({
      kind: 'RETURN',
      dispatchId: 'request-2-0',
      attemptId: 'attempt-4',
      outcome: 'cancelled',
    });
    expect(observer.evidence(now + 10)).toMatchObject({
      outstanding: 1,
      acknowledged: 0,
      oldestUnsettledSeconds: 10,
    });
    record({ kind: 'ATTEMPT', dispatchId: 'request-2-0', attemptId: 'attempt-6' });
    record({
      kind: 'RETURN',
      dispatchId: 'request-2-0',
      attemptId: 'attempt-6',
      outcome: 'success',
    });
    record({
      kind: 'BROKER',
      dispatchId: 'request-2-0',
      outcome: 'ack',
      topic: 'example.logs',
      partition: 0,
      offset: 0,
    });
    record({ kind: 'END', dispatchId: 'request-2-0', outcome: 'success' });
    observer.seal();
    expect(observer.evidence(now + 30)).toMatchObject({
      sealed: true,
      outstanding: 0,
      acknowledged: 1,
      gap: false,
    });
    expect(durable.length).toBeGreaterThanOrEqual(sequence);
  });
  it('blocks handoff on gaps, missing handshake, dropped peers or full journals', () => {
    for (const sequence of [1, 2]) {
      const observer = new SenderJournal(generation, () => {});
      expect(() =>
        observer.accept(
          {
            kind: 'ADMIT',
            requestId: 'req',
            signal: 'logs',
            recordIds: ['rec'],
            startId: slot.startId,
            sequence,
          },
          now,
        ),
      ).toThrow();
      expect(observer.evidence(now).gap).toBe(true);
    }
    const observer = new SenderJournal(generation, () => {});
    observer.accept({ kind: 'HELLO', sequence: 1, startId: slot.startId }, now);
    observer.disconnect();
    expect(observer.evidence(now).gap).toBe(true);
    const full = new SenderJournal(generation, () => {
      throw new Error('full');
    });
    expect(() => full.accept({ kind: 'HELLO', sequence: 1, startId: slot.startId }, now)).toThrow();
    expect(full.evidence(now).gap).toBe(true);
  });
});
import { hash } from '../../scripts/ubuntu/system.js';

describe('synchronous journal and partition clients', () => {
  const writer = {
    deploymentId: 'example',
    instanceId,
    bootId,
    startId: slot.startId,
    revision: 'r0042',
    volumeId,
    sourceVolumeId: volumeId,
    queueGeneration: 9,
  };
  const item = {
    ...writer,
    route: 'main',
    signal: 'logs',
    itemIds: ['batch-1'],
    eventId: 'e1',
    boundary: 'INTENT',
  };
  const assigned = { deploymentId: 'example', bootId, startId: slot.startId, routeGeneration: 5 };
  const base = {
    ...assigned,
    clusterArn: 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/example/uuid',
    topic: 'example.logs',
    topicId: 'topic-1',
    group: 'example.main.logs',
    partition: 0,
    memberId: 'worker-1',
  };
  const assign = { ...base, operation: 'assign', eventId: 'e1', sequence: 1 };
  const attempt = (sequence: number, epoch = 1) =>
    'claim-' + epoch + '-' + sequence + '-aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee';
  const claim = { ...base, operation: 'claim', epoch: 1, offset: 10, attemptId: attempt(1) };

  it('retains only the next claim position and rejects every earlier, skipped or foreign identity', async () => {
    let posted = 0;
    const guard = new DispositionGuard({ ...assigned, routes: ['main'] }, async (data) => {
      posted++;
      const event = data as { operation: string; result?: string };
      return {
        epoch: 1,
        status:
          event.operation === 'assign'
            ? 'granted'
            : event.operation === 'claim'
              ? 'send'
              : event.result === 'retryable'
                ? 'retry'
                : 'mark',
      };
    });
    await guard.submit(assign);
    for (let serial = 1; serial <= 4096; serial++) {
      const attemptId = attempt(serial);
      await guard.submit({ ...claim, attemptId });
      await guard.submit({ ...claim, attemptId, operation: 'settle', result: 'retryable' });
    }
    for (const attemptId of [
      'legacy',
      attempt(4098),
      attempt(4097, 2),
      attempt(1),
      attempt(1024),
      attempt(4096),
      attempt(4096).replace('aaaa', 'bbbb'),
    ])
      await expect(guard.submit({ ...claim, attemptId })).rejects.toThrow();
    expect(posted).toBe(8193);
    await guard.submit({ ...claim, attemptId: attempt(4097) });
    await guard.submit({
      ...claim,
      attemptId: attempt(4097),
      operation: 'settle',
      result: 'delivered',
    });
    await expect(guard.submit({ ...claim, offset: 11, attemptId: attempt(1) })).rejects.toThrow();
    await expect(
      guard.submit({ ...claim, offset: 11, attemptId: attempt(4098) }),
    ).resolves.toMatchObject({ status: 'send' });
  });

  it('bounds the long-outage working set and requires historical proof after eviction', async () => {
    let serial = 0;
    const client = new JournalClient(
      { ...writer, routes: ['main'] },
      async (data) => {
        const event = data as typeof item;
        return {
          recorded: true,
          eventId: event.eventId,
          sha256: hash(JSON.stringify(data)),
          sequence: ++serial,
          ...(event.boundary === 'ATTEMPT' && {
            prior: {
              sourceVolumeId: volumeId,
              queueGeneration: writer.queueGeneration,
              states: event.itemIds.map(() => 'ADMITTED'),
            },
          }),
        };
      },
      () => {},
    );
    for (let n = 0; n < 512; n++) {
      const itemIds = Array.from({ length: 96 }, (_, i) => 'row-' + n + '-' + i);
      await client.append({ ...item, itemIds, eventId: 'begin-' + n });
      await client.append({ ...item, itemIds, boundary: 'ADMITTED', eventId: 'admit-' + n });
    }
    expect(client.facts()).toMatchObject({
      requests: 512,
      active: 0,
      recent: journalLimits.recent,
      unresolved: false,
    });
    const first = { ...item, itemIds: ['row-0-0', 'row-511-95'], attemptId: 'old' };
    await client.append({ ...first, boundary: 'ATTEMPT', eventId: 'claim' });
    expect(client.facts().active).toBe(2);
    await client.append({ ...first, boundary: 'DELIVERED', eventId: 'close' });
    expect(client.unsettled).toBe(false);
    await expect(
      client.append({ ...first, boundary: 'ATTEMPT', eventId: 'repeat' }),
    ).rejects.toThrow();
  });
  it('applies backpressure before accepting more open intents and preserves the previous entries', async () => {
    let serial = 0;
    const client = new JournalClient(
      { ...writer, routes: ['main'] },
      async (data) => ({
        eventId: (data as typeof item).eventId,
        sequence: ++serial,
        sha256: hash(JSON.stringify(data)),
        recorded: true,
      }),
      () => {},
    );
    for (let i = 0; i < journalLimits.active; i += 64)
      await client.append({
        ...item,
        eventId: 'start-' + i,
        itemIds: Array.from({ length: 64 }, (_, n) => 'rec-' + (i + n)),
      });
    await expect(client.append(item)).rejects.toThrow('JOURNAL_ACTIVE_LIMIT');
    expect(client.facts().active).toBe(journalLimits.active);
    await client.append({ ...item, boundary: 'ADMITTED', eventId: 'confirm', itemIds: ['rec-0'] });
    expect(client.facts().active).toBe(journalLimits.active - 1);
  });
  it('blocks a replay until the exact lineage and all prior item states are proven', async () => {
    const copy = 'vol-11111111111111111';
    const request = { ...item, volumeId: copy, boundary: 'ATTEMPT', attemptId: 'replay' };
    const valid = {
      sourceVolumeId: volumeId,
      queueGeneration: writer.queueGeneration,
      states: ['ADMITTED'],
    };
    for (const prior of [
      undefined,
      { ...valid, sourceVolumeId: copy },
      { ...valid, queueGeneration: 1 },
      { ...valid, states: ['RETRY', 'ADMITTED'] },
      { ...valid, states: ['DELIVERED'] },
      valid,
    ]) {
      const client = new JournalClient(
        {
          ...writer,
          volumeId: copy,
          routes: ['main'],
          replayQueues: ['exporter_clickhouse_main_logs'],
        },
        async (event) => ({
          eventId: item.eventId,
          sequence: 8,
          sha256: hash(JSON.stringify(event)),
          recorded: true,
          ...(prior && { prior }),
        }),
        () => {},
      );
      if (prior === valid) await expect(client.append(request)).resolves.toMatchObject({ prior });
      else {
        await expect(client.append(request)).rejects.toThrow();
        expect(client.unresolved).toBe(true);
      }
    }
  });
  it('orders one stream at a time and isolates slow or failed posts across partitions and queues', async () => {
    const other = { ...item, route: 'b', eventId: 'e2' };
    expect(streamKey('journal', item)).not.toBe(streamKey('journal', other));
    expect(streamKey('disposition', claim)).toBe(streamKey('disposition', assign));
    expect(streamKey('disposition', { ...claim, partition: 3 })).not.toBe(
      streamKey('disposition', assign),
    );
    const slow = Promise.withResolvers<void>();
    const client = new JournalClient(
      { ...writer, routes: ['main', 'b'] },
      async (event) => {
        const e = event as typeof item;
        if (e.route === 'main') await slow.promise;
        return {
          eventId: e.eventId,
          recorded: true,
          sequence: e.eventId === 'e3' ? 2 : 1,
          sha256: hash(JSON.stringify(e)),
        };
      },
      () => {},
    );
    const delayed = client.append(item);
    await expect(client.append(item)).rejects.toThrow('JOURNAL_BUSY');
    await expect(client.append(other)).resolves.toMatchObject({ eventId: 'e2' });
    expect(client.unresolved).toBe(false);
    slow.reject(new Error('timeout'));
    await expect(delayed).rejects.toThrow();
    expect(client.unresolved).toBe(true);
    await expect(
      client.append({ ...other, boundary: 'ADMITTED', eventId: 'e3' }),
    ).resolves.toMatchObject({ sequence: 2 });
    await expect(client.append({ ...item, eventId: 'e4' })).rejects.toThrow('UNRESOLVED_EVENT');
  });
  it('coalesces profile token refreshes and refuses credentials near expiration', async () => {
    let n = 0;
    const data = {
      accessKeyId: 'synthetic',
      secretAccessKey: 'synthetic',
      sessionToken: 'synthetic',
      expiration: new Date(Date.now() + 3600000),
    };
    const current = profileCredentials(async () => {
      n++;
      return data;
    });
    await Promise.all(Array.from({ length: 128 }, () => current()));
    expect(n).toBe(1);
    data.expiration = new Date(Date.now() + 60000);
    await expect(current()).rejects.toThrow('STALE_PROFILE');
    expect(n).toBe(2);
  });

  it('requires the exact 64-bit next position and seals after a lost claim response', async () => {
    let calls = 0;
    const guard = new DispositionGuard({ ...assigned, routes: ['main'] }, async () => {
      switch (++calls) {
        case 1:
          return { epoch: 1, status: 'granted' };
        case 2:
          return { epoch: 1, status: 'send' };
        case 3:
          return { epoch: 1, status: 'mark' };
        default:
          throw new Error('timeout');
      }
    });
    const first = { ...claim, offset: '9007199254740992' };
    await guard.submit(assign);
    await expect(guard.submit(first)).resolves.toMatchObject({ status: 'send' });
    await guard.submit({ ...first, operation: 'settle', result: 'delivered' });
    await expect(guard.submit({ ...first, attemptId: attempt(2) })).rejects.toThrow();
    const next = { ...claim, offset: '9007199254740993', attemptId: attempt(2) };
    await expect(guard.submit(next)).rejects.toThrow('OUTCOME_UNKNOWN');
    await expect(guard.submit(next)).rejects.toThrow('NOT_OWNER');
    await expect(guard.submit(assign)).resolves.toEqual({ status: 'sealed', epoch: 1 });
    await expect(guard.submit(next)).rejects.toThrow('NOT_OWNER');
    expect(calls).toBe(4);
  });
  it('never authorizes a replayed earlier attempt after multiple retryable results', async () => {
    let calls = 0;
    const guard = new DispositionGuard({ ...assigned, routes: ['main'] }, async (data) => {
      calls++;
      const { operation } = data as { operation: string };
      return {
        epoch: 1,
        status: operation === 'assign' ? 'granted' : operation === 'claim' ? 'send' : 'retry',
      };
    });
    await guard.submit(assign);
    for (const attemptId of [attempt(1), attempt(2), attempt(3)]) {
      await guard.submit({ ...claim, attemptId });
      await guard.submit({ ...claim, operation: 'settle', result: 'retryable', attemptId });
    }
    for (const attemptId of [attempt(1), attempt(2), attempt(3)])
      await expect(guard.submit({ ...claim, attemptId })).rejects.toThrow('IN_FLIGHT');
    await expect(guard.submit({ ...assign, operation: 'revoke' })).rejects.toThrow('STALE_EVENT');
    expect(calls).toBe(7);
  });

  it('orders all durable boundaries and leaves ambiguous deliveries unresolved', async () => {
    const saved: unknown[] = [];
    const journal = new JournalClient(
      { ...writer, routes: ['main'] },
      async (event) => ({
        eventId: (event as typeof item).eventId,
        sequence: saved.length,
        recorded: true,
        sha256: hash(JSON.stringify(event)),
      }),
      (record) => saved.push(record),
    );
    await expect(
      journal.append({ ...item, boundary: 'ATTEMPT', attemptId: 't1' }),
    ).rejects.toThrow();
    await journal.append(item);
    await journal.append({ ...item, boundary: 'ADMITTED', eventId: 'e2' });
    await journal.append({ ...item, boundary: 'ATTEMPT', eventId: 'e3', attemptId: 't1' });
    await expect(
      journal.append({ ...item, boundary: 'DELIVERED', eventId: 'e4', attemptId: 't2' }),
    ).rejects.toThrow();
    await journal.append({ ...item, boundary: 'UNKNOWN', eventId: 'e4', attemptId: 't1' });
    expect(journal.unresolved).toBe(true);
    await expect(
      journal.append({ ...item, boundary: 'DELIVERED', eventId: 'e5', attemptId: 't1' }),
    ).rejects.toThrow();
    expect(saved).toHaveLength(8);
  });
  it('does not acknowledge a mismatched receipt or a disabled route', async () => {
    const client = new JournalClient(
      { ...writer, routes: ['main'] },
      async () => ({
        eventId: 'wrong',
        sha256: '0'.repeat(64),
        sequence: 1,
        recorded: true,
      }),
      () => {},
    );
    await expect(client.append({ ...item, route: 'a' })).rejects.toThrow();
    await expect(client.append(item)).rejects.toThrow();
    expect(client.unresolved).toBe(true);
    await expect(client.append({ ...item, eventId: 'different' })).rejects.toThrow();
  });
  it('never crosses an outstanding offset or uses a stale same-member assignment', async () => {
    let epoch = 1;
    const guard = new DispositionGuard({ ...assigned, routes: ['main'] }, async (input) => {
      const { operation } = input as { operation: string };
      return {
        epoch,
        status:
          operation === 'assign'
            ? 'granted'
            : operation === 'revoke'
              ? 'sealed'
              : operation === 'claim'
                ? 'send'
                : 'mark',
      };
    });
    await expect(guard.submit(claim)).rejects.toThrow();
    await guard.submit(assign);
    const claims = await Promise.allSettled([guard.submit(claim), guard.submit(claim)]);
    expect(claims.filter((result) => result.status === 'fulfilled')).toHaveLength(1);
    await guard.submit(assign);
    await expect(guard.submit(claim)).rejects.toThrow();
    await expect(guard.submit({ ...claim, offset: 11 })).rejects.toThrow();
    await guard.submit({ ...claim, operation: 'settle', result: 'delivered' });
    await guard.submit({ ...assign, operation: 'revoke', sequence: 2, eventId: 'e2' });
    await expect(guard.submit({ ...claim, offset: 11 })).rejects.toThrow();
    epoch = 2;
    await guard.submit({ ...assign, sequence: 3, eventId: 'e3' });
    await expect(guard.submit({ ...claim, offset: 11 })).rejects.toThrow();
    await expect(guard.submit({ ...claim, epoch, offset: 11 })).rejects.toThrow();
    await expect(
      guard.submit({ ...claim, epoch, offset: 11, attemptId: attempt(1, epoch) }),
    ).resolves.toMatchObject({
      status: 'send',
    });
  });
});

import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fingerprint, priorResult } from '../../scripts/ubuntu/actions.js';
import { validReceipt } from '../../scripts/ubuntu/admission.js';
import { checkEnrollment } from '../../scripts/ubuntu/boot.js';
import { verifyIdentity as verifyHostIdentity } from '../../scripts/ubuntu/cloud.js';
import type { Volume } from '@aws-sdk/client-ec2';
import {
  recoveryCredentialDigest,
  type Enroll,
  type Recovery,
} from '../../scripts/ubuntu/contract.js';
import { filterDigest, filterUpdate } from '../../scripts/ubuntu/isolation.js';
import { MetricWindow } from '../../scripts/ubuntu/monitor.js';
import { activity, type Activity } from '../../scripts/ubuntu/activity.js';
import { ingressWindow } from '../../automation/drain.js';
import type { HostInspection } from '../../scripts/ubuntu/contract.js';
import { checkListeners, parseListeners } from '../../scripts/ubuntu/process.js';
import { verifiedInventory } from '../../scripts/ubuntu/reader.js';
import { environment, listenerMaterial, writerMaterial } from '../../scripts/ubuntu/stage.js';
import { authorizedStop, settled } from '../../scripts/ubuntu/stops.js';
import { verifySource } from '../../scripts/ubuntu/storage.js';
import { metricData } from '../../scripts/ubuntu/telemetry.js';

describe('host identity and enrollment', () => {
  const region = 'ap-southeast-2';
  const id = {
    accountId: '111122223333',
    architecture: 'x86_64' as const,
    instanceType: 'm7i.2xlarge' as const,
    instanceId,
    imageId: 'ami-0123456789abcdef0',
    privateIp: '10.0.0.4',
    availabilityZone: region + 'a',
    region,
  };
  const network = {
    securityGroupId: 'sg-0123456789abcdef0',
    instanceProfileArn: 'arn:aws:iam::111122223333:instance-profile/example-ingress',
    subnetIds: ['subnet-0123456789abcdef0', 'subnet-0123456789abcdef1'],
  };
  const policy = {
    role: 'ebs-ingress' as const,
    asg: 'ingress-asg',
    account: id.accountId,
    region,
    deploymentId: 'example',
    amiId: id.imageId,
    walKeyArn: 'kms',
    template: {
      id: 'lt-0123456789abcdef0',
      version: 3,
      capacity: {
        instanceType: id.instanceType,
        volumeKeyArn: 'kms',
        wal: { walGiB: 343, maxWalGiB: 700, iops: 8000, throughputMiBps: 250 },
      },
    },
    network,
    availabilityZones: [region + 'a', region + 'b', region + 'c'],
  };
  const tags = {
    DeploymentId: 'example',
    Fleet: 'ingress',
    HostRole: 'ebs-ingress',
    'aws:ec2launchtemplate:id': 'lt-0123456789abcdef0',
    'aws:ec2launchtemplate:version': '3',
    'aws:autoscaling:groupName': policy.asg,
  };
  const securityGroup = { GroupId: network.securityGroupId };
  const address = { Primary: true, PrivateIpAddress: id.privateIp };
  const nic = {
    Attachment: { DeviceIndex: 0, Status: 'attached' as const },
    SubnetId: network.subnetIds[0]!,
    Groups: [securityGroup],
    PrivateIpAddress: id.privateIp,
    PrivateIpAddresses: [address],
  };
  const instance = {
    InstanceId: instanceId,
    InstanceType: id.instanceType,
    RootDeviceName: '/dev/sda1',
    RootDeviceType: 'ebs' as const,
    BlockDeviceMappings: [
      {
        DeviceName: '/dev/sda1',
        Ebs: {
          VolumeId: 'vol-0123456789abcdef1',
          DeleteOnTermination: true,
          Status: 'attached' as const,
        },
      },
      {
        DeviceName: '/dev/sdf',
        Ebs: { VolumeId: volumeId, DeleteOnTermination: false, Status: 'attached' as const },
      },
    ],
    ImageId: id.imageId,
    IamInstanceProfile: { Arn: network.instanceProfileArn },
    SubnetId: nic.SubnetId,
    SecurityGroups: [securityGroup],
    NetworkInterfaces: [nic],
    State: { Name: 'running' as const },
    Architecture: id.architecture,
    PrivateIpAddress: id.privateIp,
    Placement: { AvailabilityZone: id.availabilityZone },
    MetadataOptions: { HttpTokens: 'required' as const, HttpPutResponseHopLimit: 1 },
    Tags: Object.entries(tags).map(([Key, Value]) => ({ Key, Value })),
  };
  const cfg = {
    deploymentId: 'example',
    region,
    role: policy.role,
    bucket: 'fixture',
    key: 'bootstrap/id.tar.gz',
    versionId: 'version',
    sha256: 'f'.repeat(64),
  };
  const disks: Volume[] = instance.BlockDeviceMappings.map(({ DeviceName, Ebs }, index) => ({
    VolumeId: Ebs.VolumeId,
    State: 'in-use',
    Attachments: [{ ...Ebs, Device: DeviceName, InstanceId: instanceId, State: 'attached' }],
    AvailabilityZone: id.availabilityZone,
    Tags: instance.Tags.slice(0, 2),
    VolumeType: 'gp3',
    Encrypted: true,
    KmsKeyId: policy.walKeyArn,
    Size: index ? 343 : 32,
    Iops: index ? 8000 : 3000,
    Throughput: index ? 250 : 125,
  }));
  type Check = Parameters<typeof verifyHostIdentity>;
  const verifyIdentity = (
    identity: Check[0],
    policy: Check[1],
    instance: Check[2],
    cfg: Check[3],
    volumes = disks,
  ) => verifyHostIdentity(identity, policy, instance, cfg, volumes);
  const host = verifyIdentity(id, policy, instance, cfg);
  const enroll: Enroll = {
    instanceId,
    workId: 'launch',
    operationId: lease.owner,
    attempt: 1,
    role: policy.role,
    az: id.availabilityZone,
    hostGeneration: 1,
    templateId: host.templateId,
    templateVersion: 3,
    revision: 'r0042',
    routeGeneration: 5,
    expiresAt: now + 550,
    phase: 'ENROLLING',
    volumeId,
    volumeGeneration: 3,
  };
  it('binds IMDSv2 to the actual instance and the controller identity', () => {
    expect(host.templateVersion).toBe(3);
    for (const change of [
      { asg: 'another' },
      { region: 'us-west-2' },
      { account: '111122223334' },
      { availabilityZones: [region + 'b'] },
    ])
      expect(() => verifyIdentity(id, { ...policy, ...change }, instance, cfg)).toThrow();
    for (const change of [
      { Tags: instance.Tags.slice(1) },
      { InstanceId: 'i-0123456789abcdef1' },
      { PrivateIpAddress: '10.0.1.1' },
      { MetadataOptions: { HttpTokens: 'optional' as const, HttpPutResponseHopLimit: 1 } },
      { MetadataOptions: { HttpTokens: 'required' as const, HttpPutResponseHopLimit: 2 } },
    ])
      expect(() => verifyIdentity(id, policy, { ...instance, ...change }, cfg)).toThrow();
    expect(() =>
      verifyIdentity(id, { ...policy, role: 'wal-replay' }, instance, {
        ...cfg,
        role: 'wal-replay',
      }),
    ).toThrow();
  });
  it('refuses network or profile drift even when the numbered template still matches', () => {
    const other = { GroupId: 'sg-0123456789abcdef1' };
    for (const delta of [
      { IamInstanceProfile: {} },
      { IamInstanceProfile: { Arn: network.instanceProfileArn + '-other' } },
      { SubnetId: 'subnet-0123456789abcdef2' },
      { PublicIpAddress: '192.0.2.5' },
      { Ipv6Address: '2001:db8::1' },
      { SecurityGroups: [securityGroup, other] },
      { SecurityGroups: [other] },
      { NetworkInterfaces: [nic, nic] },
      { NetworkInterfaces: [] },
    ])
      expect(() => verifyIdentity(id, policy, { ...instance, ...delta }, cfg)).toThrow(
        'HOST_IDENTITY',
      );
    for (const delta of [
      { Groups: [other] },
      { Groups: [securityGroup, other] },
      { Attachment: { ...nic.Attachment, DeviceIndex: 1 } },
      { Attachment: { ...nic.Attachment, Status: 'attaching' as const } },
      { SubnetId: network.subnetIds[1]! },
      { Association: { PublicIp: '192.0.2.5' } },
      { Ipv6Addresses: [{ Ipv6Address: '2001:db8::1' }] },
      { Ipv6Prefixes: [{ Ipv6Prefix: '2001:db8::/112' }] },
      { Ipv4Prefixes: [{ Ipv4Prefix: '10.0.0.0/24' }] },
      { PrivateIpAddress: '10.0.0.5' },
      { PrivateIpAddresses: [address, address] },
      { PrivateIpAddresses: [{ ...address, Primary: false }] },
      { PrivateIpAddresses: [{ ...address, Association: { PublicIp: '192.0.2.5' } }] },
    ])
      expect(() =>
        verifyIdentity(id, policy, { ...instance, NetworkInterfaces: [{ ...nic, ...delta }] }, cfg),
      ).toThrow('HOST_IDENTITY');
  });
  it('checks instance type, launch version and each attached disk against the host policy', () => {
    const small = { ...id, instanceType: 't3.nano' };
    expect(() => verifyIdentity(small, policy, instance, cfg)).toThrow('HOST_IDENTITY');
    expect(() =>
      verifyIdentity(small, policy, { ...instance, InstanceType: 't3.nano' }, cfg),
    ).toThrow('HOST_IDENTITY');
    expect(() =>
      verifyIdentity(
        id,
        { ...policy, template: { ...policy.template, version: 4 } },
        instance,
        cfg,
      ),
    ).toThrow('HOST_IDENTITY');
    const [root, wal] = instance.BlockDeviceMappings;
    for (const mappings of [
      [root!],
      [root!, root!],
      [root!, wal!, wal!],
      [{ ...root!, Ebs: { ...root!.Ebs, DeleteOnTermination: false } }, wal!],
      [root!, { ...wal!, Ebs: { ...wal!.Ebs, DeleteOnTermination: true } }],
    ])
      expect(() =>
        verifyIdentity(id, policy, { ...instance, BlockDeviceMappings: mappings }, cfg),
      ).toThrow('HOST_IDENTITY');
    for (const volumes of [disks.slice(0, 1), [disks[0]!, disks[0]!], [...disks, disks[0]!]])
      expect(() => verifyIdentity(id, policy, instance, cfg, volumes)).toThrow('HOST_IDENTITY');
    for (const index of [0, 1])
      for (const change of [
        { Size: 344 },
        { Iops: 8001 },
        { Throughput: 251 },
        { Encrypted: false },
        { KmsKeyId: 'other' },
        { VolumeType: 'gp2' as const },
        { State: 'available' as const },
        { Attachments: [] },
        { Tags: [] },
        { MultiAttachEnabled: true },
      ])
        expect(() =>
          verifyIdentity(
            id,
            policy,
            instance,
            cfg,
            disks.map((d, i) => (i === index ? { ...d, ...change } : d)),
          ),
        ).toThrow('HOST_IDENTITY');
    const enrolled = {
      ...disks[1]!,
      Size: 515,
      Tags: [
        ...disks[1]!.Tags!,
        { Key: 'StorageRole', Value: 'wal' },
        { Key: 'AllowWalGrowth', Value: 'true' },
      ],
    };
    expect(verifyIdentity(id, policy, instance, cfg, [enrolled, disks[0]!])).toMatchObject(id);
    expect(() =>
      verifyIdentity(id, policy, instance, cfg, [disks[0]!, { ...enrolled, Size: 701 }]),
    ).toThrow('HOST_IDENTITY');
  });
  it('accepts a previous image only through its exact approved launch template during refresh', () => {
    const target = {
      ...policy,
      amiId: 'ami-0123456789abcdef1',
      template: {
        ...policy.template,
        version: 4,
        capacity: { ...policy.template.capacity, instanceType: 'm7i.4xlarge' },
      },
    };
    const previousTemplate = {
      capacity: policy.template.capacity,
      id: host.templateId,
      version: host.templateVersion,
      amiId: id.imageId,
    };
    expect(() => verifyIdentity(id, target, instance, cfg)).toThrow();
    verifyIdentity(id, { ...target, previousTemplate }, instance, cfg);
    for (const change of [{ id: 'lt-0123456789abcdef1' }, { version: 4 }, { amiId: target.amiId }])
      expect(() =>
        verifyIdentity(
          id,
          { ...target, previousTemplate: { ...previousTemplate, ...change } },
          instance,
          cfg,
        ),
      ).toThrow();
  });
  it('requires exact first-deployment authority or an approved live revision', () => {
    checkEnrollment(host, enroll, bootId, now, start.routes, 'r0042');
    const pending = {
      operationId: 'bootstrap',
      generation: 1,
      phase: 'BOOTSTRAP',
      grantGeneration: 1,
      grantsState: 'OPEN' as const,
      revision: 'r0042',
      expectedRevision: null,
    };
    checkEnrollment(host, enroll, bootId, now, start.routes, undefined, pending);
    expect(() => checkEnrollment(host, enroll, bootId, now, start.routes, undefined)).toThrow();
    expect(() =>
      checkEnrollment(host, enroll, bootId, now, start.routes, undefined, {
        ...pending,
        expectedRevision: 'r0041',
      }),
    ).toThrow();
    for (const change of [
      { previousBootId: bootId },
      { expiresAt: now },
      { volumeGeneration: 0 },
      { templateVersion: 2 },
      { revision: 'r0043' },
      { routeGeneration: 4 },
    ])
      expect(() =>
        checkEnrollment(host, { ...enroll, ...change }, bootId, now, start.routes, 'r0042'),
      ).toThrow();
  });
  it('keeps a delegated host lease separate from the rollout owner and approval', () => {
    const pending = {
      operationId: 'rollout',
      generation: 33,
      phase: 'BOOTSTRAP',
      grantGeneration: 5,
      grantsState: 'OPEN' as const,
      revision: 'r0042',
      expectedRevision: null,
    };
    const grant = {
      operationId: 'rollout',
      instanceId,
      role: 'ingress' as const,
      phase: 'APPROVED' as const,
      approvalId: 'approve',
      bootId,
      templateId: host.templateId,
      templateVersion: 3,
      revision: 'r0042',
      routeGeneration: 5,
      grantGeneration: 5,
      expiresAt: now + 60,
      units: ['collector' as const],
    };
    const proof: StartProof = {
      ...start,
      pending,
      grant,
      templateId: host.templateId,
      templateVersion: 3,
      rolloutLease: { ...lease, owner: 'rollout', generation: 33 },
      permit: {
        ...permit,
        rolloutGeneration: 33,
        rolloutOperationId: 'rollout',
        approvalId: 'approve',
        grantGeneration: 5,
      },
    };
    authorizeStart(proof);
    expect(() => authorizeStart({ ...proof, grant: { ...grant, phase: 'REVOKED' } })).toThrow();
    expect(() =>
      authorizeStart({ ...proof, pending: { ...pending, grantsState: 'BLOCKED' } }),
    ).toThrow();
    expect(() => authorizeStart({ ...proof, hostLease: { ...lease, owner: 'rollout' } })).toThrow();
    expect(() => authorizeStart({ ...proof, grant: { ...grant, units: ['forwarder'] } })).toThrow();
  });
});

describe('bounded service policy and terminal evidence', () => {
  it('rejects spoofed active listeners and unavailable optional endpoints', () => {
    const a = 'LISTEN 0 511 127.0.0.1:14318 0.0.0.0:* users:(("node",pid=112,fd=20))';
    const metrics = a.replace('14318', '8889');
    const validate = (existing: string) =>
      checkListeners(parseListeners(existing), 112, 'forwarder', 'ebs-ingress', ['a'], '10.0.0.4');
    validate(a + '\n' + metrics);
    for (const row of [
      a.replace('pid=112', 'pid=78'),
      a.replace('127.0.0.1', '*'),
      a.replace('14318', '14319'),
      a + '\n' + a,
      a.replace('127.0.0.1', '[::]'),
    ])
      expect(() => validate(row + '\n' + metrics)).toThrow();
    expect(() => validate(a)).toThrow();
  });
  it('accepts short-lived, bound receipts only while fresh', () => {
    const r = {
      admitted: true,
      bootId,
      instanceIp: '10.0.0.3',
      startId: 'start',
      invocationId: 'b'.repeat(32),
      expiresAt: now + 5,
      certificateDaysRemaining: 42,
    };
    expect(validReceipt(r, bootId, r.instanceIp, now)).toBe(true);
    for (const change of [
      { admitted: false },
      { bootId: 'other' },
      { expiresAt: now },
      { expiresAt: now + 6 },
      { instanceIp: '10.0.0.4' },
      { certificateDaysRemaining: 0 },
      { invocationId: 'unknown' },
    ])
      expect(validReceipt({ ...r, ...change }, bootId, r.instanceIp, now)).toBe(false);
  });
  it('allows only reviewed, expiring port exceptions and catches firewall rule drift', () => {
    expect(filterUpdate({ marker: [14317] })).toContain('timeout 5s');
    expect(filterUpdate({ intake: [4317, 4318] })).toContain('timeout 8s');
    expect(() => filterUpdate({ intake: [14319] })).toThrow();
    const table = (active: boolean, verdict = 'reject') =>
      JSON.stringify({
        nftables: [
          ...['forwarding', 'marker', 'intake'].map((name) => ({
            set: { name, elem: active ? [4317] : [] },
          })),
          { rule: { verdict } },
        ],
      });
    expect(filterDigest(table(true))).toBe(filterDigest(table(false)));
    expect(filterDigest(table(true))).not.toBe(filterDigest(table(true, 'allow')));
  });
  it('blocks an action conflict even if a different operation reused its ID', () => {
    const digest = fingerprint(action, intent);
    const result = {
      schemaVersion: 1 as const,
      actionId: action.actionId,
      instanceId,
      hostGeneration: 18,
      status: 'OK' as const,
    };
    expect(priorResult({ action, bootId, digest, result }, digest)).toBe(result);
    expect(() => priorResult({ action, bootId, digest }, digest)).toThrow();
    expect(() =>
      priorResult(
        { action, bootId, digest, result },
        fingerprint(action, { ...intent, attempt: 2 }),
      ),
    ).toThrow();
    expect(fingerprint(action, { ...intent, phase: 'OBSERVING' })).toBe(digest);
  });
  it('distinguishes drain, cancellation and egress withdrawal and fails closed on uncertain exit', () => {
    const stop: Intent = {
      ...intent,
      verb: 'stop',
      unit: 'collector',
      startId: slot.startId,
      reason: 'DRAINED',
      isolated: true,
      gateDigest: 'c'.repeat(64),
    };
    const stopping: Slot = { ...slot, state: 'STOPPING' };
    authorizedStop(stop, stopping, 'msk-ingress');
    authorizedStop({ ...stop, reason: 'WITHDRAW' }, stopping, 'msk-egress');
    authorizedStop({ ...stop, reason: 'CANCEL' }, { ...slot, state: 'REVOKED' }, 'msk-egress');
    expect(() => authorizedStop(stop, slot, 'msk-ingress')).toThrow();
    expect(() => authorizedStop({ ...stop, isolated: false }, stopping, 'ebs-ingress')).toThrow();
    expect(() => authorizedStop(stop, stopping, 'msk-egress')).toThrow();
    const job = {
      unit: 'collector' as const,
      startId: slot.startId,
      invocationId: 'd'.repeat(32),
      sender: true,
      revision: 'r0042',
      cancel: false,
    };
    const final = {
      startId: slot.startId,
      generation: job.invocationId,
      sequence: 80,
      handshake: true,
      sealed: true,
      gap: false,
      admitted: 8,
      acknowledged: 7,
      rejected: 1,
      unknown: 0,
      refused: 0,
      outstanding: 0,
      oldestUnsettledSeconds: 0,
    };
    expect(settled(final, job)).toBe(true);
    for (const change of [
      { outstanding: 1 },
      { gap: true },
      { unknown: 1 },
      { generation: 'bad' },
      { sealed: false },
      { admitted: 9 },
    ])
      expect(settled({ ...final, ...change }, job)).toBe(false);
  });
});

describe('private inputs and source provenance', () => {
  it('rejects duplicate writer fields, arbitrary environment keys and injected lines', () => {
    expect(writerMaterial('{"username":"writer","password":"private"}')).toEqual({
      username: 'writer',
      password: 'private',
    });
    expect(() =>
      writerMaterial('{"username":"writer","username":"other","password":"example"}'),
    ).toThrow();
    expect(() =>
      writerMaterial('{"username":"writer","password":"example","host":"bad"}'),
    ).toThrow();
    expect(() => environment({ SSL_CERT_FILE: 'secret' })).toThrow();
    expect(() => environment({ CLICKHOUSE_PASSWORD: 'private\nOTHER=value' })).toThrow();
    expect(environment({ CLICKHOUSE_PASSWORD: '$HOME and "quoted"' })).toContain(
      '\\$HOME and \\"quoted\\"',
    );
  });
  it('requires the expected listener SAN and matching private key without trusting the ingress secret', () => {
    const root = mkdtempSync(join(tmpdir(), 'host-tls-'));
    const key = join(root, 'key.pem');
    const cert = join(root, 'cert.pem');
    try {
      execFileSync(
        'openssl',
        [
          'req',
          '-x509',
          '-nodes',
          '-newkey',
          'ec',
          '-pkeyopt',
          'ec_paramgen_curve:prime256v1',
          '-days',
          '1',
          '-subj',
          '/CN=fallback.invalid',
          '-addext',
          'subjectAltName=DNS:allow.example',
          '-addext',
          'basicConstraints=critical,CA:FALSE',
          '-keyout',
          key,
          '-out',
          cert,
        ],
        { stdio: 'ignore' },
      );
      const pair = { keyPem: readFileSync(key, 'utf8'), certPem: readFileSync(cert, 'utf8') };
      expect(listenerMaterial(JSON.stringify(pair), 'allow.example').certPem).toBe(pair.certPem);
      expect(() => listenerMaterial(JSON.stringify(pair), 'fallback.invalid')).toThrow();
      expect(() =>
        listenerMaterial(JSON.stringify({ ...pair, keyPem: 'mismatch' }), 'allow.example'),
      ).toThrow();
      expect(() =>
        listenerMaterial(JSON.stringify({ ...pair, caPem: pair.certPem }), 'allow.example'),
      ).toThrow();
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
  it('ties each retained source to exactly one recovery operation and credential binding', () => {
    const r: Recovery = {
      instanceId,
      operationId: action.operationId,
      attempt: 1,
      workId: 'recover',
      hostGeneration: 18,
      sourceGeneration: 7,
      az: 'ap-southeast-2a',
      revision: 'r0042',
      manifestDigest: 'a'.repeat(64),
      readerDigest: 'b'.repeat(64),
      sourceWriter: {
        instanceId: 'i-0123456789abcdef1',
        startId: 'writer',
        binaryDigest: 'd'.repeat(64),
        readerDigest: 'b'.repeat(64),
      },
      sourceVolumeId: volumeId,
      snapshotId: 'snap-0123456789abcdef0',
      filesystemUuid: bootId,
      recoveryGeneration: 7,
      routeGeneration: 5,
      phase: 'PREPARING',
      authorized: true,
      expiresAt: now + 120,
      destinations: { main: 'writer', b: 'mirror' },
      credentialRefs: { main: 'main', b: 'route-b' },
      credentialVersions: { main: 'ver1', b: 'ver2' },
    };
    const source = {
      volumeId,
      owner: 'i-0123456789abcdef1',
      startId: r.sourceWriter.startId,
      releaseDigest: r.manifestDigest,
      readerDigest: r.readerDigest,
      binaryDigest: r.sourceWriter.binaryDigest,
      az: r.az,
      uuid: bootId,
      protectedBy: r.operationId,
      disposition: 'RETAINED',
    };
    verifySource(source, r);
    for (const change of [
      { startId: 'other' },
      { binaryDigest: 'a'.repeat(64) },
      { releaseDigest: 'd'.repeat(64) },
      { readerDigest: 'a'.repeat(64) },
      { owner: instanceId },
      { protectedBy: 'other' },
      { disposition: 'PARKED' },
      { uuid: 'bad' },
    ])
      expect(() => verifySource({ ...source, ...change }, r)).toThrow();
    const digest = recoveryCredentialDigest(r);
    expect(digest).toBe(
      recoveryCredentialDigest({ ...r, destinations: { b: 'mirror', main: 'writer' } }),
    );
    expect(digest).not.toBe(
      recoveryCredentialDigest({ ...r, credentialVersions: { main: 'old', b: 'ver2' } }),
    );
    expect(() =>
      recoveryCredentialDigest({ ...r, credentialVersions: { main: 'ver1' } }),
    ).toThrow();
  });
  it('requires contiguous queue ordinals, complete inventory and distinct metadata', () => {
    const item = {
      id: 'exporter_clickhouse_main_logs',
      first: 12,
      next: 18,
      pending: 6,
      dispatched: 1,
      items: 25,
      decodable: true,
      digest: '3'.repeat(64),
      itemDigest: '7'.repeat(64),
    };
    const report = (change: object) =>
      verifiedInventory(Buffer.from(JSON.stringify([{ ...item, ...change }])), [item.id]);
    expect(report({}).inventoryDigest).toHaveLength(64);
    for (const change of [
      { first: 13 },
      { dispatched: 40 },
      { items: 6 },
      { items: Number.MAX_SAFE_INTEGER + 1 },
      { pending: 5 },
      { id: 'exporter_clickhouse_main_metrics' },
      { decodable: false },
      { itemDigest: undefined },
      { extra: 'unexpected' },
      { next: 'unknown' },
    ])
      expect(() => report(change)).toThrow();
    expect(() => verifiedInventory(Buffer.from('[]'), [item.id])).toThrow();
  });
});

describe('per-process monitoring window', () => {
  const coverage = { verified: true, idleStart: true, noAdmissions: true, noAttempts: true };
  const blocked = { verified: false, idleStart: false, noAdmissions: false, noAttempts: false };
  const queueSample = (time: number) =>
    [
      'otelcol_process_uptime ' + time,
      ...['traces', 'metrics', 'logs'].flatMap((s) => [
        'otelcol_exporter_queue_size{exporter="clickhouse/main",data_type="' + s + '"} 0',
        'otelcol_exporter_queue_capacity{exporter="clickhouse/main",data_type="' + s + '"} 500',
      ]),
    ].join('\n');
  const httpLog = '\notelcol_receiver_accepted_log_records{receiver="otlp",transport="http"} 1';
  const busy = (paths: Activity) => ({
    ...coverage,
    noAdmissions: false,
    noAttempts: false,
    paths,
  });
  it('joins a confirmed HTTP log delivery to untouched paths and passes the actual three-sample drain gate', async () => {
    let serial = 0;
    const writer = {
      deploymentId: 'example',
      bootId,
      startId: slot.startId,
      volumeId,
      sourceVolumeId: volumeId,
      instanceId,
      revision: 'r0042',
      queueGeneration: 1,
    };
    const journal = new JournalClient(
      { ...writer, routes: ['main'] },
      async (event) => ({
        eventId: (event as { eventId: string }).eventId,
        recorded: true,
        sequence: ++serial,
        sha256: hash(JSON.stringify(event)),
      }),
      () => {},
    );
    const emit = (boundary: string, more: object = {}) =>
      journal.append({
        ...writer,
        route: 'main',
        signal: 'logs',
        itemIds: ['item1'],
        eventId: 'e' + (serial + 1),
        boundary,
        ...more,
      });
    const process = new MetricWindow('proc', 'ebs-ingress', ['main']);
    const facts = () => busy(journal.facts().paths);
    process.sample(queueSample(1), '', now, facts());
    await emit('INTENT', { transport: 'http' });
    await emit('ADMITTED');
    await emit('ATTEMPT', { attemptId: 't1' });
    const during = process.sample(queueSample(2) + httpLog, '', now + 1, facts());
    expect(during.queues.find((q) => q.signal === 'logs')?.inFlight).toBeNull();
    expect(during.queues.find((q) => q.signal === 'traces')?.inFlight).toBe(0);
    await emit('DELIVERED', { attemptId: 't1' });
    const observations: HostInspection[] = [];
    const p: StartPermit = {
      ...permit,
      routes: ['main'],
      state: 'RUNNING',
      invocationId: 'invoke',
      processStart: '101',
    };
    for (let t = 2; t <= 22; t += 2) {
      const metrics = process.sample(queueSample(t + 1) + httpLog, '', now + t, facts());
      expect(metrics).toMatchObject({ accepted: 1, refused: 0 });
      expect(metrics.queues.every((q) => q.inFlight === 0 && q.failures === 0)).toBe(true);
      if (t % 10 === 2)
        observations.push({
          bootId,
          sampledAt: now + t,
          collector: { ...p, state: 'RUNNING', runningRevision: p.revision },
          forwarder: { state: 'ABSENT' },
          drain: { activeConnections: 0, ...metrics },
        });
    }
    expect(ingressWindow('ebs', p, observations, [], now + 22).parked).toEqual([]);
    expect(() => process.sample(queueSample(25), '', now + 24, facts())).toThrow('SCRAPE_GAP');
    expect(process.continuous).toBe(false);
  });
  it('retains uncertainty for unclassified admissions, failed paths, lost evidence or a vanished gauge', () => {
    const paths = activity();
    const window = new MetricWindow('process', 'ebs-ingress', ['main']);
    window.sample(queueSample(1), '', now, busy(paths));
    paths.accepted.push('grpc/logs', 'http/logs');
    paths.sendFailed.push('main/logs');
    const unclassified = window.sample(queueSample(2) + httpLog, '', now + 1, busy(paths));
    expect(unclassified.accepted).toBeNull();
    expect(unclassified.queues.find((q) => q.signal === 'logs')?.failures).toBeNull();
    expect(() => window.sample(queueSample(3) + httpLog, '', now + 2, busy(activity()))).toThrow();
    const other = new MetricWindow('next', 'ebs-ingress', ['main']);
    const gauge =
      '\notelcol_exporter_in_flight_requests{exporter="clickhouse/main",data_type="logs"} 0';
    other.sample(queueSample(1) + gauge, '', now, coverage);
    expect(() => other.sample(queueSample(2), '', now + 1, coverage)).toThrow();
    expect(other.continuous).toBe(false);
  });
  it('distinguishes a settled producer call from an idle receiver or in-flight retry', () => {
    let paths = activity(),
      sequence = 0;
    const observer = new SenderJournal(generation, (state) => {
      paths = state.paths;
    });
    const emit = (e: object) =>
      observer.accept({ startId: generation.startId, sequence: ++sequence, ...e }, now);
    const stream = new MetricWindow('producer', 'msk-ingress', ['main']);
    emit({ kind: 'HELLO' });
    stream.sample('otelcol_process_uptime 1', '', now, busy(paths));
    emit({
      kind: 'ADMIT',
      signal: 'logs',
      requestId: 'request-2',
      recordIds: ['request-2-0'],
      transport: 'http',
    });
    emit({
      kind: 'BEGIN',
      route: 'main',
      signal: 'logs',
      dispatchId: 'request-2-0',
      identity: 'request-2-0',
    });
    emit({ kind: 'ATTEMPT', attemptId: 'attempt-4', dispatchId: 'request-2-0' });
    const sample = (t: number) =>
      stream.sample('otelcol_process_uptime ' + t + httpLog, '', now + t, busy(paths));
    expect(sample(2).queues.find((q) => q.signal === 'logs')?.inFlight).toBeNull();
    emit({ kind: 'RETURN', attemptId: 'attempt-4', dispatchId: 'request-2-0', outcome: 'success' });
    emit({
      kind: 'BROKER',
      dispatchId: 'request-2-0',
      outcome: 'ack',
      partition: 0,
      offset: 2,
      topic: 'example.logs',
    });
    emit({ kind: 'END', dispatchId: 'request-2-0', outcome: 'success' });
    const settled = sample(3);
    expect(settled).toMatchObject({ accepted: 1, refused: 0 });
    expect(settled.queues.every((q) => q.inFlight === 0 && q.failures === 0)).toBe(true);
  });
  it('observes exactly the authorized replay queues and refuses extra storage series', () => {
    const sample = [
      'otelcol_process_uptime 5',
      'otelcol_exporter_queue_size{exporter="otlp_http/a",data_type="logs"} 12',
      'otelcol_exporter_queue_capacity{exporter="otlp_http/a",data_type="logs"} 500',
    ].join('\n');
    const approved = ['exporter_otlp_http_a_logs'];
    const window = new MetricWindow('recovery', 'wal-replay', ['a'], approved);
    const report = window.sample(sample, '', now, coverage);
    expect(report).toMatchObject({ accepted: 0, refused: 0 });
    expect(window.sample(sample, '', now + 1, { ...coverage, noAttempts: false })).toMatchObject({
      accepted: 0,
      refused: 0,
    });
    for (const kind of ['accepted', 'refused'])
      expect(() =>
        new MetricWindow('recovery', 'wal-replay', ['a'], approved).sample(
          sample + '\notelcol_receiver_' + kind + '_spans{receiver="otlp",transport="grpc"} 1',
          '',
          now,
          coverage,
        ),
      ).toThrow();
    expect(report.queues).toHaveLength(1);
    expect(report.queues[0]).toMatchObject({ destination: 'a', signal: 'logs', pendingBytes: 12 });
    expect(() =>
      window.sample(
        sample + '\notelcol_exporter_queue_size{exporter="otlp_http/a",data_type="metrics"} 7',
        '',
        now + 1,
        coverage,
      ),
    ).toThrow();
    expect(() =>
      new MetricWindow('test', 'wal-replay', ['a']).sample(sample, '', now, coverage),
    ).toThrow();
  });
  it('requires an unbroken baseline and independent idle proof to infer a zero', () => {
    const window = new MetricWindow('process1', 'ebs-ingress', ['main']);
    const first = window.sample(queueSample(4), '', now, coverage);
    expect(first.accepted).toBe(0);
    expect(first.queues[0]?.failures).toBe(0);
    expect(first.queues[0]?.inFlight).toBe(0);
    const next = window.sample(queueSample(6), '', now + 2, {
      ...coverage,
      noAdmissions: false,
      noAttempts: false,
    });
    expect(next.accepted).toBeNull();
    expect(next.queues[0]?.inFlight).toBeNull();
    const afterGap = window.sample(queueSample(16), '', now + 12, coverage);
    expect(window.continuous).toBe(false);
    expect(afterGap.accepted).toBeNull();
    expect(window.sample(queueSample(17), '', now + 13, coverage).refused).toBeNull();
    const other = new MetricWindow('process2', 'ebs-ingress', ['main']);
    expect(other.sample(queueSample(0), '', now + 14, blocked).accepted).toBeNull();
  });
  it('invalidates vanishing counters, resets and missing capacity gauges', () => {
    const window = new MetricWindow('process', 'ebs-ingress', ['main']);
    const row = '\notelcol_receiver_accepted_log_records{receiver="otlp",transport="http"} 0';
    window.sample(queueSample(1) + row, '', now, coverage);
    expect(() => window.sample(queueSample(2), '', now + 1, coverage)).toThrow();
    expect(() => window.sample(queueSample(0) + row, '', now + 2, coverage)).toThrow();
    expect(window.continuous).toBe(false);
    expect(() =>
      new MetricWindow('process2', 'ebs-ingress', ['main']).sample(
        'otelcol_process_uptime 1',
        '',
        now,
        coverage,
      ),
    ).toThrow();
  });
  it('emits bounded metric dimensions and deltas, retaining only unsent changes', () => {
    const window = new MetricWindow('process-id', 'ebs-ingress', ['main']);
    const metrics = window.sample(queueSample(2), '', now, coverage);
    const counter = (n: number) =>
      'otel_forwarder_requests_total{destination="a",signal="logs",outcome="retryable",status="0"} ' +
      n;
    window.sample(queueSample(3), counter(2), now + 1, coverage);
    const delta = window.deltas();
    expect(delta.retryable).toBe(2);
    window.sample(queueSample(4), counter(5), now + 2, coverage);
    window.exported(delta);
    expect(window.deltas().retryable).toBe(3);
    const data = metricData('example', 'ebs-ingress', delta, {
      measurements: metrics,
      healthy: true,
      capacity: false,
      journalGap: false,
      certificateDays: 32,
    });
    expect(data.find((d) => d.MetricName === 'CapacityPressure')?.Dimensions).toEqual([
      { Name: 'DeploymentId', Value: 'example' },
      { Name: 'Fleet', Value: 'ingress' },
    ]);
    for (const role of ['msk-ingress', 'msk-egress', 'wal-replay'] as const) {
      const other = metricData('example', role, delta, {
        measurements: metrics,
        healthy: true,
        capacity: true,
        journalGap: false,
      });
      expect(other.some((d) => d.MetricName === 'CapacityPressure')).toBe(false);
    }
    expect(data.find((d) => d.MetricName === 'QueueUtilizationPercent')?.Value).toBe(0);
    expect(data.find((d) => d.MetricName === 'CertificateDaysRemaining')?.Value).toBe(32);
    expect(JSON.stringify(data)).not.toContain('process-id');
  });
  it('never replaces lost error coverage with a zero and still publishes confirmed deltas', () => {
    const measured = new MetricWindow('worker', 'ebs-ingress', ['main']).sample(
      queueSample(2),
      '',
      now,
      coverage,
    );
    const sample = { healthy: true, capacity: false, journalGap: false };
    const quiet = { critical: 0, retryable: 0, unauthorized: 0, gaps: 0 };
    for (const missing of [
      { ...sample, healthy: false },
      { ...sample, measurements: { ...measured, refused: null } },
      {
        ...sample,
        measurements: {
          ...measured,
          queues: measured.queues.map((q) => ({ ...q, failures: null })),
        },
      },
      { ...sample, journalGap: true, measurements: measured },
    ]) {
      const metrics = metricData('example', 'ebs-ingress', { ...quiet, critical: 2 }, missing);
      const value = (name: string) => metrics.find((d) => d.MetricName === name)?.Value;
      expect(value('ObservabilityGaps')).toBeGreaterThan(0);
      expect(value('CriticalDeliveryErrors')).toBe(2);
      expect(value('RetryableDeliveryErrors')).toBeUndefined();
      expect(value('UnauthorizedDelivery')).toBeUndefined();
    }
    const verified = metricData('example', 'ebs-ingress', quiet, {
      ...sample,
      measurements: measured,
    });
    for (const name of [
      'CriticalDeliveryErrors',
      'RetryableDeliveryErrors',
      'UnauthorizedDelivery',
      'ObservabilityGaps',
    ])
      expect(verified.find((d) => d.MetricName === name)?.Value).toBe(0);
  });
});

import { InputRate } from '../../scripts/ubuntu/telemetry.js';
describe('fleet input rate', () => {
  it('emits only a positive full-period delta for the same uninterrupted process', () => {
    const rate = new InputRate();
    expect(rate.sample('a', 1, 60)).toBeUndefined();
    expect(rate.sample('a', 121, 120)).toBe(2);
    expect(rate.sample('a', 121, 180)).toBeUndefined();
    expect(rate.sample('a', 1, 240)).toBeUndefined();
    expect(rate.sample('b', 100, 300)).toBeUndefined();
    expect(rate.sample('b', null, 360)).toBeUndefined();
    expect(rate.sample('b', 220, 420)).toBeUndefined();
    expect(rate.sample('b', 300, 500)).toBeUndefined();
    const sample = { healthy: true, journalGap: false, capacity: false, rate: 2 };
    const delta = { critical: 0, retryable: 0, unauthorized: 0, gaps: 0 };
    const data = metricData('example', 'msk-egress', delta, sample);
    expect(data.find((row) => row.MetricName === 'InputItemsPerSecond')).toEqual({
      MetricName: 'InputItemsPerSecond',
      Value: 2,
      Unit: 'Count/Second',
      Dimensions: [
        { Name: 'DeploymentId', Value: 'example' },
        { Name: 'Fleet', Value: 'egress' },
      ],
    });
    expect(
      metricData('example', 'wal-replay', delta, sample).some(
        (r) => r.MetricName === 'InputItemsPerSecond',
      ),
    ).toBe(false);
  });
});

import { properties } from '../../scripts/ubuntu/system.js';
import { readerArguments } from '../../scripts/ubuntu/reader.js';
import { localMountIdentity, mountIdentity } from '../../scripts/ubuntu/storage.js';
describe('installed service evidence', () => {
  it('runs only the pinned reader with bounded arguments under the restricted service identity', () => {
    const queue = 'exporter_clickhouse_main_logs';
    const token = '9'.repeat(64);
    const path = '/opt/otel/releases/r0042/wal-reader-linux-amd64';
    const args = readerArguments(path, token, [queue]);
    expect(args).toContain('--property=TimeoutStartSec=infinity');
    expect(args).toContain('--property=PrivateNetwork=yes');
    expect(args).toContain('--property=User=otelcol');
    expect(args).toContain('--property=ReadOnlyPaths=/var/lib/otelcol/wal');
    expect(args.slice(-3)).toEqual(['--', path, queue]);
    for (const invalid of ['--help', '../..', 'exporter_clickhouse_unknown_logs'])
      expect(() => readerArguments(path, token, [invalid])).toThrow();
    expect(() => readerArguments('/tmp/reader', token, [queue])).toThrow();
    expect(() => readerArguments(path, '../', [queue])).toThrow();
  });
  it('checks process-local mounts against PID 1 even across read-only namespace clones', () => {
    const row = (id: string, device = '259:1') => [
      id,
      '3',
      device,
      '/',
      '/var/lib/otelcol/wal',
      'rw,nodev,nosuid,noexec',
      '-',
      'xfs',
      '/dev/nvme1n1',
      'rw',
    ];
    expect(mountIdentity([row('77')], [row('205')]).id).toBe(77);
    expect(localMountIdentity([row('205')])).toEqual({
      id: 205,
      majorMinor: '259:1',
      writable: true,
    });
    const alias = row('206');
    alias[4] = '/other';
    expect(() => localMountIdentity([row('205'), alias])).toThrow();
    for (const override of [{ 3: '/subdir' }, { 5: 'rw,nodev,nosuid' }, { 7: 'ext4' }])
      expect(() => localMountIdentity([Object.assign(row('205'), override)])).toThrow();
    for (const live of [[], [row('205', '259:2')], [row('205'), row('206', '259:3')]])
      expect(() => mountIdentity([row('77')], live)).toThrow();
    expect(() => mountIdentity([row('77'), row('79')], [row('205')])).toThrow();
  });
  it('preserves all ExecStartPre entries in order and refuses duplicate identity fields', () => {
    expect(
      properties('User=otelcol\nExecStartPre=A\nExecStartPre=B\nExecStartPre=C', [
        'User',
        'ExecStartPre',
      ]),
    ).toEqual({ User: 'otelcol', ExecStartPre: 'A\nB\nC' });
    expect(() => properties('User=other\nUser=otelcol', ['User'])).toThrow();
  });
});
