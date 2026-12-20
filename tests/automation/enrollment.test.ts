import type { Volume } from '@aws-sdk/client-ec2';
import { expect, it } from 'vitest';
import type { InstanceView } from '../../automation/compute.js';
import type { Rollout } from '../../automation/registry.js';
import type { StartPlan } from '../../automation/start.js';
import { validateBlank, verifyEnrollment, type Enrollment } from '../../automation/enrollment.js';
import { issueGrant, type GrantBinding } from '../../automation/grants.js';
import { MemoryStore } from './memory.js';
import { deployment } from '../../automation/contracts.js';
const id = 'example',
  host = 'i-1234567890abcdef0',
  volume = 'vol-1234567890abcdef0';
const az = 'ap-southeast-2a';
const node: InstanceView = {
  id: host,
  az,
  fleet: 'ingress',
  templateId: 'lt-0123456789abcdef0',
  templateVersion: 2,
  amiId: 'ami',
  launchedAt: 100,
  root: 'vol-00000000000000000',
  state: 'running',
  subnet: 'subnet',
  wal: volume,
};
const eligible: Volume = {
  VolumeId: volume,
  VolumeType: 'gp3',
  Size: 343,
  AvailabilityZone: az,
  Encrypted: true,
  State: 'in-use',
  KmsKeyId: 'key',
  Iops: 4000,
  Throughput: 250,
  CreateTime: new Date(100000),
  Attachments: [
    {
      State: 'attached',
      InstanceId: host,
      VolumeId: volume,
      Device: '/dev/sdf',
      DeleteOnTermination: false,
      AttachTime: new Date(101000),
    },
  ],
  Tags: [
    { Key: 'Fleet', Value: 'ingress' },
    { Key: 'DeploymentId', Value: id },
  ],
};
const performance = { size: 343, iops: 4000, throughput: 250 };
const plan: StartPlan = {
  graphDigest: 'd'.repeat(64),
  routes: ['main'],
  schema: 's',
  revision: 'r0002',
};
const enrol: Enrollment = {
  instanceId: host,
  role: 'ebs-ingress',
  az,
  templateId: node.templateId,
  templateVersion: 2,
  revision: 'r0002',
  operationId: 'launch',
  workId: 'root',
  attempt: 1,
  hostGeneration: 4,
  phase: 'ENROLLING',
  routeGeneration: 11,
  expiresAt: 600,
  volumeId: volume,
  volumeGeneration: 3,
  units: ['collector'],
  graphDigest: plan.graphDigest,
};
it('enrolls only an attached fresh non-root volume with the approved key and performance', () => {
  expect(validateBlank(node, eligible, 'key', performance, 100)).toMatchObject({
    createdAt: 100,
    attachedAt: 101,
  });
  for (const patch of [
    { SnapshotId: 'snap-other' },
    { Size: 344 },
    { KmsKeyId: 'bad' },
    { CreateTime: new Date(1000) },
    { Throughput: 125 },
    { Tags: [] },
    { Attachments: [] },
    { VolumeId: node.root },
    { MultiAttachEnabled: true },
    { Encrypted: false },
  ])
    expect(() => validateBlank(node, { ...eligible, ...patch }, 'key', performance, 100)).toThrow();
});
it('checks a new boot, stopped unit, fresh challenge, and exact creation receipt before granting', () => {
  const bootId = '88888888-0000-0000-0000-000000000000';
  const mount = {
    volumeId: volume,
    volumeGeneration: 3,
    filesystemUuid: bootId,
    bootId,
    creation: 'COMPLETE' as const,
    actionId: 'launch',
    uid: 981,
    gid: 981,
    mode: 0o700,
    writable: true,
    device: 'disk',
    majorMinor: '259:1',
    mountId: 330,
    serial: volume.slice(0, 3) + volume.slice(4),
  };
  const x = {
    bootId,
    mount,
    sampledAt: 134,
    forwarder: { state: 'ABSENT' as const, listeners: [], queuedJob: false, slot: null },
    collector: {
      state: 'STOPPED' as const,
      listeners: [],
      queuedJob: false,
      slot: null,
      challenge: 'c'.repeat(64),
      stagedRevision: plan.revision,
      routes: plan.routes,
      graphDigest: plan.graphDigest,
    },
  };
  expect(() => verifyEnrollment(enrol, x, plan, 135)).not.toThrow();
  for (const patch of [
    { actionId: 'other' },
    { bootId: 'bad' },
    { volumeGeneration: 4 },
    { serial: 'bad' },
    { writable: false },
  ])
    expect(() =>
      verifyEnrollment(enrol, { ...x, mount: { ...mount, ...patch } }, plan, 135),
    ).toThrow();
  expect(() => verifyEnrollment({ ...enrol, previousBootId: bootId }, x, plan, 135)).toThrow();
  expect(() => verifyEnrollment(enrol, x, plan, 599)).toThrow();
});
const rollout: Rollout = {
  operationId: 'parent',
  generation: 1,
  grantGeneration: 1,
  grantsState: 'OPEN',
  phase: 'REFRESH',
  strategy: 'instance-refresh',
  inventoryDigest: 'digest',
  expectedRevision: 'r0001',
  revision: 'r0002',
  disabled: [],
  approved: ['main'],
  targetVersion: 2,
  targetTemplate: node.templateId,
  role: 'ingress',
  allowance: 1,
  overrideEnabled: true,
  granted: [],
};
const binding: GrantBinding = {
  id: host,
  bootId: 'boot',
  revision: plan.revision,
  role: 'ingress',
  units: ['collector'],
  templateId: node.templateId,
  templateVersion: 2,
  routeGeneration: 11,
  approvalId: 'approval',
  expiresAt: 500,
};
async function setup() {
  const db = new MemoryStore();
  await db.seed(deployment(id, 'PENDING'), rollout);
  await db.seed(deployment(id, 'ROUTES'), {
    phase: 'OPEN',
    allowed: ['main'],
    ingress: ['main'],
    routeGeneration: 11,
  });
  return db;
}
it('reserves only a single replacement slot even with racing grants', async () => {
  const db = await setup();
  const a = await issueGrant(db, id, 'parent', 1, binding, 100);
  const other = { ...binding, id: 'i-00000000000000000' };
  const b = await issueGrant(db, id, 'parent', 1, other, 100);
  await db.write(a);
  await expect(db.write(b)).rejects.toThrow();
  await expect(issueGrant(db, id, 'parent', 1, other, 101)).rejects.toThrow();
});
it('prevents self-approval, stale route generations and granting through a watchdog block', async () => {
  const db = await setup();
  await expect(issueGrant(db, id, 'launch', 1, binding, 100)).rejects.toThrow();
  await expect(
    issueGrant(db, id, 'parent', 1, { ...binding, routeGeneration: 10 }, 100),
  ).rejects.toThrow();
  await expect(
    issueGrant(db, id, 'parent', 1, { ...binding, templateVersion: 1 }, 100),
  ).rejects.toThrow();
  const changes = await issueGrant(db, id, 'parent', 1, binding, 100);
  await db.seed(deployment(id, 'BLOCK'), { reasonCode: 'HOST_RETAINED' });
  await expect(db.write(changes)).rejects.toThrow();
  await expect(issueGrant(db, id, 'parent', 1, binding, 100)).rejects.toThrow();
});
