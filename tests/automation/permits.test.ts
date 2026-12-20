import { it, expect } from 'vitest';
import type { Routes, StartPermit, Slot } from '../../scripts/ubuntu/contract.js';
import { reserveUnit, slotKey, startKey, retireUnit } from '../../automation/registry.js';
import { deployment } from '../../automation/contracts.js';
import { MemoryStore } from './memory.js';
import { requireQualified } from '../../automation/qualification.js';
const id = 'i-0123456789abcdef0';
const p: StartPermit = {
  instanceId: id,
  startId: 'permit',
  state: 'STARTING',
  unit: 'collector',
  operationId: 'change',
  hostGeneration: 2,
  routeGeneration: 2,
  bootId: 'boot',
  challenge: 'c'.repeat(64),
  revision: 'r0002',
  graphDigest: 'a'.repeat(64),
  routes: ['main'],
  expiresAt: 200,
  volumeId: 'vol-1234567890abcdef0',
  volumeGeneration: 3,
  filesystemUuid: 'uuid',
  queueGeneration: 1,
  walRuntime: {
    releaseDigest: 'b'.repeat(64),
    binaryDigest: '1'.repeat(64),
    readerDigest: '2'.repeat(64),
  },
};
const routes: Routes = { allowed: ['main'], ingress: ['main'], routeGeneration: 2, phase: 'OPEN' };
const sk = (n: string) => deployment('example', n);
async function fixture() {
  const db = new MemoryStore();
  await db.seed(sk('ROUTES'), routes);
  await db.seed(sk('WAL#' + p.volumeId), {
    disposition: 'NEW_EMPTY',
    volumeId: p.volumeId,
    uuid: 'uuid',
    owner: id,
    queueGeneration: 1,
    parked: [],
  });
  return db;
}

it('claims the exact slot, challenge and empty WAL together before the first possible writer', async () => {
  const db = await fixture();
  const changes = await reserveUnit(db, 'example', p, 100);
  const race = await reserveUnit(db, 'example', { ...p, startId: 'racer' }, 101);
  await db.write(changes);
  await expect(db.write(race)).rejects.toThrow('CONFLICT');
  expect((await db.get(sk('WAL#' + p.volumeId))).value).toMatchObject({
    disposition: 'OPEN',
    startId: p.startId,
    ...p.walRuntime,
  });
  expect((await db.get<Slot>(slotKey('example', id, p.unit))).value?.state).toBe('STARTING');
  await expect(reserveUnit(db, 'example', { ...p, startId: 'new' }, 110)).rejects.toThrow();
});
it('fences a delayed permit and never reopens a parked or uncertain disk', async () => {
  const db = await fixture();
  const proposed = await reserveUnit(db, 'example', p, 100);
  await db.seed(sk('ROUTES'), { ...routes, routeGeneration: 3 });
  await expect(db.write(proposed)).rejects.toThrow('CONFLICT');
  await expect(reserveUnit(db, 'example', p, 101)).rejects.toThrow();
  for (const disposition of ['OPEN', 'UNCERTAIN', 'PARKED', 'RETAINED']) {
    const bad = await fixture();
    await bad.seed(sk('WAL#' + p.volumeId), {
      disposition,
      volumeId: p.volumeId,
      uuid: 'uuid',
      owner: id,
      queueGeneration: 1,
      parked: [],
    });
    await expect(reserveUnit(bad, 'example', p, 100)).rejects.toThrow('UNSAFE_REOPEN');
  }
});
it('cannot release a working slot or the wrong start generation', async () => {
  const db = await fixture();
  await db.write(await reserveUnit(db, 'example', p, 100));
  await expect(retireUnit(db, 'example', p, false)).rejects.toThrow();
  await db.seed(startKey('example', id, 'permit'), { ...p, state: 'STOPPING' });
  await db.seed(slotKey('example', id, 'collector'), { ...p, state: 'STOPPING' });
  await db.write(await retireUnit(db, 'example', p, false));
  expect((await db.get(slotKey('example', id, 'collector'))).value).toBeUndefined();
  expect((await db.get(startKey('example', id, 'permit'))).value).toMatchObject({
    state: 'STOPPED',
  });
});
it('cannot qualify the stock binary by supplying a deployment flag', () => {
  const host = {
    account: '111122223333',
    region: 'ap-southeast-2',
    amiId: 'ami',
    template: {
      id: 'lt-0123456789abcdef0',
      version: 1,
      capacity: {
        instanceType: 'm7i.2xlarge',
        volumeKeyArn: 'kms',
      },
    },
    availabilityZones: ['a'],
    network: { securityGroupId: 'sg', instanceProfileArn: 'profile', subnetIds: ['subnet'] },
    deploymentId: 'example',
  };
  expect(() =>
    requireQualified([
      { ...host, role: 'ebs-ingress' },
      { ...host, role: 'wal-replay' },
    ]),
  ).toThrow('COLLECTOR_NOT_QUALIFIED');
});

it('retains historical drain receipts without assigning them to a new writer', async () => {
  const db = await fixture();
  const key = sk('WAL#' + p.volumeId);
  const digest = '8'.repeat(64);
  const inactive = { a: { startId: 'first', operationId: 'drain', digest } };
  const interval = sk('INTERVAL#' + p.volumeId + '#first');
  await db.seed(interval, { digest });
  await db.seed(key, {
    ...(await db.get<object>(key)).value,
    disposition: 'CLEAN_EMPTY',
    revision: 'r0001',
    releaseDigest: '4'.repeat(64),
    binaryDigest: '5'.repeat(64),
    readerDigest: '6'.repeat(64),
    startId: 'first',
    gateDigest: '4'.repeat(64),
    journalDigest: digest,
    lastDispositionAt: 60,
    drainedRoutes: inactive,
  });
  await db.write(await reserveUnit(db, 'example', p, 100));
  const opened = (await db.get(key)).value;
  expect(opened).toMatchObject({
    startId: p.startId,
    revision: p.revision,
    ...p.walRuntime,
    disposition: 'OPEN',
    drainedRoutes: inactive,
  });
  for (const k of ['journalDigest', 'gateDigest', 'lastDispositionAt'])
    expect(opened).not.toHaveProperty(k);
  expect((await db.get(interval)).value).toEqual({ digest });
});
