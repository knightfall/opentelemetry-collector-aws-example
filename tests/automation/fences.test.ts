import { expect, it } from 'vitest';
import type { StartPermit, Routes } from '../../scripts/ubuntu/contract.js';
import { deployment } from '../../automation/contracts.js';
import { stageFence } from '../../automation/fences.js';
import { MemoryStore } from './memory.js';
const key = (sk: string) => deployment('example', sk);
const policy: Routes = {
  routeGeneration: 2,
  phase: 'CLOSING',
  allowed: ['main', 'b'],
  ingress: ['main', 'a'],
};
const writer: StartPermit = {
  instanceId: 'host',
  bootId: 'boot',
  operationId: 'launch',
  startId: 's',
  unit: 'collector',
  state: 'RUNNING',
  approvalId: 'g',
  challenge: 'c',
  revision: 'r0041',
  graphDigest: 'd',
  hostGeneration: 1,
  routeGeneration: 1,
  processStart: '10',
  invocationId: 'invocation',
  routes: ['main', 'a'],
  expiresAt: 124,
};
async function fixture(p: StartPermit = writer) {
  const db = new MemoryStore();
  await db.seed(key('ROUTES'), {
    ...policy,
    routeGeneration: 1,
    phase: 'OPEN',
    allowed: ['main', 'a'],
  });
  await db.seed(key('ENROLL#host'), {
    instanceId: 'host',
    bootId: 'boot',
    phase: 'REGISTERED',
    role: 'msk-egress',
    starts: { collector: 's' },
  });
  await db.seed(key('SLOT#host#collector'), {
    instanceId: 'host',
    unit: 'collector',
    state: p.state,
    startId: 's',
  });
  await db.seed(key('START#host#s'), p);
  return db;
}
it('changes generation and limits old starters to shared permissions and bounded withdrawal in one write', async () => {
  const db = await fixture();
  const changes = await stageFence(db, 'example', policy, 1, 300, 1000);
  await db.write(changes);
  expect((await db.get(key('CONTINUITY#host#s'))).value).toMatchObject({
    routes: ['main'],
    retiring: ['a'],
    bootId: 'boot',
    from: 1,
    to: 2,
    expiresAt: 300,
  });
  expect((await db.get(key('ROUTES'))).value).toEqual(policy);
  await expect(
    stageFence(
      db,
      'example',
      { ...policy, routeGeneration: 3, phase: 'OPEN', ingress: ['main', 'b'] },
      2,
      300,
      1000,
    ),
  ).rejects.toThrow();
});
it('a raced stop, unresolved launch, or active replay blocks the policy transition', async () => {
  const db = await fixture();
  const pending = await stageFence(db, 'example', policy, 1, 300, 1000);
  await db.seed(key('SLOT#host#collector'), {
    instanceId: 'host',
    unit: 'collector',
    state: 'STOPPING',
    startId: 's',
  });
  await expect(db.write(pending)).rejects.toThrow();
  for (const p of [
    { ...writer, state: 'STARTING' as const },
    { ...writer, recoveryGeneration: 2 },
  ])
    await expect(stageFence(await fixture(p), 'example', policy, 1, 300, 1000)).rejects.toThrow();
});
it('keeps the closing destination frozen even after a later generation reassignment', async () => {
  const db = await fixture({ ...writer, routes: ['main'] });
  await db.write(await stageFence(db, 'example', policy, 1, 300, 1000));
  await db.write(
    await stageFence(
      db,
      'example',
      { ...policy, phase: 'OPEN', ingress: ['main', 'b'], routeGeneration: 3 },
      2,
      300,
      1000,
    ),
  );
  expect((await db.get(key('CONTINUITY#host#s'))).value).toMatchObject({
    routes: ['main'],
    retiring: [],
    from: 1,
    previous: 2,
    to: 3,
    expiresAt: 1000,
  });
});
