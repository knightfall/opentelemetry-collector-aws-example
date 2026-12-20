import { it, expect } from 'vitest';
import { MemoryStore } from './memory.js';
import { check, put, remove } from '../../automation/store.js';
import {
  deployment,
  operation,
  nameFor,
  parseDeployment,
  workKey,
} from '../../automation/contracts.js';

it('does not replace a concurrent change or resurrect an acquired resource', async () => {
  const db = new MemoryStore();
  const id = deployment('example', 'LOCK#ROLLOUT');
  const row = await db.get(id);
  const marker = await db.get(deployment('example', 'PENDING'));
  await db.write([put(row, { generation: 7 })]);
  await expect(db.write([check(row), put(marker, { revision: 'r0041' })])).rejects.toThrow(
    'CONFLICT',
  );
  expect((await db.get(marker.key)).value).toBeUndefined();
  const old = await db.get(id);
  await db.write([remove(old)]);
  await db.write([put(await db.get(id), { generation: 7 })]);
  await expect(db.write([remove(old)])).rejects.toThrow('CONFLICT');
});

it('binds an exact deployment and stable execution name', () => {
  const request = {
    schemaVersion: 1,
    deploymentId: 'example',
    operationId: 'deploy-r0042-01',
    expectedRevision: 'r0041',
    revision: 'r0042',
    strategy: 'ssm',
  };
  expect(parseDeployment(request, 'example')).toEqual(request);
  for (const change of [
    { expectedRevision: null },
    { strategy: 'bootstrap' },
    { deploymentId: 'other' },
    { workId: 'r' },
    { target: 'injected' },
  ]) {
    expect(() => parseDeployment({ ...request, ...change }, 'example')).toThrow();
  }
  const work = {
    schemaVersion: 1 as const,
    deploymentId: 'example',
    operationId: 'deploy-r0042-01',
    workId: 'root',
    attempt: 1,
  };
  expect(
    nameFor({ account: '111122223333', region: 'ap-southeast-2' }, 'deployConfiguration', work),
  ).toEqual('1c81b0cb995bb13b6187077a00800d5037629cd9faff65609af43037c4d27f7d');
  expect(workKey(work)).toEqual(operation(work, 'WORK#root#1'));
});
