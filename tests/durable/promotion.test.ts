import { promiseCommands } from '../fixtures/commands.js';
import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { SSMClient, PutParameterCommand } from '@aws-sdk/client-ssm';
import { beforeAll, afterAll, afterEach, expect, it, vi } from 'vitest';
import * as admission from '../../automation/admission.js';
import { publishPointer } from '../../automation/promotion.js';
import { harness } from './harness.js';
import { deployment } from '../../automation/contracts.js';
beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
afterEach(() => vi.restoreAllMocks());
const release = (revision: string) => ({
  revision,
  manifestKey: 'releases/' + revision + '/manifest.json',
  versionId: 'version',
  sha256: 'c'.repeat(64),
});
const request = {
  schemaVersion: 1 as const,
  deploymentId: 'example',
  operationId: 'rollout',
  revision: 'r0042',
  expectedRevision: 'r0041',
  strategy: 'ssm' as const,
};
const base = { manifest: release('r0041'), version: 5 },
  candidate = release('r0042');
async function setup(fault?: 'conflict' | 'before') {
  let live = base;
  let n = 0;
  vi.spyOn(admission, 'pointer').mockImplementation(async () => ({
    release: { candidate: live.manifest } as admission.Release,
    version: live.version,
  }));
  promiseCommands(SSMClient.prototype).mockImplementation(async (cmd: unknown) => {
    if (
      !(cmd instanceof PutParameterCommand) ||
      cmd.input.Value !== JSON.stringify(candidate) ||
      !cmd.input.Overwrite
    )
      throw new Error('unexpected request');
    n++;
    if (fault !== 'before') live = { version: fault === 'conflict' ? 7 : 6, manifest: candidate };
    throw new Error('response lost');
  });
  const t = await harness('deployConfiguration', { kind: 'deploy', request }, async (w) => {
    await w.lock('ROLLOUT', 'rollout');
    await publishPointer(w, base, candidate, 1, 'd'.repeat(64));
    return w.success('PROMOTED');
  });
  await t.seed('PENDING', {
    operationId: 'rollout',
    generation: 1,
    revision: 'r0042',
    expectedRevision: 'r0041',
    grantsState: 'OPEN',
    grantGeneration: 1,
    phase: 'CONVERGED',
    granted: [],
    overrideEnabled: false,
  });
  await t.seed('ROUTES', {
    phase: 'OPEN',
    routeGeneration: 1,
    allowed: ['main'],
    ingress: ['main'],
  });
  if (fault === 'before') await t.seed('BLOCK', { reasonCode: 'DRAIN_TIMEOUT' });
  return { ...t, writes: () => n };
}
it('reads back a lost PutParameter response without issuing it again', async () => {
  const t = await setup();
  expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED' });
  expect(t.writes()).toBe(1);
  expect((await t.db.get(deployment('example', 'PENDING'))).value).toMatchObject({
    phase: 'PUBLISHED',
  });
}, 30000);
it.each(['before', 'conflict'] as const)(
  'holds the release on a %s fault',
  async (fault) => {
    const t = await setup(fault);
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.writes()).toBe(fault === 'before' ? 0 : 1);
    expect((await t.db.get(deployment('example', 'PENDING'))).value).toMatchObject({
      grantsState: 'BLOCKED',
    });
  },
  30000,
);
