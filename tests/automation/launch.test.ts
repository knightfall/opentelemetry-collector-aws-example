import { expect, it } from 'vitest';
import { selectLaunch } from '../../automation/launch.js';
import type { Installed } from '../../automation/configureInventory.js';
import type { Rollout } from '../../automation/registry.js';
import type { Routes } from '../../scripts/ubuntu/contract.js';
const templateId = 'lt-0123456789abcdef0';
const role = 'ingress';
const id = 'i-0123456789abcdef0';
const node = {
  id,
  fleet: role,
  templateId,
  templateVersion: 2,
  amiId: 'ami-new',
  subnet: 'subnet',
  root: 'root',
  state: 'running',
  az: 'zone-a',
  launchedAt: 12,
  wal: 'wal',
} as const;
const pending: Rollout = {
  operationId: 'deploy',
  strategy: 'instance-refresh',
  expectedRevision: 'r0001',
  revision: 'r0002',
  phase: 'REFRESH',
  generation: 1,
  grantGeneration: 1,
  role,
  allowance: 1,
  overrideEnabled: true,
  targetTemplate: templateId,
  targetVersion: 2,
  inventoryDigest: 'installed',
  grantsState: 'OPEN',
  approved: ['main'],
  disabled: ['a'],
};
const routes: Routes = { phase: 'OPEN', routeGeneration: 2, allowed: ['main'], ingress: ['main'] };
const fleet = { templateId, version: 2, amiId: node.amiId };
const installed = {
  mode: 'ebs',
  digest: 'installed',
  fleets: { ingress: fleet },
  policies: [
    {
      role: 'ebs-ingress',
      amiId: node.amiId,
      previousTemplate: { id: templateId, version: 1, amiId: 'ami-old' },
      availabilityZones: ['zone-a'],
    },
  ],
} as unknown as Installed;
const pointer = { revision: 'r0001', eligible: ['main', 'a'] as const };
const live = { id: templateId, version: 1 };
it('never falls back to an old pointer or grants itself an override during rollout', () => {
  expect(selectLaunch(node, role, installed, live, routes, pointer, pending)).toMatchObject({
    revision: 'r0002',
    pending: 'deploy',
  });
  for (const patch of [
    { overrideEnabled: false },
    { grantsState: 'BLOCKED' as const },
    { targetVersion: 1 },
    { inventoryDigest: 'old' },
    { role: 'egress' as const },
    { expectedRevision: 'r0000' },
    { targetTemplate: 'other' },
  ]) {
    expect(() =>
      selectLaunch(node, role, installed, live, routes, pointer, { ...pending, ...patch }),
    ).toThrow();
  }
  expect(() => selectLaunch(node, role, installed, live, routes, null, pending)).toThrow();
  expect(() => selectLaunch(node, role, installed, live, routes, pointer)).toThrow();
});
it('uses ordinary scale-out only with exact numbered template and fully authorized graph', () => {
  const old = { ...node, amiId: 'ami-old', templateVersion: 1 };
  expect(() => selectLaunch(old, role, installed, live, routes, pointer)).toThrow();
  expect(
    selectLaunch(old, role, installed, live, routes, { revision: 'r0003', eligible: ['main'] }),
  ).toEqual({ revision: 'r0003' });
  expect(() =>
    selectLaunch({ ...old, amiId: 'ami-drift' }, role, installed, live, routes, pointer),
  ).toThrow();
  expect(() =>
    selectLaunch({ ...old, az: 'other' }, role, installed, live, routes, pointer),
  ).toThrow();
});
it('only accepts absent active during approved bootstrap under the pinned pending role', () => {
  const bootstrap: Rollout = { ...pending, strategy: 'bootstrap', expectedRevision: null };
  expect(
    selectLaunch(node, role, installed, { id: templateId, version: 2 }, routes, null, bootstrap),
  ).toMatchObject({ revision: 'r0002' });
  expect(() => selectLaunch(node, role, installed, live, routes, null)).toThrow();
});
it('allows SSM predecessor surge only in the explicit reservation phase', () => {
  const candidate = {
    ...pending,
    strategy: 'ssm' as const,
    phase: 'UPDATING',
    targetRevision: 'r0002',
  };
  expect(() => selectLaunch(node, role, installed, live, routes, pointer, candidate)).toThrow();
  const reserving = { ...candidate, phase: 'RESERVING' };
  expect(() => selectLaunch(node, role, installed, live, routes, pointer, reserving)).toThrow();
  expect(
    selectLaunch(node, role, installed, live, routes, pointer, {
      ...reserving,
      targetRevision: pointer.revision,
    }),
  ).toMatchObject({ revision: pointer.revision });
});
