import { expect, it } from 'vitest';
import { fingerprint, inventoryKind } from '../../tools/sandbox-plan.js';
import { fixture, fixtureDigest, signObservation } from './fixture.js';
import { requiredChecks, type Receipt } from '../../tools/sandbox-stages.js';
import { verifyHistory } from '../../tools/sandbox-history.js';
import { stageRequest } from '../../tools/qualify.js';

it('binds each signed observation to its exact session, plan and prior evidence', () => {
  const { plan, context } = fixture();
  const first: Receipt = {
    plan: fingerprint(plan),
    prior: fingerprint(plan),
    stage: 'start',
    at: new Date(context.now).toISOString(),
    inventory: [],
    surveyed: [...inventoryKind.options],
    costCents: 0,
    remainingCents: 13000,
    checks: requiredChecks(plan, 'start').map((name) => ({
      name,
      status: 'passed',
      sha256: fixtureDigest,
    })),
    faults: [],
    retained: [],
    removed: [],
  };
  const { signature } = signObservation(first);
  const record = {
    receipt: first,
    signature,
    observedAt: first.at,
    issues: [],
    session: fixtureDigest,
    probe: null,
    taggedInventory: fixtureDigest,
  };
  expect(() => verifyHistory(plan, [record])).not.toThrow();
  expect(() =>
    verifyHistory(plan, [{ ...record, receipt: { ...first, prior: '1'.repeat(64) } }]),
  ).toThrow();
  expect(() => verifyHistory({ ...plan, runId: 'another' }, [record])).toThrow();
  expect(() => verifyHistory(plan, [record, record])).toThrow();
});

it('requires a literal opt-in and the explicit checkpoint name', () => {
  expect(stageRequest(['--live', 'start', 'dir'])).toEqual({ dir: 'dir', stage: 'start' });
  expect(stageRequest(['--live', 'checkpoint', 'ready', 'dir'])).toEqual({
    dir: 'dir',
    stage: 'ready',
  });
  expect(stageRequest(['--live', 'checkpoint', 'V21', 'dir'])).toEqual({
    dir: 'dir',
    stage: 'V21',
  });
  for (const bad of [
    ['start', 'dir'],
    ['--live', 'V20', 'dir'],
    ['--live', 'checkpoint', 'V99', 'dir'],
    ['--live', 'finish'],
  ])
    expect(() => stageRequest(bad)).toThrow();
});

it('cannot clear a failed signed stage by erasing local issue flags', () => {
  const { plan, context } = fixture();
  const receipt: Receipt = {
    plan: fingerprint(plan),
    prior: fingerprint(plan),
    stage: 'start',
    at: new Date(context.now).toISOString(),
    inventory: [],
    surveyed: [...inventoryKind.options],
    costCents: 0,
    remainingCents: 13000,
    checks: [],
    faults: [],
    retained: [],
    removed: [],
  };
  const record = {
    receipt,
    signature: signObservation(receipt).signature,
    observedAt: receipt.at,
    issues: [],
    session: fixtureDigest,
    probe: null,
    taggedInventory: fixtureDigest,
  };
  expect(() => verifyHistory(plan, [record])).toThrow();
});
