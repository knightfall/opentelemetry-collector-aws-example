import { expect, it } from 'vitest';
import { hash } from '../../automation/contracts.js';
import type { Recovery } from '../../scripts/ubuntu/contract.js';
import {
  reconciliationInput,
  reconciliationDigest,
} from '../../scripts/ubuntu/wal-reconciliation.js';
const id = 'exporter_clickhouse_main_logs';
const queue = {
  id,
  first: 2,
  next: 3,
  pending: 1,
  dispatched: 1,
  items: 5,
  digest: hash('inventory'),
  excluded: {
    ordinals: [1],
    items: 4,
    batchDigest: hash('confirmed'),
    remainingDigest: hash('pending'),
  },
};
const replay = {
  operationId: 'reviewed',
  instanceId: 'i-11111111111111111',
  snapshotId: 'snap-11111111111111111',
  sourceVolumeId: 'vol-11111111111111111',
  inspectionVolumeId: 'vol-22222222222222222',
  replayVolumeId: 'vol-33333333333333333',
  inspectionDigest: hash('inspection'),
  deliveryProofDigest: hash('approved'),
  readerDigest: hash('reader'),
  sourceWriter: {
    instanceId: 'i-00112233445566778',
    startId: 'writer',
    binaryDigest: hash('binary'),
    readerDigest: hash('reader'),
  },
  manifestDigest: hash('manifest'),
  copyGeneration: 4,
  replayMountGeneration: 3,
  queues: [id],
  terminalOrdinals: { [id]: [1] },
  reconcile: [queue],
} as unknown as Recovery;
it('binds an exact disposable copy, original inspection and verified whole batches without relying on map order', () => {
  expect(reconciliationInput(replay)).toBe(JSON.stringify({ schemaVersion: 1, queues: [queue] }));
  const digest = reconciliationDigest(replay);
  expect(digest).toMatch(/^[a-f0-9]{64}$/);
  expect(
    reconciliationDigest({ ...replay, attempt: 2, hostGeneration: 5, copyGeneration: 6 }),
  ).toBe(digest);
  for (const patch of [
    { replayVolumeId: 'vol-44444444444444444' },
    { operationId: 'another' },
    { inspectionDigest: hash('other') },
    { sourceWriter: { ...replay.sourceWriter, binaryDigest: hash('changed') } },
    { sourceWriter: { ...replay.sourceWriter, startId: 'another' } },
    { sourceWriter: { ...replay.sourceWriter, instanceId: 'i-22334455667788990' } },
    { deliveryProofDigest: hash('another') },
    { replayMountGeneration: 4 },
    { reconcile: [{ ...queue, digest: hash('another') }] },
  ])
    expect(reconciliationDigest({ ...replay, ...patch })).not.toBe(digest);
  for (const patch of [
    { replayVolumeId: replay.sourceVolumeId },
    { sourceWriter: { ...replay.sourceWriter, instanceId: replay.instanceId } },
    { sourceWriter: { ...replay.sourceWriter, readerDigest: hash('changed') } },
    { inspectionVolumeId: replay.replayVolumeId },
    { queues: [] },
    { copyGeneration: 2 },
    { replayMountGeneration: 0 },
    { reconcile: [queue, queue] },
    { reconcile: [{ ...queue, items: 4 }] },
    { terminalOrdinals: { [id]: [2] } },
    { reconcile: [{ ...queue, excluded: { ...queue.excluded, ordinals: [2] } }] },
  ])
    expect(() => reconciliationDigest({ ...replay, ...patch } as Recovery)).toThrow();
});
