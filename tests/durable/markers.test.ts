import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { beforeAll, afterAll, afterEach, it, expect, vi } from 'vitest';
import { attestMarker } from '../../automation/start.js';
import * as aws from '../../automation/aws.js';
import * as commands from '../../automation/ssm.js';
import type { HostInspection, StartPermit } from '../../scripts/ubuntu/contract.js';
import { harness } from './harness.js';

beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
afterEach(() => vi.restoreAllMocks());

const instanceId = 'i-0123456789abcdef0',
  bootId = '12345678-0123-4567-89ab-cdef01234567',
  startId = 'launch';
const probe = {
  status: 'SUBMITTED' as const,
  probeId: 'a'.repeat(32),
  schemaDigest: 'b'.repeat(64),
};
const process = {
  invocationId: 'c'.repeat(32),
  processStart: '456',
  graphDigest: 'd'.repeat(64),
  startId,
  routes: ['main'] as const,
};
const live: StartPermit = {
  ...process,
  routes: ['main'],
  instanceId,
  bootId,
  probeId: probe.probeId,
  schemaDigest: probe.schemaDigest,
  operationId: 'marker',
  unit: 'collector',
  state: 'RUNNING',
  hostGeneration: 1,
  routeGeneration: 1,
  challenge: 'one',
  revision: 'r0001',
  expiresAt: 1700000120,
};
const observed: HostInspection = {
  bootId,
  probe,
  sampledAt: 1700000000,
  forwarder: { state: 'ABSENT' },
  collector: {
    ...process,
    routes: ['main'],
    state: 'RUNNING',
    ready: true,
    pid: 123,
    runningRevision: live.revision,
    slot: { unit: 'collector', instanceId, startId, state: 'STARTING' },
  },
};

it.each(['delayed', 'changed', 'duplicate', 'unavailable', 'wrong-start', 'late'] as const)(
  'only confirms fresh evidence for a single submitted fixture (%s)',
  async (scenario) => {
    const request = {
      schemaVersion: 1 as const,
      deploymentId: 'example',
      operationId: 'marker',
      expectedRevision: null,
      revision: 'r0001',
      strategy: 'bootstrap' as const,
    };
    const t = await harness('deployConfiguration', { kind: 'deploy', request }, async (w) => {
      await attestMarker(w, live, observed, 'start');
      return w.success('VERIFIED');
    });
    const submit = vi.spyOn(commands, 'command');
    const inspect = vi.spyOn(commands, 'inspect').mockImplementation((w, _id, _role, label, end) =>
      w.read(
        label,
        async () => {
          const next = structuredClone(observed);
          if (scenario === 'changed') next.collector.processStart = '457';
          return next;
        },
        end,
      ),
    );
    let reads = 0;
    vi.spyOn(aws, 'invokeControl').mockImplementation(async (_s, handler, input) => {
      expect(handler).toBe('verifyMarkers');
      reads++;
      const result = { ...input, verdict: 'BLOCKED', reason: 'INCOMPLETE' };
      if (scenario === 'wrong-start') return { ...result, startId: 'other' };
      if (scenario === 'duplicate') return { ...result, reason: 'MISMATCH' };
      if (scenario === 'unavailable') return { ...result, reason: 'UNVERIFIED' };
      if (scenario === 'late') {
        t.advance(60);
        return result;
      }
      return reads < 3 ? result : { ...result, verdict: 'PASS', reason: 'MATCH' };
    });
    const result = await t.invoke();
    expect(submit).not.toHaveBeenCalled();
    if (scenario === 'delayed' || scenario === 'changed') {
      expect(inspect).toHaveBeenCalledTimes(1);
      expect(reads).toBe(3);
      expect(result).toMatchObject(
        scenario === 'changed'
          ? { status: 'BLOCKED', reasonCode: 'PROCESS_CHANGED' }
          : { status: 'SUCCEEDED', phase: 'VERIFIED' },
      );
    } else {
      expect(inspect).not.toHaveBeenCalled();
      expect(reads).toBe(scenario === 'late' ? 2 : 1);
      expect(result).toMatchObject({ status: 'BLOCKED' });
    }
  },
  30000,
);
