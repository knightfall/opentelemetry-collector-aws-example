import { promiseCommands } from '../fixtures/commands.js';
import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { AutoScalingClient } from '@aws-sdk/client-auto-scaling';
import {
  CloudWatchClient,
  DescribeAlarmsCommand,
  GetMetricDataCommand,
} from '@aws-sdk/client-cloudwatch';
import { SSMClient, PutParameterCommand } from '@aws-sdk/client-ssm';
import { beforeAll, afterAll, afterEach, expect, it, vi } from 'vitest';
import { coverageRequest } from '../../automation/readJournal.js';
import * as aws from '../../automation/aws.js';
import * as admission from '../../automation/admission.js';
import * as eligibility from '../../automation/qualification.js';
import * as scaling from '../../automation/fleet-state.js';
import * as native from '../../automation/refresh-native.js';
import * as health from '../../automation/release-health.js';
import * as starts from '../../automation/start.js';
import * as verify from '../../automation/convergence.js';
import * as brokers from '../../automation/offsets.js';
import * as surge from '../../automation/capacity.js';
import * as standby from '../../automation/standby.js';
import { deploy } from '../../automation/deployConfiguration.js';
import { joiningGuards } from '../../automation/broker-joining.js';
import type { Installed } from '../../automation/configureInventory.js';
import {
  Blocked,
  operation,
  deployment,
  releaseKey,
  type Role,
  type DeploymentRequest,
} from '../../automation/contracts.js';
import { Run, execute, type Flow } from '../../automation/runtime.js';
import { renew } from '../../automation/leases.js';
import { put } from '../../automation/store.js';
import { createChild } from '../../automation/dispatch.js';
import { update } from '../../automation/updateCollectors.js';
import { refresh } from '../../automation/refreshCollectors.js';
import { drainKey } from '../../automation/drainCollector.js';
import * as listener from '../../automation/drain.js';
import * as commands from '../../automation/ssm.js';
import * as grants from '../../automation/grants.js';
import * as launch from '../../automation/launch.js';
import type { StartPermit, HostInspection, Routes } from '../../scripts/ubuntu/contract.js';
import { example, harness } from './harness.js';

beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});
const template = 'lt-0123456789abcdef0';
const original = { id: template, version: 1 };
const key = (sk: string) => deployment('example', sk);
const hosts = ['az1', 'az2', 'az3'];
function view(role: Role, version: number, empty = false): scaling.FleetState {
  return {
    name: 'otel-example-' + role,
    role,
    min: empty ? 0 : 3,
    desired: empty ? 0 : 3,
    max: 6,
    zones: hosts,
    template: { id: template, version },
    suspended: [],
    members: empty
      ? []
      : hosts.map((zone, index) => ({
          id: 'i-' + String((role === 'egress' ? 1 : 4) + index).padStart(17, '0'),
          template,
          version,
          zone,
          state: 'InService',
          healthy: true,
        })),
  };
}
const ref = (revision: string) => ({
  revision,
  manifestKey: 'releases/' + revision + '/manifest.json',
  versionId: 'v1',
  sha256: 'a'.repeat(64),
});
type Fault =
  | 'missing-cap'
  | 'changed-cap'
  | 'disable-a'
  | 'disable-b'
  | 'noop'
  | 'incomplete'
  | 'busy'
  | 'stale'
  | 'unqualified'
  | 'blocked'
  | 'reverse'
  | 'reverse-before-ingress'
  | 'failed-groups'
  | 'unbound-route'
  | 'mismatch'
  | 'postwrite'
  | 'expired';
async function scenario(
  strategy: DeploymentRequest['strategy'],
  mode: 'msk' | 'ebs',
  fault?: Fault,
) {
  const bootstrap = strategy === 'bootstrap',
    nativeRefresh = strategy === 'instance-refresh';
  const scope = { ...example, mode };
  const request = {
    strategy,
    schemaVersion: 1 as const,
    deploymentId: scope.id,
    operationId: 'test-release',
    revision: 'r0042',
    expectedRevision: bootstrap ? null : 'r0041',
  };
  const t = await harness('deployConfiguration', { kind: 'deploy', request }, deploy, scope);
  const roles = admission.roles(scope),
    candidateTemplate = { id: template, version: nativeRefresh ? 2 : 1 };
  const current = {
    deploymentId: scope.id,
    destinations: { main: 'primary', a: 'tenant-a', b: 'tenant-b' },
    credentialRefs: { main: 'primary-ref', a: 'a-ref', b: 'b-ref', listener: 'cert-ref' },
    credentialVersions: { main: 'v1', a: 1, b: 'v1', listener: 'v1' },
    candidate: ref('r0041'),
    durability: mode,
    eligible: fault?.startsWith('disable-') ? ['main', 'a', 'b'] : ['main', 'a'],
    compatibility: 'build',
    ...(mode === 'ebs' && fault !== 'missing-cap' && fault !== 'noop' && !nativeRefresh
      ? { queueBytesPerSignal: 1024 }
      : {}),
    templates: Object.fromEntries(roles.map((role) => [role, original])),
    strategy: 'ssm',
  } as unknown as admission.Release;
  const target = {
    ...current,
    ...(fault === 'changed-cap' ? { queueBytesPerSignal: 2048 } : {}),
    expectedRevision: request.expectedRevision,
    candidate: ref('r0042'),
    approvalExpiresAt: t.now() + (fault === 'expired' ? 660 : 360000),
    strategy,
    eligible:
      fault === 'reverse-before-ingress'
        ? ['main']
        : fault === 'disable-b'
          ? ['main', 'a']
          : ['main', 'b'],
    ...(!bootstrap ? { rollbackRevision: 'r0041' } : {}),
    ...(bootstrap && mode === 'msk'
      ? { initialMsk: { key: 'approvals/offsets/seed', versionId: 'seed', sha256: 'b'.repeat(64) } }
      : {}),
    templates: {
      ingress: candidateTemplate,
      ...(mode === 'msk' ? { egress: candidateTemplate } : {}),
    },
  } as admission.Release;
  const already = fault === 'noop' || fault === 'incomplete';
  const next = bootstrap || already;
  const active = { release: already ? target : current, version: 4 };
  let live: typeof active | null = bootstrap ? null : active;
  const records: string[] = [];
  let writes = 0;
  const inventory = {
    ...scope,
    policy: { drainTimeoutSeconds: 720 },
    ...(mode === 'msk'
      ? {
          mskDestinations:
            fault === 'unbound-route' ? { main: 'primary', b: 'tenant-b' } : current.destinations,
        }
      : {}),
    phase: bootstrap ? 'empty' : 'serving',
    digest: 'inventory',
    fleets: Object.fromEntries(
      roles.map((role) => [
        role,
        {
          min: 3,
          desired: 3,
          max: 6,
          templateId: template,
          version: candidateTemplate.version,
          group: 'otel-example-' + role,
        },
      ]),
    ),
    policies: roles.map((role) => ({
      role: mode + '-' + role,
      previousTemplate: original,
      runtimeProof: { expiresAt: t.now() + 400000 },
    })),
  };
  await t.seed('INVENTORY', inventory);
  if (live)
    await t.seed('ROUTES', {
      allowed: live.release.eligible,
      ingress: live.release.eligible,
      routeGeneration: 5,
      phase: 'OPEN',
    });
  if (fault === 'busy') await t.seed('PENDING', { operationId: 'another' });
  if (fault === 'blocked') await t.seed('BLOCK', { reasonCode: 'HELD' });
  await t.db.seed(releaseKey(scope.id, 'r0042'), target);
  await t.db.seed(releaseKey(scope.id, 'r0041'), current);
  const latest = new Map<Role, scaling.FleetState>();
  for (const role of roles) {
    const initial = view(role, next ? candidateTemplate.version : 1, bootstrap);
    latest.set(role, initial);
    vi.stubEnv(role.toUpperCase() + '_ASG', initial.name);
  }
  vi.spyOn(admission, 'pointer').mockImplementation(async () => live);
  vi.spyOn(eligibility, 'requireQualified').mockImplementation(() => {
    if (fault === 'unqualified') throw new Blocked('COLLECTOR_NOT_QUALIFIED');
  });
  vi.spyOn(health, 'releaseHealth').mockResolvedValue();
  vi.spyOn(health, 'healthy').mockResolvedValue();
  vi.spyOn(scaling, 'stableFleet').mockImplementation(async (_w, role) => latest.get(role)!);
  vi.spyOn(native, 'refreshes').mockResolvedValue([]);
  vi.spyOn(starts, 'startPlan').mockImplementation(async (_w, _role, revision) => ({
    revision,
    graphDigest: revision,
    schema: 'schema',
    routes: revision === 'r0041' ? current.eligible : target.eligible,
  }));
  promiseCommands(AutoScalingClient.prototype).mockImplementation(async (cmd: unknown) => {
    const input = (cmd as { input: { AutoScalingGroupNames: string[] } }).input;
    const name = input.AutoScalingGroupNames[0]!;
    return {
      AutoScalingGroups: [
        {
          AutoScalingGroupName: name,
          AutoScalingGroupARN:
            'arn:aws:autoscaling:' +
            scope.region +
            ':' +
            scope.account +
            ':autoScalingGroup:group:autoScalingGroupName/' +
            name,
          MinSize: 0,
          DesiredCapacity: 0,
          Instances: [],
          Tags: [
            { Key: 'DeploymentId', Value: scope.id },
            { Key: 'Fleet', Value: name.split('-').at(-1)! },
          ],
        },
      ],
    };
  });
  vi.spyOn(surge, 'arrangeCapacity').mockImplementation(
    async (w, f, plan, revision, count, reverse) => {
      records.push((count ? 'create-' : 'reserve-') + f.role);
      if (count) {
        const populated = { ...view(f.role, 1), min: 0 };
        latest.set(f.role, populated);
        return populated;
      }
      await surge.saveReservation(
        w,
        {
          base: f,
          previous: plan.revision,
          revision,
          spares: [],
          activities: [],
          capacity: f.desired,
          reservedAt: t.now(),
          suspendedByUs: false,
        },
        reverse,
      );
      return f;
    },
  );
  vi.spyOn(standby, 'capacity').mockImplementation(async (_w, f, desired, phase, min) => {
    records.push(phase + '-' + f.role);
    latest.set(f.role, { ...f, min: min ?? f.min });
    return { desired, since: t.now() };
  });
  vi.spyOn(verify, 'convergence').mockImplementation(async (_w, role, plan, label) => {
    records.push('check-' + label + '-' + plan.revision);
    if (
      (fault === 'incomplete' && label.startsWith('unchanged')) ||
      (fault === 'postwrite' && label.startsWith('committed'))
    )
      throw new Blocked('DRIFT');
    if (fault === 'stale' && label.startsWith('preflight') && live) live = { ...live, version: 5 };
    if (fault === 'reverse' && label.startsWith('final')) throw new Blocked('RELEASE_ALARM');
    return 'proof-' + role;
  });
  vi.spyOn(brokers, 'seedGroups').mockImplementation(async () => {
    records.push('seed');
  });
  vi.spyOn(brokers, 'reconcilePositions').mockImplementation(async (_w, installed, p, closed) => {
    expect(installed.mskDestinations).toEqual(current.destinations);
    records.push('positions-' + p.routeGeneration + '-' + closed.join(''));
    if (fault === 'failed-groups' && closed.length) throw new Blocked('CLOSING_MEMBER_REMAINS');
  });
  vi.spyOn(brokers, 'proveDelivery').mockImplementation(async (_w, routes) => {
    records.push('progress-' + routes.join(''));
  });
  vi.spyOn(Run.prototype, 'child').mockImplementation(async (id, name, input) => {
    if (input.kind !== 'refresh' && input.kind !== 'update') throw new Blocked('NO_CHILD');
    const revision = input.rollback ? 'r0041' : 'r0042';
    const role = input.role;
    const route = (await t.db.get<Routes>(key('ROUTES'))).value!;
    if (mode === 'msk') {
      const pending = (
        await t.db.get<{
          joining?: { routeGeneration: number; openedAt: number; expiresAt: number };
        }>(key('PENDING'))
      ).value!;
      if (fault === 'reverse-before-ingress' && !input.rollback) {
        expect(route).toEqual({
          routeGeneration: 6,
          phase: 'CLOSING',
          allowed: ['main'],
          ingress: ['main', 'a'],
        });
        expect(pending.joining).toBeUndefined();
      } else if (fault?.startsWith('disable-')) {
        expect(pending.joining).toBeUndefined();
      } else if (role === 'egress') {
        expect(pending.joining).toEqual({
          routeGeneration: fault === 'reverse-before-ingress' ? 7 : input.rollback ? 8 : 6,
          openedAt: t.now(),
          expiresAt: t.now() + (nativeRefresh ? 600 : 2160),
        });
        if (fault === 'reverse-before-ingress') {
          const registered = (await t.db.get<Installed>(key('INVENTORY'))).value!;
          await t.db.write(await joiningGuards(t.db, registered, route, 'a', t.now(), t.now()));
          records.push('approved-rejoin');
        }
      } else expect(pending.joining).toBeUndefined();
    }
    records.push(
      [name, role, revision, input.variant, route.ingress.join(''), route.allowed.join('')].join(
        '-',
      ),
    );
    if (nativeRefresh) latest.set(role, view(role, input.rollback ? 1 : 2));
    if (fault === 'reverse-before-ingress' && !input.rollback) {
      await t.db.seed(operation(t.ref, 'REFRESH#' + id), { id: 'refresh', role });
      await t.db.seed(operation(t.ref, 'REVERSE#' + role), {
        workId: id,
        refreshId: 'refresh',
        revision,
        digest: 'verified',
      });
      return {
        phase: 'REVERSAL_REQUIRED',
        status: 'SUCCEEDED',
        observedRevision: revision,
        operationId: request.operationId,
        workId: id,
      };
    }
    return {
      phase: nativeRefresh ? 'REFRESHED' : 'UPDATED',
      status: 'SUCCEEDED',
      observedRevision: fault === 'mismatch' ? 'wrong' : revision,
      operationId: request.operationId,
      workId: id,
    };
  });
  promiseCommands(SSMClient.prototype).mockImplementation(async (cmd: unknown) => {
    if (!(cmd instanceof PutParameterCommand) || cmd.input.Overwrite === bootstrap)
      throw new Error('unexpected pointer operation');
    records.push('publish');
    writes++;
    live = { version: bootstrap ? 1 : 5, release: target };
    throw new Error('reply lost after successful write');
  });
  return { ...t, latest, records, writes: () => writes, live: () => live };
}
it.each(['ebs', 'msk'] as const)(
  'creates the %s release once and raises minima only after readback',
  async (mode) => {
    const t = await scenario('bootstrap', mode);
    expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'PUBLISHED' });
    expect(t.writes()).toBe(1);
    if (mode === 'msk') {
      expect(t.records.indexOf('seed')).toBeLessThan(t.records.indexOf('create-egress'));
      expect(t.records.indexOf('create-egress')).toBeLessThan(t.records.indexOf('create-ingress'));
    }
    expect(t.records.indexOf('publish')).toBeLessThan(t.records.indexOf('minimum-ingress'));
    expect((await t.db.get(key('PENDING'))).value).toBeUndefined();
    expect((await t.db.get(key('LOCK#ROLLOUT'))).value).toEqual({ generation: 1 });
    expect((await t.db.get(operation(t.ref, 'COMPLETION'))).value).toMatchObject({
      pointer: { version: 1 },
    });
  },
  30000,
);
it('uses the retained EBS pin only to observe the outgoing fleet before refresh', async () => {
  const t = await scenario('instance-refresh', 'ebs');
  expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'PUBLISHED' });
  const calls = vi.mocked(starts.startPlan).mock.calls;
  expect(calls.filter((call) => call[5] === 'observe-predecessor').map((call) => call[2])).toEqual([
    'r0041',
  ]);
  expect(calls.some((call) => call[2] === 'r0042' && call[5] !== 'observe-predecessor')).toBe(true);
});
it.each(['ssm', 'instance-refresh'] as const)(
  'runs mixed MSK %s in the approved order and waits for empty groups',
  async (strategy) => {
    const t = await scenario(strategy, 'msk');
    expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'PUBLISHED' });
    const name = strategy === 'ssm' ? 'updateCollectors' : 'refreshCollectors';
    const ordered = t.records.filter((v) => v.startsWith(name));
    expect(ordered).toEqual([
      name + '-egress-r0042-01-maina-mainb',
      name + '-ingress-r0042-01-mainb-mainb',
    ]);
    if (strategy === 'ssm')
      expect(t.records.indexOf('reserve-ingress')).toBeLessThan(t.records.indexOf('positions-6-'));
    expect(t.records.indexOf('positions-6-a')).toBeLessThan(t.records.indexOf(ordered[1]!));
    expect(t.writes()).toBe(1);
  },
  30000,
);
it.each(['ssm', 'instance-refresh'] as const)(
  'leaves the predecessor active during %s if an old MSK group has a member',
  async (strategy) => {
    const t = await scenario(strategy, 'msk', 'failed-groups');
    expect(await t.invoke()).toMatchObject({
      status: 'BLOCKED',
      reasonCode: 'CLOSING_MEMBER_REMAINS',
    });
    expect(t.writes()).toBe(0);
    expect((await t.db.get(key('PENDING'))).value).toMatchObject({ grantsState: 'BLOCKED' });
    expect(t.records.some((s) => s.includes('Collectors-ingress-'))).toBe(false);
  },
  30000,
);
it('rejects an absent provisioned group even for a currently disabled bootstrap destination', async () => {
  const t = await scenario('bootstrap', 'msk', 'unbound-route');
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'MSK_DESTINATIONS' });
  expect(t.records).not.toContain('seed');
  expect(t.writes()).toBe(0);
});
it('restores a stopped egress reader on REVERSAL_REQUIRED without changing the ingress flags', async () => {
  const t = await scenario('instance-refresh', 'msk', 'reverse-before-ingress');
  expect(await t.invoke()).toMatchObject({
    status: 'FAILED',
    phase: 'ROLLED_BACK',
    observedRevision: 'r0041',
  });
  expect(
    t.records.filter((r) => r.startsWith('refreshCollectors') || r === 'approved-rejoin'),
  ).toEqual([
    'refreshCollectors-egress-r0042-00-maina-main',
    'approved-rejoin',
    'refreshCollectors-egress-r0041-10-maina-maina',
  ]);
  expect(t.records).not.toContain('positions-6-a');
  expect(t.records).toContain('progress-maina');
  expect(t.writes()).toBe(0);
  expect((await t.db.get(key('ROUTES'))).value).toEqual({
    phase: 'OPEN',
    allowed: ['main', 'a'],
    ingress: ['main', 'a'],
    routeGeneration: 7,
  });
  expect((await t.db.get(key('PENDING'))).value).toBeUndefined();
});
it('reverses an eligible completed refresh under a fresh authorization and preserves the prior pointer', async () => {
  const t = await scenario('instance-refresh', 'msk', 'reverse');
  expect(await t.invoke()).toMatchObject({
    status: 'FAILED',
    phase: 'ROLLED_BACK',
    observedRevision: 'r0041',
  });
  expect(t.writes()).toBe(0);
  expect(t.live()?.release.candidate.revision).toBe('r0041');
  expect(t.records.filter((r) => r.includes('-r0041-10-'))).toEqual([
    'refreshCollectors-egress-r0041-10-mainb-maina',
    'refreshCollectors-ingress-r0041-10-maina-maina',
  ]);
  expect((await t.db.get(key('PENDING'))).value).toBeUndefined();
  expect((await t.db.get(key('ROUTES'))).value).toMatchObject({
    routeGeneration: 9,
    phase: 'OPEN',
    allowed: ['main', 'a'],
  });
}, 30000);
it.each(['missing-cap', 'changed-cap'] as const)(
  'blocks a previously dispatched EBS SSM rollout with %s before any host work',
  async (fault) => {
    const t = await scenario('ssm', 'ebs', fault);
    expect(await t.invoke()).toMatchObject({
      status: 'BLOCKED',
      reasonCode: 'INCOMPATIBLE_RELEASE',
    });
    expect(t.records).toEqual([]);
    expect(t.writes()).toBe(0);
    expect((await t.db.get(key('PENDING'))).value).toBeUndefined();
  },
);
it('checks live convergence before returning a no-op for an older EBS release without a cap', async () => {
  const t = await scenario('ssm', 'ebs', 'noop');
  expect(await t.invoke()).toMatchObject({ status: 'NO_OP' });
  expect(t.writes()).toBe(0);
  expect(t.records).toContain('check-unchanged-ingress-r0042');
}, 30000);
it.each(['busy', 'blocked', 'expired', 'mismatch', 'unqualified', 'incomplete', 'stale'] as const)(
  'prevents publication when %s',
  async (fault) => {
    const t = await scenario('ssm', 'ebs', fault);
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.writes()).toBe(0);
  },
  30000,
);
it('preserves the deployment fence if a late launch breaks post-publication convergence', async () => {
  const t = await scenario('ssm', 'ebs', 'postwrite');
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'DRIFT' });
  expect(t.writes()).toBe(1);
  expect((await t.db.get(key('PENDING'))).value).toMatchObject({ grantsState: 'BLOCKED' });
  expect((await t.db.get(key('LOCK#ROLLOUT'))).value).toMatchObject({ owner: t.ref.operationId });
}, 30000);

// Run parent and child on the same official local SDK clock. The production
// dispatcher has separate executions. The ledger, child authorization and
// data-plane decisions below use their actual implementations.
async function nested(
  w: Run,
  id: string,
  input: Extract<
    import('../../automation/contracts.js').WorkflowInput,
    { kind: 'update' | 'refresh' }
  >,
  flow?: Flow,
) {
  const name = input.kind === 'refresh' ? 'refreshCollectors' : 'updateCollectors';
  const target = await w.read('schedule-test-child', (now) =>
    createChild(
      { ...w.s, db: w.db, start: async () => id },
      w.ref,
      [...w.leases],
      id,
      name,
      input,
      now,
    ),
  );
  const parent = w.h.before;
  try {
    const result = await execute(
      w.h,
      w.s,
      w.db,
      target.ref,
      name,
      id,
      flow ?? (name === 'updateCollectors' ? update : refresh),
    );
    if (result.status !== 'SUCCEEDED') throw new Blocked(result.reasonCode ?? 'CHILD_BLOCKED');
    return result;
  } finally {
    w.h.before = parent!;
  }
}

it.each(['canary', 'peer', 'unconfirmed-drain'] as const)(
  'only restores settled hosts on an SSM %s failure',
  async (fault) => {
    const t = await scenario('ssm', 'ebs');
    const base = view('ingress', 1);
    const host = base.members[0]!.id;
    const spares = base.members.map((m, i) => ({
      ...m,
      id: 'i-' + String(7 + i).padStart(17, '0'),
    }));
    const surgeView = {
      ...base,
      members: [...base.members, ...spares],
      suspended: ['AZRebalance'],
      desired: 6,
    };
    const plan = (revision: string): StartPermit => ({
      revision,
      startId: 'start-' + revision,
      unit: 'collector',
      state: 'RUNNING',
      instanceId: host,
      bootId: 'boot',
      processStart: '12',
      invocationId: 'invocation',
      hostGeneration: 1,
      routeGeneration: 5,
      routes: revision === 'r0041' ? ['main', 'a'] : ['main', 'b'],
      graphDigest: revision,
      expiresAt: t.now() + 900,
      operationId: 'origin',
      challenge: 'old',
      volumeId: 'vol-1234567890abcdef0',
      filesystemUuid: 'uuid',
    });
    const old = plan('r0041'),
      selected = plan('r0042');
    const trace: string[] = [];
    vi.mocked(surge.arrangeCapacity).mockImplementation(async (w, f, prior, revision) => {
      t.latest.set('ingress', surgeView);
      await surge.saveReservation(w, {
        base: f,
        previous: prior.revision,
        revision,
        spares,
        activities: ['a', 'b', 'c'],
        capacity: 6,
        reservedAt: t.now(),
        suspendedByUs: true,
      });
      return surgeView;
    });
    vi.spyOn(verify, 'verifyMember').mockImplementation(async (_w, m, _r, cfg) => {
      expect(m.id).toBe(host);
      return plan(cfg.revision);
    });
    vi.spyOn(commands, 'command').mockImplementation(async (_w, id, _r, label, args) => {
      trace.push(args.verb);
      return {
        schemaVersion: 1,
        status: 'OK',
        hostGeneration: 1,
        actionId: label,
        instanceId: id,
        observedRevision: old.revision,
        stagedRevision: selected.revision,
      };
    });
    vi.spyOn(commands, 'inspect').mockImplementation(async (_w, _id, _r, label) => {
      const stopped = label.endsWith('-ready-to-start');
      const x: HostInspection = {
        bootId: 'boot',
        sampledAt: t.now(),
        forwarder: { state: 'ABSENT' },
        collector: stopped
          ? { state: 'STOPPED' }
          : {
              state: 'RUNNING',
              ready: true,
              startId: old.startId,
              processStart: '12',
              invocationId: 'invocation',
              installedRevision: old.revision,
              runningRevision: old.revision,
              runningGraphDigest: old.graphDigest,
              runningRoutes: old.routes,
              stagedRevision: selected.revision,
              graphDigest: selected.graphDigest,
              routes: selected.routes,
              challenge: 'a'.repeat(64),
            },
        mount: {
          volumeId: old.volumeId!,
          filesystemUuid: 'uuid',
          writable: true,
          bootId: 'boot',
          device: '/dev/nvme1n1',
          serial: 'vol1234567890abcdef0',
          uid: 981,
          gid: 981,
          mode: 448,
          volumeGeneration: 1,
          majorMinor: '1:2',
          mountId: 12,
        },
      };
      return x;
    });
    vi.spyOn(scaling, 'liveFleet').mockImplementation(async () => t.latest.get('ingress')!);
    vi.spyOn(standby, 'standby').mockImplementation(async (_w, _before, id, enter) => {
      const current = enter
        ? {
            ...surgeView,
            desired: 5,
            members: surgeView.members.map((m) => (m.id === id ? { ...m, state: 'Standby' } : m)),
          }
        : surgeView;
      t.latest.set('ingress', current);
      trace.push(enter ? 'isolate' : 'rejoin');
      return { view: current, activityId: enter ? 'enter' : 'exit' };
    });
    vi.spyOn(grants, 'approveHost').mockResolvedValue();
    vi.spyOn(grants, 'registerHost').mockResolvedValue();
    vi.spyOn(grants, 'finishGrant').mockResolvedValue();
    vi.spyOn(starts, 'startUnits').mockImplementation(async () => {
      trace.push('activate');
      return selected;
    });
    vi.spyOn(launch, 'confirmedServing').mockResolvedValue();
    vi.spyOn(listener, 'targets').mockImplementation(
      async (_s, id) =>
        !trace.includes('rejoin') || id !== (fault === 'canary' ? host : spares[0]!.id),
    );
    vi.mocked(Run.prototype.child).mockImplementation(async function (this: Run, id, _name, input) {
      if (input.kind === 'drain') {
        trace.push('drain');
        await t.db.seed(drainKey(t.s.id, host, t.ref.operationId, id), {
          instanceId: host,
          operationId: t.ref.operationId,
          role: 'ingress',
          at: t.now(),
          revision: old.revision,
          startId: old.startId,
          volumeId: old.volumeId,
          gateDigest: 'gate',
          disposition: 'CLEAN_EMPTY',
          ...(fault === 'unconfirmed-drain' ? {} : { journalDigest: 'ledger' }),
        });
        return {
          operationId: t.ref.operationId,
          workId: id,
          phase: 'DRAINED',
          observedRevision: old.revision,
          status: 'SUCCEEDED',
        };
      }
      if (input.kind !== 'update') throw new Blocked('WRONG_CHILD');
      if (!input.rollback) return nested(this, id, input);
      const reserved = await scaling.reservation(this, 'ingress', true);
      expect(reserved.changed).toEqual([host]);
      trace.push('return-' + reserved.changed![0]);
      t.latest.set('ingress', base);
      return {
        operationId: t.ref.operationId,
        workId: id,
        phase: 'UPDATED',
        observedRevision: old.revision,
        status: 'SUCCEEDED',
      };
    });
    const result = await t.invoke();
    expect(t.writes()).toBe(0);
    expect(trace.slice(0, 3)).toEqual(['stage', 'isolate', 'drain']);
    if (fault === 'canary') {
      expect(result, JSON.stringify([result, trace])).toMatchObject({
        status: 'FAILED',
        phase: 'ROLLED_BACK',
      });
      expect(trace.slice(3)).toEqual(['activate', 'rejoin', 'return-' + host]);
      expect((await t.db.get(operation(t.ref, 'REVERSE#ingress'))).value).toMatchObject({
        changed: [host],
        reasonCode: 'CANARY_UNHEALTHY',
      });
    } else {
      expect(result).toMatchObject({
        status: 'BLOCKED',
        reasonCode: fault === 'peer' ? 'TARGET_LOSS' : 'DRAIN_UNVERIFIED',
      });
      expect(trace).not.toContain('return-' + host);
      if (fault === 'unconfirmed-drain') expect(trace).not.toContain('activate');
    }
  },
  30000,
);

it.each(['success', 'canary', 'terminal-alarm', 'lost-drain'] as const)(
  'runs the protected refresh child and parent through %s',
  async (fault) => {
    const t = await scenario('instance-refresh', 'ebs');
    const base = view('ingress', 1);
    const completed = view('ingress', 2);
    completed.members = completed.members.map((m, i) => ({
      ...m,
      id: 'i-' + String(10 + i).padStart(17, '0'),
    }));
    const began = t.now();
    const params = native.refreshRequest(base, completed.template);
    const trace: string[] = [];
    let step = 0,
      started = false;
    let owner: Run | undefined;
    vi.spyOn(native, 'startRefresh').mockImplementation(async (w, fleet, request) => {
      expect(request).toEqual(params);
      owner = w;
      started = true;
      await w.change('test-refresh-id', async () => [
        put(await w.db.get(operation(w.ref, 'REFRESH#' + w.ref.workId)), {
          id: 'test-refresh',
          role: fleet.role,
          request,
        }),
      ]);
      return { id: 'test-refresh', startedAt: began };
    });
    vi.mocked(scaling.stableFleet).mockImplementation((w, role) =>
      w.read('test-stable', async () => t.latest.get(role)!),
    );
    vi.mocked(native.refreshes).mockImplementation(async () =>
      !started
        ? []
        : [
            {
              ...params,
              InstanceRefreshId: 'test-refresh',
              StartTime: new Date(began * 1000),
              ...(step < 3
                ? { Status: 'InProgress' as const }
                : {
                    Status: 'Successful' as const,
                    InstancesToUpdate: 0,
                    EndTime: new Date(t.now() * 1000),
                    PercentageComplete: 100,
                  }),
            },
          ],
    );
    vi.spyOn(scaling, 'liveFleet').mockImplementation(async () => {
      // Parent executions maintain their own lease while a child is baking.
      if (step === 1) {
        for (let i = 0; i < 20; i++) {
          t.advance(15);
          await renew(t.db, owner!.lease('ROLLOUT'), t.now());
        }
      }
      const i = step++;
      const fleet =
        i >= 3
          ? completed
          : { ...base, members: [...base.members.slice(i), ...completed.members.slice(0, i + 1)] };
      t.latest.set('ingress', fleet);
      return fleet;
    });
    vi.spyOn(scaling, 'activities').mockResolvedValue([
      ...base.members.map((m) => ({
        kind: 'terminate',
        instance: m.id,
        id: 'leave-' + m.id,
        state: 'Successful',
        at: began,
      })),
      ...completed.members.map((m) => ({
        kind: 'launch',
        instance: m.id,
        id: 'arrival-' + m.id,
        state: 'Successful',
        at: began,
      })),
    ]);
    vi.spyOn(surge, 'acceptLaunch').mockImplementation((w, m) =>
      w.read('test-grant', async () => {
        trace.push('start-' + m.zone);
        return true;
      }),
    );
    vi.spyOn(verify, 'retired').mockImplementation((w, id) =>
      w.read('test-receipt', async () => {
        if (fault === 'lost-drain') throw new Blocked('RETIREMENT_UNRESOLVED');
        trace.push('drained-' + base.members.find((m) => m.id === id)!.zone);
        return 'receipt';
      }),
    );
    vi.spyOn(listener, 'targets').mockResolvedValue(fault !== 'canary');
    vi.spyOn(verify, 'bake').mockImplementation(async () => {
      trace.push('bake');
      if (fault === 'terminal-alarm') throw new Blocked('RELEASE_ALARM');
    });
    vi.spyOn(native, 'stopRefresh').mockImplementation(async () => {
      trace.push('pause');
    });
    vi.mocked(Run.prototype.child).mockImplementation(async function (this: Run, id, _name, input) {
      if (input.kind !== 'refresh') throw new Blocked('WRONG_CHILD');
      if (!input.rollback) return nested(this, id, input);
      const rollback = await scaling.reservation(this, 'ingress', true);
      expect(rollback.base).toEqual(completed);
      trace.push('compensate');
      t.latest.set('ingress', base);
      return {
        operationId: t.ref.operationId,
        workId: id,
        phase: 'REFRESHED',
        observedRevision: 'r0041',
        status: 'SUCCEEDED',
      };
    });
    const result = await t.invoke();
    expect(t.writes()).toBe(fault === 'success' ? 1 : 0);
    if (fault === 'canary' || fault === 'lost-drain') {
      expect(trace).toEqual(['start-az1', 'pause']);
      expect(result).toMatchObject({
        status: 'BLOCKED',
        reasonCode: fault === 'canary' ? 'CANARY_UNHEALTHY' : 'RETIREMENT_UNRESOLVED',
      });
    } else {
      expect(trace.slice(0, 7)).toEqual([
        'start-az1',
        'drained-az1',
        'start-az2',
        'drained-az2',
        'start-az3',
        'drained-az3',
        'bake',
      ]);
      expect(result, JSON.stringify([trace, result])).toMatchObject(
        fault === 'success'
          ? { status: 'SUCCEEDED', phase: 'PUBLISHED' }
          : { status: 'FAILED', phase: 'ROLLED_BACK' },
      );
      expect(trace.includes('compensate')).toBe(fault === 'terminal-alarm');
    }
  },
  30000,
);

import { initialHook, hookKey } from '../../automation/hooks.js';
it.each(['staggered', 'hook', 'template', 'graph', 'attempt', 'zone', 'state', 'expired'] as const)(
  'resamples a launch while the ASG view catches up with registration (%s)',
  async (fault) => {
    const members = view('ingress', 2).members.slice(0, 2);
    const plan: starts.StartPlan = {
      revision: 'r0042',
      routes: ['main'],
      graphDigest: 'graph',
      schema: 'schema',
    };
    const approvals: string[] = [];
    vi.spyOn(health, 'releaseHealth').mockResolvedValue();
    vi.spyOn(grants, 'approveHost').mockImplementation(async (_w, binding) => {
      approvals.push(binding.id);
    });
    const t = await harness(
      'deployConfiguration',
      {
        kind: 'deploy',
        request: {
          deploymentId: example.id,
          operationId: 'launch-test',
          strategy: 'ssm',
          expectedRevision: 'r0041',
          revision: 'r0042',
          schemaVersion: 1,
        },
      },
      async (w) => {
        const first = members[0]!,
          second = members[1]!;
        const since = w.at - 10;
        await verify.grantLaunch(
          w,
          { ...first, state: 'Pending:Wait' },
          'ingress',
          plan,
          since,
          true,
        );
        const result = await verify.grantLaunch(
          w,
          { ...second, state: fault === 'state' ? 'Pending:Proceed' : 'Pending' },
          'ingress',
          plan,
          since,
          true,
        );
        if (result !== 'waiting' || approvals.length !== 1) throw new Blocked('EARLY_GRANT');
        await verify.grantLaunch(
          w,
          { ...second, state: 'Pending:Wait' },
          'ingress',
          plan,
          since,
          true,
        );
        return w.success('RESAMPLED');
      },
    );
    for (const [i, m] of members.entries()) {
      const selector = {
        deploymentId: example.id,
        role: 'ingress' as const,
        instanceId: m.id,
        transition: 'launch' as const,
      };
      const hook = initialHook(selector, 'worker-' + i, t.now() - 5);
      await t.db.seed(hookKey(selector), {
        ...hook,
        ...(i && fault === 'hook' ? { instanceId: 'other' } : {}),
      });
      await t.seed('ENROLL#' + m.id, {
        instanceId: m.id,
        templateId: m.template,
        templateVersion: i && fault === 'template' ? 1 : 2,
        az: i && fault === 'zone' ? 'unknown' : m.zone,
        graphDigest: i && fault === 'graph' ? 'other' : plan.graphDigest,
        bootId: 'boot-' + i,
        operationId: i && fault === 'attempt' ? 'stale' : hook.attemptId,
        revision: plan.revision,
        phase: 'PREPARED',
        role: 'ebs-ingress',
        units: ['collector'],
        routeGeneration: 7,
        expiresAt: t.now() + (i && fault === 'expired' ? 30 : 300),
      });
    }
    const outcome = await t.invoke();
    if (fault === 'staggered') {
      expect(outcome).toMatchObject({ status: 'SUCCEEDED', phase: 'RESAMPLED' });
      expect(approvals).toEqual(members.map((m) => m.id));
    } else {
      expect(outcome).toMatchObject({ status: 'BLOCKED', reasonCode: 'LAUNCH_NOT_APPROVED' });
      expect(approvals).toEqual([members[0]!.id]);
    }
  },
);

it.each(['ssm', 'instance-refresh'] as const)(
  'disarms the unused ingress override and returns egress after an inter-fleet alarm (%s)',
  async (strategy) => {
    const t = await scenario(strategy, 'msk');
    let alarm = false;
    if (strategy === 'ssm') {
      const original = vi.mocked(surge.arrangeCapacity).getMockImplementation()!;
      vi.mocked(surge.arrangeCapacity).mockImplementation(
        async (w, f, plan, revision, count, reverse) => {
          if (f.role !== 'ingress') return original(w, f, plan, revision, count, reverse);
          const spares = f.members.map((m, i) => ({
            ...m,
            id: 'i-' + String(i + 7).padStart(17, '0'),
          }));
          const view = {
            ...f,
            suspended: ['AZRebalance'],
            members: [...f.members, ...spares],
            desired: 6,
          };
          t.latest.set('ingress', view);
          await surge.saveReservation(w, {
            base: f,
            previous: plan.revision,
            revision,
            spares,
            activities: ['a', 'b', 'c'],
            capacity: 6,
            reservedAt: t.now(),
            suspendedByUs: true,
          });
          return view;
        },
      );
      const invoke = vi.mocked(Run.prototype.child).getMockImplementation()!;
      vi.mocked(Run.prototype.child).mockImplementation(async function (
        this: Run,
        id,
        name,
        input,
        seconds,
      ) {
        if (input.kind === 'update' && input.role === 'ingress' && input.rollback) {
          const row = await scaling.reservation(this, 'ingress', true);
          expect(row.changed).toEqual([]);
          t.latest.set('ingress', row.base);
        }
        return invoke.call(this, id, name, input, seconds);
      });
    }
    vi.mocked(health.releaseHealth).mockImplementation(async (w) => {
      const p = (
        await w.db.get<{ role?: Role; phase: string; overrideEnabled?: boolean }>(key('PENDING'))
      ).value;
      if (
        !alarm &&
        p?.role === 'ingress' &&
        p.overrideEnabled &&
        ['UPDATING', 'REFRESHING'].includes(p.phase)
      ) {
        alarm = true;
        throw new Blocked('RELEASE_ALARM');
      }
    });
    const result = await t.invoke();
    expect(alarm).toBe(true);
    expect(result).toMatchObject({
      status: 'FAILED',
      phase: 'ROLLED_BACK',
      observedRevision: 'r0041',
    });
    expect(t.records.some((r) => r.includes('-ingress-r0042-'))).toBe(false);
    expect(t.records.filter((r) => r.includes('Collectors-egress-r'))).toEqual([
      expect.stringContaining('-egress-r0042-01-maina-mainb'),
      expect.stringContaining('-egress-r0041-10-mainb-maina'),
    ]);
    expect((await t.db.get(key('PENDING'))).value).toBeUndefined();
    expect((await t.db.get(key('ROUTES'))).value).toEqual({
      ingress: ['main', 'a'],
      allowed: ['main', 'a'],
      phase: 'OPEN',
      routeGeneration: 9,
    });
    expect(t.latest.get('ingress')).toEqual(view('ingress', 1));
    expect(t.latest.get('egress')).toEqual(view('egress', 1));
    expect(t.writes()).toBe(0);
  },
);

it.each(['grant', 'effect'] as const)(
  'does not reverse an armed ingress generation with an unsettled %s',
  async (fault) => {
    const t = await scenario('instance-refresh', 'msk');
    vi.mocked(health.releaseHealth).mockImplementation(async (w) => {
      const p = (await w.db.get<{ role?: Role; phase: string }>(key('PENDING'))).value;
      if (p?.role !== 'ingress' || p.phase !== 'REFRESHING') return;
      if (fault === 'grant') await t.seed('PENDING', { ...p, granted: ['other'] });
      else
        await t.seed('LOCK#ROLLOUT', {
          ...(await w.db.get<object>(key('LOCK#ROLLOUT'))).value,
          outstanding: ['unverified'],
        });
      throw new Blocked('RELEASE_ALARM');
    });
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.records.some((r) => r.includes('Collectors-egress-r0041-'))).toBe(false);
    expect(t.writes()).toBe(0);
    expect((await t.db.get(key('PENDING'))).value).toMatchObject({ grantsState: 'BLOCKED' });
  },
);

type Incident =
  | 'retry'
  | 'pressure'
  | 'also-main'
  | 'other-route'
  | 'unattributed'
  | 'unrelated'
  | 'telemetry-gap'
  | 'missing'
  | 'wrong-window'
  | 'pressure-on-peer'
  | 'full'
  | 'retention'
  | 'alarm-drift';
function alarmService(
  t: Awaited<ReturnType<typeof scenario>>,
  destination: 'a' | 'b',
  incident: Incident,
  candidateOnly = false,
) {
  const topic = 'arn:aws:sns:' + t.s.region + ':' + t.s.account + ':example';
  vi.stubEnv('ALARM_TOPIC_ARN', topic);
  vi.mocked(health.releaseHealth).mockRestore();
  // Exercise the actual inherited lease and child authorization. Only the
  // physical host transition is simulated by the scenario's fleet double.
  const switchHosts = vi.mocked(Run.prototype.child).getMockImplementation()!;
  vi.mocked(Run.prototype.child).mockImplementation(async function (
    this: Run,
    id,
    name,
    input,
    seconds,
  ) {
    if (input.kind !== 'refresh' && input.kind !== 'update') throw new Blocked('WRONG_CHILD');
    return nested(this, id, input, async (child) => {
      await health.releaseHealth(child);
      return switchHosts.call(this, id, name, input, seconds);
    });
  });
  const pressure = ['pressure', 'pressure-on-peer', 'full'].includes(incident);
  const fault = incident === 'other-route' ? (destination === 'a' ? 'b' : 'a') : destination;
  return promiseCommands(CloudWatchClient.prototype).mockImplementation(async (cmd) => {
    if (cmd instanceof DescribeAlarmsCommand) {
      const failing = !candidateOnly || t.records.some((r) => r.startsWith('check-final-'));
      return {
        MetricAlarms: cmd.input.AlarmNames!.map((name) => {
          const retry = name.endsWith('-DeliveryRetry');
          const queue = name.endsWith('-Queues85');
          const active =
            (retry && !pressure) ||
            (queue && pressure) ||
            (incident === 'unrelated' && name.endsWith('-HookIncidents'));
          return {
            AlarmName: name,
            AlarmArn: 'arn:aws:cloudwatch:' + t.s.region + ':' + t.s.account + ':alarm:' + name,
            StateValue: failing && active ? 'ALARM' : 'OK',
            ActionsEnabled: true,
            AlarmActions: [topic],
            Namespace: 'Otel/Collector',
            Dimensions: [{ Name: 'DeploymentId', Value: t.s.id }],
            MetricName: retry ? 'RetryableDeliveryErrors' : 'QueueUtilizationPercent',
            Statistic: retry ? 'Sum' : 'Maximum',
            Threshold: incident === 'alarm-drift' ? 42 : retry ? 1 : 85,
            Period: 60,
            EvaluationPeriods: retry ? 3 : 1,
            DatapointsToAlarm: retry ? 3 : 1,
            TreatMissingData: 'notBreaching',
            ComparisonOperator: 'GreaterThanOrEqualToThreshold',
          };
        }),
      };
    }
    if (!(cmd instanceof GetMetricDataCommand)) throw new Error('unexpected monitoring request');
    const end = cmd.input.EndTime!.getTime();
    expect(end % 60000).toBe(0);
    expect(cmd.input.StartTime!.getTime()).toBe(end - 180000);
    return {
      MetricDataResults: cmd.input.MetricDataQueries!.map(({ Id, MetricStat }) => {
        const metric = MetricStat!.Metric!;
        const name = metric.MetricName!;
        const labels = Object.fromEntries(metric.Dimensions!.map((d) => [d.Name, d.Value]));
        const route = labels.Destination;
        expect(metric.Namespace).toBe('Otel/Collector');
        expect(labels.DeploymentId).toBe(t.s.id);
        if (route) expect(labels.Role).toBe(t.s.mode === 'ebs' ? 'ebs-ingress' : 'msk-egress');
        let value = 0;
        if (name === 'RetryableDeliveryErrors' && !pressure)
          value = !route ? (incident === 'unattributed' ? 7 : 6) : route === fault ? 6 : 0;
        if (name === 'QueueUtilizationPercent')
          value = pressure && (!route || route === fault) ? (incident === 'full' ? 100 : 91) : 3;
        if (name === 'PressuredQueues' && pressure)
          value = !route ? (incident === 'pressure-on-peer' ? 2 : 1) : route === fault ? 1 : 0;
        if (name === 'CriticalDeliveryErrors' && incident === 'also-main') value = 1;
        if (name === 'BrokerRetentionUnknown' && incident === 'retention') value = 1;
        if (name === 'ObservabilityGaps' && incident === 'telemetry-gap') value = 1;
        return {
          Id,
          StatusCode: incident === 'missing' && route === 'main' ? 'PartialData' : 'Complete',
          Timestamps: [1, 2, incident === 'wrong-window' ? 4 : 3].map(
            (n) => new Date(end - n * 60000),
          ),
          Values: [value, value, value],
        };
      }),
    };
  });
}

for (const strategy of ['ssm', 'instance-refresh'] as const) {
  for (const mode of ['ebs', 'msk'] as const) {
    it.each(['a', 'b'] as const)(
      'allows only the failing route %s to retire via ' + strategy + ' in ' + mode,
      async (route) => {
        const t = await scenario(strategy, mode, route === 'a' ? 'disable-a' : 'disable-b');
        alarmService(t, route, 'retry');
        expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'PUBLISHED' });
        expect(t.writes()).toBe(1);
        expect((await t.db.get(key('PENDING'))).value).toBeUndefined();
        const allowed = ['main', route === 'a' ? 'b' : 'a'];
        if (mode === 'msk') {
          const first = t.records.find((r) => r.startsWith('progress-'));
          expect(first).toBe('progress-' + allowed.join(''));
          expect(t.records).toContain('positions-6-' + route);
        }
        expect((await t.db.get(key('ROUTES'))).value).toMatchObject({ allowed, ingress: allowed });
      },
    );
    it(
      'restores only the recorded predecessor for a persistent candidate-only alert via ' +
        strategy +
        ' in ' +
        mode,
      async () => {
        const t = await scenario(strategy, mode);
        alarmService(t, 'b', 'retry', true);
        const waits = vi.spyOn(Run.prototype, 'wait').mockResolvedValue();
        expect(await t.invoke()).toMatchObject({
          status: 'FAILED',
          phase: 'ROLLED_BACK',
          observedRevision: 'r0041',
        });
        expect(waits).not.toHaveBeenCalled();
        expect(t.writes()).toBe(0);
        expect(t.live()?.release.candidate.revision).toBe('r0041');
        expect(t.records.some((r) => r.includes('Collectors-ingress-r0041-'))).toBe(true);
        expect((await t.db.get(key('PENDING'))).value).toBeUndefined();
        expect((await t.db.get(operation(t.ref, 'RETURN_APPROVAL'))).value).toMatchObject({
          base: { manifest: ref('r0041'), version: 4 },
          candidate: ref('r0042'),
          generation: 1,
        });
      },
    );
  }
  it('checks concurrent EBS pressure when disabling with ' + strategy, async () => {
    const t = await scenario(strategy, 'ebs', 'disable-b');
    alarmService(t, 'b', 'pressure');
    expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'PUBLISHED' });
  });
}

it.each([
  'also-main',
  'other-route',
  'unattributed',
  'unrelated',
  'telemetry-gap',
  'missing',
  'wrong-window',
  'pressure-on-peer',
  'full',
  'retention',
  'alarm-drift',
] as const)('keeps preflight read-only for %s', async (incident) => {
  const t = await scenario('ssm', incident === 'retention' ? 'msk' : 'ebs', 'disable-a');
  alarmService(t, 'a', incident);
  expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
  expect(t.writes()).toBe(0);
  expect(t.records.some((r) => r.includes('Collectors-') || r.startsWith('reserve-'))).toBe(false);
  expect((await t.db.get(key('PENDING'))).value).toBeUndefined();
  expect((await t.db.get(key('LOCK#ROLLOUT'))).value).toEqual({ generation: 1 });
});

it.each(['unrelated', 'other-route', 'missing', 'also-main'] as const)(
  'holds automatic compensation for %s while the candidate is live',
  async (incident) => {
    const t = await scenario('instance-refresh', 'msk');
    alarmService(t, 'b', incident, true);
    vi.spyOn(Run.prototype, 'wait').mockResolvedValue();
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED' });
    expect(t.records.some((r) => r.includes('Collectors-') && r.includes('-r0041-'))).toBe(false);
    expect((await t.db.get(key('PENDING'))).value).toMatchObject({ grantsState: 'BLOCKED' });
    expect(t.writes()).toBe(0);
  },
);

it.each([
  'healthy',
  'queue-full',
  'also-main',
  'coverage-gap',
  'wrong-writer',
  'missing-signal',
  'no-persistence',
] as const)(
  'confirms active WAL coverage before authorizing a removal under pressure (%s)',
  async (fault) => {
    const real = verify.convergence;
    const t = await scenario('ssm', 'ebs', 'disable-a');
    alarmService(t, 'a', 'pressure');
    const mock = vi.mocked(verify.convergence).getMockImplementation()!;
    vi.mocked(verify.convergence).mockImplementation((...args) =>
      args[3] === 'preflight-ingress' ? real(...args) : mock(...args),
    );
    vi.spyOn(scaling, 'liveFleet').mockImplementation(async () => t.latest.get('ingress')!);
    vi.spyOn(listener, 'targets').mockResolvedValue(true);
    const routes = ['main', 'a', 'b'] as const;
    const signals = ['traces', 'metrics', 'logs'] as const;
    const queues = routes.flatMap((destination) =>
      signals.map((signal) => ({
        destination,
        signal,
        failures: 0,
        inFlight: destination === 'a' ? 1 : 0,
        capacityBytes: 100,
        pendingBytes:
          destination === 'a'
            ? fault === 'queue-full'
              ? 100
              : 91
            : destination === 'main' && fault === 'also-main'
              ? 89
              : 0,
      })),
    );
    const hosts = new Map<string, HostInspection>();
    for (const m of t.latest.get('ingress')!.members) {
      const volumeId = 'vol-' + m.id.slice(2),
        startId = 'start-' + m.id,
        bootId = 'boot-' + m.id;
      const slot = { instanceId: m.id, startId, unit: 'collector', state: 'RUNNING' } as const;
      const writer = {
        ...slot,
        routeGeneration: 5,
        bootId,
        revision: 'r0041',
        routes,
        graphDigest: 'r0041',
        volumeId,
        queueGeneration: 1,
        filesystemUuid: 'uuid',
        markerVerdict: 'PASS',
        schemaDigest: 'schema',
        invocationId: 'invocation',
        processStart: '1',
      };
      const mount = {
        volumeId,
        bootId,
        filesystemUuid: 'uuid',
        writable: true,
        mountId: 1,
        majorMinor: '259:1',
        serial: volumeId.slice(4),
        device: '/dev/nvme1n1',
        uid: 987,
        gid: 987,
        mode: 448,
        volumeGeneration: 1,
        freeBytes: 1000,
      };
      await t.seed('SLOT#' + m.id + '#collector', slot);
      await t.seed('START#' + m.id + '#' + startId, writer);
      await t.seed('ENROLL#' + m.id, {
        instanceId: m.id,
        phase: 'REGISTERED',
        starts: { collector: startId },
        revision: 'r0041',
        bootId,
        role: 'ebs-ingress',
        az: m.zone,
        templateId: m.template,
        templateVersion: m.version,
      });
      await t.seed('WAL#' + volumeId, {
        ...writer,
        uuid: 'uuid',
        owner: m.id,
        mount,
        disposition: 'OPEN',
      });
      hosts.set(m.id, {
        bootId,
        sampledAt: t.now(),
        mount,
        admission: true,
        collector: {
          state: 'RUNNING',
          ready: true,
          installedRevision: 'r0041',
          runningRevision: 'r0041',
          runningGraphDigest: 'r0041',
          runningRoutes: routes,
          invocationId: writer.invocationId,
          processStart: writer.processStart,
          startId,
          slot,
        },
        forwarder: { state: 'ABSENT', queuedJob: false, listeners: [], slot: null },
        drain: { queues, accepted: 10, refused: 0, activeConnections: 3, uptime: 200 },
      });
    }
    vi.spyOn(commands, 'inspect').mockImplementation(async (_w, id) => hosts.get(id)!);
    const journal = vi.spyOn(aws, 'invokeControl').mockImplementation(async (_s, name, input) => {
      const query = coverageRequest.parse(input);
      if (name !== 'readJournal') throw new Error('unexpected query');
      expect((await t.db.get(key('PENDING'))).value).toBeUndefined();
      expect(query).toMatchObject({
        queueGeneration: 1,
        sourceVolumeId: query.volumeId,
        startId: 'start-i-' + query.volumeId.slice(4),
        operationId: t.ref.operationId,
      });
      return {
        ...query,
        startId: fault === 'wrong-writer' ? 'different' : query.startId,
        writerFenced: false,
        complete: true,
        gaps: 0,
        permanent: 0,
        unknown: 0,
        uncovered: fault === 'coverage-gap' ? 1 : 0,
        through: '10',
        digest: 'c'.repeat(64),
        observedAt: t.now(),
        queues: queues
          .slice(fault === 'missing-signal' ? 1 : 0)
          .map(({ destination, signal, inFlight }) => ({
            route: destination,
            signal,
            dispatchedCalls: fault === 'no-persistence' ? 0 : inFlight,
            persistedItems: fault === 'no-persistence' ? '0' : String(inFlight),
            itemDigest: 'd'.repeat(64),
          })),
      };
    });
    const result = await t.invoke();
    if (fault === 'healthy') {
      expect(result, JSON.stringify([result, t.records])).toMatchObject({ phase: 'PUBLISHED' });
      expect(journal).toHaveBeenCalledTimes(3);
    } else {
      expect(result).toMatchObject({ status: 'BLOCKED' });
      expect(t.records.some((r) => r.startsWith('reserve-'))).toBe(false);
      expect(t.writes()).toBe(0);
    }
    expect((await t.db.get(key('PENDING'))).value).toBeUndefined();
    expect((await t.db.get(key('LOCK#ROLLOUT'))).value).toEqual({ generation: 1 });
  },
);

it.each(['credentials', 'destination', 'unbound-return'] as const)(
  'cannot combine an active alarm exception with %s drift',
  async (fault) => {
    const returning = fault === 'unbound-return';
    const t = await scenario('ssm', 'ebs', returning ? undefined : 'disable-a');
    if (returning) {
      await t.db.seed(operation(t.ref, 'RETURN_APPROVAL'), {
        base: { manifest: ref('r0041'), version: 4 },
        candidate: ref('r0042'),
        generation: 1,
      });
    } else {
      const id = releaseKey(t.s.id, 'r0042');
      const release = (await t.db.get<admission.Release>(id)).value!;
      if (fault === 'credentials') release.credentialVersions.b = 'changed';
      else release.destinations.main = 'changed';
      await t.db.seed(id, release);
    }
    alarmService(t, returning ? 'b' : 'a', 'retry');
    expect(await t.invoke()).toMatchObject({ status: 'BLOCKED', reasonCode: 'RELEASE_ALARM' });
    expect((await t.db.get(key('PENDING'))).value).toBeUndefined();
    expect(t.records.some((r) => r.startsWith('reserve-'))).toBe(false);
    expect(t.writes()).toBe(0);
  },
);
