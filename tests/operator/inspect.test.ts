import { describe, expect, it, vi } from 'vitest';
import { nameFor, operation, operationKey, workKey } from '../../automation/contracts.js';
import { reference } from '../../automation/dispatch.js';
import type { Key, Store } from '../../automation/store.js';
import { status, workflow, type Evidence } from '../../tools/operator/inspect.js';

const scope = { account: '111122223333', region: 'ap-southeast-2', deploymentId: 'example' };
const host = 'i-0123456789abcdef0',
  volume = 'vol-0123456789abcdef0',
  id = 'deploy-0043',
  secret = 'private-detail';
const ref = reference({ ...scope, operationId: id });
const prefix = 'arn:aws:elasticloadbalancing:ap-southeast-2:111122223333:targetgroup/';
const targets = [prefix + 'grpc/0123456789abcdef', prefix + 'http/1123456789abcdef'];
const arn =
  'arn:aws:lambda:ap-southeast-2:111122223333:function:otel-example-deployConfiguration:live';
const executionName = nameFor(scope, 'deployConfiguration', ref);
const executionArn = arn.replace(/:live$/, ':3') + '/durable-execution/' + executionName + '/run1';
const active = {
  revision: 'r0042',
  manifestKey: 'releases/r0042/manifest.json',
  versionId: 'file',
  sha256: 'a'.repeat(64),
};
const inventory = {
  id: 'example',
  mode: 'ebs',
  phase: 'serving',
  partition: 'aws',
  region: scope.region,
  account: scope.account,
  fleets: {
    ingress: { group: 'otel-example-ingress', templateId: 'lt-0123456789abcdef0', version: 3 },
  },
  targetGroups: targets,
  digest: 'b'.repeat(64),
};
function fixture() {
  const rows: { key: Key; value: object }[] = [];
  const add = (sk: string, value: object, pk = 'DEPLOY#example') =>
    rows.push({ key: { pk, sk }, value });
  add('INVENTORY', inventory);
  add('ROUTES', { routeGeneration: 1, phase: 'OPEN', allowed: ['main', 'a'], ingress: ['main'] });
  add('REV#r0042', { candidate: active, credentialVersions: secret }, 'RELEASE#example');
  add('WAL#' + volume, {
    volumeId: volume,
    owner: host,
    az: 'ap-southeast-2a',
    disposition: 'PARKED',
    parked: ['a'],
    revision: 'r0042',
  });
  const slot = { instanceId: host, startId: 'start1', unit: 'collector', state: 'RUNNING' };
  add('SLOT#' + host + '#collector', slot);
  add('START#' + host + '#start1', {
    ...slot,
    operationId: id,
    revision: 'r0043',
    routes: ['main'],
    challenge: secret,
  });
  rows.push({
    key: operationKey(ref),
    value: {
      ...ref,
      phase: 'RUNNING',
      request: secret,
      updatedAt: 10,
      startedAt: 5,
      deadline: 100,
    },
  });
  rows.push({
    key: workKey(ref),
    value: {
      ...ref,
      executionName,
      executionArn,
      functionArn: arn,
      workflow: 'deployConfiguration',
      phase: 'RUNNING',
      deadline: 100,
      updatedAt: 10,
      input: { kind: 'deploy' },
      payload: secret,
    },
  });
  rows.push({
    key: operation(ref, 'ACTION#action-1'),
    value: {
      operationId: id,
      workId: 'root',
      attempt: 1,
      actionId: 'action-1',
      phase: 'OBSERVING',
      verb: 'ssm-inspect',
      serviceId: '01234567-1234-4abc-8def-0123456789ab',
      createdAt: 5,
      expiresAt: 100,
      parameters: secret,
      result: secret,
    },
  });
  const db: Pick<Store, 'get' | 'list'> = {
    async get<T>(key: Key) {
      return {
        key,
        stamp: null,
        value: rows.find((row) => row.key.pk === key.pk && row.key.sk === key.sk)?.value as
          T | undefined,
      };
    },
    async list<T>(pk: string, sk: string) {
      return rows
        .filter((row) => row.key.pk === pk && String(row.key.sk).startsWith(sk))
        .map((row) => ({ ...row, stamp: null, value: row.value as T }));
    },
  };
  const api: Evidence = {
    db,
    alarms: async () => [
      {
        AlarmName: 'otel-example-growth',
        StateValue: 'ALARM',
        ActionsEnabled: true,
        StateReason: secret,
      },
    ],
    active: async () => active,
    execution: vi.fn(async () => 'RUNNING'),
    fleet: async (group: string) => ({
      AutoScalingGroupName: group,
      LaunchTemplate: { LaunchTemplateId: inventory.fleets.ingress.templateId, Version: '3' },
      TargetGroupARNs: targets,
      DesiredCapacity: 1,
      MinSize: 1,
      MaxSize: 4,
      Instances: [
        {
          InstanceId: host,
          LifecycleState: 'InService',
          AvailabilityZone: 'ap-southeast-2a',
          HealthStatus: 'Healthy',
          LaunchTemplate: { LaunchTemplateId: inventory.fleets.ingress.templateId, Version: '3' },
        },
      ],
    }),
    targets: async (arn) => [
      {
        Target: { Id: host, Port: arn === targets[0] ? 4317 : 4318 },
        TargetHealth: { State: 'healthy', Description: secret },
      },
    ],
    volumes: async () => ({
      volumes: [
        {
          VolumeId: volume,
          AvailabilityZone: 'ap-southeast-2a',
          State: 'available',
          Encrypted: true,
          Size: 512,
          Tags: [{ Key: 'DeploymentId', Value: 'example' }],
          Attachments: [],
        },
      ],
      modifications: [],
    }),
  };
  return { rows, api };
}
describe('bounded read-only diagnostics', () => {
  it('resolves active against the registry, compares recorded and actual identities, and strips payloads', async () => {
    const { api } = fixture();
    const response = await status(scope, api);
    expect(response.dashboardUrl).toBe(
      'https://console.aws.amazon.com/cloudwatch/home?region=ap-southeast-2#dashboards:name=otel-example-operations',
    );
    expect(response.active?.revision).toBe('r0042');
    expect(response.starts[0]?.revision).toBe('r0043');
    expect(response.wal[0]?.disposition).toBe('PARKED');
    expect(response.alarms?.[0]?.StateValue).toBe('ALARM');
    expect(response.gaps).toEqual(['MIXED_REVISIONS']);
    expect(JSON.stringify(response)).not.toContain(secret);
  });
  it('refuses unbound target groups and identifies stale templates, ports and disk ownership', async () => {
    const { api } = fixture();
    const originalFleet = api.fleet;
    const originalVolumes = api.volumes;
    const read = vi.fn(api.targets);
    api.targets = read;
    api.fleet = async (group) => ({
      ...((await originalFleet(group)) as object),
      TargetGroupARNs: [targets[0]],
    });
    const scopeError = await status(scope, api);
    expect(scopeError.gaps).toEqual(
      expect.arrayContaining(['FLEET_UNAVAILABLE', 'TARGETS_UNAVAILABLE']),
    );
    expect(read).not.toHaveBeenCalled();
    api.fleet = async (group) => ({
      ...((await originalFleet(group)) as object),
      LaunchTemplate: { LaunchTemplateId: inventory.fleets.ingress.templateId, Version: '2' },
    });
    api.targets = async () => [
      { Target: { Id: 'i-11111111111111111', Port: 4318 }, TargetHealth: { State: 'healthy' } },
    ];
    api.volumes = async (ids) => {
      const result = (await originalVolumes(ids)) as { volumes: object[] };
      return {
        ...result,
        volumes: result.volumes.map((v) => ({
          ...v,
          Attachments: [
            {
              InstanceId: 'i-11111111111111111',
              State: 'attached',
              DeleteOnTermination: false,
            },
          ],
        })),
      };
    };
    const report = await status(scope, api);
    expect(report.gaps).toEqual(
      expect.arrayContaining([
        'TEMPLATE_DRIFT',
        'TARGET_DRIFT',
        'TARGET_NOT_HEALTHY',
        'TARGET_PORT_MISSING',
        'VOLUME_DRIFT',
      ]),
    );
  });
  it.each([true, false])(
    'binds drain and exit receipts independently for hook=%s',
    async (hook) => {
      const { rows, api } = fixture();
      const drain = reference(ref, hook ? 'root' : 'drain-0042');
      const name = nameFor(scope, 'drainCollector', drain);
      const source = rows.find((row) => String(row.key.sk).startsWith('WORK#'))!;
      const job = {
        key: workKey(drain),
        value: {
          ...source.value,
          ...drain,
          workflow: 'drainCollector',
          executionName: name,
          functionArn: arn.replace('deployConfiguration', 'drainCollector'),
          executionArn: executionArn
            .replace('deployConfiguration', 'drainCollector')
            .replace(executionName, name),
          input: {
            kind: 'drain',
            instanceId: host,
            role: 'ingress',
            ...(hook && { hookAttempt: id }),
          },
        },
      };
      if (hook) rows.splice(rows.indexOf(source), 1);
      rows.push(job);
      const key = {
        pk: 'DEPLOY#example',
        sk: 'DRAIN#' + host + '#' + id + (hook ? '' : '#' + drain.workId),
      };
      const facts = {
        instanceId: host,
        role: 'ingress',
        operationId: id,
        startId: 'start1',
        at: 110,
        revision: 'r0042',
        gateDigest: 'a'.repeat(64),
        disposition: 'CLEAN_EMPTY',
        volumeId: volume,
      };
      rows.push({ key, value: facts });
      const exit = {
        operationId: id,
        startId: 'start1',
        gateDigest: facts.gateDigest,
        at: 100,
        digest: 'b'.repeat(64),
      };
      rows.push({ key: { pk: key.pk, sk: 'EXIT#' + host + '#start1' }, value: exit });
      const report = await workflow(scope, id, api);
      expect(report.work.find((row) => row.workId === drain.workId)?.evidence).toEqual({
        drain: facts,
        exit,
      });
      Object.assign(exit, { gateDigest: 'c'.repeat(64) });
      expect((await workflow(scope, id, api)).gaps).toContain('DRAIN_UNVERIFIED');
    },
  );
  it('blocks cross-account rows, contradictory pointers, missing observations and stale slots', async () => {
    const { rows, api } = fixture();
    api.active = async () => ({ ...active, versionId: 'changed' });
    api.fleet = async () => {
      throw new Error(secret);
    };
    rows.splice(
      rows.findIndex((row) => String(row.key.sk).startsWith('START#')),
      1,
    );
    const summary = await status(scope, api);
    expect(summary.gaps).toEqual(
      expect.arrayContaining(['ACTIVE_UNVERIFIED', 'FLEET_UNAVAILABLE', 'START_UNRESOLVED']),
    );
    expect(JSON.stringify(summary)).not.toContain(secret);
    await expect(status({ ...scope, account: '999900001111' }, api)).rejects.toThrow();
  });
  it('checks durable ARN before any service call, reports uncertain actions and never returns input or output', async () => {
    const { api, rows } = fixture();
    const result = await workflow(scope, id, api);
    expect(api.execution).toHaveBeenCalledExactlyOnceWith(executionArn, {
      functionArn: arn,
      executionName,
    });
    expect(result.work[0]?.service).toBe('RUNNING');
    expect(result.actions[0]?.phase).toBe('OBSERVING');
    expect(result.actions[0]?.commandId).toBe('01234567-1234-4abc-8def-0123456789ab');
    expect(JSON.stringify(result)).not.toContain(secret);
    Object.assign(rows.find((row) => String(row.key.sk).startsWith('WORK#'))!.value, {
      executionArn: executionArn.replace('example', 'other'),
    });
    await expect(workflow(scope, id, api)).rejects.toThrow();
    expect(api.execution).toHaveBeenCalledTimes(1);
  });
});
it('reports a verified disposal separately from the failed drain without exposing raw hook data', async () => {
  const { rows, api } = fixture();
  const work = rows.find((r) => String(r.key.sk).startsWith('WORK#'))!;
  const name = nameFor(scope, 'drainCollector', ref);
  const disposal = { approvalId: 'approved', priorAttemptId: 'failed' };
  Object.assign(work.value, {
    workflow: 'drainCollector',
    executionName: name,
    functionArn: arn.replace('deployConfiguration', 'drainCollector'),
    executionArn: executionArn
      .replace('deployConfiguration', 'drainCollector')
      .replace(executionName, name),
    phase: 'SUCCEEDED',
    input: { kind: 'drain', role: 'ingress', instanceId: host, hookAttempt: id, disposal },
  });
  api.execution = async () => 'SUCCEEDED';
  const receipt = {
    ...disposal,
    instanceId: host,
    role: 'ingress',
    operationId: id,
    phase: 'DISPOSED',
    activityId: 'activity-one',
    desiredCapacity: 3,
    disposedAt: 190,
  };
  const hook = {
    attemptId: id,
    instanceId: host,
    transition: 'terminate',
    role: 'ingress',
    disposalOf: 'failed',
    phase: 'ACKNOWLEDGED',
    decision: 'CONTINUE',
    verified: true,
    token: secret,
  };
  rows.push(
    { key: { pk: 'DEPLOY#example', sk: 'DISPOSAL#' + host }, value: receipt },
    { key: { pk: 'DEPLOY#example', sk: 'HOOK#' + host + '#terminate' }, value: hook },
  );
  const report = await workflow(scope, id, api);
  expect(report.work[0]?.evidence).toEqual({ disposal: receipt });
  expect(JSON.stringify(report)).not.toContain(secret);
  hook.verified = false;
  expect((await workflow(scope, id, api)).gaps).toContain('DISPOSAL_UNVERIFIED');
});
