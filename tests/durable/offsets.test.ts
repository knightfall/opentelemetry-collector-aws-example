import { LocalDurableTestRunner } from '@aws/durable-execution-sdk-js-testing';
import { GetObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { afterAll, afterEach, beforeAll, expect, it, vi } from 'vitest';
import * as aws from '../../automation/aws.js';
import type { Installed } from '../../automation/configureInventory.js';
import { deployment, hash, operation, type DeploymentRequest } from '../../automation/contracts.js';
import type { GroupRow } from '../../automation/dispositions.js';
import { advance, sealed, withRole } from '../../automation/fences.js';
import { brokerSweep } from '../../automation/monitor-broker.js';
import { put } from '../../automation/store.js';
import { groupIds } from '../../lib/msk-groups.js';
import { planRevision } from '../../lib/releases/promote.js';
import { initialize, authorizeSeed } from '../../automation/initializeOffsets.js';
import { groupRequest, initialRequest, type KafkaSample } from '../../automation/kafka.js';
import { reconcilePositions, seedGroups } from '../../automation/offsets.js';
import { promiseCommands } from '../fixtures/commands.js';
import { example, harness } from './harness.js';

beforeAll(() => LocalDurableTestRunner.setupTestEnvironment({ skipTime: true }));
afterAll(() => LocalDurableTestRunner.teardownTestEnvironment());
afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});

const request: DeploymentRequest = {
  schemaVersion: 1,
  operationId: 'test-release',
  deploymentId: example.id,
  revision: 'r0001',
  strategy: 'bootstrap',
  expectedRevision: null,
};
const policy = { phase: 'OPEN', routeGeneration: 1, ingress: ['main'], allowed: ['main'] } as const;

it.each([
  { main: 'primary' },
  { main: 'primary', a: 'tenant-a' },
  { main: 'primary', b: 'tenant-b' },
  { main: 'primary', a: 'tenant-a', b: 'tenant-b' },
])('seeds, reads back and freezes just the installed group set %j', async (mskDestinations) => {
  const scope = { ...example, mode: 'msk' as const };
  const clusterArn = 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/otel-example/00000001';
  const inventory = {
    ...scope,
    clusterArn,
    mskDestinations,
    buffer: { durability: 'msk', partitions: 2 },
  } as Installed;
  const groups = Object.keys(mskDestinations).flatMap((role) =>
    ['metrics', 'logs', 'traces'].map((signal) => ({
      group: [scope.id, role, signal].join('.'),
      topicId: 'id-' + signal,
      partitions: [
        { partition: 0, start: '0' },
        { partition: 1, start: '5' },
      ],
    })),
  );
  const data = Buffer.from(
    JSON.stringify({
      schemaVersion: 1,
      deploymentId: scope.id,
      account: scope.account,
      region: scope.region,
      clusterArn,
      revision: request.revision,
      expiresAt: 1700003600,
      groups,
    }),
  );
  const proof = { key: 'approvals/offsets/first.json', versionId: 'version-1', sha256: hash(data) };
  const t = await harness(
    'deployConfiguration',
    { kind: 'deploy', request },
    async (w) => {
      await w.lock('ROLLOUT', 'bootstrap');
      await seedGroups(w, inventory, request, proof, 1, ['main']);
      await reconcilePositions(w, inventory, policy, [], false);
      await w.unlockAll();
      return w.success('BASELINE');
    },
    scope,
  );
  await t.seed('PENDING', {
    operationId: request.operationId,
    strategy: 'bootstrap',
    expectedRevision: null,
    generation: 1,
    grantGeneration: 1,
    grantsState: 'OPEN',
    overrideEnabled: false,
  });
  await t.seed('ROUTES', policy);
  vi.spyOn(aws, 'clock').mockImplementation(t.now);
  vi.stubEnv('ARTIFACT_BUCKET', 'synthetic-bucket');
  promiseCommands(S3Client.prototype).mockImplementation(async (command) => {
    if (
      !(command instanceof GetObjectCommand) ||
      command.input.Key !== proof.key ||
      command.input.VersionId !== proof.versionId
    )
      throw new Error('Unexpected object');
    return {
      VersionId: proof.versionId,
      Body: { transformToByteArray: async () => data },
      ContentLength: data.length,
      ServerSideEncryption: 'aws:kms',
    };
  });
  const initialized: string[] = [],
    observed: string[] = [];
  function sample(group: string): KafkaSample {
    const approved = groups.find((g) => g.group === group);
    if (!approved) throw new Error('Unexpected group');
    const ready = initialized.includes(group);
    return {
      deploymentId: scope.id,
      clusterArn,
      group,
      topicId: approved.topicId,
      topic: scope.id + '.' + group.split('.')[2],
      observedAt: t.now(),
      members: [],
      state: ready ? 'Empty' : 'Dead',
      partitions: approved.partitions.map(({ partition, start }) => ({
        partition,
        logStartOffset: start,
        logEndOffset: partition === 0 ? '3' : start,
        committedNextOffset: ready ? start : null,
      })),
    };
  }
  vi.spyOn(aws, 'invokeControl').mockImplementation(async (_, name, input) => {
    if (name === 'observeKafka') {
      const { group } = groupRequest.parse(input);
      observed.push(group);
      return sample(group);
    }
    if (name !== 'initializeOffsets') throw new Error('Unexpected control call');
    const seed = initialRequest.parse(input);
    await authorizeSeed(t.db, seed, t.now());
    return initialize(sample(seed.group), seed, async ({ groupId }) => {
      initialized.push(groupId);
    });
  });
  expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'BASELINE' });
  expect(initialized).toEqual(groups.map((g) => g.group));
  expect(observed).toEqual(
    groups
      .flatMap(({ group }) => [group, group])
      .concat(groups.flatMap(({ group }) => [group, group])),
  );
  const rows = await t.db.list<GroupRow>('DEPLOY#' + scope.id, 'GROUP#');
  expect(rows).toHaveLength(2 * groups.length);
  for (const g of groups)
    for (const { partition, start } of g.partitions) {
      expect(
        rows.find((r) => r.value.group === g.group && r.value.partition === partition)?.value,
      ).toMatchObject({
        established: true,
        routeGeneration: 1,
        expectedNextOffset: start,
        frozen: !g.group.includes('.main.'),
      });
    }
  expect((await t.db.get(deployment(scope.id, 'BROKER_BASELINE'))).value).toMatchObject({
    routeGeneration: 1,
  });
});

it.each([
  'enable',
  'enable-after-close',
  'enable-unused',
  'enable-unused-conflict',
  'enable-unused-after-ingress',
  'enable-unused-advanced',
  'reverse-after-ingress',
  'reverse-before-freeze',
  'reverse-after-freeze',
  'unproved-stop',
  'wrong-rollback',
])(
  'checks the first seal through %s, broker reconciliation and repeated lease renewal',
  async (change) => {
    const scope = { ...example, mode: 'msk' as const };
    const clusterArn = 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/otel-example/00000001';
    const inventory = {
      ...scope,
      phase: 'serving',
      digest: 'installed',
      clusterArn,
      mskDestinations: { main: 'primary', a: 'tenant-a' },
      buffer: { durability: 'msk', partitions: 1, retentionMs: 3600000 },
      policy: { drainTimeoutSeconds: 120 },
    } as Installed;
    const update: DeploymentRequest = {
      ...request,
      strategy: 'ssm',
      expectedRevision: 'r0001',
      revision: 'r0002',
    };
    const rollback = !change.startsWith('enable');
    const unused = change.startsWith('enable-unused');
    const afterIngress =
      change === 'enable-after-close' || change === 'reverse-after-ingress' || unused;
    const original = {
      ...policy,
      allowed: ['main', 'a'],
      ingress:
        unused && change !== 'enable-unused-after-ingress'
          ? (['main'] as const)
          : (['main', 'a'] as const),
    } as const;
    const { first: closing, final: closed } = planRevision('msk', original, ['main']);
    const prior = afterIngress ? closed : rollback ? closing : policy;
    const initial = afterIngress ? closing : prior;
    const { first } = planRevision('msk', prior, original.allowed);
    if (rollback && !afterIngress) {
      expect(closing).toMatchObject({
        phase: 'CLOSING',
        allowed: ['main'],
        ingress: ['main', 'a'],
      });
      expect(first).toMatchObject({
        phase: 'OPEN',
        allowed: ['main', 'a'],
        ingress: ['main', 'a'],
      });
    }
    const observations: Awaited<ReturnType<typeof brokerSweep>>[] = [];
    const t = await harness(
      'deployConfiguration',
      { kind: 'deploy', request: update },
      async (w) => {
        await w.lock('ROLLOUT', 'deployment');
        if (afterIngress) {
          await reconcilePositions(w, inventory, closing, ['a']);
          await advance(w, 'cutover', (p) => sealed(p, 'INGRESS_READY'), closed, w.at + 2000);
          await reconcilePositions(w, inventory, closed, ['a']);
        }
        await advance(
          w,
          rollback ? 'return-policy' : 'first',
          (p) =>
            rollback
              ? {
                  ...sealed(p, 'COMPENSATING'),
                  rollback: true,
                  revision: 'r0001',
                  previousRoutes: ['main'],
                  approved: ['main', 'a'],
                  disabled: [],
                }
              : sealed(p, 'FENCED'),
          first,
          w.at + 2000,
        );
        await reconcilePositions(w, inventory, first, []);
        await advance(w, 'egress', (p) =>
          withRole(
            p,
            'UPDATING',
            'egress',
            rollback ? 'r0001' : 'r0002',
            { id: 'lt-00000000000000000', version: 1 },
            1,
            '10',
          ),
        );
        for (let n = 0; n < 7; n++) {
          const result = await w.read('measure-join', async (at) => {
            const sweep = await brokerSweep(
              scope,
              w.db,
              async (group) => {
                const k = deployment(scope.id, 'GROUP#' + group + '#0');
                const row = await w.db.get<GroupRow>(k);
                await w.db.write([
                  put(row, {
                    ...row.value,
                    observedAt: at,
                    ...(row.value!.memberId ? { ownerVerifiedAt: at } : {}),
                  }),
                ]);
                return { gaps: 0, lag: 1 };
              },
              t.now,
            );
            t.advance(60);
            return sweep;
          });
          observations.push(result);
        }
        await w.unlockAll();
        return w.success('OBSERVED');
      },
      scope,
    );
    await t.seed('INVENTORY', inventory);
    await t.seed('ROUTES', initial);
    if (rollback)
      await t.db.seed(operation(t.ref, 'ORIGINAL'), {
        base: { manifest: { revision: 'r0001' } },
        candidate: { revision: 'r0002' },
        policy: original,
        first: closing,
        generation: 1,
        rollbackRevision: change === 'wrong-rollback' ? 'r0003' : 'r0001',
        validUntil: t.now() + 1500,
      });
    await t.seed('PENDING', {
      ...update,
      strategy: 'ssm',
      phase: rollback ? 'COMPENSATING' : 'PREPARING',
      generation: 1,
      grantsState: 'OPEN',
      grantGeneration: 1,
      granted: [],
      overrideEnabled: false,
      approved: rollback ? closing.allowed : first.allowed,
      previousRoutes: rollback ? original.allowed : policy.allowed,
      disabled: rollback ? ['a'] : [],
      validUntil: t.now() + 1500,
      inventoryDigest: inventory.digest,
    });
    const groups = groupIds(scope.id, first.allowed);
    for (const { group, route, signal } of groups) {
      if (afterIngress && !unused && route === 'a') {
        await t.seed('BROKER_LAG#' + group, {
          clusterArn,
          topicId: 'id-' + signal,
          at: t.now() - 60,
          enabled: false,
          routeGeneration: closing.routeGeneration,
          empty: false,
          positions: [{ next: '1', end: '3', lag: 2, boundary: '3', boundaryAt: t.now() - 60 }],
        });
      }
      await t.seed('GROUP#' + group + '#0', {
        deploymentId: scope.id,
        clusterArn,
        group,
        topicId: 'id-' + signal,
        topic: scope.id + '.' + signal,
        partition: 0,
        routeGeneration: initial.routeGeneration,
        established: true,
        frozen: route === 'a' && !afterIngress && (!rollback || change === 'reverse-after-freeze'),
        establishedAt: t.now() - 90,
        observedAt: t.now(),
        logStartOffset: unused && route === 'a' ? '2' : '0',
        expectedNextOffset: '2',
        logEndOffset: '3',
        ...(route === 'main'
          ? {
              memberId: 'reader',
              ownerEpoch: 1,
              ownerVerifiedAt: t.now(),
              ownerStartId: 'start',
              ownerInstanceId: 'host',
            }
          : unused
            ? {
                createdBy: 'bootstrap',
                lastSealedEpoch: 0,
                hadOwner: change === 'enable-unused-conflict',
              }
            : { lastSealedEpoch: change === 'unproved-stop' ? 0 : 4, hadOwner: true }),
      });
    }
    vi.spyOn(aws, 'clock').mockImplementation(t.now);
    vi.spyOn(aws, 'invokeControl').mockImplementation(async (_, name, input) => {
      if (name !== 'observeKafka') throw new Error('Unexpected broker call');
      const { group } = groupRequest.parse(input);
      const signal = group.split('.')[2]!;
      const live = group.includes('.main.');
      if (afterIngress && !live) t.advance(10);
      return {
        deploymentId: scope.id,
        clusterArn,
        group,
        topicId: 'id-' + signal,
        topic: scope.id + '.' + signal,
        observedAt: t.now(),
        members: live ? ['reader'] : [],
        state: live ? 'Stable' : 'Empty',
        partitions: [
          {
            partition: 0,
            logStartOffset: unused && !live ? '2' : '0',
            committedNextOffset: !live && change === 'enable-unused-advanced' ? '3' : '2',
            logEndOffset: '3',
            ...(live ? { memberId: 'reader' } : {}),
          },
        ],
      };
    });
    if (unused && change !== 'enable-unused') {
      expect(await t.invoke()).toMatchObject({
        status: 'BLOCKED',
        reasonCode: 'POSITION_NOT_SEALED',
      });
      expect(observations).toHaveLength(0);
      return;
    }
    if (change === 'unproved-stop' || change === 'wrong-rollback') {
      expect(await t.invoke()).toMatchObject({
        status: 'BLOCKED',
        reasonCode: change === 'unproved-stop' ? 'OFFSET_UNCERTAIN' : 'JOIN_ROLLBACK',
      });
      expect(observations).toHaveLength(0);
      return;
    }
    expect(await t.invoke()).toMatchObject({ status: 'SUCCEEDED', phase: 'OBSERVED' });
    expect(observations).toHaveLength(7);
    expect((await t.db.get(deployment(scope.id, 'ROUTES'))).value).toEqual(first);
    for (const result of observations)
      expect(result).toMatchObject({ groups: 6, gaps: 0, lag: 3, retainedLag: 3 });
    const row = (await t.db.get(deployment(scope.id, 'GROUP#example.a.logs#0'))).value;
    if (unused) expect(row).not.toHaveProperty('closure');
    expect(row).toMatchObject({
      frozen: false,
      joiningEpoch: unused ? 0 : 4,
      joiningOffset: '2',
      routeGeneration: first.routeGeneration,
      ...(afterIngress &&
        !unused && {
          closure: { routeGeneration: closing.routeGeneration, epoch: 4, offset: '2' },
        }),
    });
  },
);
