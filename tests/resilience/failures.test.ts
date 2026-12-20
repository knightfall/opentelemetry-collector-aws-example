import { it, expect } from 'vitest';
import { operationKey, workKey, type WorkRow } from '../../automation/contracts.js';
import { accept, reference } from '../../automation/dispatch.js';
import { reviewFailure } from '../../automation/failures.js';
import { key, s, services } from '../monitoring/fixtures.js';
import { wire } from './failure-wire.js';

it('replays the assembled dispatcher after a failed request, then detects an accepted execution failure despite a lost status event', async () => {
  const clock = () => Math.floor(Date.now() / 1000);
  const request = {
    schemaVersion: 1,
    deploymentId: s.id,
    operationId: 'rollout',
    revision: 'r0042',
    expectedRevision: 'r0041',
    strategy: 'ssm',
  } as const;
  const { db, dispatch } = services();
  const ref = reference(request);
  // Persist admission through the real dispatch primitive, losing the first reply.
  await expect(
    accept(
      {
        ...dispatch,
        start: async () => {
          throw new Error('lost');
        },
      },
      request,
      'deployConfiguration',
      { kind: 'deploy', request },
      clock(),
    ),
  ).rejects.toThrow('lost');
  const initial = (await db.get<WorkRow>(workKey(ref))).value!;
  const executionArn =
    initial.functionArn.replace(':live', ':7') +
    '/durable-execution/' +
    initial.executionName +
    '/opaque';
  await wire(db, initial, executionArn, async (fixture) => {
    fixture.failStart = true;
    expect(await fixture.run('dispatchDeployment', request)).toEqual({ error: 'CONTROL_FAILED' });
    expect((await db.get<WorkRow>(workKey(ref))).value?.executionArn).toBeUndefined();
    fixture.failStart = false;
    expect(await fixture.run('dispatchDeployment', request)).toEqual({
      result: { executionArn, operationId: request.operationId, disposition: 'JOINED' },
    });
    expect(fixture.invocations).toEqual([initial.payload, initial.payload]);
    expect((await db.get(operationKey(ref))).value).toMatchObject({ phase: 'RUNNING' });
    const missed = {
      account: s.account,
      region: s.region,
      time: new Date().toISOString(),
      source: 'aws.lambda',
      'detail-type': 'Durable Execution Status Change',
      detail: {
        functionArn: executionArn.split('/')[0],
        durableExecutionArn: executionArn,
        durableExecutionName: initial.executionName,
        status: 'FAILED',
      },
    };
    fixture.failRead = true;
    expect(await fixture.run('reconciler', missed)).toEqual({ error: 'RECONCILIATION_UNKNOWN' });
    expect((await db.get(key('BLOCK'))).value).toBeUndefined();
    fixture.failRead = false;
    const invocation = {
      requestContext: { functionArn: initial.functionArn, condition: 'RetriesExhausted' },
      requestPayload: ref,
      responsePayload: { errorMessage: 'DO_NOT_COPY' },
    };
    // A destination record is inspection input, never a valid event or deployment.
    expect(await fixture.run('reconciler', invocation)).toEqual({ error: 'INVALID_TRIGGER' });
    expect(await fixture.run('dispatchDeployment', invocation)).toEqual({
      error: 'INVALID_DEPLOYMENT',
    });
    expect(await fixture.run('reconciler', { kind: 'sweep', deploymentId: s.id })).toEqual({
      result: { checked: true },
    });
    for (const metric of ['HeldRecoveryHosts', 'UnresolvedRecoveryHosts'])
      expect(fixture.metrics).toContainEqual(
        expect.objectContaining({ MetricName: metric, Value: 0 }),
      );
    expect((await db.get(key('BLOCK'))).value).toMatchObject({
      operationId: ref.operationId,
      reasonCode: 'EXECUTION_FAILED',
    });
    expect((await db.get(operationKey(ref))).value).toMatchObject({ phase: 'BLOCKED' });
    expect((await db.get(workKey(ref))).value).toMatchObject({ phase: 'BLOCKED', executionArn });
    expect(fixture.metrics).toContainEqual({
      MetricName: 'Failed',
      Value: 1,
      Dimensions: [
        { Name: 'DeploymentId', Value: s.id },
        { Name: 'Workflow', Value: 'deployConfiguration' },
      ],
    });
    expect(JSON.stringify([...db.rows.values(), ...fixture.metrics])).not.toContain('DO_NOT_COPY');
    for (const [name, body] of [
      ['execution', invocation],
      ['delivery', missed],
    ] as const) {
      const queueArn = 'arn:aws:sqs:ap-southeast-2:111122223333:otel-example-' + name + '-failures';
      const review = await reviewFailure(
        s,
        { queueArn, work: ref, body },
        {
          db,
          now: clock,
          status: async () => ({ executionArn, name: initial.executionName, status: 'FAILED' }),
          inspect: async () => {
            throw new Error('No effects');
          },
        },
      );
      expect(review).toMatchObject({
        channel: name,
        disposition: 'REVIEW_ONLY',
        status: 'FAILED',
        effects: 0,
      });
    }
    expect(await fixture.run('reconciler', missed)).toEqual({ result: { matched: 0, stale: 0 } });
    expect(fixture.invocations).toHaveLength(2);
    expect(fixture.metrics.filter((m) => m.MetricName === 'Failed')).toHaveLength(1);
  });
}, 30000);
