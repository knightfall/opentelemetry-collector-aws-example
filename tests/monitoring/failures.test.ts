import { expect, it } from 'vitest';
import { reviewFailure, type FailureInspection } from '../../automation/failures.js';
import { operation, workKey, type WorkRow } from '../../automation/contracts.js';
import { accept, reference } from '../../automation/dispatch.js';
import { complete, disk, id, op, s, services } from './fixtures.js';

const ref = reference(op('resize'));
const arn = (kind: string) =>
  'arn:aws:sqs:ap-southeast-2:111122223333:otel-example-' + kind + '-failures';
const step = operation(ref, 'ACTION#resize-action');
const secret = 'artificial-sensitive-data';
const effect = {
  actionId: 'resize-action',
  operationId: ref.operationId,
  attempt: 1,
  workId: 'root',
  verb: 'grow',
  fingerprint: 'a'.repeat(64),
  phase: 'VERIFIED',
  parameters: { confidential: secret },
};
async function scenario() {
  const { dispatch, db } = services();
  const { executionArn } = await accept(
    dispatch,
    ref,
    'expandWalVolume',
    { kind: 'grow', volumeId: disk, instanceId: id, mappingGeneration: 2 },
    900,
  );
  await complete(db, ref.operationId, 'BLOCKED');
  await db.seed(step, effect);
  const w = (await db.get<WorkRow>(workKey(ref))).value!;
  const service = { executionArn, status: 'FAILED', name: w.executionName };
  const inspection: FailureInspection = {
    db,
    now: () => 1000,
    status: async () => service,
    inspect: async (evidence) => ({ ...evidence, observedAt: 999, result: 'CONFIRMED' }),
  };
  const queued = {
    queueArn: arn('execution'),
    work: ref,
    body: {
      requestContext: { functionArn: w.functionArn, condition: 'RetriesExhausted' },
      requestPayload: ref,
      responsePayload: { errorMessage: secret },
    },
  };
  const delivery = {
    queueArn: arn('delivery'),
    work: ref,
    body: {
      source: 'aws.lambda',
      'detail-type': 'Durable Execution Status Change',
      account: s.account,
      region: s.region,
      detail: {
        functionArn: executionArn.split('/')[0],
        status: 'FAILED',
        durableExecutionArn: executionArn,
        durableExecutionName: w.executionName,
      },
    },
  };
  return { db, inspection, queued, delivery, service };
}
it('returns only scoped diagnostic references after live service and effect inspection', async () => {
  const { db, inspection, queued, delivery } = await scenario();
  const before = db.version;
  for (const event of [queued, delivery]) {
    const result = await reviewFailure(s, event, inspection);
    expect(result).toMatchObject({
      operationId: 'resize',
      workflow: 'expandWalVolume',
      status: 'FAILED',
      disposition: 'REVIEW_ONLY',
      effects: 1,
    });
    expect(JSON.stringify(result)).not.toContain(secret);
    expect(db.version).toBe(before);
  }
});
it.each(['hook', 'account', 'identity', 'stale-turn', 'inject', 'bound'] as const)(
  'rejects %s evidence before revealing payloads',
  async (fault) => {
    const { inspection, queued, service } = await scenario();
    if (fault === 'hook') queued.queueArn = arn('hook');
    if (fault === 'account') queued.queueArn = arn('delivery').replace(s.account, '111122223334');
    if (fault === 'identity') service.name = 'f'.repeat(64);
    if (fault === 'stale-turn') queued.work = { ...ref, attempt: 2 };
    if (fault === 'inject') Object.assign((queued.body.requestPayload = { ...ref }), { secret });
    if (fault === 'bound')
      queued.body.requestContext.functionArn = queued.body.requestContext.functionArn.replace(
        'expandWalVolume',
        'recoverWalVolume',
      );
    await expect(reviewFailure(s, queued, inspection)).rejects.toThrow(/FAILURE_/);
  },
);
it.each(['stale', 'replaced', 'unknown', 'unfinished', 'outage', 'payload'] as const)(
  'preserves %s effects, making no redrive decision',
  async (fault) => {
    const { db, inspection, queued } = await scenario();
    if (fault === 'unfinished') await db.seed(step, { ...effect, phase: 'ISSUING' });
    inspection.inspect = async (key) => {
      if (fault === 'replaced') await db.seed(step, { ...effect, phase: 'BLOCKED' });
      if (fault === 'outage') throw new Error(secret);
      return {
        ...key,
        observedAt: fault === 'stale' ? 979 : 999,
        result: fault === 'unknown' ? 'UNKNOWN' : 'CONFIRMED',
        ...(fault === 'payload' && { fingerprint: 'c'.repeat(64) }),
      };
    };
    const result = await reviewFailure(s, queued, inspection);
    expect(result.disposition).toBe('PRESERVE');
    expect(JSON.stringify(result)).not.toContain(secret);
  },
);
