import { expect, it } from 'vitest';
import { fixture } from './fixture.js';
import { assertIdentity, assertWatcher, subject } from '../../tools/sandbox-identity.js';
import { fingerprint } from '../../tools/sandbox-plan.js';

it('requires the exact per-run OIDC role, STS subject, audience and short lifetime', () => {
  const { plan, context } = fixture();
  const session = 'fixture-session';
  const identity = {
    Account: plan.account,
    Arn: 'arn:aws:sts::111122223333:assumed-role/fixture-audit/' + session,
  };
  const assumed = {
    Provider: 'https://token.actions.githubusercontent.com',
    Audience: 'sts.amazonaws.com',
    SubjectFromWebIdentityToken: subject(plan),
    AssumedRoleUser: { Arn: identity.Arn, AssumedRoleId: 'fixture' },
    Credentials: {
      Expiration: new Date(context.now + 900_000),
      AccessKeyId: undefined,
      SecretAccessKey: undefined,
      SessionToken: undefined,
    },
  };
  expect(() => assertIdentity(plan, context.now, session, assumed, identity)).not.toThrow();
  for (const change of [
    { Provider: 'foreign' },
    { Audience: 'foreign' },
    { SubjectFromWebIdentityToken: 'other' },
    { Credentials: { ...assumed.Credentials, Expiration: new Date(context.now + 3600_000) } },
  ])
    expect(() =>
      assertIdentity(plan, context.now, session, { ...assumed, ...change }, identity),
    ).toThrow();
  expect(() =>
    assertIdentity(plan, context.now, session, assumed, { ...identity, Account: '999999999999' }),
  ).toThrow();
});

it('binds an armed independent expiry target and rejects delayed or redirected schedules', () => {
  const { plan } = fixture();
  const { stopper } = plan;
  const watcher = {
    Arn:
      'arn:aws:scheduler:' +
      plan.region +
      ':' +
      plan.account +
      ':schedule/' +
      stopper.group +
      '/' +
      stopper.name,
    State: 'ENABLED' as const,
    ScheduleExpression: 'at(' + stopper.at.slice(0, -1) + ')',
    ScheduleExpressionTimezone: 'UTC',
    FlexibleTimeWindow: { Mode: 'OFF' as const },
    Target: {
      Arn: stopper.targetArn,
      RoleArn: stopper.roleArn,
      DeadLetterConfig: { Arn: stopper.dlqArn },
      Input: JSON.stringify({
        action: 'stop',
        plan: fingerprint(plan),
        deploymentId: plan.deploymentId,
        runId: plan.runId,
      }),
    },
  };
  expect(() => assertWatcher(plan, watcher)).not.toThrow();
  for (const change of [
    { State: 'DISABLED' as const },
    { ScheduleExpression: 'rate(12 hours)' },
    { Target: { ...watcher.Target, Input: '{}' } },
    { Target: { ...watcher.Target, RoleArn: plan.auditRole } },
    { Target: { ...watcher.Target, Arn: 'wrong' } },
    { ScheduleExpressionTimezone: 'Australia/Sydney' },
  ])
    expect(() => assertWatcher(plan, { ...watcher, ...change })).toThrow();
});
