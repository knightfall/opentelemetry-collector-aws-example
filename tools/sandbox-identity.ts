import { randomUUID } from 'node:crypto';
import {
  STSClient,
  AssumeRoleWithWebIdentityCommand,
  GetCallerIdentityCommand,
  type AssumeRoleWithWebIdentityResponse,
  type GetCallerIdentityResponse,
} from '@aws-sdk/client-sts';
import {
  SchedulerClient,
  GetScheduleCommand,
  type GetScheduleOutput,
} from '@aws-sdk/client-scheduler';
import { z } from 'zod';
import { fingerprint, type Plan } from './sandbox-plan.js';
import { boundedFile, required } from './sandbox-preflight.js';
import { strictJson } from '../lib/releases/manifest.js';

const issuer = 'https://token.actions.githubusercontent.com';
export const subject = (p: Plan) => 'repo:' + p.repository + ':environment:' + p.environment;
export function assertIdentity(
  p: Plan,
  now: number,
  session: string,
  grant: AssumeRoleWithWebIdentityResponse,
  caller: GetCallerIdentityResponse,
) {
  const expected =
    'arn:aws:sts::' + p.account + ':assumed-role/' + p.auditRole.split('/').at(-1) + '/' + session;
  const expires = grant.Credentials?.Expiration?.getTime() ?? 0;
  if (
    caller.Account !== p.account ||
    caller.Arn !== expected ||
    grant.AssumedRoleUser?.Arn !== expected ||
    grant.Audience !== 'sts.amazonaws.com' ||
    grant.SubjectFromWebIdentityToken !== subject(p) ||
    ![
      issuer,
      issuer.slice(8),
      'arn:aws:iam::' + p.account + ':oidc-provider/' + issuer.slice(8),
    ].includes(grant.Provider ?? '') ||
    !Number.isSafeInteger(expires) ||
    expires <= now ||
    expires - now > 900_000
  )
    throw new Error('Unexpected sandbox session');
}

export function assertWatcher(p: Plan, schedule: GetScheduleOutput) {
  const stop = p.stopper;
  const target = schedule.Target;
  const input = target?.Input ? strictJson(Buffer.from(target.Input)) : null;
  if (
    schedule.Arn !==
      'arn:aws:scheduler:' +
        p.region +
        ':' +
        p.account +
        ':schedule/' +
        stop.group +
        '/' +
        stop.name ||
    schedule.State !== 'ENABLED' ||
    schedule.FlexibleTimeWindow?.Mode !== 'OFF' ||
    schedule.ScheduleExpressionTimezone !== 'UTC' ||
    schedule.ScheduleExpression !== 'at(' + stop.at.slice(0, -1) + ')' ||
    target?.Arn !== stop.targetArn ||
    target.RoleArn !== stop.roleArn ||
    target.DeadLetterConfig?.Arn !== stop.dlqArn ||
    fingerprint(input) !==
      fingerprint({
        action: 'stop',
        plan: fingerprint(p),
        deploymentId: p.deploymentId,
        runId: p.runId,
      })
  )
    throw new Error('Independent stop rule missing or unsafe');
}

/** Protected runner supplies a fresh GitHub token for one stage. STS verifies the token signature. */
export async function auditSession(p: Plan, closing: boolean) {
  if (
    process.env.GITHUB_EVENT_NAME !== 'workflow_dispatch' ||
    Object.keys(process.env).some((k) =>
      /^AWS_(?:ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN|ENDPOINT_URL.*|PROFILE|DEFAULT_PROFILE)$/.test(
        k,
      ),
    ) ||
    process.env.NODE_TLS_REJECT_UNAUTHORIZED === '0' ||
    (process.env.AWS_DEFAULT_REGION && process.env.AWS_DEFAULT_REGION !== p.region)
  )
    throw new Error('Protected manual web identity session required');
  const token = boundedFile(required('AWS_WEB_IDENTITY_TOKEN_FILE'), 32_768)
    .toString('utf8')
    .trim();
  const jwt = token.split('.');
  if (jwt.length !== 3 || !jwt[1]) throw new Error('Missing OIDC identity');
  const facts = z
    .object({
      iss: z.literal(issuer),
      sub: z.literal(subject(p)),
      aud: z.literal('sts.amazonaws.com'),
      repository: z.literal(p.repository),
      sha: z.literal(p.commit),
      event_name: z.literal('workflow_dispatch'),
      exp: z.int(),
    })
    .safeParse(strictJson(Buffer.from(jwt[1], 'base64url')));
  if (!facts.success || facts.data.exp * 1000 <= Date.now())
    throw new Error('Unexpected OIDC identity');
  const options = { region: p.region, maxAttempts: 2, ignoreConfiguredEndpointUrls: true };
  const session = 'qualify-' + randomUUID();
  const sts = new STSClient({
    ...options,
    endpoint: 'https://sts.' + p.region + '.amazonaws.com',
    credentials: async () => {
      throw new Error('No default credentials');
    },
  });
  const grant = await sts.send(
    new AssumeRoleWithWebIdentityCommand({
      RoleArn: p.auditRole,
      RoleSessionName: session,
      DurationSeconds: 900,
      WebIdentityToken: token,
    }),
  );
  sts.destroy();
  const c = grant.Credentials;
  if (!c?.AccessKeyId || !c.SecretAccessKey || !c.SessionToken || !c.Expiration)
    throw new Error('Missing temporary credential');
  const config = {
    ...options,
    credentials: {
      accessKeyId: c.AccessKeyId,
      secretAccessKey: c.SecretAccessKey,
      sessionToken: c.SessionToken,
      expiration: c.Expiration,
    },
  };
  const client = new STSClient(config);
  const identity = await client.send(new GetCallerIdentityCommand({}));
  client.destroy();
  assertIdentity(p, Date.now(), session, grant, identity);
  if (!closing) {
    const scheduler = new SchedulerClient(config);
    const schedule = await scheduler.send(
      new GetScheduleCommand({ GroupName: p.stopper.group, Name: p.stopper.name }),
    );
    scheduler.destroy();
    assertWatcher(p, schedule);
  }
  if (Date.now() >= Date.parse(closing ? p.cleanupBy : p.stopper.at))
    throw new Error('Expired stage');
  return { config, session: fingerprint(identity.Arn) };
}
export type AuditConfig = Awaited<ReturnType<typeof auditSession>>['config'];
