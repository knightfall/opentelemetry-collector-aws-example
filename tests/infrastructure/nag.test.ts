import { App, Stack, aws_ec2 as ec2, aws_iam as iam } from 'aws-cdk-lib';
import { describe, expect, it } from 'vitest';
import { syntheticEnvironment } from './synthetic.js';
import { acknowledgeFinding, registerCompliance } from '../../lib/compliance/index.js';
import { createCollectorStacks } from '../../lib/stacks/index.js';
import { prepared } from './fixture.js';
import { report } from './report.js';

function checkedApp() {
  const app = new App({
    autoSynth: false,
    analyticsReporting: false,
    postCliContext: { '@aws-cdk/core:failSynthOnValidationErrors': false },
  });
  return app;
}

it('rejects duplicate AWS Solutions registrations on the same app', () => {
  const app = checkedApp();
  registerCompliance(app);
  expect(() => registerCompliance(app)).toThrow(/already registered/);
});

describe.each(['ebs', 'msk'] as const)('AWS Solutions %s', (mode) => {
  it.each(['create', 'import'] as const)('checks the complete %s profile', (network) => {
    const app = checkedApp();
    createCollectorStacks(app, 'Example', syntheticEnvironment(mode, network));
    expect(report(app, mode + '-' + network).findings).toEqual([]);
  });

  it('validates the serving profile after a pinned fleet handoff', () => {
    const app = checkedApp();
    createCollectorStacks(app, 'Example', prepared(mode, 'serving'));
    expect(report(app, mode + '-serving').findings).toEqual([]);
  });

  it('keeps an overbroad role visible after acknowledging an isolated ingress violation', () => {
    function violations(acknowledge: boolean) {
      const app = checkedApp();
      const stack = new Stack(app, mode);
      const group = new ec2.CfnSecurityGroup(stack, 'Ingress', {
        groupDescription: 'Deliberate test regression',
        vpcId: 'vpc-0123456789abcdef0',
        securityGroupIngress: [
          {
            ipProtocol: 'tcp',
            fromPort: 4317,
            toPort: 4317,
            cidrIp: '0.0.0.0/0',
          },
        ],
      });
      new iam.CfnRole(stack, 'Wildcard', {
        assumeRolePolicyDocument: {
          Version: '2012-10-17',
          Statement: [
            {
              Effect: 'Allow',
              Principal: { Service: 'lambda.amazonaws.com' },
              Action: 'sts:AssumeRole',
            },
          ],
        },
        policies: [
          {
            policyName: 'Overbroad',
            policyDocument: {
              Version: '2012-10-17',
              Statement: [{ Effect: 'Allow', Action: 's3:GetObject', Resource: '*' }],
            },
          },
        ],
      });
      if (acknowledge) {
        acknowledgeFinding(group, {
          rule: 'EC23',
          rationale: 'Deliberate ingress violation in an isolated synthesis test.',
          control: 'The regression fixture has no deployment entrypoint.',
          owner: 'Test suite',
          reviewer: 'Negative fixture',
          reviewed: '2026-12-19',
          expires: '2099-01-01',
        });
      }
      return report(app).findings;
    }
    expect(violations(false)).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ rule: 'EC23' }),
        expect.objectContaining({ rule: 'IAM5' }),
      ]),
    );
    expect(violations(true)).toEqual([expect.objectContaining({ rule: 'IAM5' })]);
  });
});

it('rejects a blanket or expired finding, even on an individual resource', () => {
  const stack = new Stack(checkedApp(), 'Policy');
  const group = new ec2.CfnSecurityGroup(stack, 'Test', {
    groupDescription: 'Test fixture',
  });
  const review = {
    rule: 'IAM5',
    rationale: 'Deliberate test exception.',
    control: 'Isolated synthesis.',
    owner: 'Test suite',
    reviewer: 'Negative fixture',
    reviewed: '2026-01-01',
    expires: '2099-01-01',
  };
  expect(() => acknowledgeFinding(group, review)).toThrow(/exact resource/);
  expect(() =>
    acknowledgeFinding(group, {
      ...review,
      rule: 'EC23',
      expires: '2026-01-15',
    }),
  ).toThrow(/current review/);
  expect(() => acknowledgeFinding(group, { ...review, rule: 'EC23', owner: '' })).toThrow(/owner/);
});
