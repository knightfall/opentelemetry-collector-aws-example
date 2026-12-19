import { Arn, ArnFormat } from 'aws-cdk-lib';
import { RegionInfo } from 'aws-cdk-lib/region-info';
import type { CollectorStacks, Environment, Workflow } from '../types.js';

// Names are reserved for their owning stacks. Returning them never publishes CloudFormation outputs.
export function operationalOutputs(props: Environment): CollectorStacks['outputs'] {
  const { deploymentId, env, listener, buffer } = props;
  const { partition } = RegionInfo.get(env.region);
  if (!partition) throw new Error('Expected a resolved AWS region with a known partition');

  const prefix = `otel-${deploymentId}`;
  const aliasArn = (name: Workflow | 'registerRelease' | 'dispatchDeployment') =>
    Arn.format({
      partition,
      account: env.account,
      region: env.region,
      service: 'lambda',
      resource: 'function',
      arnFormat: ArnFormat.COLON_RESOURCE_NAME,
      resourceName: `${prefix}-${name}:live`,
    });

  const workflows: Workflow[] = [
    'deployConfiguration',
    'refreshCollectors',
    'updateCollectors',
    'drainCollector',
  ];
  if (buffer.durability === 'ebs') workflows.push('expandWalVolume', 'recoverWalVolume');

  const dashboardName = `${prefix}-operations`;
  const consoleHost =
    partition === 'aws-cn'
      ? 'console.amazonaws.cn'
      : partition === 'aws-us-gov'
        ? 'console.amazonaws-us-gov.com'
        : 'console.aws.amazon.com';
  return {
    deploymentId,
    fqdn: listener.fqdn,
    grpcPort: 4317,
    httpPort: 4318,
    trustBundleRef: listener.trustBundleRef,
    revisionParameter: `/otel/${deploymentId}/active`,
    dashboardName,
    dashboardUrl: `https://${consoleHost}/cloudwatch/home?region=${env.region}#dashboards:name=${dashboardName}`,
    registrationAliasArn: aliasArn('registerRelease'),
    deploymentAliasArn: aliasArn('dispatchDeployment'),
    workflowAliases: Object.fromEntries(workflows.map((name) => [name, aliasArn(name)])),
  };
}
