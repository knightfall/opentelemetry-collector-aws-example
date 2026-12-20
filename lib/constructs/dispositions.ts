import { reviewedException } from '../compliance/index.js';
import { aws_apigateway as gateway, aws_lambda as lambda, type Stack } from 'aws-cdk-lib';
import type { Environment } from '../types.js';
import { names } from './names.js';
import type { AutomationBindings } from './durable.js';

export function dispositionApi(scope: Stack, props: Environment, bindings: AutomationBindings) {
  const { apiEndpoint } = bindings.network;
  const { prefix, partition, arn } = names(props);
  const caller = bindings.access.secondary.role.attrArn;
  const resource = 'execute-api:/live/POST/dispositions';
  const api = new gateway.CfnRestApi(scope, 'DispositionApi', {
    name: prefix + '-dispositions',
    endpointConfiguration: { types: ['PRIVATE'], vpcEndpointIds: [apiEndpoint] },
    policy: {
      Version: '2012-10-17',
      Statement: [
        {
          Effect: 'Allow',
          Principal: { AWS: caller },
          Action: 'execute-api:Invoke',
          Resource: resource,
          Condition: { StringEquals: { 'aws:SourceVpce': apiEndpoint } },
        },
        {
          Effect: 'Deny',
          Principal: '*',
          Action: 'execute-api:Invoke',
          Resource: resource,
          Condition: { StringNotEquals: { 'aws:SourceVpce': apiEndpoint } },
        },
        {
          Effect: 'Deny',
          Principal: '*',
          Action: 'execute-api:Invoke',
          Resource: resource,
          Condition: { ArnNotEquals: { 'aws:PrincipalArn': caller } },
        },
      ],
    },
  });
  const host = api.ref + '.execute-api.' + props.env.region + '.' + scope.urlSuffix;
  function integrate(alias: lambda.Alias) {
    const route = new gateway.CfnResource(scope, 'DispositionRoute', {
      restApiId: api.ref,
      parentId: api.attrRootResourceId,
      pathPart: 'dispositions',
    });
    const validation = new gateway.CfnRequestValidator(scope, 'DispositionRequestValidator', {
      restApiId: api.ref,
      validateRequestBody: true,
      validateRequestParameters: true,
    });
    const request = new gateway.CfnModel(scope, 'DispositionRequest', {
      restApiId: api.ref,
      contentType: 'application/json',
      schema: { type: 'object', minProperties: 1 },
    });
    const method = new gateway.CfnMethod(scope, 'DispositionMethod', {
      restApiId: api.ref,
      resourceId: route.ref,
      authorizationType: 'AWS_IAM',
      httpMethod: 'POST',
      requestValidatorId: validation.ref,
      requestModels: { 'application/json': request.ref },
      integration: {
        type: 'AWS_PROXY',
        integrationHttpMethod: 'POST',
        uri: `arn:${partition}:apigateway:${props.env.region}:lambda:path/2015-03-31/functions/${alias.functionArn}/invocations`,
      },
    });
    reviewedException(
      method,
      'COG4',
      'The trusted identity is the EC2 role session supplied by a signed worker request.',
      'AWS_IAM, a single principal, an exact VPC endpoint and runtime instance enrollment are required.',
    );
    new lambda.CfnPermission(scope, 'InvokeDisposition', {
      functionName: alias.functionArn,
      action: 'lambda:InvokeFunction',
      principal: 'apigateway.amazonaws.com',
      sourceAccount: props.env.account,
      sourceArn: arn('execute-api', api.ref + '/live/POST/dispositions'),
    });
    const deployment = new gateway.CfnDeployment(scope, 'DispositionDeploymentV1', {
      restApiId: api.ref,
    });
    deployment.addResourceDependency(method);
    const stage = new gateway.CfnStage(scope, 'DispositionStage', {
      restApiId: api.ref,
      stageName: 'live',
      deploymentId: deployment.ref,
      accessLogSetting: {
        destinationArn: arn(
          'logs',
          'log-group:/otel/' + props.deploymentId + '/disposition-access',
        ),
        format: JSON.stringify({
          request: '$context.requestId',
          status: '$context.status',
          latency: '$context.responseLatency',
        }),
      },
      methodSettings: [
        {
          httpMethod: '*',
          resourcePath: '/*',
          loggingLevel: 'ERROR',
          dataTraceEnabled: false,
          metricsEnabled: true,
        },
      ],
    });
    reviewedException(
      stage,
      'APIG3',
      'The sole private disposition method serves authenticated machine requests within this VPC.',
      'Interface endpoint policy, IAM authorization, schema validation, request quotas and ownership checks constrain callers.',
    );
  }
  return { host, integrate };
}
