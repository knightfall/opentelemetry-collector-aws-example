import { InvokeCommand, LambdaClient } from '@aws-sdk/client-lambda';
import { isDeepStrictEqual } from 'node:util';
import { validate } from '../configuration/schema.js';
import { registrationSchema, sha256, strictJson } from './manifest.js';
import { approvalSchema } from './register.js';
import { putVerified, type ObjectStore } from './publish.js';

type Invoke = (functionName: string, payload: unknown) => Promise<unknown>;

export function liveInvoker(aliasArn: string): Invoke {
  const match = /^arn:aws:lambda:([a-z0-9-]+):[0-9]{12}:function:([a-zA-Z0-9-]+):live$/.exec(
    aliasArn,
  );
  const region = match?.[1];
  if (!region) throw new Error('Use an authorized versioned alias');
  return async (functionName, payload) => {
    if (match?.[2] !== functionName) throw new Error('Incorrect alias');
    const client = new LambdaClient({ region });
    try {
      const response = await client.send(
        new InvokeCommand({
          FunctionName: aliasArn,
          InvocationType: 'RequestResponse',
          Payload: Buffer.from(JSON.stringify(payload)),
        }),
      );
      if (response.StatusCode !== 200 || !response.Payload || response.FunctionError)
        throw new Error('Invocation failed');
      return strictJson(response.Payload);
    } finally {
      client.destroy();
    }
  };
}

export async function requestRegistration(input: unknown, invoke: Invoke) {
  const request = validate(registrationSchema, input, 'registration');
  const { deploymentId, candidate } = request;
  const result = await invoke(`otel-${deploymentId}-registerRelease`, request);
  const expected = {
    deploymentId,
    candidate,
    ledgerKey: { pk: 'RELEASE#' + deploymentId, sk: 'REV#' + candidate.revision },
  };
  if (!isDeepStrictEqual(result, expected)) throw new Error('Unverified registration receipt');
  return expected;
}

export async function submitApproval(
  input: unknown,
  store: ObjectStore,
  invoke: Invoke,
  now: number,
) {
  const approval = validate(approvalSchema, input, 'approval');
  if (!Number.isFinite(now) || Date.parse(approval.expiresAt) <= now)
    throw new Error('Expired approval');
  const {
    deploymentId,
    candidate: { revision },
  } = approval;
  const bytes = Buffer.from(JSON.stringify(approval));
  const ref = await putVerified(store, `approvals/${revision}.json`, {
    bytes,
    sha256: sha256(bytes),
  });
  const request = { schemaVersion: 1, deploymentId, revision, approval: ref };
  const result = await invoke(`otel-${deploymentId}-approveRelease`, request);
  if (!isDeepStrictEqual(result, request)) throw new Error('Unverified approval receipt');
  return request;
}
