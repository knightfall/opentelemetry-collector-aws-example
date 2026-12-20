import { GetSecretValueCommand, SecretsManagerClient } from '@aws-sdk/client-secrets-manager';
import { validateHeaderName, validateHeaderValue } from 'node:http';
import { secretArn, secretVersion } from '../../lib/configuration/schema.js';
import { strictJson } from '../../lib/releases/manifest.js';
import { parseBase, type EndpointPolicy, type Target } from './url.js';

const prohibited = new Set([
  'host',
  'connection',
  'keep-alive',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
  'via',
  'expect',
  'forwarded',
  'accept',
  'accept-encoding',
  'cookie',
  'set-cookie',
  'origin',
  'referer',
  'user-agent',
  'x-http-method',
  'x-http-method-override',
  'x-original-url',
  'x-rewrite-url',
  '__proto__',
  'prototype',
  'constructor',
]);

export function parseHeaders(input: string) {
  try {
    const value = strictJson(Buffer.from(input), 16384);
    if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error();
    const entries = Object.entries(value);
    if (!entries.length || entries.length > 32) throw new Error();
    const headers: Record<string, string> = Object.create(null);
    for (const [name, v] of entries) {
      const id = name.toLowerCase();
      if (
        typeof v !== 'string' ||
        !v.trim() ||
        v.trim() !== v ||
        /[^ -~]/.test(v) ||
        name.length > 128 ||
        !name ||
        Object.hasOwn(headers, id) ||
        prohibited.has(id) ||
        /^(content-|proxy-|x-forwarded-|grpc-|sec-|x-envoy-)/.test(id)
      )
        throw new Error();
      validateHeaderName(name);
      validateHeaderValue(name, v);
      headers[id] = v;
    }
    return headers;
  } catch {
    throw new Error('Invalid destination headers');
  }
}
export function headersTarget(
  endpoint: string,
  policy: EndpointPolicy,
  headersJson: string,
): Target {
  return { ...parseBase(endpoint, policy, 'b'), headers: parseHeaders(headersJson) };
}

type SecretReader = (selection: { SecretId: string; VersionId: string }) => Promise<{
  ARN?: string | undefined;
  VersionId?: string | undefined;
  VersionStages?: string[] | undefined;
  SecretString?: string | undefined;
}>;
async function selectedSecret(selection: Parameters<SecretReader>[0]) {
  const client = new SecretsManagerClient({});
  try {
    return await client.send(new GetSecretValueCommand(selection));
  } finally {
    client.destroy();
  }
}
export async function readHeaders(
  binding: { secretArn: string; versionId: string; endpoint: string },
  policy: EndpointPolicy,
  read: SecretReader = selectedSecret,
): Promise<Target> {
  try {
    if (
      !secretArn.safeParse(binding.secretArn).success ||
      !secretVersion.safeParse(binding.versionId).success
    )
      throw new Error();
    const value = await read({ SecretId: binding.secretArn, VersionId: binding.versionId });
    if (
      value.ARN !== binding.secretArn ||
      value.VersionId !== binding.versionId ||
      value.VersionStages?.some((name) => /revoked/i.test(name)) ||
      !value.SecretString
    )
      throw new Error();
    return headersTarget(binding.endpoint, policy, value.SecretString);
  } catch {
    throw new Error('Invalid header credential binding');
  }
}
