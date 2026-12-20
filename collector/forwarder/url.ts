import { GetParameterCommand, SSMClient } from '@aws-sdk/client-ssm';
import {
  hostname,
  identifier,
  parameterName,
  type Signal,
} from '../../lib/configuration/schema.js';

export type EndpointPolicy = {
  destinationId: string;
  allowedHost: string;
  port: number;
  caPem?: string | undefined;
};
export type Target = {
  host: string;
  port: number;
  caPem?: string | undefined;
  path(signal: Signal): string;
  headers: Record<string, string>;
};

// Split the raw base before parsing. Re-serializing URLSearchParams changes escapes and key order.
export function parseBase(url: string, policy: EndpointPolicy, role: 'a' | 'b'): Target {
  try {
    if (
      !identifier.safeParse(policy.destinationId).success ||
      !hostname.safeParse(policy.allowedHost).success ||
      !Number.isSafeInteger(policy.port) ||
      policy.port < 1 ||
      policy.port > 65535 ||
      typeof url !== 'string' ||
      url.length > 8192 ||
      !/^https:\/\/[!-~]+$/.test(url) ||
      /[\\#]|%(?![\da-f]{2})|%(?:0[\da-f]|1[\da-f]|7f|5c)/i.test(url)
    )
      throw new Error();
    const parts = /^https:\/\/([^/?]+)(\/[^?]*)?(\?.*)?$/.exec(url);
    if (!parts) throw new Error();
    const authority = parts[1]!;
    const path = parts[2] ?? '';
    const query = parts[3] ?? '';
    const split = authority.split('@');
    const host = split.at(-1);
    if (
      split.length > 2 ||
      !host ||
      !/^[a-zA-Z0-9.-]+(?::[1-9][0-9]{0,4})?$/.test(host) ||
      path.startsWith('//') ||
      /\/{2,}$/.test(path)
    )
      throw new Error();
    const parsed = new URL(url);
    const decoded = decodeURIComponent(path);
    if (
      parsed.hostname !== policy.allowedHost ||
      Number(parsed.port || 443) !== policy.port ||
      /\/\.{1,2}(?:\/|$)|\/v1\/(?:traces|logs|metrics)\/?$/i.test(decoded) ||
      (role === 'b' && (query || split.length !== 1)) ||
      (role === 'a' && split.length === 1 && path.length < 2 && query.length < 2)
    )
      throw new Error();
    const headers: Record<string, string> = {};
    if (split.length === 2) {
      const user = decodeURIComponent(parsed.username);
      const password = decodeURIComponent(parsed.password);
      if (!user || !password || user.includes(':')) throw new Error();
      headers.authorization =
        'Basic ' + Buffer.from(user + ':' + password, 'utf8').toString('base64');
    }
    return {
      host: parsed.hostname,
      port: policy.port,
      headers,
      ...(policy.caPem && { caPem: policy.caPem }),
      path: (signal) => path.replace(/\/$/, '') + '/v1/' + signal + query,
    };
  } catch {
    throw new Error('Invalid destination URL');
  }
}

type ParameterReader = (request: { Name: string; WithDecryption: true }) => Promise<
  | {
      Name?: string | undefined;
      Version?: number | undefined;
      Type?: string | undefined;
      Value?: string | undefined;
    }
  | undefined
>;
async function secureString(request: Parameters<ParameterReader>[0]) {
  const ssm = new SSMClient({});
  try {
    return (await ssm.send(new GetParameterCommand(request))).Parameter;
  } finally {
    ssm.destroy();
  }
}

export async function readUrl(
  binding: { parameterName: string; parameterVersion: number },
  policy: EndpointPolicy,
  read: ParameterReader = secureString,
): Promise<Target> {
  try {
    if (
      !parameterName.safeParse(binding.parameterName).success ||
      !Number.isSafeInteger(binding.parameterVersion) ||
      binding.parameterVersion < 1
    )
      throw new Error();
    const result = await read({
      Name: binding.parameterName + ':' + binding.parameterVersion,
      WithDecryption: true,
    });
    if (
      result?.Type !== 'SecureString' ||
      !result.Value ||
      result.Name !== binding.parameterName ||
      result.Version !== binding.parameterVersion
    )
      throw new Error();
    return parseBase(result.Value, policy, 'a');
  } catch {
    throw new Error('Invalid URL credential binding');
  }
}
