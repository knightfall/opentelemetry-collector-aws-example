import type { IncomingHttpHeaders } from 'node:http';
import { gunzip } from 'node:zlib';
import { promisify } from 'node:util';
import type { Signal } from '../../lib/configuration/schema.js';
import { countItems, partialResponse, safeSuccess } from './protobuf.js';
import type { Target } from './url.js';

const decompress = promisify(gunzip);
export const limits = {
  request: 4194304,
  requestWire: 5 * 1024 * 1024,
  response: 65536,
  parallel: 12,
  deadline: 8500,
};
export type UpstreamResponse = {
  status: number;
  headers: IncomingHttpHeaders;
  body: Buffer;
  incomplete?: boolean;
};
export type UpstreamRequest = { path: string; body: Buffer; headers: Record<string, string> };
export type Transport = (request: UpstreamRequest) => Promise<UpstreamResponse>;
export type Outcome =
  | 'accepted'
  | 'partial'
  | 'warning'
  | 'unknown'
  | 'network'
  | 'tls'
  | 'authentication'
  | 'retryable'
  | 'failed'
  | 'invalid'
  | 'busy';
export type RelayResponse = {
  status: number;
  upstreamStatus?: number;
  outcome: Outcome;
  body: Buffer;
  headers: Record<string, string>;
  rejected: number;
};
export class TlsFailure extends Error {}

export function failure(status: number, outcome: Outcome): RelayResponse {
  return {
    status,
    outcome,
    headers: { 'content-type': 'application/x-protobuf' },
    body: Buffer.alloc(0),
    rejected: 0,
  };
}
async function decode(body: Buffer, encoding: string | string[] | undefined, max: number) {
  if (encoding === 'gzip') return decompress(body, { maxOutputLength: max });
  if ((encoding === undefined || encoding === 'identity') && body.length <= max) return body;
  throw new Error('Unsupported payload');
}
function retryDelay(value: string | string[] | undefined) {
  if (typeof value !== 'string') return;
  if (/^(0|[1-9][0-9]{0,8})$/.test(value)) return value;
  const date = new Date(value);
  if (Number.isFinite(date.getTime()) && date.toUTCString() === value) return value;
}

export async function relay(
  target: Target,
  signal: Signal,
  body: Buffer,
  encoding: 'gzip' | 'identity',
  send: Transport,
): Promise<RelayResponse> {
  if (body.length > limits.requestWire) return failure(413, 'invalid');
  let count: number;
  try {
    count = countItems(signal, await decode(body, encoding, limits.request));
  } catch {
    return failure(400, 'invalid');
  }
  let response: UpstreamResponse;
  try {
    response = await send({
      path: target.path(signal),
      body,
      headers: {
        ...target.headers,
        'content-type': 'application/x-protobuf',
        'content-length': String(body.length),
        ...(encoding === 'gzip' && { 'content-encoding': 'gzip' }),
      },
    });
  } catch (error) {
    return failure(503, error instanceof TlsFailure ? 'tls' : 'network');
  }
  const { status, headers } = response;
  if (status < 200 || status > 299) {
    const outcome = [401, 403].includes(status)
      ? 'authentication'
      : [408, 429, 502, 503, 504].includes(status)
        ? 'retryable'
        : 'failed';
    const result = failure(status === 408 ? 503 : status, outcome);
    const retry = retryDelay(headers['retry-after']);
    if (retry && outcome === 'retryable') result.headers['retry-after'] = retry;
    return { ...result, upstreamStatus: status };
  }
  const success = {
    status: 200,
    upstreamStatus: status,
    headers: { 'content-type': 'application/x-protobuf' },
  };
  try {
    const media = headers['content-type']?.split(';')[0]?.trim().toLowerCase();
    if (
      response.incomplete ||
      status !== 200 ||
      response.body.length > limits.response ||
      (media !== 'application/x-protobuf' && (media !== undefined || response.body.length !== 0))
    )
      throw new Error();
    const decoded = await decode(response.body, headers['content-encoding'], limits.response);
    const safe = safeSuccess(decoded, count);
    return {
      ...success,
      body: safe.body,
      rejected: safe.rejected,
      outcome: safe.rejected ? 'partial' : safe.warning ? 'warning' : 'accepted',
    };
  } catch {
    // A successful response may already have committed records. Never retry just to recover details.
    return { ...success, body: partialResponse(0, true), outcome: 'unknown', rejected: 0 };
  }
}
