import { request } from 'node:https';
import { Sha256 } from '@aws-crypto/sha256-js';
import { SignatureV4 } from '@smithy/signature-v4';
import { HttpRequest } from '@smithy/protocol-http';
import { defaultProvider } from '@aws-sdk/credential-provider-node';
import { z } from 'zod';
import { strictJson } from '../lib/releases/manifest.js';
import { bounded, env, sanitized, scope, type Scope, type LambdaIdentity } from './aws.js';
import { identifier, operationSchema, requireEvidence, volumeId } from './contracts.js';
import { decimalOffset } from './partition.js';

export const journalRequest = operationSchema.extend({
  sourceVolumeId: volumeId,
  volumeId,
  startId: identifier,
  queueGeneration: z.int().positive(),
});
const digest = z.string().regex(/^[0-9a-f]{64}$/);
export const coverageRequest = journalRequest.extend({
  kind: z.literal('park-coverage'),
  sampledAt: z.int().positive(),
  gateDigest: digest,
});
const coverage = coverageRequest.extend({
  writerFenced: z.literal(false),
  complete: z.literal(true),
  gaps: z.literal(0),
  unknown: z.literal(0),
  permanent: z.literal(0),
  uncovered: z.literal(0),
  through: decimalOffset,
  digest,
  observedAt: z.int().positive(),
  queues: z
    .array(
      z.strictObject({
        route: z.enum(['main', 'a', 'b']),
        signal: z.enum(['logs', 'metrics', 'traces']),
        persistedItems: decimalOffset,
        dispatchedCalls: z.int().nonnegative(),
        itemDigest: digest,
      }),
    )
    .min(1)
    .max(9),
});
export type CoverageRequest = z.infer<typeof coverageRequest>;
export function validateCoverage(query: CoverageRequest, response: unknown) {
  const parsed = coverage.safeParse(response);
  requireEvidence(parsed.success, 'PARK_COVERAGE_UNKNOWN');
  const value = parsed.data;
  for (const key of Object.keys(query) as (keyof CoverageRequest)[])
    requireEvidence(value[key] === query[key], 'PARK_COVERAGE_IDENTITY');
  requireEvidence(
    query.sourceVolumeId === query.volumeId &&
      BigInt(value.through) > 0n &&
      value.observedAt >= query.sampledAt &&
      new Set(value.queues.map((q) => q.route + '#' + q.signal)).size === value.queues.length,
    'PARK_COVERAGE_GAP',
  );
  return value;
}
const summary = journalRequest.extend({
  writerFenced: z.literal(true),
  from: decimalOffset,
  through: decimalOffset,
  complete: z.literal(true),
  gaps: z.literal(0),
  unknown: z.literal(0),
  permanent: z.literal(0),
  digest,
  queues: z
    .array(
      z.strictObject({
        route: z.enum(['main', 'a', 'b']),
        signal: z.enum(['logs', 'metrics', 'traces']),
        admitted: decimalOffset,
        delivered: decimalOffset,
        pending: decimalOffset,
        itemDigest: digest,
        // Only fully delivered original dispatches may bridge a crash between
        // the acknowledgement and deletion. Partial outcomes remain unknown.
        deliveredBatches: z
          .array(
            z.strictObject({
              ordinal: z.int().nonnegative(),
              items: z.int().positive(),
              wrapperSha256: digest,
            }),
          )
          .min(1)
          .max(64)
          .optional(),
        // Attested for the entire volume and queue generation, across starts.
        neverWritten: z.literal(true).optional(),
      }),
    )
    .min(1)
    .max(9),
});
export type IntervalRequest = z.infer<typeof journalRequest>;
export type Interval = z.infer<typeof summary>;

export function validateInterval(query: IntervalRequest, response: unknown): Interval {
  const parsed = summary.safeParse(response);
  requireEvidence(parsed.success, 'JOURNAL_INCOMPLETE');
  const value = parsed.data;
  for (const key of Object.keys(query) as (keyof IntervalRequest)[]) {
    requireEvidence(value[key] === query[key], 'JOURNAL_IDENTITY');
  }
  requireEvidence(
    value.from === '1' &&
      value.queues.reduce((n, q) => n + (q.deliveredBatches?.length ?? 0), 0) <= 64 &&
      BigInt(value.through) >= BigInt(value.from) &&
      new Set(value.queues.map((q) => q.route + '#' + q.signal)).size === value.queues.length &&
      value.queues.every(
        (q) =>
          (!q.neverWritten || q.admitted === '0') &&
          (!q.deliveredBatches ||
            (query.sourceVolumeId === query.volumeId &&
              q.deliveredBatches.every(
                (batch, i, all) => i === 0 || batch.ordinal > all[i - 1]!.ordinal,
              ) &&
              q.deliveredBatches.reduce((n, b) => n + BigInt(b.items), 0n) <=
                BigInt(q.delivered))) &&
          BigInt(q.admitted) === BigInt(q.delivered) + BigInt(q.pending),
      ),
    'JOURNAL_GAP',
  );
  return value;
}

async function read(s: Scope, input: IntervalRequest | CoverageRequest) {
  const hostname = env('JOURNAL_HOST'),
    stage = env('JOURNAL_STAGE');
  requireEvidence(
    /^[a-z0-9]+\.execute-api\.[a-z0-9-]+\.amazonaws\.com(?:\.cn)?$/.test(hostname) &&
      hostname.split('.')[2] === s.region &&
      /^[a-zA-Z0-9_-]+$/.test(stage),
    'INVALID_JOURNAL',
  );
  const query = Object.fromEntries(
    Object.entries(input).map(([key, value]) => [key, String(value)]),
  );
  const path = '/' + stage + '/journal/intervals';
  const signed = await new SignatureV4({
    region: s.region,
    service: 'execute-api',
    credentials: defaultProvider(),
    sha256: Sha256,
  }).sign(
    new HttpRequest({
      hostname,
      method: 'GET',
      protocol: 'https:',
      path,
      query,
      headers: { host: hostname, accept: 'application/json' },
    }),
  );
  return new Promise<unknown>((resolve, reject) => {
    const req = request(
      {
        hostname,
        method: 'GET',
        path: path + '?' + new URLSearchParams(query).toString(),
        headers: signed.headers,
        signal: bounded().abortSignal,
        minVersion: 'TLSv1.2',
        rejectUnauthorized: true,
      },
      (res) => {
        const chunks: Buffer[] = [];
        let length = 0;
        if (res.statusCode !== 200) {
          res.resume();
          reject(new Error('Journal unavailable'));
          return;
        }
        res.on('data', (chunk: Buffer) => {
          length += chunk.byteLength;
          if (length > 65536) {
            res.destroy(new Error('Journal result limit'));
            return;
          }
          chunks.push(chunk);
        });
        res.on('error', reject);
        res.on('end', () => {
          try {
            resolve(strictJson(Buffer.concat(chunks), 65536));
          } catch {
            reject(new Error('Journal encoding'));
          }
        });
      },
    );
    req.on('error', reject);
    req.end();
  });
}

export function handler(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'readJournal');
    const q = z.union([journalRequest, coverageRequest]).safeParse(event);
    requireEvidence(
      s.mode === 'ebs' && q.success && q.data.deploymentId === s.id,
      'INVALID_INTERVAL_QUERY',
    );
    const response = await read(s, q.data);
    return 'kind' in q.data
      ? validateCoverage(q.data, response)
      : validateInterval(q.data, response);
  });
}
