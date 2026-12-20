import { fromInstanceMetadata } from '@aws-sdk/credential-providers';
import { HttpRequest } from '@smithy/protocol-http';
import { SignatureV4 } from '@smithy/signature-v4';
import { Sha256 } from '@aws-crypto/sha256-js';
import { z } from 'zod';
import { dispositionRequest, type DispositionResponse } from '../../automation/partition.js';
import { strictJson } from '../../lib/releases/manifest.js';
import { requireProof } from './authority.js';
import { activity, intake, mark, unsettled } from './activity.js';
import {
  journalEvent,
  journalReceipt,
  type Destination,
  type JournalEvent,
  type JournalReceipt,
  type PrivateApi,
} from './contract.js';
import { hash } from './system.js';
import { streamPermission } from './replay-scope.js';
import { expectedClaim } from './partition-attempt.js';

export type Post = (event: unknown) => Promise<unknown>;
// Share only the short-lived instance credentials within this process. Without
// a bounded refresh, each concurrently signed event can trigger its own IMDS request.
export function profileCredentials(provider: ReturnType<typeof fromInstanceMetadata>) {
  type Credentials = Awaited<ReturnType<typeof provider>>;
  let prior: Credentials | undefined;
  let refresh: Promise<Credentials> | undefined;
  return async () => {
    const timely = (value: Credentials) =>
      value.sessionToken && value.expiration && value.expiration.getTime() > Date.now() + 120000;
    if (prior && timely(prior)) return prior;
    refresh ??= provider()
      .then((value) => {
        requireProof(timely(value), 'STALE_PROFILE');
        prior = value;
        return value;
      })
      .finally(() => {
        refresh = undefined;
      });
    return refresh;
  };
}
export function signedPost(
  region: string,
  api: PrivateApi,
  operation: '/dispositions' | '/journal/events',
): Post {
  requireProof(
    /^[a-z]{2}-[a-z]+-[0-9]$/.test(region) &&
      /^[a-z0-9]{10}\.execute-api\.[a-z0-9-]+\.amazonaws\.com$/.test(api.host) &&
      api.host.endsWith('.execute-api.' + region + '.amazonaws.com') &&
      /^[a-zA-Z0-9_-]{1,64}$/.test(api.stage),
    'PRIVATE_API',
  );
  const signer = new SignatureV4({
    service: 'execute-api',
    region,
    sha256: Sha256,
    credentials: profileCredentials(
      fromInstanceMetadata({ timeout: 1000, maxRetries: 0, ec2MetadataV1Disabled: true }),
    ),
  });
  const path = '/' + api.stage + operation;
  return async (event) => {
    const deadline = AbortSignal.timeout(4500);
    const body = JSON.stringify(event);
    requireProof(Buffer.byteLength(body) <= 16384, 'EVENT_SIZE');
    const signed = await signer.sign(
      new HttpRequest({
        protocol: 'https:',
        hostname: api.host,
        method: 'POST',
        path,
        headers: { host: api.host, 'content-type': 'application/json' },
        body,
      }),
    );
    const result = await fetch('https://' + api.host + path, {
      method: 'POST',
      body,
      headers: signed.headers,
      signal: deadline,
      redirect: 'error',
    });
    requireProof(result.status === 200 && result.body, 'NO_API_RECEIPT');
    const chunks: Uint8Array[] = [];
    let length = 0;
    for await (const chunk of result.body) {
      length += chunk.length;
      requireProof(length <= 16384, 'RESPONSE_LIMIT');
      chunks.push(chunk);
    }
    return strictJson(Buffer.concat(chunks), 16384);
  };
}

type Session = {
  deploymentId: string;
  startId: string;
  bootId: string;
  routes: readonly Destination[];
};
type Writer = Session &
  Pick<
    JournalEvent,
    'instanceId' | 'volumeId' | 'sourceVolumeId' | 'revision' | 'queueGeneration'
  > & {
    replayQueues?: readonly string[];
  };
type Outbox = { event: JournalEvent; digest: string; receipt?: JournalReceipt };
export const journalLimits = { active: 4096, recent: 1024 } as const;
export function streamKey(channel: 'journal' | 'disposition', input: unknown) {
  if (channel === 'journal') {
    const e = journalEvent.parse(input);
    return e.route + '/' + e.signal;
  }
  const e = dispositionRequest.parse(input);
  return hash(JSON.stringify([e.clusterArn, e.topicId, e.group, e.partition]));
}
type Branch = {
  state: JournalEvent['boundary'];
  attemptId?: string;
  transport?: JournalEvent['transport'];
};
class JournalStream {
  readonly active = new Map<string, Branch>();
  readonly recent = new Map<string, Branch>();
  evicted = false;
  busy = false;
  sequence = 0;
  pending?: Outbox;
  get(id: string) {
    return this.active.get(id) ?? this.recent.get(id);
  }
  remember(id: string, branch: Branch) {
    this.active.delete(id);
    this.recent.delete(id);
    if (branch.state === 'INTENT' || branch.state === 'ATTEMPT' || branch.state === 'UNKNOWN') {
      this.active.set(id, branch);
      return;
    }
    if (this.recent.size === journalLimits.recent) {
      this.recent.delete(this.recent.keys().next().value!);
      this.evicted = true;
    }
    this.recent.set(id, branch);
  }
}
export class JournalClient {
  private readonly permitted: ReturnType<typeof streamPermission>;
  private readonly streams = new Map<string, JournalStream>();
  private started = 0;
  private attempts = 0;
  private lost = 0;
  private readonly paths = activity();
  constructor(
    private readonly writer: Writer,
    private readonly post: Post,
    private readonly persist: (record: Outbox) => void,
  ) {
    this.permitted = streamPermission(
      writer.volumeId !== writer.sourceVolumeId,
      writer.routes,
      writer.replayQueues,
    );
  }
  get unresolved() {
    return [...this.streams.values()].some((stream) => !!stream.pending && !stream.busy);
  }
  get unsettled() {
    return [...this.streams.values()].some(
      (stream) => stream.busy || stream.pending || stream.active.size > 0,
    );
  }
  facts() {
    const streams = [...this.streams.values()];
    return {
      requests: this.started,
      attempts: this.attempts,
      lost: this.lost,
      active: streams.reduce((n, s) => n + s.active.size, 0),
      recent: streams.reduce((n, s) => n + s.recent.size, 0),
      unresolved: this.unresolved,
      paths: structuredClone(this.paths),
    };
  }
  async append(data: unknown): Promise<JournalReceipt> {
    const event = journalEvent.parse(data);
    const fields = [
      'deploymentId',
      'instanceId',
      'bootId',
      'startId',
      'volumeId',
      'sourceVolumeId',
      'revision',
      'queueGeneration',
    ] as const;
    requireProof(
      fields.every((field) => event[field] === this.writer[field]) &&
        this.permitted(event.route, event.signal),
      'UNAUTHORIZED_WRITER',
    );
    const stream = event.route + '/' + event.signal;
    const log = this.streams.get(stream) ?? new JournalStream();
    this.streams.set(stream, log);
    requireProof(!log.busy, 'JOURNAL_BUSY');
    const digest = hash(JSON.stringify(event));
    requireProof(!log.pending || log.pending.digest === digest, 'UNRESOLVED_EVENT');
    if (event.boundary === 'INTENT' || event.boundary === 'ATTEMPT')
      requireProof(
        log.active.size + event.itemIds.length <= journalLimits.active,
        'JOURNAL_ACTIVE_LIMIT',
      );
    const before = event.itemIds.map((id) => log.get(id));
    for (const prior of before) {
      switch (event.boundary) {
        case 'INTENT':
          requireProof(!prior && event.volumeId === event.sourceVolumeId, 'DUPLICATE_INTENT');
          break;
        case 'ADMITTED':
        case 'REJECTED':
          requireProof(prior?.state === 'INTENT', 'MISSING_INTENT');
          break;
        case 'ATTEMPT':
          // Eviction affects the cache only. The independent journal must
          // verify every historical item before a send can leave this host.
          requireProof(
            prior?.state === 'ADMITTED' ||
              (prior?.state === 'RETRY' && prior.attemptId !== event.attemptId) ||
              (!prior && (log.evicted || event.volumeId !== event.sourceVolumeId)),
            'MISSING_ADMISSION',
          );
          break;
        case 'DELIVERED':
        case 'RETRY':
        case 'UNKNOWN':
        case 'PERMANENT':
          requireProof(
            prior?.state === 'ATTEMPT' && prior.attemptId === event.attemptId,
            'MISSING_ATTEMPT',
          );
          break;
      }
    }
    log.busy = true;
    try {
      log.pending = { event, digest };
      this.persist(log.pending);
      const receipt = journalReceipt.parse(await this.post(event));
      requireProof(
        receipt.eventId === event.eventId &&
          receipt.sha256 === digest &&
          receipt.sequence > log.sequence,
        'RECEIPT_CONFLICT',
      );
      const evidence = receipt.prior;
      if (evidence || (event.boundary === 'ATTEMPT' && before.some((v) => !v))) {
        requireProof(
          event.boundary === 'ATTEMPT' &&
            evidence &&
            evidence.sourceVolumeId === event.sourceVolumeId &&
            evidence.queueGeneration === event.queueGeneration &&
            evidence.states.length === event.itemIds.length &&
            before.every((prior, index) => !prior || evidence.states[index] === prior.state),
          'HISTORICAL_ADMISSION_REQUIRED',
        );
      }
      this.persist({ ...log.pending, receipt });
      log.sequence = receipt.sequence;
      if (event.boundary === 'INTENT') {
        this.started++;
        intake(this.paths, 'accepted', event.signal, event.transport);
      }
      if (event.boundary === 'ATTEMPT') this.attempts++;
      if (event.boundary === 'REJECTED') mark(this.paths.enqueueFailed, stream);
      if (['RETRY', 'PERMANENT', 'UNKNOWN'].includes(event.boundary))
        mark(this.paths.sendFailed, stream);
      if (
        event.boundary === 'PERMANENT' ||
        event.boundary === 'UNKNOWN' ||
        event.boundary === 'REJECTED'
      )
        this.lost++;
      for (const key of event.itemIds) {
        const prior = log.get(key);
        if (event.boundary === 'REJECTED')
          intake(this.paths, 'refused', event.signal, prior?.transport);
        if (event.boundary === 'ATTEMPT') unsettled(this.paths, stream, 1);
        if (
          event.boundary === 'DELIVERED' ||
          event.boundary === 'PERMANENT' ||
          event.boundary === 'RETRY'
        )
          unsettled(this.paths, stream, -1);
        log.remember(key, {
          state: event.boundary,
          ...(event.transport && { transport: event.transport }),
          ...(event.attemptId && { attemptId: event.attemptId }),
        });
      }
      if (event.boundary !== 'UNKNOWN') delete log.pending;
      return receipt;
    } finally {
      log.busy = false;
    }
  }
}

const dispositionResponse = z.strictObject({
  status: z.enum(['pending', 'granted', 'sealed', 'send', 'mark', 'retry', 'hold']),
  epoch: z.int().nonnegative(),
});
type Assignment = {
  operation: 'assign' | 'revoke';
  memberId: string;
  sequence: number;
  eventId: string;
  epoch: number;
  status: 'pending' | 'granted' | 'sealed';
  open?: { offset: bigint; attemptId: string; phase: 'claiming' | 'sent' | 'settling' };
  next?: bigint;
  claimSequence: number;
};
export class DispositionGuard {
  private readonly assignments = new Map<string, Assignment>();
  constructor(
    private readonly session: Session & { routeGeneration: number },
    private readonly post: Post,
  ) {}
  async submit(input: unknown): Promise<DispositionResponse> {
    const event = dispositionRequest.parse(input);
    const { deploymentId, bootId, startId, routeGeneration, routes } = this.session;
    const signal = event.topic.split('.')[1];
    requireProof(
      event.deploymentId === deploymentId &&
        event.bootId === bootId &&
        event.startId === startId &&
        event.routeGeneration === routeGeneration &&
        signal &&
        ['traces', 'logs', 'metrics'].includes(signal) &&
        event.topic === deploymentId + '.' + signal &&
        routes.some((route) => event.group === deploymentId + '.' + route + '.' + signal),
      'GUARD_SESSION',
    );
    const key = JSON.stringify([event.clusterArn, event.topicId, event.group, event.partition]);
    const prior = this.assignments.get(key);
    if (event.operation === 'assign' || event.operation === 'revoke') {
      requireProof(
        !prior ||
          (event.sequence > prior.sequence && event.eventId !== prior.eventId) ||
          (event.eventId === prior.eventId &&
            event.sequence === prior.sequence &&
            event.operation === prior.operation &&
            event.memberId === prior.memberId),
        'STALE_EVENT',
      );
      if (prior && prior.sequence === event.sequence && prior.status === 'granted') {
        requireProof(event.operation === 'assign', 'CONFLICTING_EVENT');
        return { status: 'granted', epoch: prior.epoch };
      }
      if (
        prior &&
        prior.sequence === event.sequence &&
        prior.status === 'sealed' &&
        event.operation === 'assign'
      )
        return { status: 'sealed', epoch: prior.epoch };
      const candidate: Assignment = {
        operation: event.operation,
        claimSequence: 0,
        memberId: event.memberId,
        sequence: event.sequence,
        eventId: event.eventId,
        epoch: prior?.epoch ?? 0,
        status: event.operation === 'assign' ? 'pending' : 'sealed',
      };
      // Invalidate even a same-member grant locally before any asynchronous work.
      this.assignments.set(key, candidate);
      const receipt = dispositionResponse.parse(await this.post(event));
      requireProof(this.assignments.get(key) === candidate, 'SUPERSEDED_ASSIGNMENT');
      if (event.operation === 'assign' && receipt.status === 'granted') {
        requireProof(receipt.epoch > (prior?.epoch ?? 0), 'STALE_EPOCH');
        candidate.status = 'granted';
        candidate.epoch = receipt.epoch;
      } else {
        requireProof(['pending', 'sealed', 'hold'].includes(receipt.status), 'BAD_GRANT');
        if (receipt.status !== 'pending') candidate.status = 'sealed';
      }
      return receipt;
    }
    const offset = BigInt(event.offset);
    requireProof(
      prior &&
        prior.status === 'granted' &&
        prior.memberId === event.memberId &&
        prior.epoch === event.epoch &&
        (prior.next === undefined || offset === prior.next),
      'NOT_OWNER',
    );
    if (event.operation === 'claim') {
      requireProof(
        !prior.open && expectedClaim(event.attemptId, prior.epoch, prior.claimSequence + 1),
        'IN_FLIGHT',
      );
      // Advance before I/O, never reset at a marked offset. A lost response
      // seals this epoch. Only a newer grant can start its own sequence.
      prior.claimSequence++;
      prior.open = { offset, attemptId: event.attemptId, phase: 'claiming' };
    } else {
      requireProof(
        prior.open?.phase === 'sent' &&
          prior.open.attemptId === event.attemptId &&
          prior.open.offset === offset,
        'UNKNOWN_ATTEMPT',
      );
      prior.open.phase = 'settling';
    }
    try {
      const receipt = dispositionResponse.parse(await this.post(event));
      requireProof(
        this.assignments.get(key) === prior &&
          receipt.epoch === prior.epoch &&
          prior.open.attemptId === event.attemptId &&
          prior.open.offset === offset,
        'REVOKED_DURING_DISPATCH',
      );
      if (receipt.status === 'mark') {
        requireProof(
          event.operation === 'claim' || ['delivered', 'excluded'].includes(event.result),
          'NO_MARK',
        );
        prior.next = offset + 1n;
        delete prior.open;
      } else if (receipt.status === 'retry') {
        requireProof(event.operation === 'claim' || event.result === 'retryable', 'UNSAFE_RETRY');
        prior.next = offset;
        delete prior.open;
      } else if (receipt.status === 'hold') prior.status = 'sealed';
      else {
        requireProof(receipt.status === 'send' && event.operation === 'claim', 'NO_GRANT');
        prior.open.phase = 'sent';
      }
      return receipt;
    } catch {
      prior.status = 'sealed';
      throw new Error('OUTCOME_UNKNOWN');
    }
  }
}
