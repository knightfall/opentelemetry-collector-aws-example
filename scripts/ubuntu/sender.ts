import { z } from 'zod';
import { decimalOffset } from '../../automation/partition.js';
import { streamPermission } from './replay-scope.js';
import { requireProof } from './authority.js';
import { activity, intake, mark, unsettled, type Activity } from './activity.js';
import type { Destination, HostRole, SenderEvidence, Signal } from './contract.js';

const id = z.string().regex(/^[a-zA-Z0-9_.:-]{1,160}$/);
const signal = z.enum(['logs', 'metrics', 'traces']);
const base = z.strictObject({ startId: id, sequence: z.int().positive() });
const dispatch = base.extend({ dispatchId: id });
const outcome = z.enum(['success', 'cancelled', 'retryable', 'rejected', 'unknown']);
const eventSchema = z.discriminatedUnion('kind', [
  base.extend({ kind: z.literal('HELLO') }),
  base.extend({
    kind: z.literal('REFUSE'),
    requestId: id,
    signal,
    transport: z.enum(['grpc', 'http']).optional(),
  }),
  base.extend({
    kind: z.literal('ADMIT'),
    transport: z.enum(['grpc', 'http']).optional(),
    requestId: id,
    signal,
    recordIds: z
      .array(id)
      .min(1)
      .max(96)
      .refine((set) => new Set(set).size === set.length),
  }),
  dispatch.extend({
    kind: z.literal('BEGIN'),
    route: z.enum(['main', 'a', 'b']),
    signal,
    identity: id,
  }),
  dispatch.extend({ kind: z.literal('ATTEMPT'), attemptId: id }),
  dispatch.extend({ kind: z.literal('RETURN'), attemptId: id, outcome }),
  dispatch.extend({
    kind: z.literal('BROKER'),
    outcome: z.enum(['ack', 'rejected', 'unknown']),
    topic: id.optional(),
    partition: z.int().nonnegative().optional(),
    offset: z.union([z.int().nonnegative(), decimalOffset]).optional(),
  }),
  dispatch.extend({ kind: z.literal('END'), outcome }),
]);
type Event = z.infer<typeof eventSchema>;
export const armSchema = z.strictObject({
  startId: id,
  bootId: id,
  invocationId: id,
  revision: z.string().regex(/^r[0-9]{4,32}$/),
  role: z.enum(['msk-ingress', 'msk-egress', 'wal-replay']),
  routes: z
    .array(z.enum(['main', 'a', 'b']))
    .min(1)
    .max(3),
  baselineRef: id,
});
export type Generation = {
  deploymentId: string;
  role: HostRole;
  revision: string;
  startId: string;
  bootId: string;
  invocationId: string;
  routes: readonly Destination[];
  baselineRef: string;
  replayQueues?: readonly string[];
};
type RecordPosition = { requestId: string; signal: Signal; at: number; sequence: number };
type Outcome = z.infer<typeof outcome>;
type Attempt = { began: number };
const outcomes = (): Record<Outcome, number> => ({
  success: 0,
  cancelled: 0,
  retryable: 0,
  rejected: 0,
  unknown: 0,
});
type Dispatch = {
  signal: Signal;
  route: Destination;
  identity: string;
  at: number;
  sequence: number;
  attempts: Record<string, Attempt>;
  open: number;
  returned: number;
  returns: Record<Outcome, number>;
  lastReturn?: Attempt & { attemptId: string; returned: number; outcome: Outcome };
  broker?: 'ack' | 'rejected' | 'unknown';
  callback?: Extract<Event, { kind: 'BROKER' }>;
};
type Journal = {
  generation: Generation;
  sequence: number;
  handshake: boolean;
  sealed: boolean;
  gap: boolean;
  admitted: number;
  refused: number;
  acknowledged: number;
  rejected: number;
  unknown: number;
  attempted: number;
  returns: Record<Outcome, number>;
  paths: Activity;
  records: Record<string, RecordPosition>;
  dispatches: Record<string, Dispatch>;
};
const copy = <T>(record: T) => structuredClone(record);

// A single writer owns each generation. The first JSON line is a complete
// checkpoint. Later lines are ordered transitions after that checkpoint.
// Replace the log atomically at the boundary, on arm and on final handoff.
export const senderLogLimit = 8 << 20;
export function senderWrite(
  state: Journal,
  event: Event | undefined,
  at: number,
  size: number,
  limit = senderLogLimit,
) {
  requireProof(Number.isSafeInteger(size) && size >= 0 && size <= limit, 'SENDER_LOG_SIZE');
  if (
    event &&
    !(state.sealed && !Object.keys(state.dispatches).length && !Object.keys(state.records).length)
  ) {
    const bytes = Buffer.from(JSON.stringify({ at, sequence: state.sequence, event }) + '\n');
    if (size > 0 && size + bytes.length <= limit) return { replace: false, bytes };
  }
  const bytes = Buffer.from(
    JSON.stringify({ at, sequence: state.sequence, checkpoint: state }) + '\n',
  );
  requireProof(bytes.length <= limit, 'SENDER_CHECKPOINT_FULL');
  return { replace: true, bytes };
}

// Every acknowledgement follows a successful durable write. A failed write permanently
// invalidates this generation. A new process cannot resurrect an unsealed journal.
export class SenderJournal {
  private readonly state: Journal;
  private readonly permitted: ReturnType<typeof streamPermission>;
  constructor(
    generation: Generation,
    private readonly persist: (state: Journal, event?: Event) => void,
    private readonly invalidate?: () => void,
  ) {
    // Only the privileged observer supplies a replay set. The ARM frame stays closed.
    armSchema
      .extend({ deploymentId: id, replayQueues: z.array(z.string()).max(9).optional() })
      .parse(generation);
    this.state = {
      generation: copy(generation),
      sequence: 0,
      handshake: false,
      sealed: false,
      gap: false,
      admitted: 0,
      refused: 0,
      acknowledged: 0,
      rejected: 0,
      unknown: 0,
      attempted: 0,
      paths: activity(),
      returns: outcomes(),
      records: Object.create(null),
      dispatches: Object.create(null),
    };
    this.permitted = streamPermission(
      generation.role === 'wal-replay',
      this.state.generation.routes,
      this.state.generation.replayQueues,
    );
  }
  private save(event?: Event) {
    requireProof(Buffer.byteLength(JSON.stringify(this.state)) <= 512 << 10, 'SENDER_FULL');
    this.persist(copy(this.state), event);
  }
  private fail() {
    this.state.gap = true;
    // Independent of both the state-size bound and the append path. A failed
    // transition must never overwrite the last durable unresolved evidence.
    if (this.invalidate) this.invalidate();
    else {
      try {
        this.save();
      } catch {
        /* no acknowledgement after a failed write */
      }
    }
  }
  arm() {
    requireProof(
      this.state.sequence === 0 && !this.state.handshake && !this.state.gap,
      'ALREADY_ARMED',
    );
    try {
      this.save();
    } catch {
      this.fail();
      throw new Error('ARM_FAILED');
    }
  }
  disconnect() {
    const s = this.state;
    if (!s.sealed || Object.keys(s.records).length || Object.keys(s.dispatches).length) {
      this.fail();
    }
  }
  seal() {
    requireProof(this.state.handshake && !this.state.gap, 'NO_SENDER');
    this.state.sealed = true;
    try {
      this.save();
    } catch {
      this.fail();
      throw new Error('SEAL_FAILED');
    }
  }
  evidence(now: number): SenderEvidence {
    const s = this.state;
    const open =
      s.generation.role === 'msk-ingress' ? Object.values(s.records) : Object.values(s.dispatches);
    return {
      startId: s.generation.startId,
      generation: s.generation.invocationId,
      sequence: s.sequence,
      handshake: s.handshake,
      sealed: s.sealed,
      gap: s.gap,
      admitted: s.admitted,
      refused: s.refused,
      acknowledged: s.acknowledged,
      rejected: s.rejected,
      unknown: s.unknown,
      outstanding: open.length,
      oldestUnsettledSeconds: Math.max(0, ...open.map((call) => now - call.at)),
    };
  }
  accept(input: unknown, now: number): number {
    const s = this.state;
    try {
      const event = eventSchema.parse(input);
      requireProof(
        !s.gap &&
          event.startId === s.generation.startId &&
          event.sequence === s.sequence + 1 &&
          (s.handshake ? event.kind !== 'HELLO' : event.kind === 'HELLO'),
        'SENDER_ORDER',
      );
      this.apply(event, now);
      s.sequence = event.sequence;
      this.save(event);
      return s.sequence;
    } catch {
      this.fail();
      throw new Error('SENDER_GAP');
    }
  }
  private apply(event: Event, now: number) {
    const s = this.state;
    const producer = s.generation.role === 'msk-ingress';
    if (event.kind === 'HELLO') {
      s.handshake = true;
      return;
    }
    // ProducerAdmission derives each request and its records from the
    // generation's exact event sequence. No settled identity can recur after
    // compaction, and a late broker callback cannot alias a later dispatch.
    if (event.kind === 'ADMIT' || event.kind === 'REFUSE')
      requireProof(
        producer && !s.sealed && event.requestId === 'request-' + event.sequence,
        'ADMISSION',
      );
    if (event.kind === 'REFUSE') {
      s.refused++;
      intake(s.paths, 'refused', event.signal, event.transport);
      return;
    }
    if (event.kind === 'ADMIT') {
      requireProof(
        event.recordIds.every((record, index) => record === event.requestId + '-' + index),
        'RECORD_ID',
      );
      for (const id of event.recordIds) {
        requireProof(!s.records[id], 'DUPLICATE_RECORD');
        s.records[id] = {
          requestId: event.requestId,
          signal: event.signal,
          at: now,
          sequence: event.sequence,
        };
      }
      s.admitted += event.recordIds.length;
      intake(s.paths, 'accepted', event.signal, event.transport);
      return;
    }
    const current = s.dispatches[event.dispatchId];
    if (event.kind === 'BEGIN') {
      requireProof(
        !current &&
          (producer || !s.sealed) &&
          this.permitted(event.route, event.signal) &&
          !Object.values(s.dispatches).some(
            (d) =>
              d.identity === event.identity && d.route === event.route && d.signal === event.signal,
          ),
        'DISPATCH',
      );
      if (producer)
        requireProof(
          event.route === 'main' &&
            event.dispatchId === event.identity &&
            s.records[event.identity]?.signal === event.signal,
          'UNBOUND_RECORD',
        );
      else {
        s.admitted++;
        if (s.generation.role === 'msk-egress')
          intake(s.paths, 'accepted', event.signal, event.route);
      }
      unsettled(s.paths, event.route + '/' + event.signal, 1);
      s.dispatches[event.dispatchId] = {
        route: event.route,
        signal: event.signal,
        identity: event.identity,
        at: now,
        sequence: event.sequence,
        attempts: Object.create(null),
        open: 0,
        returned: 0,
        returns: outcomes(),
      };
      return;
    }
    requireProof(current, 'UNKNOWN_DISPATCH');
    const path = current.route + '/' + current.signal;
    if (event.kind === 'ATTEMPT') {
      // The generation's event sequence never repeats. Binding the attempt
      // to this sequence lets us discard settled children without allowing
      // a delayed return to match a later retry under the same dispatch.
      requireProof(!current.broker && event.attemptId === 'attempt-' + event.sequence, 'ATTEMPT');
      current.attempts[event.attemptId] = { began: event.sequence };
      current.open++;
      s.attempted++;
    } else if (event.kind === 'RETURN') {
      const attempt = current.attempts[event.attemptId];
      requireProof(attempt, 'UNMATCHED_RETURN');
      current.lastReturn = {
        ...attempt,
        attemptId: event.attemptId,
        returned: event.sequence,
        outcome: event.outcome,
      };
      delete current.attempts[event.attemptId];
      current.open--;
      current.returned++;
      current.returns[event.outcome]++;
      s.returns[event.outcome]++;
      if (event.outcome !== 'success') mark(s.paths.sendFailed, path);
    } else if (event.kind === 'BROKER') {
      requireProof(
        producer &&
          !current.broker &&
          current.open + current.returned > 0 &&
          (event.outcome === 'ack'
            ? event.topic === s.generation.deploymentId + '.' + current.signal &&
              event.partition !== undefined &&
              event.offset !== undefined
            : event.topic === undefined &&
              event.partition === undefined &&
              event.offset === undefined),
        'PRODUCER_CALLBACK',
      );
      current.broker = event.outcome;
      current.callback = event;
    } else {
      requireProof(
        !current.open &&
          current.returned > 0 &&
          ['success', 'rejected', 'unknown'].includes(event.outcome),
        'UNSETTLED',
      );
      if (producer)
        requireProof(
          current.broker === (event.outcome === 'success' ? 'ack' : event.outcome),
          'CALLBACK_REQUIRED',
        );
      else if (event.outcome === 'success')
        requireProof(current.returns.success > 0, 'SINK_CONFIRMATION_REQUIRED');
      if (event.outcome === 'unknown') {
        mark(s.paths.sendFailed, path);
        s.unknown++;
        s.sealed = true;
        s.gap = true;
        return;
      }
      if (event.outcome === 'success') s.acknowledged++;
      else {
        s.rejected++;
        mark(s.paths.sendFailed, path);
        if (s.generation.role === 'msk-egress')
          intake(s.paths, 'refused', current.signal, current.route);
        else if (producer) intake(s.paths, 'refused', current.signal);
      }
      unsettled(s.paths, path, -1);
      if (producer) delete s.records[current.identity];
      delete s.dispatches[event.dispatchId];
    }
  }
}
