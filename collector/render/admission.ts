import { z } from 'zod';
import { deploymentId, identifier, signals, validate } from '../../lib/configuration/schema.js';

const positive = z.int().positive();
const budget = z.strictObject({
  requests: positive,
  bytes: positive,
  concurrency: positive,
  openBytes: positive,
});
const policySchema = z.strictObject({
  aggregate: budget,
  sources: z.record(identifier, budget),
  clients: z.array(identifier).min(1),
  maxAgeMs: positive,
  partitions: positive,
  deploymentId,
});
const requestSchema = z.strictObject({
  source: identifier,
  client: identifier,
  bytes: positive,
  records: positive,
  signal: z.enum(signals),
  transport: z.enum(['grpc', 'http']).optional(),
});
const callback = z.discriminatedUnion('outcome', [
  z.strictObject({
    outcome: z.literal('ack'),
    topic: z.string(),
    partition: z.int().nonnegative(),
    offset: z
      .string()
      .regex(/^(0|[1-9][0-9]{0,18})$/)
      .refine((v) => BigInt(v) <= 9223372036854775807n),
  }),
  z.strictObject({ outcome: z.literal('rejected') }),
  z.strictObject({ outcome: z.literal('unknown') }),
]);
type Policy = z.infer<typeof policySchema>;
type Request = z.infer<typeof requestSchema>;
type Call = Request & { at: number; open: number };
type Active = { call: Call; pending?: string; returned: boolean };
type Events = (event: Readonly<Record<string, unknown>>) => number;
type Return = 'success' | 'cancelled' | 'retryable' | 'rejected' | 'unknown';

// Qualified producer hook. Every synchronous acknowledgement comes from the generation-bound
// SenderJournal. A disconnected HTTP client cannot cancel or settle outstanding broker callbacks.
export class ProducerAdmission {
  private readonly policy: Policy;
  private readonly recent: Call[] = [];
  private readonly records = new Map<string, Active>();
  private readonly attempts = new Map<string, string>();
  private readonly opened = new Set<Call>();
  private sequence = 0;
  private highWater = 0;
  private failed = false;
  private stalled = false;
  constructor(
    input: Policy,
    private readonly startId: string,
    private readonly write: Events,
    private readonly now: () => number = () => performance.now(),
  ) {
    this.policy = validate(policySchema, input, 'producer limits');
    const { clients, sources } = this.policy;
    if (new Set(clients).size !== clients.length || !Object.keys(sources).length)
      throw new Error('Invalid producer limits');
    this.emit({ kind: 'HELLO' });
  }
  private fail(): never {
    this.failed = true;
    throw new Error('Unverified producer evidence');
  }
  private emit(event: Record<string, unknown>) {
    if (this.failed || !Number.isSafeInteger(++this.sequence)) return this.fail();
    try {
      if (
        this.write({ ...event, startId: this.startId, sequence: this.sequence }) === this.sequence
      )
        return;
    } catch {
      /* Saturation or missing acknowledgements invalidate the gate. */
    }
    this.fail();
  }
  private enough(input: Request, limit: z.infer<typeof budget>, source?: string) {
    const matches = (call: Call) => source === undefined || source === call.source;
    const active = Array.from(this.opened).filter(matches);
    const recent = this.recent.filter(matches);
    return (
      active.length < limit.concurrency &&
      recent.length < limit.requests &&
      active.reduce((bytes, c) => bytes + c.bytes, input.bytes) <= limit.openBytes &&
      recent.reduce((bytes, c) => bytes + c.bytes, input.bytes) <= limit.bytes
    );
  }
  admit(request: Request) {
    const input = validate(requestSchema, request, 'producer admission');
    const at = this.now();
    if (!Number.isFinite(at) || at < this.highWater || this.failed) return this.fail();
    this.highWater = at;
    while (this.recent.length && at - this.recent[0]!.at >= 1000) this.recent.shift();
    let buffered = 0;
    for (const call of this.opened) {
      if (at - call.at >= this.policy.maxAgeMs) this.stalled = true;
      if (call.client === input.client) buffered += call.open;
    }
    const requestId = 'request-' + (this.sequence + 1);
    const { signal, source, transport } = input;
    if (
      this.stalled ||
      !this.policy.clients.includes(input.client) ||
      !Object.hasOwn(this.policy.sources, source) ||
      buffered + input.records > 32 ||
      input.bytes > 4194304 ||
      !this.enough(input, this.policy.aggregate) ||
      !this.enough(input, this.policy.sources[source]!, source)
    ) {
      this.emit({ kind: 'REFUSE', signal, requestId, ...(transport && { transport }) });
      return undefined;
    }
    const recordIds = Array.from({ length: input.records }, (_, i) => requestId + '-' + i);
    this.emit({ kind: 'ADMIT', requestId, recordIds, signal, ...(transport && { transport }) });
    const call = { ...input, at, open: input.records };
    this.recent.push(call);
    this.opened.add(call);
    for (const identity of recordIds) {
      this.emit({ kind: 'BEGIN', dispatchId: identity, route: 'main', signal, identity });
      this.records.set(identity, { call, returned: false });
    }
    return recordIds;
  }
  attempt(dispatchId: string) {
    const record = this.records.get(dispatchId);
    if (!record || record.pending) return this.fail();
    const attemptId = 'attempt-' + (this.sequence + 1);
    this.emit({ kind: 'ATTEMPT', dispatchId, attemptId });
    record.pending = attemptId;
    this.attempts.set(attemptId, dispatchId);
    return attemptId;
  }
  returned(attemptId: string, outcome: Return) {
    const dispatchId = this.attempts.get(attemptId);
    if (!dispatchId) return this.fail();
    const record = this.records.get(dispatchId);
    if (!record || record.pending !== attemptId) return this.fail();
    this.emit({ kind: 'RETURN', dispatchId, attemptId, outcome });
    record.returned = true;
    delete record.pending;
    this.attempts.delete(attemptId);
  }
  settle(dispatchId: string, result: z.infer<typeof callback>) {
    const checked = callback.safeParse(result);
    const record = this.records.get(dispatchId);
    if (!checked.success || !record?.returned || record.pending) return this.fail();
    const final = checked.data;
    if (
      final.outcome === 'ack' &&
      (final.topic !== this.policy.deploymentId + '.' + record.call.signal ||
        final.partition >= this.policy.partitions)
    )
      return this.fail();
    this.emit({ kind: 'BROKER', dispatchId, ...final });
    this.emit({
      kind: 'END',
      dispatchId,
      outcome: final.outcome === 'ack' ? 'success' : final.outcome,
    });
    if (final.outcome === 'unknown') {
      this.failed = true;
      return;
    }
    this.records.delete(dispatchId);
    if (--record.call.open === 0) this.opened.delete(record.call);
  }
}
