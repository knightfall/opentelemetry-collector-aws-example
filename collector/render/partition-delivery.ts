import { claimAttempt } from '../../scripts/ubuntu/partition-attempt.js';
import {
  decimalOffset,
  dispositionRequest,
  type DispositionRequest,
  type DispositionResponse,
} from '../../automation/partition.js';
import type { Assignment } from '../../automation/dispositions.js';
import { signals, type Signal } from '../../lib/configuration/schema.js';
import { readRouteHeaders, type RawHeader } from '../../lib/releases/eligibility.js';
import { countItems } from '../forwarder/protobuf.js';

export type RawRecord = {
  topic: string;
  topicId: string;
  partition: number;
  offset: string;
  value: Uint8Array;
  headers: readonly RawHeader[];
};
export type DeliveryHooks = {
  pause(): void;
  journal(event: Assignment): void;
  resume(): void;
  submit(event: DispositionRequest): Promise<DispositionResponse>;
  // The instrumented receiver validates the original bytes with its OTLP decoder before any
  // metadata conversion and reports the individual resource counts, including empty resources.
  decode(signal: Signal, payload: Uint8Array): readonly number[];
  deliver(
    record: RawRecord,
  ): Promise<'delivered' | 'retryable' | 'permanent' | 'unknown' | 'partial'>;
  mark(offset: string): void;
};
type Permit = { assignment: Assignment; epoch: number; next: string; claimSequence: number };

function rawEligibility(input: RawRecord, assignment: Assignment, hooks: DeliveryHooks) {
  const flags = readRouteHeaders(input.headers);
  const [deployment, route, name, ...extra] = assignment.group.split('.');
  const signal = signals.find((s) => s === name);
  if (
    !signal ||
    deployment !== assignment.deploymentId ||
    extra.length ||
    (route !== 'a' && route !== 'b' && route !== 'main') ||
    input.topic !== deployment + '.' + signal ||
    input.topic !== assignment.topic ||
    input.topicId !== assignment.topicId ||
    input.partition !== assignment.partition ||
    input.value.length === 0 ||
    input.value.length > 5242880
  )
    throw new Error('Invalid Kafka record');
  const resources = hooks.decode(signal, input.value);
  if (
    !resources.length ||
    resources.some((n) => !Number.isSafeInteger(n) || n <= 0) ||
    resources.reduce((total, count) => total + count, 0) !== countItems(signal, input.value)
  )
    throw new Error('Invalid OTLP record');
  return route === 'main' || flags[route] === '1';
}

// A qualified receiver creates one gate for each group and partition. The published binary
// has no matching callback hooks, so requireRuntimeGuards prevents it from bypassing this gate.
export class PartitionDelivery {
  private readonly pending: Assignment[] = [];
  private last: Assignment | undefined;
  private current: Permit | undefined;
  private maximumEpoch = 0;
  private submitting = false;
  private processing = false;
  private poisoned = false;
  constructor(private readonly hooks: DeliveryHooks) {}
  private block(): never {
    this.current = undefined;
    this.hooks.pause();
    throw new Error('Kafka partition blocked pending reconciliation');
  }
  callback(input: Assignment) {
    // Local operations only. The receiver continues polling and invokes reconcile after the callback.
    this.current = undefined;
    this.hooks.pause();
    try {
      const event = dispositionRequest.parse(input);
      if (
        this.poisoned ||
        (event.operation !== 'assign' && event.operation !== 'revoke') ||
        this.pending.length >= 64 ||
        (this.last &&
          (event.sequence <= this.last.sequence ||
            event.eventId === this.last.eventId ||
            event.partition !== this.last.partition ||
            event.group !== this.last.group ||
            event.clusterArn !== this.last.clusterArn ||
            event.topicId !== this.last.topicId ||
            event.topic !== this.last.topic ||
            event.deploymentId !== this.last.deploymentId ||
            event.startId !== this.last.startId ||
            event.bootId !== this.last.bootId ||
            event.routeGeneration !== this.last.routeGeneration))
      )
        throw new Error();
      this.hooks.journal(structuredClone(event));
      this.pending.push(event);
      this.last = event;
    } catch {
      this.poisoned = true;
      this.block();
    }
  }
  async reconcile(verifiedNext: string) {
    const event = this.pending[0];
    if (
      !event ||
      this.submitting ||
      this.poisoned ||
      this.processing ||
      !decimalOffset.safeParse(verifiedNext).success
    )
      return this.block();
    this.submitting = true;
    try {
      const receipt = await this.hooks.submit(event);
      if (receipt.status === 'pending') return 'pending';
      if (
        receipt.status !== 'sealed' &&
        (event.operation !== 'assign' ||
          receipt.status !== 'granted' ||
          !Number.isSafeInteger(receipt.epoch) ||
          receipt.epoch <= this.maximumEpoch)
      )
        return this.block();
      this.pending.shift();
      if (receipt.status === 'granted') {
        this.maximumEpoch = receipt.epoch;
        if (this.last === event && !this.pending.length && !this.poisoned) {
          this.current = {
            assignment: event,
            epoch: receipt.epoch,
            next: verifiedNext,
            claimSequence: 0,
          };
          this.hooks.resume();
          return 'granted';
        }
      }
      return 'paused';
    } catch {
      return this.block();
    } finally {
      this.submitting = false;
    }
  }
  private requireCurrent(snapshot: Permit) {
    if (this.current !== snapshot || this.poisoned) this.block();
  }
  async process(input: RawRecord): Promise<'marked' | 'retry'> {
    const permit = this.current;
    if (!permit || this.processing || input.offset !== permit.next) return this.block();
    this.processing = true;
    try {
      const {
        operation: _operation,
        sequence: _sequence,
        eventId: _event,
        ...binding
      } = permit.assignment;
      const record = structuredClone(input);
      const eligible = rawEligibility(record, permit.assignment, this.hooks);
      const request = {
        ...binding,
        epoch: permit.epoch,
        offset: record.offset,
        attemptId: claimAttempt(permit.epoch, ++permit.claimSequence),
      };
      this.requireCurrent(permit);
      const claim = await this.hooks.submit({ ...request, operation: 'claim' });
      this.requireCurrent(permit);
      if (claim.epoch !== permit.epoch) return this.block();
      if (claim.status === 'retry') return 'retry';
      if (claim.status === 'send') {
        const answer = eligible ? await this.hooks.deliver(record) : 'excluded';
        this.requireCurrent(permit);
        // A partial success is terminal for automatic delivery. The observer records its count.
        const result = answer === 'partial' ? 'permanent' : answer;
        const settlement = await this.hooks.submit({ ...request, operation: 'settle', result });
        this.requireCurrent(permit);
        if (settlement.epoch !== permit.epoch) return this.block();
        if (result === 'retryable' && settlement.status === 'retry') return 'retry';
        if ((result !== 'delivered' && result !== 'excluded') || settlement.status !== 'mark')
          return this.block();
      } else if (claim.status !== 'mark') return this.block();
      this.requireCurrent(permit);
      this.hooks.mark(record.offset);
      permit.next = String(BigInt(record.offset) + 1n);
      return 'marked';
    } catch {
      return this.block();
    } finally {
      this.processing = false;
    }
  }
}
