import { COLLECTOR_LOCK, EXAMPLE_LOCK } from '../../lib/releases/collector-lock.js';
import { reviewedWalBinary } from '../../lib/releases/wal-lock.js';
import { sha256 } from '../../lib/releases/manifest.js';
import { validate } from '../../lib/configuration/schema.js';
import {
  journalEvent,
  journalReceipt,
  type HostRole,
  type JournalEvent,
  type JournalReceipt,
} from '../../scripts/ubuntu/contract.js';

const guards = {
  'ebs-ingress': [
    'dispatch-preserves-items',
    'journal-before-ack',
    'journal-before-release',
    'admission-bounds',
  ],
  'wal-replay': [
    'dispatch-preserves-items',
    'journal-before-ack',
    'journal-before-release',
    'atomic-requeue',
    'first-insert',
    'sender-accounting',
  ],
  'msk-ingress': ['producer-settlement', 'admission-bounds', 'sender-accounting'],
  'msk-egress': [
    'assignment-fence',
    'raw-route-validation',
    'durable-dispositions',
    'sender-accounting',
    'first-insert',
  ],
} as const;
export type RuntimeProof = {
  role: HostRole;
  binarySha256: string;
  verified: readonly string[];
  expiresAt: number;
};

// Qualification is bound to reviewed bytes. The published stock pin has known gaps on all four paths.
// No CLI flag, YAML knob, or external claim can waive an unqualified binary.
export function requireRuntimeGuards(
  role: HostRole,
  binarySha256: string,
  proof?: RuntimeProof,
): void {
  const recognized =
    role === 'wal-replay'
      ? reviewedWalBinary(binarySha256)
      : binarySha256 === COLLECTOR_LOCK.binarySha256;
  if (binarySha256 === EXAMPLE_LOCK.binarySha256 || !recognized) {
    throw new Error('Collector build is not qualified for production admission or replay');
  }
  if (
    !proof ||
    proof.role !== role ||
    proof.binarySha256 !== binarySha256 ||
    !Number.isSafeInteger(proof.expiresAt) ||
    proof.expiresAt <= Math.floor(Date.now() / 1000) ||
    !guards[role].every((name) => proof.verified.includes(name))
  ) {
    throw new Error('Missing independent runtime evidence');
  }
}

const scopeKeys = [
  'deploymentId',
  'instanceId',
  'bootId',
  'startId',
  'revision',
  'volumeId',
  'sourceVolumeId',
  'route',
  'signal',
  'queueGeneration',
] as const;
type JournalIdentity = Pick<JournalEvent, (typeof scopeKeys)[number]>;
type Item = { boundary: JournalEvent['boundary']; attempt?: string | undefined };
type Append = (event: JournalEvent) => Promise<JournalReceipt>;

// One gate per writer and queue, synchronously ordered. The independent journal owns durable history.
// A failed append poisons this writer. Only a fenced interval reconciliation can settle uncertainty.
export class JournalGate {
  // Keep only unsettled operations resident. An outage can leave millions
  // of ADMITTED entries in the independent journal for a single queue.
  private readonly active = new Map<string, Item>();
  private readonly recent = new Map<string, Item>();
  get occupancy() {
    return { active: this.active.size, recent: this.recent.size, receipts: this.recorded.size };
  }
  private item(id: string) {
    return this.active.get(id) ?? this.recent.get(id);
  }
  private remember<T>(cache: Map<string, T>, id: string, value: T) {
    cache.delete(id);
    cache.set(id, value);
    if (cache.size > 1024) cache.delete(cache.keys().next().value!);
  }
  private readonly recorded = new Map<string, JournalReceipt>();
  private sequence = 0;
  private pending = false;
  private blocked = false;
  private readonly identity: JournalIdentity;
  constructor(
    identity: JournalIdentity,
    private readonly append: Append,
  ) {
    this.identity = { ...identity };
  }

  private require(confirmed: boolean): asserts confirmed {
    if (!confirmed || this.blocked || this.pending) throw new Error('Unverified WAL boundary');
  }
  requireAcknowledged(ids: readonly string[]) {
    this.require(ids.length > 0 && ids.every((id) => this.item(id)?.boundary === 'ADMITTED'));
  }
  requireComplete(ids: readonly string[]) {
    this.require(ids.length > 0 && ids.every((id) => this.item(id)?.boundary === 'DELIVERED'));
  }
  private allowed(event: JournalEvent, previous?: Item) {
    switch (event.boundary) {
      case 'INTENT':
        return !previous;
      case 'ADMITTED':
      case 'REJECTED':
        return previous?.boundary === 'INTENT';
      case 'ATTEMPT':
        return (
          !previous ||
          previous.boundary === 'ADMITTED' ||
          (previous?.boundary === 'RETRY' && previous.attempt !== event.attemptId)
        );
      case 'DELIVERED':
      case 'RETRY':
      case 'PERMANENT':
      case 'UNKNOWN':
        return previous?.boundary === 'ATTEMPT' && previous.attempt === event.attemptId;
    }
  }
  async record(input: JournalEvent) {
    this.require(true);
    const event = validate(journalEvent, input, 'journal event');
    const digest = sha256(Buffer.from(JSON.stringify(event)));
    const prior = this.recorded.get(event.eventId);
    if (prior && prior.sha256 === digest) return prior;
    const opens = event.boundary === 'INTENT' || event.boundary === 'ATTEMPT';
    const needsHistory = event.boundary === 'ATTEMPT' && event.itemIds.some((id) => !this.item(id));
    if (
      prior ||
      (opens && this.active.size + event.itemIds.length > 4096) ||
      !scopeKeys.every((key) => event[key] === this.identity[key]) ||
      !event.itemIds.every((id) => this.allowed(event, this.item(id)))
    ) {
      this.blocked = true;
      throw new Error('Conflicting journal event');
    }
    this.pending = true;
    try {
      const receipt = validate(
        journalReceipt,
        await this.append(structuredClone(event)),
        'journal receipt',
      );
      if (
        event.eventId !== receipt.eventId ||
        receipt.sha256 !== digest ||
        receipt.sequence <= this.sequence ||
        (needsHistory && !receipt.prior) ||
        (receipt.prior &&
          (event.boundary !== 'ATTEMPT' ||
            receipt.prior.sourceVolumeId !== event.sourceVolumeId ||
            receipt.prior.queueGeneration !== event.queueGeneration ||
            receipt.prior.states.length !== event.itemIds.length ||
            receipt.prior.states.some((state, i) => {
              const previous = this.item(event.itemIds[i]!);
              return previous && previous.boundary !== state;
            })))
      ) {
        throw new Error('Mismatched journal evidence');
      }
      this.sequence = receipt.sequence;
      this.remember(this.recorded, event.eventId, Object.freeze(receipt));
      for (const id of event.itemIds) {
        this.active.delete(id);
        this.recent.delete(id);
        const observed = { boundary: event.boundary, attempt: event.attemptId };
        if (opens) this.active.set(id, observed);
        else this.remember(this.recent, id, observed);
      }
      if (event.boundary === 'UNKNOWN' || event.boundary === 'PERMANENT') this.blocked = true;
      return receipt;
    } catch {
      this.blocked = true;
      throw new Error('WAL journal unavailable or inconsistent');
    } finally {
      this.pending = false;
    }
  }
}
