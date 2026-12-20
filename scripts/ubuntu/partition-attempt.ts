import { randomUUID } from 'node:crypto';

// This is a local receiver-to-host contract. The controller independently
// fences assignments and deduplicates the complete opaque attempt ID.
function prefix(epoch: number, sequence: number) {
  if (![epoch, sequence].every((value) => Number.isSafeInteger(value) && value > 0))
    throw new Error('CLAIM_COUNTER_EXHAUSTED');
  return 'claim-' + epoch + '-' + sequence + '-';
}
export function claimAttempt(epoch: number, sequence: number) {
  return prefix(epoch, sequence) + randomUUID();
}
export function expectedClaim(id: string, epoch: number, sequence: number) {
  const head = prefix(epoch, sequence);
  return (
    id.startsWith(head) &&
    /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(
      id.slice(head.length),
    )
  );
}
