// Synthetic in-memory state bound. Excludes transport, IPC, disk, and service latency.
import assert from 'node:assert/strict';
import { JournalClient, journalLimits } from '../../scripts/ubuntu/delivery.js';
import { hash } from '../../scripts/ubuntu/system.js';
import type { JournalEvent } from '../../scripts/ubuntu/contract.js';

const writer = {
  deploymentId: 'example',
  instanceId: 'i-0123456789abcdef0',
  bootId: 'abcde000-1234-1234-1234-123456789abc',
  startId: 'launch',
  revision: 'r0042',
  volumeId: 'vol-0123456789abcdef0',
  sourceVolumeId: 'vol-0123456789abcdef0',
  queueGeneration: 1,
};
const routes = ['main', 'a', 'b'] as const;
const signals = ['traces', 'metrics', 'logs'] as const;
const width = 128;

function measure() {
  assert.ok(global.gc, 'run with --expose-gc');
  global.gc();
  const { heapUsed, rss } = process.memoryUsage();
  return { heapUsed, rss };
}

async function main() {
  let sequence = 0,
    serial = 0;
  const client = new JournalClient(
    { ...writer, routes },
    async (data) => ({
      recorded: true,
      eventId: (data as JournalEvent).eventId,
      sha256: hash(JSON.stringify(data)),
      sequence: ++sequence,
    }),
    () => {},
  );
  const start = measure();
  for (const route of routes) {
    for (const signal of signals) {
      for (let index = 0; index < journalLimits.active + journalLimits.recent; index++) {
        const item = String(++serial).padStart(width, 'x');
        const event = { ...writer, route, signal, itemIds: [item] };
        const submit = (boundary: JournalEvent['boundary']) => {
          const attemptId =
            boundary === 'ATTEMPT' || boundary === 'RETRY'
              ? String(serial).padStart(width, 't')
              : undefined;
          // Decode a fresh event as if received over IPC. Avoid sharing JS string slices.
          const data = JSON.parse(
            JSON.stringify({
              ...event,
              eventId: String(sequence + 1).padStart(width, 'e'),
              boundary,
              attemptId,
            }),
          );
          return client.append(data);
        };
        await submit('INTENT');
        // Leave one active slot to advance the cache, then fill that slot last.
        if (index + 1 === journalLimits.active + journalLimits.recent) break;
        await submit('ADMITTED');
        await submit('ATTEMPT');
        if (index >= journalLimits.active - 1) await submit('RETRY');
      }
    }
  }
  const current = measure();
  const streams = routes.length * signals.length;
  const { active, recent } = client.facts();
  assert.equal(active, journalLimits.active * streams);
  assert.equal(recent, journalLimits.recent * streams);
  console.log(
    JSON.stringify({
      node: process.version,
      streams,
      width,
      events: sequence,
      active,
      recent,
      heapGrowthBytes: current.heapUsed - start.heapUsed,
      rssBytes: current.rss,
    }),
  );
}
await main();
