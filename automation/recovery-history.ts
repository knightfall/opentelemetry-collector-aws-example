import type { Destination, StartPermit } from '../scripts/ubuntu/contract.js';
import { deployment, requireEvidence } from './contracts.js';
import { validateInterval, type Interval } from './readJournal.js';
import type { Source } from './recovery-state.js';
import { startKey } from './registry.js';
import { required, type Store } from './store.js';

// A clean restart does not delete a disabled exporter's files. Only accept
// complete, empty triples bound to a stopped writer and its immutable interval.
export async function drainedEvidence(
  db: Store,
  deploymentId: string,
  source: Pick<
    Source,
    'volumeId' | 'uuid' | 'owner' | 'queueGeneration' | 'startId' | 'drainedRoutes'
  >,
  active: readonly Destination[],
): Promise<Interval['queues']> {
  const rows: Interval['queues'] = [];
  for (const [route, receipt] of Object.entries(source.drainedRoutes ?? {})) {
    requireEvidence(
      (route === 'a' || route === 'b') &&
        !active.includes(route) &&
        receipt.startId !== source.startId,
      'DRAINED_ROUTE_CONFLICT',
    );
    const [writer, audit] = await Promise.all([
      required<StartPermit>(db, startKey(deploymentId, source.owner, receipt.startId)),
      required<Interval>(
        db,
        deployment(deploymentId, 'INTERVAL#' + source.volumeId + '#' + receipt.startId),
      ),
    ]);
    const permit = writer.value;
    const interval = validateInterval(
      {
        deploymentId,
        schemaVersion: 1,
        operationId: receipt.operationId,
        startId: receipt.startId,
        sourceVolumeId: source.volumeId,
        volumeId: source.volumeId,
        queueGeneration: source.queueGeneration,
      },
      audit.value,
    );
    const queues = interval.queues.filter((q) => q.route === route);
    requireEvidence(
      permit.state === 'STOPPED' &&
        permit.unit === 'collector' &&
        permit.instanceId === source.owner &&
        permit.startId === receipt.startId &&
        permit.volumeId === source.volumeId &&
        permit.filesystemUuid === source.uuid &&
        permit.queueGeneration === source.queueGeneration &&
        permit.routes.includes(route) &&
        interval.digest === receipt.digest &&
        queues.length === 3 &&
        interval.queues.every((q) => q.pending === '0'),
      'DRAINED_ROUTE_CONFLICT',
    );
    rows.push(...queues);
  }
  return rows;
}
