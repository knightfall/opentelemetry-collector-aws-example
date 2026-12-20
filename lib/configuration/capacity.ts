import { offsetRetentionMinutes, workerMemoryMiB } from '../constructs/broker-policy.js';
import type { BufferPlan } from '../types.js';
import { estimateCost } from './cost.js';
import { capacityEvidence, type CapacityEvidence } from './evidence.js';
import { validateSettings } from './resolve.js';
import { signals, validate, type Settings } from './schema.js';
import { queueDemand } from './wal-queues.js';

export type { CapacityEvidence } from './evidence.js';
export const GiB = 2 ** 30;
const MiB = 2 ** 20;
function limit(field: string, value: number, bound: number) {
  if (!Number.isFinite(value) || !Number.isFinite(bound) || value > bound) {
    throw new Error(`CAPACITY_INVALID ${field}: ${value} exceeds ${bound}`);
  }
  return bound - value;
}

type Mode = Settings['durability'];
type Input<M extends Mode> = Extract<Settings, { durability: M }>;
type Evidence<M extends Mode> = Extract<CapacityEvidence, { durability: M }>;

function walPlan(s: Input<'ebs'>, e: Evidence<'ebs'>, catchUpSeconds: number, factor: number) {
  const { wal } = s;
  const { shares, largest, queueBytesPerSignal } = queueDemand(s, e.startingBytes);
  const total = shares.reduce((sum, p) => sum + p.bytes, 0);
  const occupied = shares.reduce((sum, p) => sum + p.initial, 0);
  const physicalRate = shares.reduce((sum, p) => sum + p.rate, 0) * wal.physicalMultiplier;
  const logicalRunway = (bytes: number) =>
    Math.min(...shares.map((p) => (bytes - p.initial) / p.rate));
  // Observations constrain the current writer. They never select the cap
  // rendered for a new release. Available disk already excludes reserves.
  if (e.deployedQueueBytes !== undefined)
    limit('deployedQueueBytes', largest, e.deployedQueueBytes);
  if (e.deployedAvailableBytes !== undefined)
    limit(
      'deployedAvailableBytes',
      physicalRate * s.sizing.outageHours * 3600,
      e.deployedAvailableBytes,
    );
  const existing =
    e.deployedQueueBytes !== undefined || e.deployedAvailableBytes !== undefined
      ? {
          logicalRunwaySeconds:
            e.deployedQueueBytes === undefined ? null : logicalRunway(e.deployedQueueBytes),
          physicalRunwaySeconds:
            e.deployedAvailableBytes === undefined ? null : e.deployedAvailableBytes / physicalRate,
        }
      : undefined;
  const fixed = wal.reserveGiB * GiB + e.parkedBytes + e.temporaryBytes;
  const footprint = (bytes: number) => (bytes * wal.physicalMultiplier + fixed) / GiB;
  const walGiB = Math.ceil(footprint(total) / wal.initialUtilizationTarget);
  const logicalRunwaySeconds = logicalRunway(queueBytesPerSignal);
  const physicalRunwaySeconds =
    (walGiB * GiB - fixed - occupied * wal.physicalMultiplier) / physicalRate;
  const maximumFootprintGiB = footprint(queueBytesPerSignal * shares.length);
  limit('maxGiB', Math.max(walGiB, maximumFootprintGiB), wal.maxGiB);
  const firstGrowthGiB = Math.ceil(walGiB * 1.5);
  const branches = e.hostRequestsPerSecond * s.routes.length;
  const iopsDemand = branches * e.ioPerBranch + e.recoveryIops;
  const throughput = (branches * e.bytesPerBranch) / MiB + e.recoveryMiBps;
  const iopsHeadroom = limit(
    'IOPS',
    iopsDemand,
    Math.min(wal.iops, e.instanceIops) * e.operatingFraction,
  );
  const throughputHeadroomMiBps = limit(
    'MiB/s',
    throughput,
    Math.min(wal.throughputMiBps, e.instanceMiBps) * e.operatingFraction,
  );
  const j = e.journal;
  if (j.limitsRef !== s.evidence.limitsRef) throw new Error('CAPACITY_INVALID journal.limitsRef');
  const journalEntriesPerSecond = 4 * branches + 2 * j.retriesPerSecond + j.extraEntriesPerSecond;
  const peakEntries = Math.max(
    j.burstEntriesPerSecond,
    journalEntriesPerSecond + 2 * branches * (factor - 1),
  );
  // The root disk carries the per-stream outbox and channel evidence.
  // Each event requires 3 atomic saves, each syncing the file and its
  // parent. Keep the session's synchronous critical section in the budget
  // even while requests to distinct streams can wait for HTTPS in parallel.
  const peakLocalSyncs = 6 * peakEntries;
  const rootIopsDemand = j.rootIopsPerEntry * peakEntries + j.otherRootIops;
  const rootMiBpsDemand = (j.rootBytesPerEntry * peakEntries) / MiB + j.otherRootMiBps;
  const hottestStreamUtilization = (peakEntries * j.hottestStreamShare * j.meanCycleMs) / 1000;
  limit('journal root IOPS', rootIopsDemand, 3000 * e.operatingFraction);
  limit('journal root MiB/s', rootMiBpsDemand, 125 * e.operatingFraction);
  limit(
    'combined instance IOPS',
    iopsDemand + rootIopsDemand,
    e.instanceIops * e.operatingFraction,
  );
  limit(
    'combined instance MiB/s',
    throughput + rootMiBpsDemand,
    e.instanceMiBps * e.operatingFraction,
  );
  limit('journal local syncs/s', peakLocalSyncs, j.syncsPerSecondLimit * e.operatingFraction);
  limit(
    'journal serialized fraction',
    (peakEntries * j.serializedLocalMs) / 1000,
    e.operatingFraction,
  );
  limit('journal hottest stream fraction', hottestStreamUtilization, e.operatingFraction);
  limit('journal hottest stream share', 1 / shares.length, j.hottestStreamShare);
  limit('journal local service ms', j.serializedLocalMs, j.meanCycleMs);
  limit('journal mean ms', j.meanCycleMs, j.tailLatencyMs);
  limit('fleet requests/s', e.fleetRequestsPerSecond, e.hostRequestsPerSecond * s.compute.desired);
  limit('host requests/s', e.hostRequestsPerSecond, e.fleetRequestsPerSecond);
  // FIFO, sync and disk constraints apply to one host. The same service
  // must accept every host's burst, including active recovery writers.
  const priced = (appends: number, hosts: number) => ({
    journalAppends: appends * hosts,
    journalReads: j.readbacksPerSecond * hosts,
    endpointBytes: (appends + j.readbacksPerSecond) * j.bytesPerEntry * hosts,
    retainedGiB: (appends * hosts * j.bytesPerEntry * j.retentionHours * 3600) / GiB,
  });
  const journalWriters = s.compute.max + e.cost.cloneLimit;
  const fleetJournal = priced(peakEntries, journalWriters);
  limit(
    'fleet journal appends/s',
    fleetJournal.journalAppends,
    j.appendLimit * e.operatingFraction,
  );
  limit('fleet journal readbacks/s', fleetJournal.journalReads, j.readLimit * e.operatingFraction);
  limit(
    'fleet journal bytes/s',
    fleetJournal.endpointBytes,
    j.bytesPerSecondLimit * e.operatingFraction,
  );
  limit('journal deadline ms', 2 * j.tailLatencyMs + e.syncTailMs, e.senderDeadlineMs);
  limit('journal reconciliation s', j.reconciliationSeconds, j.retentionHours * 3600);
  const buffer = {
    durability: 'ebs',
    walGiB,
    reserveGiB: wal.reserveGiB,
    maxWalGiB: wal.maxGiB,
    queueBytesPerSignal,
    iops: wal.iops,
    throughputMiBps: wal.throughputMiBps,
  } satisfies BufferPlan;
  return {
    buffer,
    shares,
    journalWriters,
    fleetJournal,
    initialDemandGiB: footprint(total),
    maximumFootprintGiB,
    firstGrowthGiB,
    growthBlocked: firstGrowthGiB > wal.maxGiB,
    journalEntriesPerSecond,
    peakEntries,
    peakLocalSyncs,
    rootIopsDemand,
    rootMiBpsDemand,
    hottestStreamUtilization,
    iopsDemand,
    iopsHeadroom,
    throughputHeadroomMiBps,
    ...(existing && { existing }),
    logicalRunwaySeconds,
    physicalRunwaySeconds,
    minimumRunwaySeconds: Math.min(logicalRunwaySeconds, physicalRunwaySeconds),
    cost: estimateCost(
      s,
      buffer,
      e.cost,
      priced(journalEntriesPerSecond, s.compute.desired),
      fleetJournal,
      catchUpSeconds,
    ),
  };
}

function brokerPlan(s: Input<'msk'>, e: Evidence<'msk'>, catchUpSeconds: number, factor: number) {
  const { msk } = s;
  const partitions = msk.partitionsPerSignal;
  const rate = msk.brokerInputBytesPerSecond;
  const groups = s.routes.length * signals.length;
  const assignments = partitions * groups;
  const retention = msk.retentionHours * 3600;
  // Offset evidence can shorten the known window. Broker storage must still
  // accommodate the entire topic lifetime, even when commits expire sooner.
  const horizon = Math.min(retention, e.offsetRetentionHours * 3600, offsetRetentionMinutes * 60);
  const reserve = e.detectionSeconds + e.repairSeconds + catchUpSeconds + e.marginSeconds;
  const maxDisabledSeconds = horizon - reserve;
  if (s.sizing.outageHours * 3600 >= maxDisabledSeconds)
    throw new Error('CAPACITY_INVALID retention');
  const weights = Object.values(s.sizing.signalWeights);
  const hottest = Math.max(...weights) / weights.reduce((sum, n) => sum + n, 0);
  limit(
    'partition retention bytes',
    (rate * retention * hottest * e.hottestPartitionSkew) / partitions,
    e.partitionRetentionBytes,
  );
  // Each signal is produced once. Replicas multiply storage, groups multiply reads and assignments.
  const brokerGiB = Math.ceil(
    (rate * retention * 3 * msk.storageMultiplier * msk.brokerSkew) /
      (GiB * msk.brokers * msk.targetOccupancy),
  );
  limit('maxBrokerGiB', brokerGiB, msk.maxBrokerGiB);
  limit(
    'broker partitions',
    Math.ceil((partitions * signals.length * 3) / msk.brokers),
    e.maxPartitionsPerBroker,
  );
  limit(
    'broker read MiB/s',
    (rate * s.routes.length * factor * msk.brokerSkew) / MiB,
    e.brokerReadMiBpsLimit,
  );
  limit('broker write MiB/s', (rate * 3 * msk.brokerSkew) / MiB, e.brokerWriteMiBpsLimit);

  const limiterDemandMiB =
    assignments * (e.encodedBatchMiB * e.batchesPerAssignment + e.decodedAndRetryMiB) +
    e.baselineMiB;
  const { hard, spike } = workerMemoryMiB;
  if (e.hardLimitMiB !== hard || e.spikeMiB !== spike)
    throw new Error('CAPACITY_INVALID worker softLimitMiB evidence differs from deployed limiter');
  const softLimitMiB = hard - spike;
  if (limiterDemandMiB >= softLimitMiB) throw new Error('CAPACITY_INVALID worker softLimitMiB');
  limit('spikeMiB', e.peakGrowthPerSecondMiB, spike);
  limit('workerMiB', hard + e.otherRssMiB + e.systemMiB, e.workerMiB);
  const peakSignal = Math.max(...Object.values(e.recordsPerSecond)) * factor;
  const minimumPartitions = Math.ceil(
    (peakSignal * e.meanFullCycleMs) / 1000 / e.operatingFraction,
  );
  const perKey = (peakSignal * e.hottestPartitionSkew) / partitions;
  limit('partitions', minimumPartitions, partitions);
  limit('partitions hottest cycle', (perKey * e.meanFullCycleMs) / 1000, e.operatingFraction);
  limit('cycle deadline ms', e.tailCycleMs, e.cycleDeadlineMs);
  const minimumCallsPerSecond =
    2 * factor * Object.values(e.recordsPerSecond).reduce((a, b) => a + b, 0);
  const callsBeforeOverhead = minimumCallsPerSecond * s.routes.length;
  // An accepted record makes two calls. The claim adds a third, immutable
  // attempt row. Settlement touches only the owner and disposition.
  const pair = (size: number) => Math.ceil(e.itemBytes / size) + Math.ceil(e.ownerBytes / size);
  const writesPerRecord = 2 * (2 * pair(1024) + Math.ceil(e.attemptBytes / 1024));
  const readsPerRecord = 2 * pair(4096) + Math.ceil(e.attemptBytes / 4096);
  limit('readUnitsPerCall', readsPerRecord / 2, e.readUnitsPerCall);
  const units = writesPerRecord / 2;
  const writesBeforeOverhead = callsBeforeOverhead * units;
  const readsBeforeOverhead = (callsBeforeOverhead * readsPerRecord) / 2;
  const calls = callsBeforeOverhead * e.retryOverhead;
  const keyCalls = perKey * 2 * e.keysOnHottestPartition * e.retryOverhead;
  limit('partition writes/s', keyCalls * units + e.conflictWrites, 1000);
  limit('partition reads/s', keyCalls * e.readUnitsPerCall + e.reconciliationReads, 3000);
  limit('apiQuotaPerSecond', calls, e.apiQuotaPerSecond);
  limit('apiBurstLimit', e.burst, e.apiBurstLimit);
  limit('invocationLimit', calls, e.invocationLimit);
  limit(
    'concurrencyLimit',
    Math.max(e.peakConcurrency, Math.ceil((calls * e.lambdaDurationMs) / 1000)),
    e.concurrencyLimit,
  );
  const reads = e.controlRowsBytes.reduce((sum, bytes) => sum + Math.ceil(bytes / 4096), 0);
  const writes = e.controlRowsBytes.reduce((sum, bytes) => sum + 2 * Math.ceil(bytes / 1024), 0);
  const changes = Math.ceil(2 * assignments * e.assignmentOverhead);
  const reassignmentChangesPerSecond = Math.floor(
    Math.min(
      (Math.min(3000, e.controlReadLimit) * e.operatingFraction - e.reservedControlReads) / reads,
      (Math.min(1000, e.controlWriteLimit) * e.operatingFraction - e.reservedControlWrites) /
        writes,
      e.brokerProbeLimit,
      e.maxChangesPerSecond,
    ),
  );
  if (reassignmentChangesPerSecond <= 0) throw new Error('CAPACITY_INVALID reassignment');
  limit('handoff deadline s', changes / reassignmentChangesPerSecond, e.handoffDeadlineSeconds);
  const projectedWrites =
    calls * units +
    e.conflictWrites +
    2 * reassignmentChangesPerSecond * (1 + Math.ceil(e.ownerBytes / 1024));
  const projectedReads =
    calls * e.readUnitsPerCall +
    e.reconciliationReads +
    reassignmentChangesPerSecond * (1 + Math.ceil(e.ownerBytes / 4096));
  limit('tableWriteLimit', projectedWrites, e.tableWriteLimit);
  limit('tableReadLimit', projectedReads, e.tableReadLimit);
  const buffer = {
    durability: 'msk',
    brokerGiB,
    maxBrokerGiB: msk.maxBrokerGiB,
    brokerClass: msk.brokerClass,
    brokers: msk.brokers,
    kafkaVersion: msk.kafkaVersion,
    partitions,
    retentionMs: retention * 1000,
  } satisfies BufferPlan;
  const price = (multiplier: number) => ({
    calls: calls * multiplier,
    writes: projectedWrites * multiplier + (changes * writes) / catchUpSeconds,
    reads: projectedReads * multiplier + (changes * reads) / catchUpSeconds,
    lambdaGiBSeconds:
      (((calls * multiplier * e.lambdaDurationMs) / 1000) * e.lambdaMemoryMiB) / 1024,
    endpointBytes: calls * multiplier * e.transactionBytes,
    // No TTL is allowed to erase unresolved attempts. Price the opening
    // balance and at least a full billing period of new dispositions and IDs.
    retainedGiB:
      (e.existingRowBytes +
        assignments * e.ownerBytes +
        ((calls * multiplier) / 2) *
          (e.itemBytes + e.attemptBytes) *
          Math.max(e.cost.monthHours, e.rowRetentionHours) *
          3600) /
      GiB,
  });
  return {
    buffer,
    assignments,
    limiterDemandMiB,
    softLimitMiB,
    minimumPartitions,
    minimumCallsPerSecond,
    callsBeforeOverhead,
    writesBeforeOverhead,
    readsBeforeOverhead,
    retainedGiB: price(1).retainedGiB,
    projectedWrites,
    projectedReads,
    reassignmentChangesPerSecond,
    controlReadUnits: changes * reads,
    controlWriteUnits: changes * writes,
    maxDisabledSeconds,
    cost: estimateCost(s, buffer, e.cost, price(1 / factor), price(1), catchUpSeconds),
  };
}

export function calculateCapacity(input: Settings, evidence: unknown) {
  const e = validate(capacityEvidence, evidence, 'capacity');
  const qualified = e.qualification === 'measured';
  const s = validateSettings(input, qualified);
  if (
    s.sizing.measurementRef !== e.measurementRef ||
    (s.sizing.measurementRef === 'fixture-only') === qualified
  ) {
    throw new Error('CAPACITY_INVALID measurementRef');
  }
  const incoming = s.sizing.measuredInputBytesPerSecond;
  const surplus = s.sizing.measuredDeliveryBytesPerSecondPerSink - incoming;
  if (surplus <= 0) throw new Error('CAPACITY_INVALID no catch-up surplus');
  const outage = s.sizing.outageHours * 3600;
  const catchUpSeconds = Math.max((outage * incoming) / surplus, e.measuredCatchUpSeconds);
  limit('recovery deadline s', catchUpSeconds, e.recoveryDeadlineSeconds);
  limit('maxRequestBytes', e.maxRequestBytes, 4 * MiB);
  limit('peakConnections', e.peakConnections, e.connectionLimit);
  limit('cpu', e.peakCpu, e.cpuLimit);
  limit('peakRssMiB', e.peakRssMiB, e.availableMiB);
  limit('openFiles', e.openFiles, e.fileLimit);
  limit('network MiB/s', e.measuredNetworkMiBps, e.networkLimitMiBps);
  const factor = 1 + outage / catchUpSeconds;
  const r = e.recordsPerSecond;
  const insertsPerSecond =
    (r.traces + r.logs + e.metricFamilies * r.metrics) * factor * e.insertOverhead;
  limit('inserts/s', insertsPerSecond, e.totalInsertLimit);
  limit(
    'inserts/table/s',
    Math.max(...Object.values(r)) * factor * e.insertOverhead,
    e.insertsPerTableLimit,
  );
  limit('active parts', e.peakActiveParts, e.activePartsLimit);
  const common = { qualified, catchUpSeconds, insertsPerSecond, measurementRef: e.measurementRef };
  if (s.durability === 'ebs' && e.durability === 'ebs')
    return { ...common, ...walPlan(s, e, catchUpSeconds, factor) };
  if (s.durability === 'msk' && e.durability === 'msk')
    return { ...common, ...brokerPlan(s, e, catchUpSeconds, factor) };
  throw new Error('CAPACITY_INVALID durability');
}
