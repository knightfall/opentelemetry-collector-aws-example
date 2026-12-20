import { signals, type Settings } from './schema.js';

type WalSettings = Extract<Settings, { durability: 'ebs' }>;

// Size every provisioned pair, even if its route is switched off. With no
// supplied occupancy the result is a lower bound for a new, empty queue.
export function queueDemand(s: WalSettings, startingBytes?: Record<string, number>) {
  const { sizing, wal } = s;
  const weight = Object.values(sizing.signalWeights).reduce((sum, n) => sum + n, 0);
  const shares = s.routes.flatMap(({ role }) =>
    signals.map((signal) => {
      const id = `${role}.${signal}`;
      const initial = startingBytes ? startingBytes[id] : 0;
      const encoding = sizing.destinationEncodingFactors[role];
      if (initial === undefined || encoding === undefined)
        throw new Error('CAPACITY_INVALID startingBytes.' + id);
      const rate =
        ((sizing.measuredInputBytesPerSecond * sizing.signalWeights[signal]) / weight) *
        sizing.busiestSurvivingHostShare *
        encoding;
      return { id, initial, rate, bytes: initial + rate * sizing.outageHours * 3600 };
    }),
  );
  if (startingBytes && Object.keys(startingBytes).length !== shares.length)
    throw new Error('CAPACITY_INVALID startingBytes');
  const largest = Math.max(...shares.map((p) => p.bytes));
  const queueBytesPerSignal = Math.ceil(largest * wal.queueHeadroomFactor);
  if (!Number.isSafeInteger(queueBytesPerSignal) || queueBytesPerSignal <= 0)
    throw new Error('CAPACITY_INVALID queueBytesPerSignal');
  return { shares, largest, queueBytesPerSignal };
}

export function requireQueueLimit(s: WalSettings, bytes: number) {
  const minimum = queueDemand(s).queueBytesPerSignal;
  if (
    !Number.isSafeInteger(bytes) ||
    bytes < minimum ||
    (bytes * s.routes.length * signals.length * s.wal.physicalMultiplier) / 2 ** 30 +
      s.wal.reserveGiB >
      s.wal.maxGiB
  )
    throw new Error('Unsafe WAL queue cap');
}
