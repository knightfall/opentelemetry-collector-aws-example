import { isDeepStrictEqual } from 'node:util';
import {
  COLLECTOR_LOCK,
  EXAMPLE_LOCK,
  READER_TOOLCHAIN,
  type CollectorLock,
  type OfflineReaderLock,
} from './collector-lock.js';

export type WalRuntime = { collector: CollectorLock; reader: OfflineReaderLock };
// Before changing a pin, retain the exact old pair here until every affected
// disk and snapshot is retired or migrated. Keep the original pair for v1 rows.
const original = { collector: EXAMPLE_LOCK, goVersion: 'go1.27.4', layout: 1 } as const;
const reviewed = [
  original,
  { collector: COLLECTOR_LOCK, goVersion: READER_TOOLCHAIN, layout: 1 },
] as const;

export function reviewedWalBinary(sha: string) {
  return reviewed.some(({ collector }) => collector.binarySha256 === sha);
}

type Binary = Pick<CollectorLock, 'name' | 'archiveSha256' | 'binarySha256'>;

export function matchesCollector(observed: Binary, reviewed: CollectorLock) {
  return (
    observed.binarySha256 === reviewed.binarySha256 &&
    observed.archiveSha256 === reviewed.archiveSha256 &&
    observed.name === reviewed.name
  );
}

export function historicalPin(binary: Binary, goVersion: string, layout: number) {
  const pin = reviewed.find(
    (entry) =>
      matchesCollector(binary, entry.collector) &&
      entry.goVersion === goVersion &&
      entry.layout === layout,
  );
  if (!pin) throw new Error('Unknown WAL runtime');
  return pin;
}

export function registeredPin(runtime?: WalRuntime) {
  if (runtime === undefined) return original;
  const { collector, reader } = runtime;
  const pin = historicalPin(collector, reader.goVersion, reader.layout);
  if (!isDeepStrictEqual(collector, pin.collector)) throw new Error('WAL runtime mismatch');
  return pin;
}
