import { z } from 'zod';
import { identifier, type Settings } from './schema.js';
import type { BufferPlan } from '../types.js';

const unit = z.number().nonnegative();
const categories = [
  'nlbAndCapacity',
  'natAndEndpoints',
  'transfer',
  'telemetryEgress',
  'logsAndMetrics',
  'kmsAndSecrets',
  's3Versions',
  'durableOperationsAndState',
  'queues',
  'controlTable',
  'otherLambda',
] as const;
export const costInputSchema = z.strictObject({
  source: identifier,
  date: z.iso.date(),
  currency: z.string().regex(/^[A-Z]{3}$/),
  region: identifier,
  owner: identifier,
  ceiling: z.number().positive(),
  ceilingRef: identifier,
  monthHours: z.number().positive(),
  // Each approved fixed charge carries its own quantity and rate, including explicit zero usage.
  monthly: z.record(z.enum(categories), z.strictObject({ quantity: unit, rate: unit })),
  ingressHour: unit,
  egressHour: unit,
  gp3GiBMonth: unit,
  extraIopsMonth: unit,
  extraMiBpsMonth: unit,
  brokerHour: unit,
  brokerGiBMonth: unit,
  journalAppend: unit,
  journalRead: unit,
  journalGiBMonth: unit,
  endpointGiB: unit,
  apiRequest: unit,
  lambdaRequest: unit,
  lambdaGiBSecond: unit,
  writeUnit: unit,
  readUnit: unit,
  rowsAndBackupGiBMonth: unit,
  snapshotGiBMonth: unit,
  retainedHours: unit,
  replayHours: unit,
  cloneLimit: z.int().nonnegative(),
  attempts: z.int().nonnegative(),
  snapshotHours: unit,
  restoreAcceleration: unit,
  replayTransferAndKms: unit,
});

type Rates = z.infer<typeof costInputSchema>;
export type WorkloadRates = {
  journalAppends?: number;
  journalReads?: number;
  journalBytes?: number;
  calls?: number;
  writes?: number;
  reads?: number;
  lambdaGiBSeconds?: number;
  endpointBytes: number;
  retainedGiB: number;
};
const GiB = 2 ** 30;

function variableCost(rates: Rates, workload: WorkloadRates) {
  const w = workload;
  return {
    journal:
      (w.journalAppends ?? 0) * rates.journalAppend + (w.journalReads ?? 0) * rates.journalRead,
    dispositions:
      (w.calls ?? 0) * (rates.apiRequest + rates.lambdaRequest) +
      (w.writes ?? 0) * rates.writeUnit +
      (w.reads ?? 0) * rates.readUnit +
      (w.lambdaGiBSeconds ?? 0) * rates.lambdaGiBSecond,
    transport: (w.endpointBytes / GiB) * rates.endpointGiB,
  };
}

/** One billing month. Recovery replaces steady rates for the catch-up interval, including new arrivals. */
export function estimateCost(
  s: Settings,
  plan: BufferPlan,
  rates: Rates,
  steady: WorkloadRates,
  peak: WorkloadRates,
  catchUpSeconds: number,
) {
  const month = rates.monthHours;
  if (
    rates.region !== s.env.region ||
    rates.ceilingRef !== s.operations.costCeilingRef ||
    month * 3600 < catchUpSeconds
  )
    throw new Error('Invalid cost policy');
  const fixed = Object.values(rates.monthly).reduce(
    (sum, item) => sum + item.quantity * item.rate,
    0,
  );
  const normal = variableCost(rates, steady);
  const catchUp = variableCost(rates, peak);
  const gp3 = (gib: number) =>
    plan.durability === 'ebs'
      ? gib * rates.gp3GiBMonth +
        Math.max(0, plan.iops - 3000) * rates.extraIopsMonth +
        Math.max(0, plan.throughputMiBps - 125) * rates.extraMiBpsMonth
      : 0;
  const scenario = (surge: boolean, recovery: boolean, growth: boolean) => {
    const hosts = surge ? s.compute.max : s.compute.desired;
    const workers = s.durability === 'msk' ? (surge ? s.egress.max : s.egress.desired) : 0;
    const volume = plan.durability === 'ebs' ? (growth ? plan.maxWalGiB : plan.walGiB) : 0;
    const elapsed = recovery ? catchUpSeconds : 0;
    const interval = (key: keyof typeof normal) =>
      (month * 3600 - elapsed) * normal[key] + elapsed * catchUp[key];
    const items = {
      fixed,
      hosts: month * (rates.ingressHour * hosts + rates.egressHour * workers),
      volumes: hosts * gp3(volume),
      brokers:
        plan.durability === 'msk'
          ? plan.brokers *
            (month * rates.brokerHour +
              (growth ? plan.maxBrokerGiB : plan.brokerGiB) * rates.brokerGiBMonth)
          : 0,
      journal: interval('journal'),
      dispositions: interval('dispositions'),
      transport: interval('transport'),
      evidenceRetention:
        (recovery ? Math.max(peak.retainedGiB, steady.retainedGiB) : steady.retainedGiB) *
        (plan.durability === 'msk' ? rates.rowsAndBackupGiBMonth : rates.journalGiBMonth),
      protection:
        recovery && volume
          ? (gp3(volume) * rates.retainedHours) / month +
            (volume * rates.snapshotGiBMonth * rates.snapshotHours) / month +
            rates.attempts *
              (rates.replayHours * (gp3(volume) / month + rates.ingressHour) +
                rates.restoreAcceleration +
                rates.replayTransferAndKms)
          : 0,
    };
    const total = Object.values(items).reduce((sum, n) => sum + n, 0);
    if (!Number.isFinite(total) || total > rates.ceiling) throw new Error('Exceeded cost ceiling');
    return { ...items, total };
  };
  if (
    plan.durability === 'ebs' &&
    (rates.cloneLimit < 1 ||
      rates.attempts < rates.cloneLimit ||
      !rates.retainedHours ||
      !rates.snapshotHours ||
      !rates.replayHours)
  )
    throw new Error('Invalid WAL recovery budget');
  return {
    source: rates.source,
    currency: rates.currency,
    region: rates.region,
    date: rates.date,
    owner: rates.owner,
    ceiling: rates.ceiling,
    steady: scenario(false, false, false),
    zoneFailure: scenario(true, false, false),
    recovery: scenario(true, true, false),
    maximumGrowth: scenario(true, true, true),
    ...(plan.durability === 'ebs' && {
      firstStepMonthly: (Math.ceil(plan.walGiB * 1.5) - plan.walGiB) * rates.gp3GiBMonth,
      retainedVolumeMonthly: gp3(plan.walGiB),
      protectedGiBAtMaxGrowth: plan.maxWalGiB * (1 + rates.cloneLimit),
    }),
  };
}
