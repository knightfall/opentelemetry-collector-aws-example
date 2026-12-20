import { boundedFile } from './sandbox-preflight.js';
import { strictJson } from '../lib/releases/manifest.js';
import { enduranceReport, prepareProfile, readObservations } from './capacity-report.js';
import { fingerprint } from './sandbox-plan.js';

const limit = 64 * 1024 * 1024;
function read(path: string) {
  return strictJson(boundedFile(path, limit), limit);
}

if (import.meta.main) {
  try {
    const [profile, observations, ...others] = process.argv.slice(2);
    if (!profile || others.length) throw new Error();
    const input = read(profile);
    if (!observations) {
      const { profile: p, histogram, sizing, lowerBoundSeconds } = prepareProfile(input);
      console.log(
        JSON.stringify({
          scope: 'model',
          claim: 'unverified',
          profile: fingerprint(p),
          ratedBytesPerSecond: p.settings.sizing.measuredInputBytesPerSecond,
          sender: p.sender,
          histogram,
          lowerBoundSeconds,
          deadlineSeconds: p.measurements.recoveryDeadlineSeconds,
          sizingCost: sizing.cost,
          runBudgetCents: p.budgetCents,
        }),
      );
    } else {
      const report = enduranceReport(input, readObservations(boundedFile(observations, limit)));
      console.log(JSON.stringify(report));
      if (report.issues.length) process.exitCode = 1;
    }
  } catch {
    console.error(
      'Capacity refused. Validate the measured workload, cost limits, digest and observations.',
    );
    process.exitCode = 1;
  }
}
