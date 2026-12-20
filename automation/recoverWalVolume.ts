import { Blocked, requireEvidence } from './contracts.js';
import { resume } from './recovery-observation.js';
import { replaceStandby } from './recovery-replacement.js';
import { quarantine, replay } from './recovery-replay.js';
import { authorization, prepareSource } from './recovery-source.js';
import { preflightWorker, rejectTemplate } from './recovery-worker.js';
import { durable, type Run } from './runtime.js';

export async function recover(w: Run) {
  const i = w.input,
    started = w.at;
  requireEvidence(
    w.s.mode === 'ebs' &&
      (i.kind === 'preserve' || i.kind === 'replace-standby' || i.kind === 'recover'),
    'INVALID_RECOVERY',
  );
  if (i.kind !== 'recover') {
    const source = await prepareSource(w, i);
    if (i.kind === 'preserve') return w.success('PRESERVED', source.revision);
    return replaceStandby(w, i, source);
  }
  try {
    const a = await w.read('approval', async (now) => (await authorization(w, now)).value);
    if (a.preserveOnly) {
      requireEvidence(!w.row.previousAttempt && w.ref.attempt === 1, 'UNLINKED_PRESERVATION');
      const source = await prepareSource(w, i, a);
      return w.success('PRESERVED', source.revision);
    }
    if (w.row.previousAttempt) {
      const { session, observation } = await resume(w, a, started);
      return await replay(session, observation);
    }
    requireEvidence(w.ref.attempt === 1, 'UNLINKED_RECOVERY');
    const preflight = await preflightWorker(w, a);
    const s = await prepareSource(w, i, a, preflight?.source.stamp ?? undefined);
    try {
      return await replay({ w, s, a, started, ...(preflight ? { preflight } : {}) });
    } catch (error) {
      if (preflight && error instanceof Blocked)
        await rejectTemplate(w, a, preflight.source, error.code, {
          source: s,
          plan: preflight.plan,
        });
      throw error;
    }
  } catch (error) {
    if (error instanceof Blocked) await quarantine(w, i.volumeId, error.code);
    throw error;
  }
}
export const handler = durable('recoverWalVolume', recover);
