import { History, type Steps } from '../../automation/history.js';

// Ordinary steps are replayed from the same recorded results. Interrupt only
// after the requested callback commits, before its durable result is visible.
export function checkpoints(drop?: string) {
  const saved = new Map<string, unknown>();
  let time = 1000;
  const ctx = {
    async step(label: string, fn: () => Promise<{ kind: string }>) {
      if (saved.has(label)) return structuredClone(saved.get(label));
      const result = await fn();
      if (drop && label.startsWith(drop + '-') && result.kind === 'ok') {
        drop = undefined;
        throw new Error('CHECKPOINT_LOST');
      }
      saved.set(label, structuredClone(result));
      return result;
    },
    async wait(label: string, { seconds }: { seconds: number }) {
      if (!saved.has(label)) {
        time += seconds;
        saved.set(label, seconds);
      }
    },
  } as unknown as Steps;
  return {
    now: () => time,
    advance(seconds: number) {
      time += seconds;
    },
    history(remaining = () => 120000) {
      return new History(
        ctx,
        () => time,
        () => 0,
        remaining,
      );
    },
  };
}
