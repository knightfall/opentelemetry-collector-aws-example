import { Blocked } from '../../automation/contracts.js';
import {
  checkBatch,
  type Store,
  type Change,
  type Key,
  type Present,
  type Snapshot,
} from '../../automation/store.js';

const name = (key: Key) => JSON.stringify([key.pk, String(key.sk)]);
export class MemoryStore implements Store {
  readonly rows = new Map<string, Present<unknown>>();
  version = 0;
  reads: Key[] = [];
  async get<T = unknown>(key: Key): Promise<Snapshot<T>> {
    this.reads.push(key);
    return structuredClone(
      this.rows.get(name(key)) ?? { key, stamp: null, value: undefined },
    ) as Snapshot<T>;
  }
  async list<T>(pk: string, prefix: string, limit = 512): Promise<Present<T>[]> {
    const result = [...this.rows.values()].filter(
      (r) => r.key.pk === pk && String(r.key.sk).startsWith(prefix),
    );
    if (result.length > limit) throw new Blocked('INVENTORY_LIMIT');
    return structuredClone(result) as Present<T>[];
  }
  async write(changes: readonly Change[]) {
    checkBatch(changes);
    for (const { before, validAfter } of changes) {
      const current = this.rows.get(name(before.key));
      if ((current?.stamp ?? null) !== before.stamp) throw new Blocked('CONFLICT');
      if (
        validAfter !== undefined &&
        !((current?.value as { expiresAt: number }).expiresAt > validAfter)
      )
        throw new Blocked('CONFLICT');
    }
    for (const {
      before: { key },
      after,
    } of changes) {
      if (after === null) this.rows.delete(name(key));
      else if (after !== undefined)
        this.rows.set(name(key), {
          key,
          value: structuredClone(after),
          stamp: String(++this.version),
        });
    }
  }
  async seed(key: Key, after: object) {
    await this.write([{ before: await this.get(key), after }]);
  }
}
