import { isDeepStrictEqual } from 'node:util';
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
    for (const { before, validAfter, closeGrant } of changes) {
      const current = this.rows.get(name(before.key));
      if (closeGrant) {
        const active = current?.value as Record<string, unknown> | undefined;
        if (
          !current?.stamp ||
          active?.status !== 'granted' ||
          active.epoch !== closeGrant.epoch ||
          !isDeepStrictEqual(active.event, closeGrant.event) ||
          !isDeepStrictEqual(active.caller, closeGrant.caller)
        )
          throw new Blocked('CONFLICT');
      } else if ((current?.stamp ?? null) !== before.stamp) throw new Blocked('CONFLICT');
      if (
        validAfter !== undefined &&
        !((current?.value as { expiresAt: number }).expiresAt > validAfter)
      )
        throw new Blocked('CONFLICT');
    }
    for (const {
      before: { key },
      after,
      closeGrant,
    } of changes) {
      if (after === null) this.rows.delete(name(key));
      else if (after !== undefined)
        this.rows.set(name(key), {
          key,
          value: structuredClone(
            closeGrant ? { ...(this.rows.get(name(key))!.value as object), ...after } : after,
          ),
          stamp: String(++this.version),
        });
    }
  }
  async seed(key: Key, after: object) {
    await this.write([{ before: await this.get(key), after }]);
  }
}
