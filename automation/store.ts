import { randomUUID } from 'node:crypto';
import {
  GetCommand,
  QueryCommand,
  TransactWriteCommand,
  type DynamoDBDocumentClient,
  type TransactWriteCommandInput,
} from '@aws-sdk/lib-dynamodb';
import { Blocked, requireEvidence } from './contracts.js';

export type Key = { pk: string; sk: string | number | bigint };
export type Snapshot<T = unknown> = { key: Key; stamp: string | null; value: T | undefined };
export type Present<T> = Snapshot<T> & { value: T };
type Grant = { epoch: number; caller: object; event: object; status: string };
export type Change = {
  before: Snapshot;
  after?: object | null;
  validAfter?: number;
  closeGrant?: Pick<Grant, 'epoch' | 'event' | 'caller'> & { at: number };
};
export interface Store {
  get<T = unknown>(key: Key): Promise<Snapshot<T>>;
  list<T>(pk: string, prefix: string, limit?: number): Promise<Present<T>[]>;
  write(changes: readonly Change[]): Promise<void>;
}
export const check = (before: Snapshot, validAfter?: number): Change =>
  validAfter === undefined ? { before } : { before, validAfter };
export const put = (before: Snapshot, after: object): Change => ({ before, after });
export const remove = (before: Snapshot): Change => ({ before, after: null });
// The grant can be closed while the writer records progress. Replace
// only the status, time and version, leaving every offset/attempt intact.
export function closeGrant(before: Present<Grant>, at: number): Change {
  const { epoch, caller, event, status } = before.value;
  requireEvidence(
    status === 'granted' &&
      before.stamp &&
      before.key.sk === -1 &&
      /^DISPOSITION#[^#]+#[a-f0-9]{64}$/.test(before.key.pk) &&
      Number.isSafeInteger(epoch) &&
      epoch > 0 &&
      Number.isSafeInteger(at) &&
      at > 0,
    'INVALID_GRANT_CLOSURE',
  );
  return {
    before,
    after: { status: 'closing', updatedAt: at },
    closeGrant: { epoch, caller, event, at },
  };
}
export async function required<T>(
  db: Store,
  key: Key,
  code = 'MISSING_EVIDENCE',
): Promise<Present<T>> {
  const row = await db.get<T>(key);
  requireEvidence(row.value !== undefined, code);
  return { ...row, value: row.value };
}

export function checkBatch(changes: readonly Change[]) {
  const keys = new Set(
    changes.map((c) => JSON.stringify([c.before.key.pk, String(c.before.key.sk)])),
  );
  requireEvidence(
    keys.size === changes.length && keys.size > 0 && keys.size <= 100,
    'INVALID_TRANSACTION',
  );
}

type AttributeMap = Record<string, unknown>;
type Transaction = NonNullable<TransactWriteCommandInput['TransactItems']>[number];

/** Strongly read, then atomically compare all observed versions, including read-only guards.
 *  A random stamp prevents delete-and-recreate ABA. A released lease retains its generation. */
export class DynamoStore implements Store {
  constructor(
    private readonly client: DynamoDBDocumentClient,
    private readonly table: string,
    private readonly sortKey: 'sk' | 'offset' = 'sk',
    private readonly options: () => { abortSignal?: AbortSignal } = () => ({}),
    private readonly controlTable?: string,
  ) {}
  private control(key: Key) {
    return this.sortKey === 'offset' && typeof key.sk === 'string';
  }
  private tableFor(key: Key) {
    if (!this.control(key)) return this.table;
    requireEvidence(this.controlTable && key.pk.startsWith('DEPLOY#'), 'INVALID_CONTROL_TABLE');
    return this.controlTable;
  }
  private key(key: Key) {
    return { pk: key.pk, [this.control(key) ? 'sk' : this.sortKey]: key.sk };
  }
  private decode<T>(item: AttributeMap): Present<T> {
    const {
      pk,
      _stamp,
      [this.sortKey === 'offset' && typeof item.sk === 'string' ? 'sk' : this.sortKey]: sk,
      ...value
    } = item;
    requireEvidence(
      typeof pk === 'string' &&
        (typeof sk === 'string' || typeof sk === 'number' || typeof sk === 'bigint'),
      'INVALID_KEY',
    );
    return {
      key: { pk, sk },
      stamp: typeof _stamp === 'string' ? _stamp : null,
      value: value as T,
    };
  }
  async get<T = unknown>(key: Key): Promise<Snapshot<T>> {
    const { Item } = await this.client.send(
      new GetCommand({ TableName: this.tableFor(key), Key: this.key(key), ConsistentRead: true }),
      this.options(),
    );
    return Item ? this.decode<T>(Item) : { key, stamp: null, value: undefined };
  }
  async list<T>(pk: string, prefix: string, limit = 512) {
    requireEvidence(this.sortKey === 'sk', 'INVALID_QUERY');
    const result: Present<T>[] = [];
    let cursor: Record<string, unknown> | undefined;
    do {
      const page = await this.client.send(
        new QueryCommand({
          TableName: this.table,
          ConsistentRead: true,
          ExclusiveStartKey: cursor,
          Limit: Math.min(100, limit + 1 - result.length),
          KeyConditionExpression: 'pk = :pk AND begins_with(sk, :prefix)',
          ExpressionAttributeValues: { ':pk': pk, ':prefix': prefix },
        }),
        this.options(),
      );
      for (const item of page.Items ?? []) result.push(this.decode<T>(item));
      requireEvidence(result.length <= limit, 'INVENTORY_LIMIT');
      cursor = page.LastEvaluatedKey;
    } while (cursor);
    return result;
  }
  private mutation({ before, after, validAfter, closeGrant: grant }: Change): Transaction {
    const Key = this.key(before.key);
    if (grant) {
      requireEvidence(
        this.sortKey === 'offset' &&
          before.key.sk === -1 &&
          before.stamp &&
          /^DISPOSITION#[^#]+#[a-f0-9]{64}$/.test(before.key.pk),
        'INVALID_GRANT_CLOSURE',
      );
      return {
        Update: {
          TableName: this.table,
          Key,
          ConditionExpression:
            'attribute_exists(#stamp) AND #status = :granted AND #epoch = :epoch AND #caller = :caller AND #event = :event',
          UpdateExpression: 'SET #status = :closing, #time = :now, #stamp = :stamp',
          ExpressionAttributeNames: {
            '#stamp': '_stamp',
            '#status': 'status',
            '#time': 'updatedAt',
            '#epoch': 'epoch',
            '#caller': 'caller',
            '#event': 'event',
          },
          ExpressionAttributeValues: {
            ':granted': 'granted',
            ':closing': 'closing',
            ':epoch': grant.epoch,
            ':event': grant.event,
            ':caller': grant.caller,
            ':now': grant.at,
            ':stamp': randomUUID(),
          },
        },
      };
    }
    const names: Record<string, string> = {};
    const values: Record<string, string | number> = {};
    let condition = 'attribute_not_exists(pk)';
    if (before.value !== undefined) {
      // External registration records without stamps are immutable. They may only be checked.
      names['#v'] = '_stamp';
      if (before.stamp === null) {
        requireEvidence(after === undefined, 'UNVERSIONED_WRITE');
        condition = 'attribute_exists(pk) AND attribute_not_exists(#v)';
      } else {
        condition = '#v = :v';
        values[':v'] = before.stamp;
      }
    }
    if (validAfter !== undefined) {
      condition += ' AND #expires > :now';
      names['#expires'] = 'expiresAt';
      values[':now'] = validAfter;
    }
    const common = {
      TableName: this.tableFor(before.key),
      ConditionExpression: condition,
      ...(Object.keys(names).length ? { ExpressionAttributeNames: names } : {}),
      ...(Object.keys(values).length ? { ExpressionAttributeValues: values } : {}),
    };
    if (after === undefined) return { ConditionCheck: { ...common, Key } };
    if (after === null) return { Delete: { ...common, Key } };
    return { Put: { ...common, Item: { ...after, ...Key, _stamp: randomUUID() } } };
  }
  async write(changes: readonly Change[]) {
    checkBatch(changes);
    try {
      await this.client.send(
        new TransactWriteCommand({ TransactItems: changes.map((change) => this.mutation(change)) }),
        this.options(),
      );
    } catch (error) {
      if (error instanceof Error && error.name === 'TransactionCanceledException') {
        throw new Blocked('CONFLICT');
      }
      throw error;
    }
  }
}
