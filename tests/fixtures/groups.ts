import { readFileSync } from 'node:fs';
import { Admin } from '@platformatic/kafka';
import { readGroup } from '../../automation/broker.js';
import { initialize } from '../../automation/initializeOffsets.js';
import type { KafkaSample } from '../../automation/kafka.js';
import { groupId, roles } from '../../collector/render/routes.js';
import { signals, type Signal, type Role } from '../../lib/configuration/schema.js';
import { LocalKafka } from './kafka.js';
import { eventually, localhost } from './local.js';

const syntheticCluster = 'arn:aws:kafka:ap-southeast-2:111122223333:cluster/otel-example/abcd';
export const syntheticBrokers = [1, 2, 3].map((id) => 'b-' + id + '.example.invalid:9098');
export function total(
  sample: KafkaSample,
  field: 'logEndOffset' | 'committedNextOffset' = 'committedNextOffset',
) {
  let sum = 0n;
  for (const partition of sample.partitions) {
    const offset = partition[field];
    if (offset === null) throw new Error('Missing historical position');
    sum += BigInt(offset);
  }
  return sum;
}

export class BrokerGroups {
  readonly observer: Admin;
  readonly initializer: Admin;
  private readonly initialized = new Map<string, string>();
  constructor(
    readonly kafka: LocalKafka,
    readonly deployment = 'example',
  ) {
    const admin = (username: 'observer' | 'initializer') => {
      const client = new Admin({
        clientId: 'isolated-' + username,
        bootstrapBrokers: kafka.ports.map((p) => localhost + ':' + p),
        tls: { ca: readFileSync(kafka.run.ca), rejectUnauthorized: true, minVersion: 'TLSv1.2' },
        tlsServerName: 'localhost',
        sasl: { mechanism: 'PLAIN', username, password: kafka.password(username) },
        timeout: 4500,
        requestTimeout: 2500,
        retries: 0,
        autocreateTopics: false,
      });
      kafka.run.defer(() => client.close());
      return client;
    };
    this.observer = admin('observer');
    this.initializer = admin('initializer');
  }

  async seed(selected: readonly Role[] = roles) {
    const groups = selected.flatMap((r) =>
      signals.map((signal) => groupId(this.deployment, r, signal)),
    );
    const ready = this.kafka.client('observer').admin();
    try {
      await ready.connect();
      await ready.describeGroups(groups);
    } finally {
      await ready.disconnect();
    }
    for (const group of groups) {
      if (this.initialized.has(group)) throw new Error('Already seeded');
      const before = await readGroup(this.observer, this.deployment, syntheticCluster, group);
      if (before.partitions.some((p) => p.committedNextOffset !== null))
        throw new Error('Group already exists');
      await initialize(
        before,
        {
          schemaVersion: 1,
          deploymentId: this.deployment,
          group,
          topicId: before.topicId,
          operationId: 'first-use',
          partitions: before.partitions.map((p) => ({
            partition: p.partition,
            start: p.logStartOffset,
          })),
        },
        (input) => this.initializer.alterConsumerGroupOffsets(input),
      );
      const after = await readGroup(this.observer, this.deployment, syntheticCluster, group);
      if (
        after.topicId !== before.topicId ||
        after.state !== 'Empty' ||
        after.partitions.length !== before.partitions.length ||
        after.partitions.some(
          (p, i) => p.committedNextOffset !== before.partitions[i]?.logStartOffset,
        )
      )
        throw new Error('Initial position not confirmed');
      this.initialized.set(group, after.topicId);
    }
  }
  async read(role: Role, signal: Signal) {
    const group = groupId(this.deployment, role, signal);
    const sample = await readGroup(this.observer, this.deployment, syntheticCluster, group);
    if (this.initialized.get(group) !== sample.topicId) throw new Error('Topic identity changed');
    return sample;
  }
  async wait(role: Role, signal: Signal, check: (sample: KafkaSample) => boolean, ms = 25000) {
    let last: KafkaSample | undefined;
    await eventually(
      async () => {
        try {
          last = await this.read(role, signal);
          return check(last);
        } catch {
          return false;
        }
      },
      ms,
      role + ' ' + signal + ' assignment and position',
      200,
    );
    return last!;
  }
  async settled(selected: readonly Role[], state: 'Empty' | 'Stable' = 'Stable') {
    for (const role of selected)
      for (const signal of signals) {
        await this.wait(
          role,
          signal,
          (sample) =>
            sample.state === state &&
            sample.partitions.every(
              (p) =>
                p.committedNextOffset !== null &&
                (state === 'Empty' || p.committedNextOffset === p.logEndOffset),
            ),
        );
      }
  }
}
